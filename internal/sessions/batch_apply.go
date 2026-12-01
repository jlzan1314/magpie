package sessions

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/yetone/magpie/internal/filelock"
	"github.com/yetone/magpie/internal/settings"
	"github.com/yetone/magpie/internal/steady"
)

func applyBatchConversation(ctx context.Context, c BatchConversation, target, cwd string, old batchTarget) (CarryResult, bool, error) {
	if err := c.validate(); err != nil {
		return CarryResult{}, false, err
	}
	identity := c.SyncIdentity()
	now := c.Start.UTC()
	if now.IsZero() {
		now = time.Unix(0, 0).UTC()
	}
	id := uuid.NewSHA1(uuid.NameSpaceOID, []byte("session\x00"+identity+"\x00"+target+"\x00"+cwd)).String()
	if old.ID != "" {
		id = old.ID
	}
	var path string
	switch target {
	case "codex":
		path = filepath.Join(CodexDir(), "sessions", codexCarryPath(now, id))
	case "claude":
		project, err := claudeProjectName(cwd)
		if err != nil {
			return CarryResult{}, false, err
		}
		path = filepath.Join(ClaudeDir(), "projects", project, id+".jsonl")
	case "antigravity":
		path = antigravitySessionPath(AntigravityAppDir(), id)
	case "orca":
		db := orcaDB()
		if db == "" {
			return CarryResult{}, false, errors.New("Orca data directory is unavailable")
		}
		path = orcaSessionPath(db, id)
	default:
		return CarryResult{}, false, fmt.Errorf("native session import is unavailable for %s", target)
	}
	if old.Path != "" {
		path = old.Path
	}
	dir := filepath.Join(settings.Dir(), "session-imports")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return CarryResult{}, false, err
	}
	save := filepath.Join(dir, id+".json")
	unlock, ok := filelock.Lock(save+".lock", filelock.Wait)
	if !ok {
		return CarryResult{}, false, errors.New("another Magpie is importing the conversation")
	}
	defer unlock()
	result := CarryResult{Agent: target, ID: id, Path: path, Command: resumeCommand("", target, id, cwd, path)}
	native := Session{Agent: target, ID: id, Path: path, Cwd: cwd}
	ref := BatchSource{Agent: target, ID: id}
	saved, managed := findBatchImport(native)
	items := batchCarryItems(c.Parts)
	projected := BatchConversation{Parts: projectBatchParts(c.Parts)}
	next := batchImportReceipt{CarryResult: result, Identity: identity, Title: c.Title, Start: c.Start, Fingerprint: projected.Fingerprint()}
	var exists bool
	if target == "orca" {
		exists = orcaSessionExists(path)
	} else {
		fi, err := os.Lstat(path)
		exists = err == nil
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return result, false, err
		}
		if exists && !fi.Mode().IsRegular() {
			return result, false, errors.New("the import path is not a regular session file")
		}
	}
	var codex CodexRollout
	var claude []byte
	var err error
	if exists {
		switch target {
		case "codex":
			files, _, err := readCodexSnapshot(ctx, filepath.Join(CodexDir(), "sessions"), id)
			if err != nil {
				return result, false, err
			}
			if len(files) != 1 {
				return result, false, ErrCodexSyncConflict
			}
			codex = files[0]
		case "claude":
			if claude, err = os.ReadFile(path); err != nil {
				return result, false, err
			}
		}
		current, err := readBatchConversation(ctx, ref, native)
		if err != nil {
			return result, false, err
		}
		fingerprint := current.Fingerprint()
		if fingerprint == next.Fingerprint {
			return result, true, saveBatchImportReceipt(save, next)
		}
		currentProjected := projectBatchParts(current.Parts)
		if fingerprint == c.Fingerprint() || batchPartsEquivalent(currentProjected, projected.Parts) {
			return result, true, nil
		}
		settled := managed && (saved.Fingerprint == fingerprint || saved.NextFingerprint == fingerprint)
		if !settled {
			if batchConversationCovers(current.Parts, currentProjected, c.Parts, projected.Parts) {
				return result, true, nil
			}
			if !batchConversationCovers(c.Parts, projected.Parts, current.Parts, currentProjected) {
				return result, false, fmt.Errorf("session %s has conflicting local changes; sync them before applying another revision", id)
			}
		}
		if managed {
			saved.Fingerprint, saved.NextFingerprint = fingerprint, next.Fingerprint
			if err := saveBatchImportReceipt(save, saved); err != nil {
				return result, false, err
			}
		}
	} else {
		if err := saveBatchImportReceipt(save, next); err != nil {
			return result, false, err
		}
	}
	switch target {
	case "codex":
		if exists {
			header, _, _ := bytes.Cut(codex.Data, []byte{'\n'})
			lines := append([][]byte{header}, codexCarryBody(cwd, items, now)...)
			body := append(bytes.Join(lines, []byte{'\n'}), '\n')
			_, err = importCodexSnapshot(ctx, id, []CodexRollout{{Path: codex.Path, Data: body}}, &codex)
		} else {
			err = writeNew(path, codexCarryLines(CodexDir(), cwd, items, now, id))
		}
	case "claude":
		lines := claudeCarryLines(cwd, items, now, id)
		if exists {
			current, err := os.ReadFile(path)
			if err != nil {
				return result, false, err
			}
			if !bytes.Equal(current, claude) {
				return result, false, errors.New("Claude Code changed the session while it was being imported")
			}
			body := append(bytes.Join(lines, []byte{'\n'}), '\n')
			if err := steady.WriteFile(path, body, 0o600); err != nil {
				return result, false, err
			}
		} else {
			err = writeNew(path, lines)
		}
	case "antigravity":
		dir := filepath.Dir(filepath.Dir(path))
		_, err = writeAntigravityCarryID(ctx, dir, cwd, c.Title, items, now, c.Last, id, true)
	case "orca":
		dbPath, _, ok := parseOrcaSessionPath(path)
		orcaDir := OrcaDir()
		if ok && dbPath != "" {
			orcaDir = filepath.Dir(dbPath)
		}
		_, err = writeOrcaCarryID(ctx, orcaDir, cwd, c.Title, items, now, c.Last, id, true)
	}
	if err != nil {
		return result, false, err
	}
	forgetWarmListing()
	if written, err := readBatchConversation(ctx, ref, native); err == nil {
		next.Fingerprint = written.Fingerprint()
	}
	return result, false, saveBatchImportReceipt(save, next)
}

func batchTargetPathExists(target, path string) bool {
	if path == "" {
		return false
	}
	if target == "orca" {
		return orcaSessionExists(path)
	}
	fi, err := os.Stat(path)
	return err == nil && fi.Mode().IsRegular()
}

func projectBatchParts(parts []Part) []Part {
	var projected []Part
	for _, item := range batchCarryItems(parts) {
		if strings.TrimSpace(item.Text) == "" {
			continue
		}
		p := textPart(item.Kind, item.Text)
		if p.Kind == "context" {
			continue
		}
		projected = append(projected, p)
	}
	return projected
}

func batchPartsEquivalent(a, b []Part) bool {
	return len(a) > 0 && slices.Equal(a, b)
}

func batchConversationCovers(a, aProjected, b, bProjected []Part) bool {
	return batchPartsExtend(a, b) ||
		batchPartsExtend(a, bProjected) ||
		batchPartsExtend(aProjected, bProjected)
}

func batchPartsExtend(parts, prefix []Part) bool {
	return len(prefix) > 0 && len(parts) >= len(prefix) && slices.Equal(parts[:len(prefix)], prefix)
}
