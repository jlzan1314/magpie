package sessions

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/yetone/magpie/internal/filelock"
	"github.com/yetone/magpie/internal/steady"
)

const orcaDomainDDL = `
CREATE TABLE IF NOT EXISTS agent_session_records (
  session_id TEXT PRIMARY KEY,
  record_json TEXT NOT NULL,
  adopted_native_id TEXT GENERATED ALWAYS AS (
    CASE WHEN json_valid(record_json) THEN COALESCE(
      json_extract(record_json,'$.providerHandleChain[#-1].handle.nativeId'),
      json_extract(record_json,'$.providerHandleChain[#-1].handle.sessionId'),
      json_extract(record_json,'$.providerHandleChain[#-1].handle.threadId')) END
  ) VIRTUAL
);
CREATE INDEX IF NOT EXISTS agent_session_records_adopted_native ON agent_session_records(adopted_native_id);
CREATE TABLE IF NOT EXISTS agent_session_tabs (
  tab_id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL,
  position INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS agent_session_tabs_session ON agent_session_tabs(session_id);
CREATE TABLE IF NOT EXISTS journal_retire_pending (
  session_id TEXT PRIMARY KEY,
  generation INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS journal_text_tail (
  session_id TEXT NOT NULL,
  epoch TEXT NOT NULL,
  item_id TEXT NOT NULL,
  PRIMARY KEY(session_id, epoch, item_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS journal_ended_turn_counts (
  session_id TEXT NOT NULL,
  epoch TEXT NOT NULL,
  count INTEGER NOT NULL,
  PRIMARY KEY(session_id, epoch)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS journal_ended_turn_rows (
  session_id TEXT NOT NULL,
  epoch TEXT NOT NULL,
  turn_id TEXT NOT NULL,
  rows INTEGER NOT NULL,
  PRIMARY KEY(session_id, epoch, turn_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS journal_chat_state (
  session_id TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL,
  epoch TEXT,
  last_sequence INTEGER NOT NULL DEFAULT 0,
  retained_sequence INTEGER NOT NULL DEFAULT 0,
  highest_fence INTEGER NOT NULL DEFAULT 0,
  context_boundary INTEGER NOT NULL DEFAULT 0,
  last_activity_at INTEGER NOT NULL DEFAULT 0,
  derived_turn_item_id TEXT,
  history_origin_json TEXT,
  accepted_handover_sequence INTEGER NOT NULL DEFAULT 0,
  queue_revision INTEGER NOT NULL DEFAULT 0,
  submissions_revision INTEGER NOT NULL DEFAULT 0,
  queue_latest_stop_json TEXT,
  queue_manual_stop_json TEXT,
  queue_resumed_sequence INTEGER NOT NULL DEFAULT 0,
  queue_reopened_sequence INTEGER NOT NULL DEFAULT 0,
  queue_clear_sequence INTEGER,
  queue_clear_operation_id TEXT,
  queue_clear_lifted INTEGER NOT NULL DEFAULT 0,
  queue_failure_boundary INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS journal_chat_ready ON journal_chat_state(session_id) WHERE epoch IS NOT NULL;
CREATE TABLE IF NOT EXISTS journal_items (
  session_id TEXT NOT NULL,
  epoch TEXT NOT NULL,
  item_id TEXT NOT NULL,
  ordinal INTEGER NOT NULL,
  revision INTEGER NOT NULL,
  sequence INTEGER NOT NULL,
  sequence_index INTEGER NOT NULL,
  owner_fence INTEGER NOT NULL,
  execution_owner INTEGER,
  hidden INTEGER NOT NULL DEFAULT 0,
  root INTEGER NOT NULL DEFAULT 1,
  subagent_row INTEGER NOT NULL DEFAULT 0,
  subagent_group_key TEXT,
  turn_marker INTEGER NOT NULL DEFAULT 0,
  wire_version INTEGER,
  wire_bytes INTEGER,
  turn_item_id TEXT,
  queue_command_turn INTEGER NOT NULL DEFAULT 0,
  queue_failed_outcome INTEGER NOT NULL DEFAULT 0,
  queue_failed_at INTEGER NOT NULL DEFAULT 0,
  queue_failure_witnessed_through INTEGER NOT NULL DEFAULT 0,
  queue_failure_report_turn_item_id TEXT,
  kind TEXT,
  message_role TEXT,
  turn_id TEXT,
  provider_turn_id TEXT,
  codex_thread_id TEXT,
  codex_turn_id TEXT,
  legacy_provider_item_key TEXT,
  opener_item_id TEXT,
  context_clear INTEGER NOT NULL DEFAULT 0,
  goal_transition INTEGER NOT NULL DEFAULT 0,
  producer_agent_id TEXT,
  producer_parent_ref TEXT,
  producer_attempt INTEGER,
  prompt INTEGER NOT NULL DEFAULT 0,
  signed_out INTEGER NOT NULL DEFAULT 0,
  lifecycle_state TEXT,
  live_work INTEGER NOT NULL DEFAULT 0,
  context_window INTEGER NOT NULL DEFAULT 0,
  unverified_end INTEGER NOT NULL DEFAULT 0,
  turn_completed_at REAL,
  command_entry INTEGER NOT NULL DEFAULT 0,
  assistant_prose INTEGER NOT NULL DEFAULT 0,
  turn_scope_kind TEXT,
  payload_json TEXT NOT NULL,
  wire_json TEXT,
  detail_json TEXT,
  outline_source_json TEXT,
  original_stop_note_json TEXT,
  placement_json TEXT,
  output_blob BLOB,
  PRIMARY KEY(session_id, epoch, item_id)
);`

func writeOrcaCarryID(ctx context.Context, dir, cwd, titleStr string, items []carryItem, start, last time.Time, id string, overwrite bool) (CarryResult, error) {
	if _, err := uuid.Parse(id); err != nil {
		return CarryResult{}, fmt.Errorf("invalid Orca session ID: %w", err)
	}
	if len(items) == 0 {
		return CarryResult{}, errors.New("conversation has no readable text")
	}
	if dir == "" {
		dir = OrcaDir()
	}
	if dir == "" {
		return CarryResult{}, errors.New("Orca data directory is unavailable")
	}
	dbPath := filepath.Join(dir, "agent-session-domain.db")
	sessionPath := orcaSessionPath(dbPath, id)
	res := CarryResult{Agent: "orca", ID: id, Path: sessionPath}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return CarryResult{}, err
	}
	unlock, ok := filelock.Lock(dbPath+".magpie.lock", filelock.Wait)
	if !ok {
		return CarryResult{}, errors.New("another Magpie is updating Orca sessions")
	}
	defer unlock()

	if err := ctx.Err(); err != nil {
		return CarryResult{}, err
	}

	db, err := openWriteSQLite(dbPath)
	if err != nil {
		return CarryResult{}, err
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, orcaDomainDDL); err != nil {
		return CarryResult{}, err
	}

	var existingJSON string
	err = db.QueryRowContext(ctx, `SELECT record_json FROM agent_session_records WHERE session_id = ?`, id).Scan(&existingJSON)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return CarryResult{}, err
	}
	if exists && !overwrite {
		return res, fs.ErrExist
	}

	var existing orcaSessionRecord
	if exists && json.Unmarshal([]byte(existingJSON), &existing) == nil {
		if existing.Lease.ClaimStatus == "live" {
			return CarryResult{}, fmt.Errorf("Orca session %s is currently active", id)
		}
	}

	now := start.UTC()
	if now.IsZero() {
		now = time.Unix(0, 0).UTC()
	}
	end := last.UTC()
	if end.Before(now) {
		end = now
	}

	workspaceID, workspaceKind := orcaResolveWorkspace(dir, cwd)
	if exists && existing.Location.WorkspaceID != "" {
		workspaceID = existing.Location.WorkspaceID
		if existing.Location.WorkspaceKind == "git-worktree" || existing.Location.WorkspaceKind == "folder" {
			workspaceKind = existing.Location.WorkspaceKind
		}
	}

	var epoch string
	if exists {
		_ = db.QueryRowContext(ctx, `SELECT COALESCE(epoch, '') FROM journal_chat_state WHERE session_id = ?`, id).Scan(&epoch)
	}
	if epoch == "" {
		epoch = uuid.NewSHA1(uuid.NameSpaceOID, []byte("orca-epoch\x00"+id)).String()
	}

	threadID := ""
	if exists && len(existing.ProviderHandleChain) > 0 {
		lastHandle := existing.ProviderHandleChain[len(existing.ProviderHandleChain)-1].Handle
		if lastHandle.Provider == "codex" && lastHandle.ThreadID != "" {
			threadID = lastHandle.ThreadID
		}
	}
	if threadID == "" {
		threadID = uuid.NewSHA1(uuid.NameSpaceOID, []byte("orca-codex-thread\x00"+id)).String()
	}

	// Write backing Codex rollout inside Orca's managed runtime home so Orca
	// can both render the full journal history and natively resume the thread
	// without modifying the user's ~/.codex/sessions directory.
	codexHome := filepath.Join(dir, "codex-runtime-home", "home")
	rolloutPath := filepath.Join(codexHome, "sessions", codexCarryPath(now, threadID))
	if err := writeOrcaBackingCodexRollout(codexHome, rolloutPath, cwd, items, now, threadID); err != nil {
		return CarryResult{}, err
	}

	convTitle := strings.TrimSpace(titleStr)
	if convTitle == "" {
		for _, it := range items {
			if it.Kind == "user" && strings.TrimSpace(it.Text) != "" {
				convTitle = title(it.Text)
				break
			}
		}
	}
	if convTitle == "" {
		convTitle = "Imported conversation"
	}

	journalRows, lastPrompt, lastReply, userCount, lastMs := buildOrcaJournalItems(id, items, now, end)
	if len(journalRows) == 0 {
		return CarryResult{}, errors.New("conversation has no readable text")
	}
	createdMs := now.UnixMilli()
	if createdMs < 0 {
		createdMs = 0
	}
	if lastMs < createdMs {
		lastMs = createdMs
	}

	recordJSON, err := buildOrcaRecordJSON(id, workspaceID, workspaceKind, cwd, codexHome, threadID, convTitle, lastPrompt, lastReply, createdMs, lastMs)
	if err != nil {
		return CarryResult{}, err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return CarryResult{}, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
INSERT INTO agent_session_records (session_id, record_json)
VALUES (?, ?)
ON CONFLICT(session_id) DO UPDATE SET record_json = excluded.record_json`,
		id, string(recordJSON),
	); err != nil {
		return CarryResult{}, err
	}

	lastSeq := len(journalRows)
	if _, err := tx.ExecContext(ctx, `
INSERT INTO journal_chat_state (
	session_id, workspace_id, epoch, last_sequence, retained_sequence,
	highest_fence, context_boundary, last_activity_at, accepted_handover_sequence,
	queue_revision, submissions_revision
) VALUES (?, ?, ?, ?, 0, 1, 0, ?, ?, ?, ?)
ON CONFLICT(session_id) DO UPDATE SET
	workspace_id = excluded.workspace_id,
	epoch = excluded.epoch,
	last_sequence = excluded.last_sequence,
	highest_fence = MAX(journal_chat_state.highest_fence, excluded.highest_fence),
	last_activity_at = excluded.last_activity_at,
	accepted_handover_sequence = excluded.accepted_handover_sequence,
	queue_revision = excluded.queue_revision,
	submissions_revision = excluded.submissions_revision`,
		id, workspaceID, epoch, lastSeq, lastMs, lastSeq, lastSeq, userCount,
	); err != nil {
		return CarryResult{}, err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM journal_items WHERE session_id = ? AND epoch = ?`, id, epoch); err != nil {
		return CarryResult{}, err
	}

	stmt, err := tx.PrepareContext(ctx, `
INSERT INTO journal_items (
	session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
	owner_fence, hidden, root, subagent_row, turn_marker, wire_version,
	wire_bytes, kind, message_role, codex_thread_id, prompt, assistant_prose,
	turn_scope_kind, payload_json
) VALUES (?, ?, ?, ?, 0, ?, 0, 1, 0, 1, 0, 0, 1, ?, 'message', ?, ?, ?, ?, 'thread', ?)`)
	if err != nil {
		return CarryResult{}, err
	}
	defer stmt.Close()

	for _, row := range journalRows {
		if _, err := stmt.ExecContext(ctx,
			id, epoch, row.itemID, row.ordinal, row.sequence,
			len(row.payloadJSON), row.role, threadID, row.isPrompt, row.isAssistantProse,
			row.payloadJSON,
		); err != nil {
			return CarryResult{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return CarryResult{}, err
	}
	forgetWarmListing()
	return res, nil
}

type orcaJournalRow struct {
	itemID           string
	ordinal          int
	sequence         int
	role             string
	isPrompt         int
	isAssistantProse int
	payloadJSON      string
}

func buildOrcaJournalItems(sessionID string, items []carryItem, start, end time.Time) (rows []orcaJournalRow, lastPrompt, lastReply string, userCount int, lastMs int64) {
	lastMs = end.UnixMilli()
	seq := 0
	for _, it := range items {
		text := strings.TrimSpace(it.Text)
		if text == "" {
			continue
		}
		seq++
		at := it.Time.UTC()
		if at.IsZero() {
			at = start.Add(time.Duration(seq-1) * time.Second)
		}
		obsMs := at.UnixMilli()
		if obsMs < 0 {
			obsMs = 0
		}
		if obsMs > lastMs {
			lastMs = obsMs
		}
		itemID := fmt.Sprintf("orca:magpie:%s:%06d", sessionID, seq)
		role := "assistant"
		isPrompt := 0
		isAssistantProse := 1
		body := map[string]any{
			"kind": "message",
			"role": role,
			"blocks": []map[string]string{
				{"type": "text", "text": text},
			},
		}
		if it.Kind == "user" {
			role = "user"
			isPrompt = 1
			isAssistantProse = 0
			userCount++
			lastPrompt = truncateOrcaPreview(text, 400)
			body["role"] = "user"
			body["typedBy"] = map[string]string{"by": "host"}
		} else {
			lastReply = truncateOrcaPreview(text, 400)
		}
		payload := map[string]any{
			"itemId":     itemID,
			"revision":   0,
			"sequence":   seq,
			"observedAt": obsMs,
			"body":       body,
			"turnScope":  map[string]string{"kind": "thread"},
		}
		raw, _ := json.Marshal(payload)
		rows = append(rows, orcaJournalRow{
			itemID:           itemID,
			ordinal:          seq,
			sequence:         seq,
			role:             role,
			isPrompt:         isPrompt,
			isAssistantProse: isAssistantProse,
			payloadJSON:      string(raw),
		})
	}
	return rows, lastPrompt, lastReply, userCount, lastMs
}

func truncateOrcaPreview(s string, maxRunes int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxRunes {
		return string(r)
	}
	return string(r[:maxRunes])
}

func buildOrcaRecordJSON(sessionID, workspaceID, workspaceKind, cwd, codexHome, threadID, convTitle, lastPrompt, lastReply string, createdMs, updatedMs int64) ([]byte, error) {
	linkID := "codex-1-" + threadID
	accountHome := map[string]any{
		"variable": "CODEX_HOME",
		"path":     codexHome,
	}
	rec := map[string]any{
		"schemaVersion": 2,
		"sessionId":     sessionID,
		"location": map[string]any{
			"executionHostId": "local",
			"wslDistro":       nil,
			"workspaceId":     workspaceID,
			"workspaceKind":   workspaceKind,
		},
		"provider":        "codex",
		"accountHome":     accountHome,
		"launchDirectory": filepath.Clean(cwd),
		"createdAt":       createdMs,
		"updatedAt":       updatedMs,
		"providerHandleChain": []map[string]any{
			{
				"linkId": linkID,
				"handle": map[string]any{
					"provider": "codex",
					"threadId": threadID,
				},
				"origin":        "adopted",
				"mintedAtFence": 1,
				"observedAt":    updatedMs,
			},
		},
		"lease": map[string]any{
			"sessionId":          sessionID,
			"runtimeKind":        "native",
			"runtimeFence":       1,
			"handoffStage":       nil,
			"provenHandleLinkId": linkID,
			"ownerProcess":       nil,
			"reservedSpawnToken": nil,
			"leaseDeadlineAt":    updatedMs,
			"lastRenewedAt":      updatedMs,
			"handoffOperationId": nil,
			"claimKeyId":         "magpie-import",
			"claimStatus":        "released",
			"unreconciled":       false,
			"deathEvidence":      nil,
		},
		"launchedAccount": map[string]any{
			"fence":       1,
			"accountHome": accountHome,
		},
		"conversationName": convTitle,
	}
	if lastPrompt != "" || lastReply != "" {
		lt := map[string]any{
			"state":   "settled",
			"at":      updatedMs,
			"outcome": "success",
		}
		if lastPrompt != "" {
			lt["prompt"] = lastPrompt
		}
		if lastReply != "" {
			lt["reply"] = lastReply
		}
		rec["lastTurn"] = lt
	}
	return json.Marshal(rec)
}

func orcaResolveWorkspace(orcaDir, cwd string) (workspaceID, workspaceKind string) {
	cleanCwd := filepath.Clean(cwd)
	fallback := "magpie-import::" + cleanCwd
	profileDB := filepath.Join(orcaDir, "profiles", "local-default", "profile-state.db")
	if !fileExists(profileDB) {
		return fallback, "folder"
	}
	db, done, err := openAppStore(profileDB)
	if err != nil {
		return fallback, "folder"
	}
	defer done()
	var payload string
	if err := db.QueryRow(`SELECT payload FROM profile_state_documents WHERE domain = 'repos'`).Scan(&payload); err != nil {
		return fallback, "folder"
	}
	var repos []struct {
		ID   string `json:"id"`
		Path string `json:"path"`
		Kind string `json:"kind"`
	}
	if json.Unmarshal([]byte(payload), &repos) != nil {
		return fallback, "folder"
	}
	for _, r := range repos {
		if r.ID == "" || r.Path == "" {
			continue
		}
		rp := filepath.Clean(r.Path)
		if rp == cleanCwd {
			kind := "git-worktree"
			if r.Kind == "folder" {
				kind = "git-worktree" // Orca stores folder workspaces under git-worktree location kind when added as repo
			}
			return r.ID + "::" + rp, kind
		}
	}
	// Prefix match if cwd is inside a registered Orca workspace folder.
	bestLen := 0
	for _, r := range repos {
		if r.ID == "" || r.Path == "" {
			continue
		}
		rp := filepath.Clean(r.Path)
		if strings.HasPrefix(cleanCwd, rp+string(filepath.Separator)) && len(rp) > bestLen {
			bestLen = len(rp)
			fallback = r.ID + "::" + rp
			workspaceKind = "git-worktree"
		}
	}
	if workspaceKind == "" {
		workspaceKind = "folder"
	}
	return fallback, workspaceKind
}

func writeOrcaBackingCodexRollout(codexHome, rolloutPath, cwd string, items []carryItem, start time.Time, threadID string) error {
	if err := os.MkdirAll(filepath.Dir(rolloutPath), 0o755); err != nil {
		return err
	}
	lines := codexCarryLines(codexHome, cwd, items, start, threadID)
	body := append(bytes.Join(lines, []byte{'\n'}), '\n')
	return steady.WriteFile(rolloutPath, body, 0o600)
}
