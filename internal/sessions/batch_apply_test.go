package sessions

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/settings"
)

func TestBatchApplyLocalContinuation(t *testing.T) {
	for _, agent := range []string{"codex", "claude"} {
		for _, scenario := range []string{"remote-behind", "remote-behind-newer", "settled-remote-rewrite", "remote-ahead", "remote-ahead-older", "diverged", "diverged-newer", "projected-behind", "projected-ahead"} {
			t.Run(agent+"/"+scenario, func(t *testing.T) {
				home := t.TempDir()
				t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
				t.Setenv("CODEX_HOME", filepath.Join(home, "codex"))
				t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, "claude"))
				Reset()
				t.Cleanup(Reset)
				ctx := context.Background()
				project := t.TempDir()
				start := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
				base := BatchConversation{
					Sources: []BatchSource{{Agent: "codex", ID: "original"}},
					Title:   "continued conversation", Start: start, Last: start,
					Parts: []Part{textPart("user", "first question")},
				}
				if strings.HasPrefix(scenario, "projected-") {
					base.Parts = append(base.Parts, Part{Role: "assistant", Kind: "tool_use", Name: "exec_command", Text: "pwd"})
				}
				result, _, err := applyBatchConversation(ctx, base, agent, project, batchTarget{})
				if err != nil {
					t.Fatal(err)
				}
				native := Session{Agent: agent, ID: result.ID, Path: result.Path, Cwd: project, Start: start, Last: start}
				ref := BatchSource{Agent: agent, ID: result.ID}
				initial, err := readBatchConversation(ctx, ref, native)
				if err != nil {
					t.Fatal(err)
				}
				old := batchTarget{Session: native, fingerprint: initial.Fingerprint()}
				local := base
				local.Parts = append(append([]Part(nil), base.Parts...), textPart("user", "local continuation"))
				if scenario == "settled-remote-rewrite" {
					if _, _, err := applyBatchConversation(ctx, local, agent, project, old); err != nil {
						t.Fatal(err)
					}
					settledLocal, err := readBatchConversation(ctx, ref, native)
					if err != nil {
						t.Fatal(err)
					}
					old.fingerprint = settledLocal.Fingerprint()
				}
				items := batchCarryItems(local.Parts)
				var lines [][]byte
				if agent == "codex" {
					lines = codexCarryLines(CodexDir(), project, items, start, result.ID)
				} else {
					lines = claudeCarryLines(project, items, start, result.ID)
				}
				body := append(bytes.Join(lines, []byte{'\n'}), '\n')
				if scenario != "settled-remote-rewrite" {
					if err := os.WriteFile(result.Path, body, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				receiptPath := filepath.Join(settings.Dir(), "session-imports", result.ID+".json")
				receipt, err := os.ReadFile(receiptPath)
				if err != nil {
					t.Fatal(err)
				}
				Reset()
				incoming := base
				ahead := strings.Contains(scenario, "ahead")
				diverged := strings.HasPrefix(scenario, "diverged")
				if ahead {
					incoming.Parts = append(append([]Part(nil), local.Parts...), textPart("assistant", "remote continuation"))
				} else if diverged {
					incoming.Parts = append(append([]Part(nil), base.Parts...), textPart("user", "different continuation"))
				}
				if scenario == "remote-behind-newer" || scenario == "settled-remote-rewrite" || scenario == "remote-ahead-older" || scenario == "diverged-newer" {
					current, err := readBatchConversation(ctx, ref, native)
					if err != nil {
						t.Fatal(err)
					}
					old.fingerprint = current.Fingerprint()
					if scenario == "remote-ahead-older" {
						old.Last = start.Add(time.Hour)
					} else {
						incoming.Last = start.Add(time.Hour)
					}
				}
				applied, existing, err := applyBatchConversation(ctx, incoming, agent, project, old)
				if diverged {
					if err == nil || !strings.Contains(err.Error(), "local changes") || !strings.Contains(err.Error(), result.ID) {
						t.Fatalf("conflict must identify the session: %v", err)
					}
				} else if err != nil {
					t.Fatalf("compatible continuation rejected: %v", err)
				} else if applied.ID != result.ID || existing == (ahead || scenario == "settled-remote-rewrite") {
					t.Fatalf("continuation result: %+v, existing=%v", applied, existing)
				}
				current, err := readBatchConversation(ctx, ref, native)
				if err != nil {
					t.Fatal(err)
				}
				if ahead {
					expected := BatchConversation{Parts: append(append([]Part(nil), initial.Parts...),
						textPart("user", "local continuation"), textPart("assistant", "remote continuation"))}
					if current.Fingerprint() != expected.Fingerprint() || !unchangedImport(native, current) {
						t.Fatal("remote continuation was not applied and receipted")
					}
					return
				}
				if scenario == "settled-remote-rewrite" {
					if current.Fingerprint() != incoming.Fingerprint() || !unchangedImport(native, current) {
						t.Fatal("a settled remote rewrite was not applied")
					}
					return
				}
				after, err := os.ReadFile(result.Path)
				if err != nil || !bytes.Equal(after, body) {
					t.Fatalf("local continuation changed: %v", err)
				}
				afterReceipt, err := os.ReadFile(receiptPath)
				if err != nil || !bytes.Equal(afterReceipt, receipt) || unchangedImport(native, current) {
					t.Fatalf("unsynced local continuation was marked as imported: %v", err)
				}
			})
		}
	}
}

func TestBatchApplyNativeProjectedComparison(t *testing.T) {
	for _, scenario := range []string{"equal", "behind", "ahead", "diverged"} {
		t.Run(scenario, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
			t.Setenv("CODEX_HOME", filepath.Join(home, "codex"))
			t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, "claude"))
			Reset()
			t.Cleanup(Reset)
			ctx := context.Background()
			project := t.TempDir()
			start := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
			id := "0196ce3b-81fc-7000-8000-0000000000aa"
			path := filepath.Join(CodexDir(), "sessions", codexCarryPath(start, id))
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			nativeLines := strings.Join([]string{
				`{"timestamp":"2026-11-25T10:00:00Z","type":"session_meta","payload":{"id":"` + id + `","timestamp":"2026-11-25T10:00:00Z","cwd":"` + project + `"}}`,
				`{"timestamp":"2026-11-25T10:00:00Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"native question"}]}}`,
				`{"timestamp":"2026-11-25T10:00:01Z","type":"response_item","payload":{"type":"function_call","name":"exec_command","arguments":"{\"cmd\":\"pwd\"}","call_id":"call_1"}}`,
				`{"timestamp":"2026-11-25T10:00:02Z","type":"response_item","payload":{"type":"function_call_output","call_id":"call_1","output":"/tmp"}}`,
				`{"timestamp":"2026-11-25T10:00:03Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"native answer"}]}}`,
			}, "\n") + "\n"
			if err := os.WriteFile(path, []byte(nativeLines), 0o600); err != nil {
				t.Fatal(err)
			}
			native, ok := Find("codex", id)
			if !ok {
				t.Fatal("missing native codex session")
			}
			ref := BatchSource{Agent: "codex", ID: id}
			local, err := readBatchConversation(ctx, ref, native)
			if err != nil {
				t.Fatal(err)
			}
			old := batchTarget{Session: native, fingerprint: local.Fingerprint()}
			projected := projectBatchParts(local.Parts)
			incoming := BatchConversation{
				Sources: []BatchSource{{Agent: "codex", ID: "remote-copy"}},
				Title:   local.Title,
				Start:   local.Start,
				Last:    start.Add(time.Hour),
				Parts:   append([]Part(nil), projected...),
			}
			switch scenario {
			case "behind":
				incoming.Parts = append([]Part(nil), projected[:2]...)
			case "ahead":
				incoming.Parts = append(incoming.Parts, textPart("user", "remote follow-up"))
				incoming.Last = start.Add(-time.Minute)
			case "diverged":
				incoming.Parts = append([]Part(nil), projected[:2]...)
				incoming.Parts = append(incoming.Parts, textPart("user", "diverged branch"))
			}
			applied, existing, err := applyBatchConversation(ctx, incoming, "codex", project, old)
			switch scenario {
			case "diverged":
				if err == nil || !strings.Contains(err.Error(), "local changes") || !strings.Contains(err.Error(), id) {
					t.Fatalf("native divergence must fail with session id: %v", err)
				}
			case "ahead":
				if err != nil || existing || applied.ID != id {
					t.Fatalf("projected continuation over native session failed: %+v existing=%v err=%v", applied, existing, err)
				}
				after, err := readBatchConversation(ctx, ref, native)
				if err != nil || len(after.Parts) != len(incoming.Parts) || after.Parts[len(after.Parts)-1].Text != "remote follow-up" {
					t.Fatalf("projected continuation not applied: %+v %v", after, err)
				}
				return
			default:
				if err != nil || !existing || applied.ID != id {
					t.Fatalf("equal/behind projected revision should skip overwrite: %+v existing=%v err=%v", applied, existing, err)
				}
			}
			afterBytes, err := os.ReadFile(path)
			if err != nil || string(afterBytes) != nativeLines {
				t.Fatalf("native session file was modified in scenario %s: %v", scenario, err)
			}
			if _, managed := findBatchImport(native); managed {
				t.Fatalf("native session was wrongly receipted as imported in scenario %s", scenario)
			}
		})
	}
}
