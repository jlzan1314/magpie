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
		for _, scenario := range []string{"remote-behind", "remote-rewrite", "remote-ahead", "remote-ahead-older", "diverged", "projected-behind", "projected-ahead"} {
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
				items := batchCarryItems(local.Parts)
				var lines [][]byte
				if agent == "codex" {
					lines = codexCarryLines(CodexDir(), project, items, start, result.ID)
				} else {
					lines = claudeCarryLines(project, items, start, result.ID)
				}
				body := append(bytes.Join(lines, []byte{'\n'}), '\n')
				if err := os.WriteFile(result.Path, body, 0o600); err != nil {
					t.Fatal(err)
				}
				receiptPath := filepath.Join(settings.Dir(), "session-imports", result.ID+".json")
				receipt, err := os.ReadFile(receiptPath)
				if err != nil {
					t.Fatal(err)
				}
				Reset()
				incoming := base
				ahead := strings.Contains(scenario, "ahead")
				if ahead {
					incoming.Parts = append(append([]Part(nil), local.Parts...), textPart("assistant", "remote continuation"))
				} else if scenario == "diverged" {
					incoming.Parts = append(append([]Part(nil), base.Parts...), textPart("user", "different continuation"))
				}
				if scenario == "remote-rewrite" || scenario == "remote-ahead-older" {
					current, err := readBatchConversation(ctx, ref, native)
					if err != nil {
						t.Fatal(err)
					}
					old.fingerprint = current.Fingerprint()
					if scenario == "remote-rewrite" {
						incoming.Last = start.Add(time.Hour)
					} else {
						old.Last = start.Add(time.Hour)
					}
				}
				applied, existing, err := applyBatchConversation(ctx, incoming, agent, project, old)
				if scenario == "diverged" {
					if err == nil || !strings.Contains(err.Error(), "local changes") || !strings.Contains(err.Error(), result.ID) {
						t.Fatalf("conflict must identify the session: %v", err)
					}
				} else if err != nil {
					t.Fatalf("compatible continuation rejected: %v", err)
				} else if applied.ID != result.ID || existing == (ahead || scenario == "remote-rewrite") {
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
				if scenario == "remote-rewrite" {
					if current.Fingerprint() != incoming.Fingerprint() || !unchangedImport(native, current) {
						t.Fatal("a newer accepted rewrite was not applied")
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
