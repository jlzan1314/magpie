package davsync

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/yetone/magpie/internal/sessions"
)

func TestSessionImportKeepsNativeContinuationForNextUpload(t *testing.T) {
	server := httptest.NewServer(newSizeAwareDAV())
	defer server.Close()
	config := Config{URL: server.URL + "/dav", User: "me", Password: "pw", Passphrase: "continuation fixture"}
	ctx := context.Background()
	source, dest, project := t.TempDir(), t.TempDir(), t.TempDir()
	appendTurn := func(text, stamp string) string {
		t.Helper()
		path := filepath.Join(os.Getenv("CODEX_HOME"), "sessions", "2026", "11", "25", "rollout-2026-11-25T10-00-00-"+testThreadA+".jsonl")
		file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := file.WriteString(`{"timestamp":"` + stamp + `","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"` + text + `"}]}}` + "\n")
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		if writeErr != nil {
			t.Fatal(writeErr)
		}
		sessions.Reset()
		return path
	}
	backupTestHome(t, source, config)
	backupTestThread(t, testThreadA, "shared question", project)
	appendTurn("shared reply", "2026-11-25T10:01:00Z")
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatal(err)
	}
	backupTestHome(t, dest, config)
	backupTestThread(t, testThreadA, "shared question", project)
	appendTurn("shared reply", "2026-11-25T10:01:00Z")
	path := appendTurn("continued locally", "2026-11-25T10:02:00Z")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	prefs := SessionPreferences{AutoImport: true, Targets: []string{"codex"}}
	if count, err := receiveSessionBackups(ctx, config, prefs); err != nil || count != 0 {
		t.Fatalf("older compatible remote revision: imported=%d, error=%v", count, err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("native continuation was changed: %v", err)
	}
	outgoing, failed, err := sessions.CollectOutgoingBatch(ctx, nil, true)
	if err != nil || len(failed) != 0 || len(outgoing) != 1 || len(outgoing[0].Parts) != 3 {
		t.Fatalf("continuation is not available for upload: entries=%d, failures=%v, error=%v", len(outgoing), failed, err)
	}
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatal(err)
	}
	if count, err := receiveSessionBackups(ctx, config, prefs); err != nil || count != 0 {
		t.Fatalf("uploaded continuation was imported again: imported=%d, error=%v", count, err)
	}
	dav, err := newDAV(config)
	if err != nil {
		t.Fatal(err)
	}
	store := currentStore(config, dav)
	head, err := store.readLibrary(ctx, true)
	if err != nil || len(head.Threads) != 1 {
		t.Fatalf("shared library: threads=%d, error=%v", len(head.Threads), err)
	}
	for _, thread := range head.Threads {
		conversation, err := store.readThread(ctx, thread)
		if err != nil || conversation.Fingerprint() != outgoing[0].Fingerprint() {
			t.Fatalf("local continuation did not reach WebDAV: %v", err)
		}
	}
}

func TestSessionAutoImportSkipsOwnDeviceRevisions(t *testing.T) {
	fake := newSizeAwareDAV()
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/current/threads/") {
			downloads.Add(1)
		}
		fake.ServeHTTP(w, r)
	}))
	defer server.Close()
	config := Config{URL: server.URL + "/dav", User: "me", Password: "pw", Passphrase: "own device skip"}
	ctx := context.Background()
	owner, peer, project := t.TempDir(), t.TempDir(), t.TempDir()
	prefs := SessionPreferences{AutoImport: true, Targets: []string{"codex"}}

	backupTestHome(t, owner, config)
	backupTestThread(t, testThreadA, "owner question", project)
	path := filepath.Join(os.Getenv("CODEX_HOME"), "sessions", "2026", "11", "25", "rollout-2026-11-25T10-00-00-"+testThreadA+".jsonl")
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(`{"timestamp":"2026-11-25T10:00:01Z","type":"response_item","payload":{"type":"function_call","name":"exec_command","arguments":"{\"cmd\":\"pwd\"}","call_id":"call_1"}}` + "\n" +
		`{"timestamp":"2026-11-25T10:00:02Z","type":"response_item","payload":{"type":"function_call_output","call_id":"call_1","output":"/tmp"}}` + "\n" +
		`{"timestamp":"2026-11-25T10:00:03Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"owner answer"}]}}` + "\n"); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	sessions.Reset()
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatal(err)
	}
	// Locally rewrite the owner's own session (non-prefix edit) before auto-import runs.
	rewritten := strings.Join([]string{
		`{"timestamp":"2026-11-25T10:00:00Z","type":"session_meta","payload":{"id":"` + testThreadA + `","timestamp":"2026-11-25T10:00:00Z","cwd":"` + project + `"}}`,
		`{"timestamp":"2026-11-25T10:00:00Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"owner question"}]}}`,
		`{"timestamp":"2026-11-25T10:01:00Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"locally rewritten answer"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(rewritten), 0o600); err != nil {
		t.Fatal(err)
	}
	sessions.Reset()
	downloads.Store(0)
	if count, err := receiveSessionBackups(ctx, config, prefs); err != nil || count != 0 {
		t.Fatalf("own revision should be skipped without error: count=%d err=%v", count, err)
	}
	if got := downloads.Load(); got != 0 {
		t.Fatalf("own revision downloaded %d payloads from WebDAV, want 0", got)
	}
	afterOwner, err := os.ReadFile(path)
	if err != nil || string(afterOwner) != rewritten {
		t.Fatalf("own local session was modified: %v", err)
	}

	// Upload the rewritten revision, have a peer device import and continue it,
	// then verify the owner receives the peer's continuation cleanly.
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatal(err)
	}
	backupTestHome(t, peer, config)
	if count, err := receiveSessionBackups(ctx, config, prefs); err != nil || count != 1 {
		t.Fatalf("peer import: count=%d err=%v", count, err)
	}
	sessions.Reset()
	candidates := sessions.BatchCandidates()
	if len(candidates) != 1 {
		t.Fatalf("peer candidates: %d", len(candidates))
	}
	peerNative, ok := sessions.Find("codex", candidates[0].ID)
	if !ok {
		t.Fatal("missing peer imported session")
	}
	pf, err := os.OpenFile(peerNative.Path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pf.WriteString(`{"timestamp":"2026-11-25T10:02:00Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"peer continuation"}]}}` + "\n"); err != nil {
		pf.Close()
		t.Fatal(err)
	}
	if err := pf.Close(); err != nil {
		t.Fatal(err)
	}
	sessions.Reset()
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatal(err)
	}

	backupTestHome(t, owner, config)
	if count, err := receiveSessionBackups(ctx, config, prefs); err != nil || count != 1 {
		t.Fatalf("owner should apply peer continuation: count=%d err=%v", count, err)
	}
	sessions.Reset()
	entries, err := sessions.CollectBatch(ctx, []sessions.BatchSource{{Agent: "codex", ID: testThreadA}}, false)
	if err != nil || len(entries) != 1 || len(entries[0].Parts) != 3 || entries[0].Parts[2].Text != "peer continuation" {
		t.Fatalf("owner did not receive peer continuation: %+v %v", entries, err)
	}
}
