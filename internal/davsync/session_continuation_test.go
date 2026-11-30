package davsync

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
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
