package davsync

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/yetone/magpie/internal/sessions"
)

func TestInstalledBatchTargetsDetection(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("APPDATA", filepath.Join(home, "AppData", "Roaming"))
	t.Setenv("LOCALAPPDATA", filepath.Join(home, "AppData", "Local"))
	t.Setenv("ORCA_USER_DATA_PATH", "")
	binDir := filepath.Join(home, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)

	// Empty sandbox: none of the four targets are installed.
	got := InstalledBatchTargets()
	for _, id := range sessions.BatchImportTargets() {
		if got[id] {
			t.Fatalf("empty sandbox reported %s installed: %+v", id, got)
		}
	}

	// Stage codex CLI in PATH, Antigravity backend file, and Orca data DB.
	codexName := "codex"
	if runtime.GOOS == "windows" {
		codexName = "codex.exe"
	}
	if err := os.WriteFile(filepath.Join(binDir, codexName), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	agDir := sessions.AntigravityAppDir()
	if err := os.MkdirAll(agDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agDir, "conversation_summaries.db"), []byte("sqlite"), 0o600); err != nil {
		t.Fatal(err)
	}
	orcaDir := filepath.Join(home, "orca-data")
	t.Setenv("ORCA_USER_DATA_PATH", orcaDir)
	if err := os.MkdirAll(orcaDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orcaDir, "agent-session-domain.db"), []byte("sqlite"), 0o600); err != nil {
		t.Fatal(err)
	}

	got = InstalledBatchTargets()
	if !got["codex"] || !got["antigravity"] || !got["orca"] || got["claude"] {
		t.Fatalf("unexpected installed targets: %+v", got)
	}
}

func TestAutoImportSkipsUninstalledTargetsAndManualRejectsThem(t *testing.T) {
	origEnforce := enforceInstalledTargets
	origHook := batchTargetInstalledHook
	t.Cleanup(func() {
		enforceInstalledTargets = origEnforce
		batchTargetInstalledHook = origHook
	})
	enforceInstalledTargets = func() bool { return true }
	batchTargetInstalledHook = func(id string) bool { return id == "codex" }

	fake := newSizeAwareDAV()
	server := httptest.NewServer(fake)
	defer server.Close()
	config := Config{URL: server.URL + "/dav", User: "me", Password: "pw", Passphrase: "install gating", Sessions: true}
	source, dest, project := t.TempDir(), t.TempDir(), t.TempDir()
	ctx := context.Background()

	// Publish one conversation from source.
	backupTestHome(t, source, config)
	backupTestThread(t, testThreadA, "only installed agents receive this", project)
	if err := Now(ctx); err != nil {
		t.Fatal(err)
	}

	// Follower with only codex installed.
	config.FollowServer = true
	backupTestHome(t, dest, config)

	// Enabling AutoImport or running a batch for an uninstalled agent is rejected.
	if err := SaveSessionPreferences(SessionPreferences{AutoImport: true, Targets: []string{"codex", "orca"}}); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("expected not installed error saving AutoImport with uninstalled target, got %v", err)
	}
	if _, err := RunSessionBatch(ctx, SessionBatchRequest{Current: true, Targets: []string{"orca"}}); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("expected not installed error running batch with uninstalled target, got %v", err)
	}

	// Background auto-import skips uninstalled targets (e.g. saved before uninstall)
	// and still imports into the installed selected target.
	n, err := receiveSessionBackups(ctx, config, SessionPreferences{AutoImport: true, Targets: []string{"codex", "claude", "orca"}})
	if err != nil {
		t.Fatalf("receiveSessionBackups: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 import (codex only), got %d", n)
	}
	for _, c := range sessions.BatchCandidates() {
		if c.Agent != "codex" {
			t.Fatalf("unexpected imported agent %q (should only import installed codex)", c.Agent)
		}
	}

	// If none of the configured targets are installed locally, auto-import is a clean no-op.
	n, err = receiveSessionBackups(ctx, config, SessionPreferences{AutoImport: true, Targets: []string{"claude", "orca"}})
	if err != nil || n != 0 {
		t.Fatalf("expected clean no-op when no selected targets installed, got n=%d err=%v", n, err)
	}
}
