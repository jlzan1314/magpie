package davsync

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/sessions"
)

func TestCurrentSessionAppendRestoresWholeThread(t *testing.T) {
	ctx := context.Background()
	fake := newSizeAwareDAV()
	var writes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" && !strings.HasSuffix(r.URL.Path, "manifest.sealed") {
			writes.Add(1)
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cfg := Config{URL: srv.URL + "/dav", User: "me", Password: "pw", Passphrase: "only a fixture"}
	backupTestHome(t, t.TempDir(), cfg)
	project := t.TempDir()
	backupTestThread(t, testThreadA, "original fixture message", project)
	backupTestThread(t, testThreadB, "unchanged conversation", project)
	initial, err := SyncLocalSessions(ctx)
	if err != nil || initial.Backup != currentSessionID || writes.Load() != 2 {
		t.Fatalf("initial: %+v %v", initial, err)
	}
	f := filepath.Join(os.Getenv("CODEX_HOME"), "sessions", "2026", "11", "25", "rollout-2026-11-25T10-00-00-"+testThreadA+".jsonl")
	file, err := os.OpenFile(f, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString("{\"timestamp\":\"2026-11-26T13:00:00Z\",\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"only the appended reply\"}]}}\n")
	file.Close()
	if err != nil {
		t.Fatal(err)
	}
	sessions.Reset()
	updated, err := SyncLocalSessions(ctx)
	if err != nil || updated.Backup != initial.Backup || writes.Load() != 3 {
		t.Fatalf("append: %+v %v, %d payload writes", updated, err, writes.Load())
	}
	backupTestHome(t, t.TempDir(), cfg)
	d, _ := newDAV(cfg)
	store := currentStore(cfg, d)
	head, err := store.readLibrary(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	var selected string
	var thread currentThread
	for k, t := range head.Threads {
		if t.Meta.Sources[0].ID == testThreadA {
			selected, thread = k, t
		}
	}
	if len(thread.Pieces) != 2 {
		t.Fatal("expected one initial piece and one append", thread)
	}
	delta, err := store.inThread(thread.Pieces[1].Collection).readEntry(ctx, batchManifest{}, thread.Pieces[1].ID)
	if err != nil || len(delta.Parts) != 1 || delta.Parts[0].Text != "only the appended reply" {
		t.Fatal("delta contains old history", delta, err)
	}
	restored, err := store.readThread(ctx, thread)
	if err != nil || len(restored.Parts) != 2 || restored.Parts[0].Text != "original fixture message" {
		t.Fatal(restored, err)
	}
	index, err := RestoreIndex(ctx, "webdav")
	if err != nil || len(index.Items) != 1 || !index.Items[0].Current {
		t.Fatal("one shared backup expected", index, err)
	}
	result, err := RunSessionBatch(ctx, SessionBatchRequest{Backups: []string{currentSessionID}, Entry: selected, Targets: []string{"claude"}, Cwd: project})
	if err != nil || len(result.Imports) != 1 || result.Imports[0].Error != "" {
		t.Fatal(result, err)
	}
}
func TestCurrentBackupConcurrentWriters(t *testing.T) {
	fake := newSizeAwareDAV()
	// Force both writers to construct a first manifest from an empty head.
	var put atomic.Int32
	gate := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "session_manifest.sealed") {
			switch put.Add(1) {
			case 1:
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			case 2:
				close(gate)
			}
		}
		fake.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg := Config{URL: server.URL + "/dav", User: "me", Password: "pw", Passphrase: "merge test"}
	backupTestHome(t, t.TempDir(), cfg)
	d, _ := newDAV(cfg)
	sources := []string{testThreadA, testThreadB}
	creation := time.Date(2026, time.November, 25, 10, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for i, id := range sources {
		store := currentStore(cfg, d)
		store.localRoot = t.TempDir()
		plan := currentPlan{Unified: true, Changes: map[string]currentChange{}}
		for _, title := range []string{id, "shared conversation"} {
			sourceID := id
			if title == "shared conversation" {
				sourceID = id + "-shared"
			}
			c := sessions.BatchConversation{
				Sources: []sessions.BatchSource{{Agent: "codex", ID: sourceID}}, Title: title,
				Start: creation, Last: creation.Add(time.Duration(i) * time.Minute),
				Parts: []sessions.Part{{Role: "user", Kind: "text", Text: title + " " + id}},
			}
			raw, _ := json.Marshal(c)
			thread := currentThread{Meta: c, Origin: id, Count: 1, Fingerprint: c.Fingerprint(), Revision: batchDigest(raw)}
			key := thread.identity()
			piece, err := store.stagePiece(ctx, sessions.BatchConversation{Parts: c.Parts})
			if err != nil {
				t.Fatal(err)
			}
			piece.Collection = key
			thread.Meta.Parts, thread.Pieces = nil, []currentPiece{piece}
			plan.Changes[key] = currentChange{Thread: thread}
		}
		wg.Go(func() {
			if _, err := store.commitPlan(ctx, plan); err != nil {
				t.Errorf("writer %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	store := currentStore(cfg, d)
	head, err := store.readLibrary(ctx, true)
	if err != nil || len(head.Threads) != 3 {
		t.Fatal("one writer displaced another", len(head.Threads), err)
	}
	shared := currentThread{Meta: sessions.BatchConversation{Title: "shared conversation", Start: creation}}
	if winner := head.Threads[shared.identity()]; winner.Origin != testThreadB {
		t.Fatalf("older revision won the concurrent update: %+v", winner)
	}
}

func TestCurrentBackupMigratesDeviceManifests(t *testing.T) {
	server := httptest.NewServer(newSizeAwareDAV())
	defer server.Close()
	ctx := context.Background()
	cfg := Config{URL: server.URL + "/dav", User: "me", Password: "pw", Passphrase: "legacy migration"}
	backupTestHome(t, t.TempDir(), cfg)
	dav, err := newDAV(cfg)
	if err != nil {
		t.Fatal(err)
	}
	project := t.TempDir()
	backupTestThread(t, testThreadA, "earlier shared backup", project)
	legacy := currentStore(cfg, dav)
	legacy.headKey = batchDigest([]byte("legacy device"))
	plan, err := legacy.prepareLocalArchive(ctx, newSessionLibrary())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.commitPlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	backupTestHome(t, t.TempDir(), cfg)
	result, err := SyncLocalSessions(ctx)
	if err != nil || result.Conversations != 1 {
		t.Fatalf("migrating shared backup: %+v %v", result, err)
	}
	store := currentStore(cfg, dav)
	head, _, err := store.readHead(ctx)
	if err != nil || len(head.Threads) != 1 {
		t.Fatalf("unified catalog: %+v %v", head, err)
	}
	for key, thread := range head.Threads {
		if thread.Pieces[0].Collection != key {
			t.Fatalf("piece was not moved to its session directory: %+v", thread.Pieces)
		}
		entry, err := store.readThread(ctx, thread)
		if err != nil || len(entry.Parts) != 1 || entry.Parts[0].Text != "earlier shared backup" {
			t.Fatalf("migrated transcript: %+v %v", entry, err)
		}
	}
	if previous, _, err := legacy.readHead(ctx); err != nil || len(previous.Threads) != 1 {
		t.Fatalf("previous backup: %+v %v", previous, err)
	}
}

func TestRestoreIndexNeedsNoTranscriptReads(t *testing.T) {
	fake := newSizeAwareDAV()
	var metadata, gets atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PROPFIND" {
			metadata.Add(1)
		}
		if r.Method == "GET" {
			gets.Add(1)
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cfg := Config{URL: srv.URL + "/dav", User: "me", Password: "pw", Passphrase: "index test"}
	backupTestHome(t, t.TempDir(), cfg)
	backupTestThread(t, testThreadA, "one", t.TempDir())
	if _, err := SyncLocalSessions(context.Background()); err != nil {
		t.Fatal(err)
	}
	metadata.Store(0)
	gets.Store(0)
	local, err := RestoreIndex(context.Background(), "local")
	if err != nil || len(local.Items) != 1 || gets.Load() != 0 || metadata.Load() != 0 {
		t.Fatal(local, err, gets.Load(), metadata.Load())
	}
	page, err := RestoreIndex(context.Background(), "webdav")
	if err != nil || len(page.Items) != 1 || gets.Load() != 0 || metadata.Load() != 3 {
		t.Fatal(page, err, gets.Load(), metadata.Load())
	}
}

func TestCatalogRemoteDirectoriesOverlap(t *testing.T) {
	fake := newSizeAwareDAV()
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PROPFIND" {
			started <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := Config{URL: srv.URL + "/dav", User: "me", Password: "pw", Passphrase: "index test"}
	backupTestHome(t, t.TempDir(), cfg)
	done := make(chan error, 1)
	go func() { _, err := RestoreIndex(ctx, "webdav"); done <- err }()
	for range 3 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("one directory request blocked another")
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCurrentBackupDeduplicatesBySizeAndTimeAndPrunesStorage(t *testing.T) {
	fake := newSizeAwareDAV()
	var propfinds, deletes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PROPFIND" {
			propfinds.Add(1)
		}
		if r.Method == http.MethodDelete {
			deletes.Add(1)
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	prevGrace := sessionGCGrace
	sessionGCGrace = 0
	t.Cleanup(func() { sessionGCGrace = prevGrace })

	ctx := context.Background()
	cfg := Config{URL: srv.URL + "/dav", User: "me", Password: "pw", Passphrase: "dedup prune test"}
	backupTestHome(t, t.TempDir(), cfg)
	dav, err := newDAV(cfg)
	if err != nil {
		t.Fatal(err)
	}
	store := currentStore(cfg, dav)
	for _, dirs := range [][]string{
		{folder},
		{folder, sessionDAVDir},
		{folder, sessionDAVDir, currentSessionDir},
		{folder, sessionDAVDir, currentSessionDir, "heads"},
		{folder, sessionDAVDir, currentSessionDir, "threads"},
	} {
		if err := dav.ensureSessionCollection(ctx, dirs); err != nil {
			t.Fatal(err)
		}
	}

	stage := func(origin, sourceID, title string, start, last time.Time, parts []sessions.Part, withSize bool) (string, currentThread) {
		c := sessions.BatchConversation{
			Sources: []sessions.BatchSource{{Agent: "codex", ID: sourceID}},
			Title:   title,
			Start:   start,
			Last:    last,
			Parts:   parts,
		}
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		th := currentThread{
			Meta:        c,
			Origin:      origin,
			Count:       len(c.Parts),
			Fingerprint: c.Fingerprint(),
			Revision:    batchDigest(raw),
		}
		if withSize {
			th.Size = partsSize(c.Parts)
		}
		key := th.identity()
		piece, err := store.stagePiece(ctx, sessions.BatchConversation{Parts: c.Parts})
		if err != nil {
			t.Fatal(err)
		}
		piece.Collection = key
		th.Meta.Parts, th.Pieces = nil, []currentPiece{piece}
		ps := store.inThread(key)
		for _, o := range piece.objects() {
			data, err := readBatchFile(store.filename(o.kind, o.id))
			if err != nil {
				t.Fatal(err)
			}
			var ready bool
			if _, err := ps.publishObject(ctx, o, int64(len(data)), nil, batchStore{}, nil, &ready); err != nil {
				t.Fatal(err)
			}
		}
		return key, th
	}

	t0 := time.Date(2026, time.November, 20, 10, 0, 0, 0, time.UTC)
	// 1. Same native source ID, different Start: larger copy must win even if its Last is earlier.
	kSmall, thSmall := stage("dev-a", testThreadA, "same codex thread", t0, t0.Add(2*time.Hour), []sessions.Part{
		{Role: "user", Kind: "text", Text: "short trimmed copy"},
	}, true)
	kLarge, thLarge := stage("dev-b", testThreadA, "same codex thread", t0.Add(time.Minute), t0.Add(time.Hour), []sessions.Part{
		{Role: "user", Kind: "text", Text: "full native copy " + strings.Repeat("detail ", 30)},
		{Role: "assistant", Kind: "text", Text: "full answer"},
	}, true)

	// 2. Identical content Fingerprint across different native IDs: latest Last must win.
	sharedParts := []sessions.Part{{Role: "user", Kind: "text", Text: "identical transcript body"}}
	kFPOld, thFPOld := stage("dev-a", testThreadB, "fp dup", t0, t0.Add(10*time.Minute), sharedParts, false)
	kFPNew, thFPNew := stage("dev-b", testThreadC, "fp dup", t0.Add(2*time.Minute), t0.Add(20*time.Minute), sharedParts, false)

	head := newSessionLibrary()
	head.Threads[kSmall] = thSmall
	head.Threads[kLarge] = thLarge
	head.Threads[kFPOld] = thFPOld
	head.Threads[kFPNew] = thFPNew
	if err := store.writeHead(ctx, head, ""); err != nil {
		t.Fatal(err)
	}

	// Plant a legacy device head and an unreferenced legacy flat file.
	legacyHeadKey := batchDigest([]byte("stale-legacy-device"))
	legacyHeadPath := "/dav/" + folder + "/" + sessionDAVDir + "/" + currentSessionDir + "/heads/session_" + legacyHeadKey + "_session_manifest.sealed"
	legacyFlatPath := "/dav/" + folder + "/" + sessionDAVDir + "/" + currentSessionDir + "/session_" + batchDigest([]byte("flat")) + "_conversations.sealed"
	fake.mu.Lock()
	fake.files[legacyHeadPath] = []byte("stale-head")
	fake.files[legacyFlatPath] = []byte("stale-flat")
	fake.mu.Unlock()

	// Trigger compaction + cleanup via SyncLocalSessions (no local sessions needed).
	res, err := SyncLocalSessions(ctx)
	if err != nil {
		t.Fatalf("SyncLocalSessions: %v", err)
	}
	if res.Conversations != 2 {
		t.Fatalf("expected 2 deduplicated conversations, got %d", res.Conversations)
	}
	after, err := store.readLibrary(ctx, true)
	if err != nil || len(after.Threads) != 2 {
		t.Fatalf("deduplicated library: len=%d err=%v", len(after.Threads), err)
	}
	if _, ok := after.Threads[kLarge]; !ok {
		t.Fatalf("expected larger thread %s to win over %s", kLarge, kSmall)
	}
	if _, ok := after.Threads[kFPNew]; !ok {
		t.Fatalf("expected newer fingerprint thread %s to win over %s", kFPNew, kFPOld)
	}

	// Superseded thread directories, stale legacy head, and stale flat file must all be deleted.
	fake.mu.Lock()
	_, hasLegacyHead := fake.files[legacyHeadPath]
	_, hasLegacyFlat := fake.files[legacyFlatPath]
	hasSmallDir := fake.dirs["/dav/"+folder+"/"+sessionDAVDir+"/"+currentSessionDir+"/threads/"+kSmall]
	hasFPOldDir := fake.dirs["/dav/"+folder+"/"+sessionDAVDir+"/"+currentSessionDir+"/threads/"+kFPOld]
	hasLargeDir := fake.dirs["/dav/"+folder+"/"+sessionDAVDir+"/"+currentSessionDir+"/threads/"+kLarge]
	hasFPNewDir := fake.dirs["/dav/"+folder+"/"+sessionDAVDir+"/"+currentSessionDir+"/threads/"+kFPNew]
	fake.mu.Unlock()
	if hasLegacyHead || hasLegacyFlat || hasSmallDir || hasFPOldDir {
		t.Fatalf("unreferenced remote storage remained: legacyHead=%v legacyFlat=%v smallDir=%v fpOldDir=%v",
			hasLegacyHead, hasLegacyFlat, hasSmallDir, hasFPOldDir)
	}
	if !hasLargeDir || !hasFPNewDir {
		t.Fatalf("winning thread directories were deleted: large=%v fpNew=%v", hasLargeDir, hasFPNewDir)
	}

	// Steady-state sync immediately after sweep must perform zero GC PROPFIND/DELETE calls.
	propfinds.Store(0)
	deletes.Store(0)
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatalf("steady-state sync: %v", err)
	}
	if propfinds.Load() != 0 || deletes.Load() != 0 {
		t.Fatalf("steady-state sync ran unnecessary GC: propfinds=%d deletes=%d", propfinds.Load(), deletes.Load())
	}
}

func TestCurrentSteadyStateSyncSkipsVerifiedChecks(t *testing.T) {
	ctx := context.Background()
	fake := newSizeAwareDAV()
	var threadPropfinds, threadGets, puts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/threads/") && !strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/threads") {
			switch r.Method {
			case "PROPFIND":
				threadPropfinds.Add(1)
			case http.MethodGet:
				threadGets.Add(1)
			}
		}
		if r.Method == http.MethodPut {
			puts.Add(1)
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()

	cfg := Config{URL: srv.URL + "/dav", User: "me", Password: "pw", Passphrase: "steady skip test", Sessions: true}
	home, project := t.TempDir(), t.TempDir()
	backupTestHome(t, home, cfg)
	backupTestThread(t, testThreadA, "first local thread", project)
	backupTestThread(t, testThreadB, "second local thread", project)
	backupTestThread(t, testThreadC, "third local thread", project)

	first, err := SyncLocalSessions(ctx)
	if err != nil || first.Conversations != 3 || first.Uploaded != 4 {
		t.Fatalf("initial sync: %+v %v", first, err)
	}

	// 1. Steady-state sync with local receipts must issue 0 per-thread PROPFIND/GET/PUT calls.
	threadPropfinds.Store(0)
	threadGets.Store(0)
	puts.Store(0)
	noop, err := SyncLocalSessions(ctx)
	if err != nil || noop.Uploaded != 0 || noop.Skipped != 4 {
		t.Fatalf("steady-state noop: %+v %v", noop, err)
	}
	if threadPropfinds.Load() != 0 || threadGets.Load() != 0 || puts.Load() != 0 {
		t.Fatalf("steady-state sync probed remote threads: propfinds=%d gets=%d puts=%d",
			threadPropfinds.Load(), threadGets.Load(), puts.Load())
	}

	// 2. Appending to 1 of 3 threads must only PROPFIND that 1 changed thread directory.
	rollout := filepath.Join(os.Getenv("CODEX_HOME"), "sessions", "2026", "11", "25", "rollout-2026-11-25T10-00-00-"+testThreadA+".jsonl")
	f, err := os.OpenFile(rollout, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString("{\"timestamp\":\"2026-11-26T13:00:00Z\",\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"single incremental update\"}]}}\n")
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	sessions.Reset()
	threadPropfinds.Store(0)
	threadGets.Store(0)
	puts.Store(0)
	inc, err := SyncLocalSessions(ctx)
	if err != nil || inc.Uploaded != 2 || inc.Skipped != 3 {
		t.Fatalf("incremental sync: %+v %v", inc, err)
	}
	if threadPropfinds.Load() != 1 || threadGets.Load() != 1 || puts.Load() != 2 {
		t.Fatalf("incremental sync probed unchanged threads: propfinds=%d gets=%d puts=%d",
			threadPropfinds.Load(), threadGets.Load(), puts.Load())
	}

	// 3. Removing 1 local receipt probes only that un-receipted thread and restores its receipt.
	dav, err := newDAV(cfg)
	if err != nil {
		t.Fatal(err)
	}
	store := currentStore(cfg, dav)
	head, _, err := store.readHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var targetReceipt string
	for _, th := range head.Threads {
		if len(th.Meta.Sources) > 0 && th.Meta.Sources[0].ID == testThreadB {
			p := th.Pieces[0]
			targetReceipt = store.inThread(p.Collection).receiptFile("conversations", p.ID)
			break
		}
	}
	if targetReceipt == "" {
		t.Fatal("failed to locate receipt for testThreadB")
	}
	if err := os.Remove(targetReceipt); err != nil {
		t.Fatal(err)
	}
	threadPropfinds.Store(0)
	threadGets.Store(0)
	puts.Store(0)
	restored, err := SyncLocalSessions(ctx)
	if err != nil || restored.Uploaded != 0 || restored.Skipped != 5 {
		t.Fatalf("receipt-restore sync: %+v %v", restored, err)
	}
	if threadPropfinds.Load() != 1 || threadGets.Load() != 1 || puts.Load() != 0 {
		t.Fatalf("receipt-restore sync probed wrong set: propfinds=%d gets=%d puts=%d",
			threadPropfinds.Load(), threadGets.Load(), puts.Load())
	}
	if _, err := os.Stat(targetReceipt); err != nil {
		t.Fatalf("receipt was not restored: %v", err)
	}

	// 4. Subsequent sync is back to 0 remote thread requests.
	threadPropfinds.Store(0)
	threadGets.Store(0)
	puts.Store(0)
	if _, err := SyncLocalSessions(ctx); err != nil {
		t.Fatalf("post-restore steady sync: %v", err)
	}
	if threadPropfinds.Load() != 0 || threadGets.Load() != 0 || puts.Load() != 0 {
		t.Fatalf("post-restore steady sync probed remote threads: propfinds=%d gets=%d puts=%d",
			threadPropfinds.Load(), threadGets.Load(), puts.Load())
	}

	// 5. Explicit VerifyRemote probes all threads even when local receipts exist.
	threadPropfinds.Store(0)
	verified, err := RunSessionBatch(ctx, SessionBatchRequest{All: true, VerifyRemote: true})
	if err != nil || verified.Uploaded != 0 || verified.Skipped != 5 {
		t.Fatalf("explicit verify: %+v %v", verified, err)
	}
	if threadPropfinds.Load() != 3 {
		t.Fatalf("explicit verify expected 3 thread PROPFINDs, got %d", threadPropfinds.Load())
	}

	// 6. A second device that has an unchanged local copy without local sealed files must not GET remote objects on steady sync.
	secondHome := t.TempDir()
	backupTestHome(t, secondHome, cfg)
	backupTestThread(t, testThreadB, "second local thread", project)
	threadPropfinds.Store(0)
	threadGets.Store(0)
	puts.Store(0)
	secondSync, err := SyncLocalSessions(ctx)
	if err != nil || secondSync.Uploaded != 0 || secondSync.Skipped != 2 {
		t.Fatalf("second device steady sync: %+v %v", secondSync, err)
	}
	if threadPropfinds.Load() != 0 || threadGets.Load() != 0 || puts.Load() != 0 {
		t.Fatalf("second device steady sync downloaded unchanged remote thread: propfinds=%d gets=%d puts=%d",
			threadPropfinds.Load(), threadGets.Load(), puts.Load())
	}
}
