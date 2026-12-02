package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestBatchImportAntigravityRoundTripAndConflictGuards(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("APPDATA", filepath.Join(home, "AppData"))
	t.Setenv("ORCA_USER_DATA_PATH", filepath.Join(home, "orca-data"))
	Reset()
	defer Reset()

	project := filepath.Join(home, "work", "demo")
	if err := os.MkdirAll(project, 0o755); err != nil {
		t.Fatal(err)
	}

	// Pre-seed conversation_summaries.db with a project_id for this workspace and FTS5 table.
	agDir := AntigravityAppDir()
	sumPath := filepath.Join(agDir, "conversation_summaries.db")
	db, err := openWriteSQLite(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(antigravitySummariesDDL); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
CREATE VIRTUAL TABLE conversations_fts USING fts5(
	conversation_id UNINDEXED, chunk_index UNINDEXED, chunk_first_step UNINDEXED,
	chunk_last_step UNINDEXED, last_modified_time UNINDEXED, step_count UNINDEXED,
	last_step_created_at UNINDEXED, archived UNINDEXED, user_step_byte_offsets UNINDEXED,
	agent_step_byte_offsets UNINDEXED, title, workspace, project, user_body, agent_body
)`); err != nil {
		t.Fatal(err)
	}
	wsJSON, _ := json.Marshal([]string{antigravityFileURI(project)})
	if _, err := db.Exec(`
INSERT INTO conversation_summaries (
	conversation_id, title, preview, step_count, last_modified_time,
	workspace_uris, status, source, project_id, last_user_input_time, app_data_dir
) VALUES ('seed-0001', 'Seed', 'Seed', 1, '2026-12-01 01:00:00+00:00', ?, 'CASCADE_RUN_STATUS_IDLE', '', 'proj-demo-123', '2026-12-01 01:00:00+00:00', 'antigravity')`,
		string(wsJSON),
	); err != nil {
		t.Fatal(err)
	}
	db.Close()

	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	conv := BatchConversation{
		Sources: []BatchSource{{Agent: "codex", ID: "019a0000-0000-7000-8000-000000000001"}},
		Title:   "Antigravity sync test",
		Cwd:     project,
		Start:   start,
		Last:    start.Add(2 * time.Minute),
		Parts: []Part{
			{Role: "user", Kind: "text", Text: "Explain the build pipeline"},
			{Role: "assistant", Kind: "text", Text: "It compiles Go binaries and packages them."},
		},
	}

	// 1. Apply initial import into antigravity
	res, err := ApplyBatch(context.Background(), []BatchConversation{conv}, []string{"antigravity"}, project)
	if err != nil {
		t.Fatalf("ApplyBatch failed: %v", err)
	}
	if len(res) != 1 || res[0].Error != "" || res[0].Existing {
		t.Fatalf("unexpected ApplyBatch result: %+v", res)
	}
	id := res[0].Session
	if id == "" {
		t.Fatal("expected non-empty Antigravity session ID")
	}

	// Verify DB files, PRAGMA user_version=1, summary row, project_id inheritance, FTS, hub proto, and annotations
	dbPath := antigravitySessionPath(agDir, id)
	if !fileExists(dbPath) {
		t.Fatalf("missing Antigravity conversation DB at %s", dbPath)
	}
	cdb, err := openWriteSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var userVer int
	if err := cdb.QueryRow(`PRAGMA user_version`).Scan(&userVer); err != nil || userVer != 1 {
		cdb.Close()
		t.Fatalf("expected Antigravity conversation DB user_version=1, got %d (err=%v)", userVer, err)
	}
	cdb.Close()
	if info, err := os.Stat(dbPath); err != nil || !info.ModTime().UTC().Equal(conv.Last.UTC()) {
		t.Fatalf("expected conversation DB mtime %v, got %v (err=%v)", conv.Last.UTC(), info.ModTime().UTC(), err)
	}
	if !fileExists(filepath.Join(agDir, "annotations", id+".pbtxt")) {
		t.Fatal("missing Antigravity annotation pbtxt")
	}
	hubRaw, err := os.ReadFile(filepath.Join(agDir, "agyhub_summaries_proto.pb"))
	if err != nil || !strings.Contains(string(hubRaw), id) {
		t.Fatalf("expected agyhub_summaries_proto.pb to contain %s, err=%v", id, err)
	}

	sdb, err := openWriteSQLite(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	var gotTitle, gotProj, gotStatus string
	var gotSteps, gotLastUserIdx int
	var gotRaw []byte
	if err := sdb.QueryRow(`SELECT title, project_id, status, step_count, last_user_input_step_index, raw_summary FROM conversation_summaries WHERE conversation_id = ?`, id).
		Scan(&gotTitle, &gotProj, &gotStatus, &gotSteps, &gotLastUserIdx, &gotRaw); err != nil {
		t.Fatalf("summary row lookup failed: %v", err)
	}
	if gotTitle != "Antigravity sync test" || gotProj != "proj-demo-123" || gotStatus != "CASCADE_RUN_STATUS_IDLE" || gotSteps != 2 || gotLastUserIdx != 0 || len(gotRaw) == 0 {
		t.Fatalf("unexpected summary row: title=%q proj=%q status=%q steps=%d lastUserIdx=%d raw=%d", gotTitle, gotProj, gotStatus, gotSteps, gotLastUserIdx, len(gotRaw))
	}
	var ftsCount int
	if err := sdb.QueryRow(`SELECT COUNT(*) FROM conversations_fts WHERE conversation_id = ?`, id).Scan(&ftsCount); err != nil || ftsCount != 2 {
		t.Fatalf("expected 2 FTS rows, got %d (err=%v)", ftsCount, err)
	}
	sdb.Close()

	// Verify zero fake token calls in usage reader
	calls, err := antigravityRead(dbPath)
	if err != nil || len(calls) != 0 {
		t.Fatalf("expected 0 fabricated usage calls, got %d (err=%v)", len(calls), err)
	}

	// Verify sessions.List + TranscriptOf + unchangedImport round-trip
	Reset()
	list := List(100)
	var found *Session
	for i := range list {
		if list[i].Agent == "antigravity" && list[i].ID == id {
			found = &list[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("imported Antigravity session %s not found in sessions.List()", id)
	}
	if found.Cwd != project {
		t.Fatalf("expected cwd %q, got %q", project, found.Cwd)
	}
	tr, err := TranscriptOf(*found)
	if err != nil {
		t.Fatalf("TranscriptOf failed: %v", err)
	}
	if len(tr.Parts) != 2 || tr.Parts[0].Text != "Explain the build pipeline" || tr.Parts[1].Text != "It compiles Go binaries and packages them." {
		t.Fatalf("unexpected transcript parts: %+v", tr.Parts)
	}

	// Unedited import must be skipped by CollectOutgoingBatch
	outgoing, _, err := CollectOutgoingBatch(context.Background(), nil, true)
	if err != nil {
		t.Fatalf("CollectOutgoingBatch failed: %v", err)
	}
	for _, o := range outgoing {
		for _, src := range o.Sources {
			if src.Agent == "antigravity" && src.ID == id {
				t.Fatalf("unedited Antigravity import %s should not be re-exported", id)
			}
		}
	}

	// 2. Re-applying identical revision reuses existing session
	res2, err := ApplyBatch(context.Background(), []BatchConversation{conv}, []string{"antigravity"}, project)
	if err != nil || len(res2) != 1 || !res2[0].Existing || res2[0].Session != id {
		t.Fatalf("expected existing reuse on repeat apply, got %+v err=%v", res2, err)
	}

	// 3. Advancing with a remote continuation updates in place
	conv2 := conv
	conv2.Last = start.Add(5 * time.Minute)
	conv2.Parts = append(slices.Clone(conv.Parts),
		Part{Role: "user", Kind: "text", Text: "Add release checksums"},
		Part{Role: "assistant", Kind: "text", Text: "SHA256SUMS is now generated."},
	)
	res3, err := ApplyBatch(context.Background(), []BatchConversation{conv2}, []string{"antigravity"}, project)
	if err != nil || len(res3) != 1 || res3[0].Error != "" || res3[0].Existing || res3[0].Session != id {
		t.Fatalf("expected in-place update on continuation, got %+v err=%v", res3, err)
	}
	tr2, err := TranscriptOf(*found)
	if err != nil || len(tr2.Parts) != 4 {
		t.Fatalf("expected 4 parts after continuation, got %+v err=%v", tr2.Parts, err)
	}
	sdb, err = openWriteSQLite(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := sdb.QueryRow(`SELECT last_user_input_step_index FROM conversation_summaries WHERE conversation_id = ?`, id).Scan(&gotLastUserIdx); err != nil || gotLastUserIdx != 2 {
		sdb.Close()
		t.Fatalf("expected last_user_input_step_index=2 after continuation, got %d (err=%v)", gotLastUserIdx, err)
	}
	sdb.Close()

	// 4. Refuse to overwrite if Antigravity marks the conversation as RUNNING
	sdb, err = openWriteSQLite(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sdb.Exec(`UPDATE conversation_summaries SET status = 'CASCADE_RUN_STATUS_RUNNING' WHERE conversation_id = ?`, id); err != nil {
		t.Fatal(err)
	}
	sdb.Close()

	conv3 := conv2
	conv3.Parts = append(slices.Clone(conv2.Parts), Part{Role: "user", Kind: "text", Text: "Another turn"})
	res4, err := ApplyBatch(context.Background(), []BatchConversation{conv3}, []string{"antigravity"}, project)
	if err != nil || len(res4) != 1 || !strings.Contains(res4[0].Error, "currently running") {
		t.Fatalf("expected running guard error, got %+v err=%v", res4, err)
	}

	// 5. Resolve project_id from ~/.gemini/config/projects/*.json when no summary exists yet
	cfgProjDir := filepath.Join(filepath.Dir(agDir), "config", "projects")
	if err := os.MkdirAll(cfgProjDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgWorkspace := filepath.Join(home, "cfg-projects")
	cfgSubdir := filepath.Join(cfgWorkspace, "service-a")
	if err := os.MkdirAll(cfgSubdir, 0o755); err != nil {
		t.Fatal(err)
	}
	projJSON, _ := json.Marshal(map[string]any{
		"id": "proj-from-config-456",
		"projectResources": map[string]any{
			"resources": []map[string]string{{"folderUri": antigravityFileURI(cfgWorkspace)}},
		},
	})
	if err := os.WriteFile(filepath.Join(cfgProjDir, "proj-from-config-456.json"), projJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	convCfg := BatchConversation{
		Sources: []BatchSource{{Agent: "codex", ID: "019a0000-0000-7000-8000-000000000099"}},
		Title:   "Config project lookup",
		Cwd:     cfgSubdir,
		Start:   start,
		Last:    start.Add(time.Minute),
		Parts: []Part{
			{Role: "user", Kind: "text", Text: "Check config project matching"},
			{Role: "assistant", Kind: "text", Text: "Matched from config/projects."},
		},
	}
	resCfg, err := ApplyBatch(context.Background(), []BatchConversation{convCfg}, []string{"antigravity"}, cfgSubdir)
	if err != nil || len(resCfg) != 1 || resCfg[0].Error != "" {
		t.Fatalf("ApplyBatch config project failed: %+v err=%v", resCfg, err)
	}
	sdb, err = openWriteSQLite(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	var cfgProj string
	if err := sdb.QueryRow(`SELECT project_id FROM conversation_summaries WHERE conversation_id = ?`, resCfg[0].Session).Scan(&cfgProj); err != nil || cfgProj != "proj-from-config-456" {
		sdb.Close()
		t.Fatalf("expected project_id from config/projects JSON, got %q (err=%v)", cfgProj, err)
	}
	sdb.Close()
}

func TestBatchImportOrcaRoundTripAndConflictGuards(t *testing.T) {
	home := t.TempDir()
	orcaDir := filepath.Join(home, "orca-data")
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("APPDATA", filepath.Join(home, "AppData"))
	t.Setenv("ORCA_USER_DATA_PATH", orcaDir)
	Reset()
	defer Reset()

	project := filepath.Join(home, "projects")
	if err := os.MkdirAll(project, 0o755); err != nil {
		t.Fatal(err)
	}

	// Pre-seed Orca's profile-state.db with a registered workspace repo.
	profileDB := filepath.Join(orcaDir, "profiles", "local-default", "profile-state.db")
	pdb, err := openWriteSQLite(profileDB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pdb.Exec(`CREATE TABLE profile_state_documents (domain TEXT PRIMARY KEY, payload TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	reposJSON, _ := json.Marshal([]map[string]any{
		{"id": "repo-uuid-9999", "path": project, "displayName": "projects", "kind": "folder"},
	})
	if _, err := pdb.Exec(`INSERT INTO profile_state_documents (domain, payload) VALUES ('repos', ?)`, string(reposJSON)); err != nil {
		t.Fatal(err)
	}
	pdb.Close()

	start := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	conv := BatchConversation{
		Sources: []BatchSource{{Agent: "claude", ID: "019b0000-0000-7000-8000-000000000002"}},
		Title:   "Orca sync test",
		Cwd:     project,
		Start:   start,
		Last:    start.Add(3 * time.Minute),
		Parts: []Part{
			{Role: "user", Kind: "text", Text: "Clean stale worktrees"},
			{Role: "assistant", Kind: "text", Text: "Removed 3 merged worktrees cleanly."},
		},
	}

	// 1. Apply initial import into orca
	res, err := ApplyBatch(context.Background(), []BatchConversation{conv}, []string{"orca"}, project)
	if err != nil {
		t.Fatalf("ApplyBatch(orca) failed: %v", err)
	}
	if len(res) != 1 || res[0].Error != "" || res[0].Existing {
		t.Fatalf("unexpected ApplyBatch(orca) result: %+v", res)
	}
	id := res[0].Session
	if id == "" {
		t.Fatal("expected non-empty Orca session ID")
	}

	// Verify agent-session-domain.db contents + workspace resolution + backing Codex rollout
	dbPath := filepath.Join(orcaDir, "agent-session-domain.db")
	db, err := openWriteSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var recJSON, adoptedNative sql.NullString
	if err := db.QueryRow(`SELECT record_json, adopted_native_id FROM agent_session_records WHERE session_id = ?`, id).
		Scan(&recJSON, &adoptedNative); err != nil {
		t.Fatalf("agent_session_records lookup failed: %v", err)
	}
	var rec orcaSessionRecord
	if err := json.Unmarshal([]byte(recJSON.String), &rec); err != nil {
		t.Fatalf("invalid record_json: %v", err)
	}
	wantWS := "repo-uuid-9999::" + project
	if rec.SchemaVersion != 2 || rec.Provider != "codex" || rec.Location.WorkspaceID != wantWS || rec.ConversationName != "Orca sync test" {
		t.Fatalf("unexpected Orca record: %+v", rec)
	}
	if !adoptedNative.Valid || adoptedNative.String == "" {
		t.Fatalf("expected virtual adopted_native_id to be populated, got %+v", adoptedNative)
	}
	// Verify backing rollout file exists inside Orca's managed runtime home, NOT ~/.codex/sessions
	rollout := filepath.Join(orcaDir, "codex-runtime-home", "home", "sessions", codexCarryPath(start, adoptedNative.String))
	if !fileExists(rollout) {
		t.Fatalf("expected backing Codex rollout at %s", rollout)
	}
	if _, err := os.Stat(filepath.Join(CodexDir(), "sessions")); err == nil {
		t.Fatal("Orca import should not create ~/.codex/sessions when codex target is not selected")
	}
	db.Close()

	// Verify sessions.List + TranscriptOf + Found() + unchangedImport round-trip
	Reset()
	if !slices.Contains(Found(), "orca") {
		t.Fatalf("expected Found() to contain orca, got %v", Found())
	}
	list := List(100)
	var found *Session
	for i := range list {
		if list[i].Agent == "orca" && list[i].ID == id {
			found = &list[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("imported Orca session %s not found in sessions.List()", id)
	}
	if found.Cwd != project {
		t.Fatalf("expected cwd %q, got %q", project, found.Cwd)
	}
	tr, err := TranscriptOf(*found)
	if err != nil {
		t.Fatalf("TranscriptOf(orca) failed: %v", err)
	}
	if len(tr.Parts) != 2 || tr.Parts[0].Text != "Clean stale worktrees" || tr.Parts[1].Text != "Removed 3 merged worktrees cleanly." {
		t.Fatalf("unexpected Orca transcript parts: %+v", tr.Parts)
	}

	// Unedited import must be skipped by CollectOutgoingBatch
	outgoing, _, err := CollectOutgoingBatch(context.Background(), nil, true)
	if err != nil {
		t.Fatalf("CollectOutgoingBatch failed: %v", err)
	}
	for _, o := range outgoing {
		for _, src := range o.Sources {
			if src.Agent == "orca" && src.ID == id {
				t.Fatalf("unedited Orca import %s should not be re-exported", id)
			}
		}
	}

	// 2. Simulate local Orca continuation: remote behind must be skipped, diverged must error
	db, err = openWriteSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var epoch string
	if err := db.QueryRow(`SELECT epoch FROM journal_chat_state WHERE session_id = ?`, id).Scan(&epoch); err != nil {
		t.Fatal(err)
	}
	extraPayload, _ := json.Marshal(map[string]any{
		"itemId":     "orca:local:3",
		"revision":   0,
		"sequence":   3,
		"observedAt": start.Add(6 * time.Minute).UnixMilli(),
		"body": map[string]any{
			"kind":   "message",
			"role":   "user",
			"blocks": []map[string]string{{"type": "text", "text": "Local Orca follow-up"}},
		},
		"turnScope": map[string]string{"kind": "thread"},
	})
	if _, err := db.Exec(`
INSERT INTO journal_items (
	session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
	owner_fence, hidden, kind, message_role, prompt, turn_scope_kind, payload_json
) VALUES (?, ?, 'orca:local:3', 3, 0, 3, 0, 1, 0, 'message', 'user', 1, 'thread', ?)`,
		id, epoch, string(extraPayload),
	); err != nil {
		t.Fatal(err)
	}
	db.Close()
	Reset()

	// Behind remote revision should be skipped without overwriting local Orca follow-up
	resBehind, err := ApplyBatch(context.Background(), []BatchConversation{conv}, []string{"orca"}, project)
	if err != nil || len(resBehind) != 1 || resBehind[0].Error != "" || !resBehind[0].Existing {
		t.Fatalf("expected behind remote to be skipped cleanly, got %+v err=%v", resBehind, err)
	}
	trAfterBehind, err := TranscriptOf(*found)
	if err != nil || len(trAfterBehind.Parts) != 3 {
		t.Fatalf("local Orca follow-up should be preserved, got %+v err=%v", trAfterBehind.Parts, err)
	}

	// Diverged remote revision must return conflict error naming the session ID
	diverged := conv
	diverged.Last = start.Add(10 * time.Minute)
	diverged.Parts = append(slices.Clone(conv.Parts), Part{Role: "user", Kind: "text", Text: "Conflicting peer turn"})
	resDiv, err := ApplyBatch(context.Background(), []BatchConversation{diverged}, []string{"orca"}, project)
	if err != nil || len(resDiv) != 1 || !strings.Contains(resDiv[0].Error, id) {
		t.Fatalf("expected conflict error naming %s, got %+v err=%v", id, resDiv, err)
	}

	// 3. Advancing remote revision covering local continuation updates in place
	ahead := conv
	ahead.Last = start.Add(12 * time.Minute)
	ahead.Parts = append(slices.Clone(conv.Parts),
		Part{Role: "user", Kind: "text", Text: "Local Orca follow-up"},
		Part{Role: "assistant", Kind: "text", Text: "Peer reply to follow-up"},
	)
	resAhead, err := ApplyBatch(context.Background(), []BatchConversation{ahead}, []string{"orca"}, project)
	if err != nil || len(resAhead) != 1 || resAhead[0].Error != "" || resAhead[0].Existing {
		t.Fatalf("expected ahead remote to advance Orca session in place, got %+v err=%v", resAhead, err)
	}
	trAfterAhead, err := TranscriptOf(*found)
	if err != nil || len(trAfterAhead.Parts) != 4 {
		t.Fatalf("expected 4 parts after ahead apply, got %+v err=%v", trAfterAhead.Parts, err)
	}

	// 4. Refuse to overwrite if Orca lease claimStatus is "live"
	db, err = openWriteSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE agent_session_records SET record_json = json_set(record_json, '$.lease.claimStatus', 'live') WHERE session_id = ?`, id); err != nil {
		t.Fatal(err)
	}
	db.Close()

	ahead2 := ahead
	ahead2.Parts = append(slices.Clone(ahead.Parts), Part{Role: "user", Kind: "text", Text: "While live"})
	resLive, err := ApplyBatch(context.Background(), []BatchConversation{ahead2}, []string{"orca"}, project)
	if err != nil || len(resLive) != 1 || !strings.Contains(resLive[0].Error, "currently active") {
		t.Fatalf("expected active-session guard error, got %+v err=%v", resLive, err)
	}
}
