package sessions

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/yetone/magpie/internal/filelock"
	"github.com/yetone/magpie/internal/steady"
)

const (
	antigravityConversationDDL = `
CREATE TABLE IF NOT EXISTS trajectory_meta (
	trajectory_id text,
	cascade_id text,
	trajectory_type integer,
	source integer,
	PRIMARY KEY (trajectory_id)
);
CREATE TABLE IF NOT EXISTS steps (
	idx integer,
	step_type integer NOT NULL DEFAULT 0,
	status integer NOT NULL DEFAULT 0,
	has_subtrajectory numeric NOT NULL DEFAULT false,
	metadata blob,
	error_details blob,
	permissions blob,
	task_details blob,
	render_info blob,
	step_payload blob,
	step_format integer NOT NULL DEFAULT 0,
	PRIMARY KEY (idx)
);
CREATE INDEX IF NOT EXISTS idx_steps_status ON steps(status);
CREATE INDEX IF NOT EXISTS idx_steps_step_type ON steps(step_type);
CREATE TABLE IF NOT EXISTS gen_metadata (
	idx integer,
	data blob,
	size integer NOT NULL DEFAULT 0,
	PRIMARY KEY (idx)
);
CREATE TABLE IF NOT EXISTS executor_metadata (
	idx integer,
	data blob,
	PRIMARY KEY (idx)
);
CREATE TABLE IF NOT EXISTS parent_references (
	idx integer,
	data blob,
	PRIMARY KEY (idx)
);
CREATE TABLE IF NOT EXISTS trajectory_metadata_blob (
	id text DEFAULT "main",
	data blob,
	PRIMARY KEY (id)
);
CREATE TABLE IF NOT EXISTS battle_mode_infos (
	idx integer,
	data blob,
	PRIMARY KEY (idx)
);`

	antigravitySummariesDDL = `
CREATE TABLE IF NOT EXISTS conversation_summaries (
	conversation_id text,
	title text NOT NULL DEFAULT "",
	preview text NOT NULL DEFAULT "",
	step_count integer NOT NULL DEFAULT 0,
	last_modified_time datetime NOT NULL,
	workspace_uris text NOT NULL,
	status text NOT NULL DEFAULT "",
	source text NOT NULL DEFAULT "",
	project_id text NOT NULL DEFAULT "",
	agent_name text NOT NULL DEFAULT "",
	parent_conversation_id text NOT NULL DEFAULT "",
	nesting_depth integer NOT NULL DEFAULT 0,
	battle_id text NOT NULL DEFAULT "",
	winning_conversation_id text NOT NULL DEFAULT "",
	not_fully_idle numeric NOT NULL DEFAULT false,
	killed numeric NOT NULL DEFAULT false,
	last_user_input_time datetime NOT NULL,
	last_user_input_step_index integer NOT NULL DEFAULT -1,
	app_data_dir text NOT NULL DEFAULT "",
	raw_summary blob,
	group_id text NOT NULL DEFAULT "",
	PRIMARY KEY (conversation_id)
);
CREATE INDEX IF NOT EXISTS idx_conversation_summaries_last_user_input_time ON conversation_summaries(last_user_input_time);
CREATE INDEX IF NOT EXISTS idx_conversation_summaries_last_modified_time ON conversation_summaries(last_modified_time);`
)

func antigravitySessionPath(dir, id string) string {
	return filepath.Join(dir, "conversations", id+".db")
}

func writeAntigravityCarryID(ctx context.Context, dir, cwd, titleStr string, items []carryItem, start, last time.Time, id string, overwrite bool) (CarryResult, error) {
	if _, err := uuid.Parse(id); err != nil {
		return CarryResult{}, fmt.Errorf("invalid Antigravity conversation ID: %w", err)
	}
	if len(items) == 0 {
		return CarryResult{}, errors.New("conversation has no readable text")
	}
	if dir == "" {
		dir = AntigravityAppDir()
	}
	if dir == "" {
		return CarryResult{}, errors.New("Antigravity data directory is unavailable")
	}
	dbPath := antigravitySessionPath(dir, id)
	res := CarryResult{Agent: "antigravity", ID: id, Path: dbPath}

	if !overwrite {
		if _, err := os.Stat(dbPath); err == nil {
			return res, fs.ErrExist
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "conversations"), 0o755); err != nil {
		return CarryResult{}, err
	}
	if err := os.MkdirAll(filepath.Join(dir, "annotations"), 0o755); err != nil {
		return CarryResult{}, err
	}

	unlock, ok := filelock.Lock(filepath.Join(dir, "conversation_summaries.db.magpie.lock"), filelock.Wait)
	if !ok {
		return CarryResult{}, errors.New("another Magpie is updating Antigravity conversations")
	}
	defer unlock()

	if err := ctx.Err(); err != nil {
		return CarryResult{}, err
	}

	sumPath := filepath.Join(dir, "conversation_summaries.db")
	if running, err := antigravityConversationRunning(sumPath, id); err != nil {
		return CarryResult{}, err
	} else if running {
		return CarryResult{}, fmt.Errorf("Antigravity conversation %s is currently running", id)
	}

	now := start.UTC()
	if now.IsZero() {
		now = time.Unix(0, 0).UTC()
	}
	end := last.UTC()
	if end.Before(now) {
		end = now
	}
	wsURI := antigravityFileURI(cwd)
	projectID := antigravityResolveProjectID(dir, sumPath, wsURI)
	if projectID == "" {
		projectID = "outside-of-project"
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
	preview := convTitle

	trajID := antigravityExistingTrajectoryID(dbPath)
	if trajID == "" {
		trajID = uuid.NewSHA1(uuid.NameSpaceOID, []byte("antigravity-trajectory\x00"+id)).String()
	}

	tmeta := encodeAntigravityTrajectoryMeta(id, wsURI, projectID, now)
	steps, transcriptLines, userBody, agentBody, userOffsets, agentOffsets, lastUserAt, lastStepAt, lastUserIdx := buildAntigravitySteps(id, trajID, items, now, end)
	if lastStepAt.After(end) {
		end = lastStepAt
	}
	if lastUserAt.IsZero() {
		lastUserAt = now
	}

	// Write conversations/<id>.db
	if err := writeAntigravityConversationDB(ctx, dbPath, trajID, id, tmeta, steps); err != nil {
		return CarryResult{}, err
	}
	// Preserve conversation recency on the SQLite file mtime so Antigravity's
	// directory listing sorts imported conversations chronologically.
	if !end.IsZero() {
		_ = os.Chtimes(dbPath, end, end)
	}

	// Write brain/<id>/.system_generated/logs/transcript_full.jsonl and transcript.jsonl
	logDir := filepath.Dir(antigravityTranscript(dbPath))
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return CarryResult{}, err
	}
	transcriptBody := []byte(strings.Join(transcriptLines, "\n") + "\n")
	if err := steady.WriteFile(filepath.Join(logDir, "transcript_full.jsonl"), transcriptBody, 0o600); err != nil {
		return CarryResult{}, err
	}
	if err := steady.WriteFile(filepath.Join(logDir, "transcript.jsonl"), transcriptBody, 0o600); err != nil {
		return CarryResult{}, err
	}

	// Write annotations/<id>.pbtxt
	annPath := filepath.Join(dir, "annotations", id+".pbtxt")
	annLine := fmt.Sprintf("title:%s\n", strconv.Quote(convTitle))
	if err := steady.WriteFile(annPath, []byte(annLine), 0o600); err != nil {
		return CarryResult{}, err
	}

	// Upsert conversation_summaries.db and agyhub_summaries_proto.pb
	rawSummary := encodeAntigravityRawSummary(convTitle, len(steps), lastUserIdx, trajID, wsURI, now, lastUserAt, end, tmeta)
	wsName := filepath.Base(filepath.Clean(cwd))
	if wsName == "." || wsName == string(filepath.Separator) {
		wsName = ""
	}
	if err := upsertAntigravitySummaryDB(ctx, sumPath, antigravitySummaryRecord{
		ConversationID:    id,
		Title:             convTitle,
		Preview:           preview,
		StepCount:         len(steps),
		LastModified:      end,
		LastUserInput:     lastUserAt,
		LastUserStepIndex: lastUserIdx,
		LastStepAt:        lastStepAt,
		WorkspaceURI:      wsURI,
		WorkspaceName:     wsName,
		ProjectID:         projectID,
		AppDataDir:        filepath.Base(dir),
		RawSummary:        rawSummary,
		UserBody:          userBody,
		AgentBody:         agentBody,
		UserOffsets:       userOffsets,
		AgentOffsets:      agentOffsets,
	}); err != nil {
		return CarryResult{}, err
	}
	if err := upsertAntigravityHubProto(filepath.Join(dir, "agyhub_summaries_proto.pb"), id, rawSummary); err != nil {
		return CarryResult{}, err
	}

	forgetAgySummaries()
	forgetWarmListing()
	return res, nil
}

type antigravityStepRow struct {
	idx      int
	stepType int
	meta     []byte
	payload  []byte
}

type antigravitySummaryRecord struct {
	ConversationID    string
	Title             string
	Preview           string
	StepCount         int
	LastModified      time.Time
	LastUserInput     time.Time
	LastUserStepIndex int
	LastStepAt        time.Time
	WorkspaceURI      string
	WorkspaceName     string
	ProjectID         string
	AppDataDir        string
	RawSummary        []byte
	UserBody          string
	AgentBody         string
	UserOffsets       string
	AgentOffsets      string
}

func buildAntigravitySteps(id, trajID string, items []carryItem, start, end time.Time) (
	steps []antigravityStepRow,
	transcript []string,
	userBody, agentBody string,
	userOffsets, agentOffsets string,
	lastUserAt, lastStepAt time.Time,
	lastUserIdx int,
) {
	var uBuf, aBuf strings.Builder
	var uOff, aOff [][2]int
	lastUserIdx = -1

	for i, it := range items {
		text := strings.TrimSpace(it.Text)
		if text == "" {
			continue
		}
		stepIdx := len(steps)
		stepAt := it.Time.UTC()
		if stepAt.IsZero() {
			stepAt = start.Add(time.Duration(stepIdx) * time.Second)
		}
		if stepAt.Before(lastStepAt) {
			stepAt = lastStepAt
		}
		lastStepAt = stepAt

		stepUUID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("antigravity-step\x00%s\x00%d", id, stepIdx))).String()
		msgID := "msg_" + strings.ReplaceAll(stepUUID, "-", "")[:24]
		tsRFC := stepAt.UTC().Format(time.RFC3339)

		if it.Kind == "user" {
			lastUserAt = stepAt
			lastUserIdx = stepIdx
			ref := append(agPBBytes(1, []byte(trajID)), agPBBytes(4, []byte(id))...)
			var meta []byte
			meta = append(meta, agPBBytes(1, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBVarint(3, 4)...)
			meta = append(meta, agPBBytes(12, []byte(stepUUID))...)
			meta = append(meta, agPBBytes(20, ref)...)
			transition := append(agPBVarint(1, 3), agPBBytes(2, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBBytes(26, agPBBytes(1, transition))...)
			meta = append(meta, agPBBytes(35, []byte(strings.ReplaceAll(stepUUID, "-", "")))...)

			var userMsg []byte
			userMsg = append(userMsg, agPBBytes(2, []byte(text))...)
			userMsg = append(userMsg, agPBBytes(3, agPBBytes(1, []byte(text)))...)

			var payload []byte
			payload = append(payload, agPBVarint(1, 14)...)
			payload = append(payload, agPBVarint(4, 3)...)
			payload = append(payload, agPBBytes(5, meta)...)
			payload = append(payload, agPBBytes(19, userMsg)...)

			steps = append(steps, antigravityStepRow{idx: stepIdx, stepType: 14, meta: meta, payload: payload})

			line, _ := json.Marshal(struct {
				StepIndex int    `json:"step_index"`
				Source    string `json:"source"`
				Type      string `json:"type"`
				Status    string `json:"status"`
				CreatedAt string `json:"created_at"`
				Content   string `json:"content"`
			}{
				StepIndex: stepIdx,
				Source:    "USER_EXPLICIT",
				Type:      "USER_INPUT",
				Status:    "DONE",
				CreatedAt: tsRFC,
				Content:   "<USER_REQUEST>\n" + text + "\n</USER_REQUEST>",
			})
			transcript = append(transcript, string(line))

			uOff = append(uOff, [2]int{stepIdx, uBuf.Len()})
			uBuf.WriteString(text)
			uBuf.WriteByte('\n')
		} else {
			ref := append(agPBBytes(1, []byte(trajID)), agPBVarint(2, 1)...)
			ref = append(ref, agPBBytes(4, []byte(id))...)
			var meta []byte
			meta = append(meta, agPBBytes(1, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBVarint(3, 2)...)
			meta = append(meta, agPBBytes(6, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBBytes(7, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBBytes(8, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBBytes(12, []byte(stepUUID))...)
			meta = append(meta, agPBBytes(20, ref)...)
			transition := append(agPBVarint(1, 3), agPBBytes(2, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBBytes(26, agPBBytes(1, transition))...)
			meta = append(meta, agPBBytes(32, agPBTimestamp(stepAt))...)
			meta = append(meta, agPBBytes(35, []byte(msgID))...)

			var planner []byte
			planner = append(planner, agPBBytes(1, []byte(text))...)
			planner = append(planner, agPBBytes(6, []byte(msgID))...)
			planner = append(planner, agPBBytes(8, []byte(text))...)
			planner = append(planner, agPBVarint(12, 2)...)
			planner = append(planner, agPBBytes(15, []byte(msgID))...)

			var payload []byte
			payload = append(payload, agPBVarint(1, 15)...)
			payload = append(payload, agPBVarint(4, 3)...)
			payload = append(payload, agPBBytes(5, meta)...)
			payload = append(payload, agPBBytes(20, planner)...)

			steps = append(steps, antigravityStepRow{idx: stepIdx, stepType: 15, meta: meta, payload: payload})

			line, _ := json.Marshal(struct {
				StepIndex int    `json:"step_index"`
				Source    string `json:"source"`
				Type      string `json:"type"`
				Status    string `json:"status"`
				CreatedAt string `json:"created_at"`
				Content   string `json:"content"`
			}{
				StepIndex: stepIdx,
				Source:    "MODEL",
				Type:      "PLANNER_RESPONSE",
				Status:    "DONE",
				CreatedAt: tsRFC,
				Content:   text,
			})
			transcript = append(transcript, string(line))

			aOff = append(aOff, [2]int{stepIdx, aBuf.Len()})
			aBuf.WriteString(text)
			aBuf.WriteByte('\n')
		}
		_ = i
	}

	uOffJSON, _ := json.Marshal(uOff)
	aOffJSON, _ := json.Marshal(aOff)
	return steps, transcript, uBuf.String(), aBuf.String(), string(uOffJSON), string(aOffJSON), lastUserAt, lastStepAt, lastUserIdx
}

func writeAntigravityConversationDB(ctx context.Context, dbPath, trajID, cascadeID string, tmeta []byte, steps []antigravityStepRow) error {
	db, err := openWriteSQLite(dbPath)
	if err != nil {
		return err
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, antigravityConversationDDL); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `DELETE FROM trajectory_meta`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO trajectory_meta (trajectory_id, cascade_id, trajectory_type, source) VALUES (?, ?, 4, 1)`, trajID, cascadeID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO trajectory_metadata_blob (id, data) VALUES ('main', ?) ON CONFLICT(id) DO UPDATE SET data = excluded.data`, tmeta); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM steps`); err != nil {
		return err
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO steps (idx, step_type, status, has_subtrajectory, metadata, step_payload, step_format) VALUES (?, ?, 3, 0, ?, ?, 0)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, st := range steps {
		if _, err := stmt.ExecContext(ctx, st.idx, st.stepType, st.meta, st.payload); err != nil {
			return err
		}
	}
	// Antigravity's language server checks PRAGMA user_version >= 1 when opening
	// conversations/<id>.db and skips databases at version 0 as uninitialized.
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version = 1`); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	_, _ = db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
	return nil
}

func upsertAntigravitySummaryDB(ctx context.Context, sumPath string, rec antigravitySummaryRecord) error {
	db, err := openWriteSQLite(sumPath)
	if err != nil {
		return err
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, antigravitySummariesDDL); err != nil {
		return err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	wsJSON, _ := json.Marshal([]string{rec.WorkspaceURI})
	modStr := rec.LastModified.UTC().Format("2006-01-02 15:04:05.999999-07:00")
	userStr := rec.LastUserInput.UTC().Format("2006-01-02 15:04:05.999999-07:00")

	if _, err := tx.ExecContext(ctx, `
INSERT INTO conversation_summaries (
	conversation_id, title, preview, step_count, last_modified_time,
	workspace_uris, status, source, project_id, agent_name,
	parent_conversation_id, nesting_depth, battle_id, winning_conversation_id,
	not_fully_idle, killed, last_user_input_time, last_user_input_step_index,
	app_data_dir, raw_summary, group_id
) VALUES (?, ?, ?, ?, ?, ?, 'CASCADE_RUN_STATUS_IDLE', '', ?, '', '', 0, '', '', 0, 0, ?, ?, ?, ?, '')
ON CONFLICT(conversation_id) DO UPDATE SET
	title = excluded.title,
	preview = excluded.preview,
	step_count = excluded.step_count,
	last_modified_time = excluded.last_modified_time,
	workspace_uris = excluded.workspace_uris,
	status = excluded.status,
	project_id = CASE WHEN conversation_summaries.project_id != '' AND conversation_summaries.project_id != 'outside-of-project' THEN conversation_summaries.project_id ELSE excluded.project_id END,
	last_user_input_time = excluded.last_user_input_time,
	last_user_input_step_index = excluded.last_user_input_step_index,
	app_data_dir = CASE WHEN conversation_summaries.app_data_dir != '' THEN conversation_summaries.app_data_dir ELSE excluded.app_data_dir END,
	raw_summary = excluded.raw_summary`,
		rec.ConversationID, rec.Title, rec.Preview, rec.StepCount, modStr,
		string(wsJSON), rec.ProjectID, userStr, rec.LastUserStepIndex, rec.AppDataDir, rec.RawSummary,
	); err != nil {
		return err
	}

	var ftsExists int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='conversations_fts'`).Scan(&ftsExists); err == nil && ftsExists > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM conversations_fts WHERE conversation_id = ?`, rec.ConversationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO conversations_fts (
	conversation_id, chunk_index, chunk_first_step, chunk_last_step,
	last_modified_time, step_count, last_step_created_at, archived,
	user_step_byte_offsets, agent_step_byte_offsets,
	title, workspace, project, user_body, agent_body
) VALUES (?, -1, 0, 0, ?, ?, ?, 0, '', '', ?, ?, ?, '', '')`,
			rec.ConversationID, rec.LastModified.UTC().UnixNano(), rec.StepCount, rec.LastStepAt.UTC().UnixNano(),
			rec.Title, rec.WorkspaceName, rec.WorkspaceName,
		); err != nil {
			return err
		}
		lastIdx := max(rec.StepCount-1, 0)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO conversations_fts (
	conversation_id, chunk_index, chunk_first_step, chunk_last_step,
	last_modified_time, step_count, last_step_created_at, archived,
	user_step_byte_offsets, agent_step_byte_offsets,
	title, workspace, project, user_body, agent_body
) VALUES (?, 0, 0, ?, 0, 0, 0, 0, ?, ?, '', '', '', ?, ?)`,
			rec.ConversationID, lastIdx, rec.UserOffsets, rec.AgentOffsets, rec.UserBody, rec.AgentBody,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func upsertAntigravityHubProto(path, id string, rawSummary []byte) error {
	var existing []byte
	if raw, err := os.ReadFile(path); err == nil {
		existing = raw
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	var out []byte
	replaced := false
	_ = pbWalk(existing, func(num int, _ uint64, d []byte) {
		if num != 1 || d == nil {
			return
		}
		var entryID string
		_ = pbWalk(d, func(n int, _ uint64, ed []byte) {
			if n == 1 && ed != nil {
				entryID = string(ed)
			}
		})
		if entryID == id {
			if !replaced {
				entry := append(agPBBytes(1, []byte(id)), agPBBytes(2, rawSummary)...)
				out = append(out, agPBBytes(1, entry)...)
				replaced = true
			}
			return
		}
		out = append(out, agPBBytes(1, d)...)
	})
	if !replaced {
		entry := append(agPBBytes(1, []byte(id)), agPBBytes(2, rawSummary)...)
		out = append(out, agPBBytes(1, entry)...)
	}
	return steady.WriteFile(path, out, 0o600)
}

func antigravityConversationRunning(sumPath, id string) (bool, error) {
	if !fileExists(sumPath) {
		return false, nil
	}
	db, done, err := openAppStore(sumPath)
	if err != nil {
		return false, nil
	}
	defer done()
	var status string
	err = db.QueryRow(`SELECT status FROM conversation_summaries WHERE conversation_id = ?`, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, nil
	}
	return status == "CASCADE_RUN_STATUS_RUNNING", nil
}

func antigravityExistingTrajectoryID(dbPath string) string {
	if !fileExists(dbPath) {
		return ""
	}
	db, done, err := openAppStore(dbPath)
	if err != nil {
		return ""
	}
	defer done()
	var tid string
	_ = db.QueryRow(`SELECT trajectory_id FROM trajectory_meta LIMIT 1`).Scan(&tid)
	return strings.TrimSpace(tid)
}

func antigravityResolveProjectID(dir, sumPath, wsURI string) string {
	if wsURI == "" {
		return ""
	}
	wantPath := strings.TrimRight(strings.TrimPrefix(wsURI, "file://"), "/")
	if pid := antigravityResolveProjectIDFromConfig(filepath.Join(filepath.Dir(dir), "config", "projects"), wsURI, wantPath); pid != "" {
		return pid
	}
	if !fileExists(sumPath) {
		return ""
	}
	db, done, err := openAppStore(sumPath)
	if err != nil {
		return ""
	}
	defer done()
	rows, err := db.Query(`SELECT project_id, workspace_uris FROM conversation_summaries WHERE project_id != '' AND project_id != 'outside-of-project' ORDER BY last_modified_time DESC LIMIT 200`)
	if err != nil {
		return ""
	}
	defer rows.Close()
	var fallback string
	var fallbackLen int
	for rows.Next() {
		var pid, urisRaw string
		if rows.Scan(&pid, &urisRaw) != nil || pid == "" {
			continue
		}
		var uris []string
		if json.Unmarshal([]byte(urisRaw), &uris) != nil {
			continue
		}
		for _, u := range uris {
			if u == wsURI {
				return pid
			}
			p := strings.TrimRight(strings.TrimPrefix(u, "file://"), "/")
			if p != "" && (wantPath == p || strings.HasPrefix(wantPath, p+"/")) && len(p) > fallbackLen {
				fallback = pid
				fallbackLen = len(p)
			}
		}
	}
	return fallback
}

func antigravityResolveProjectIDFromConfig(projectsDir, wsURI, wantPath string) string {
	entries, err := os.ReadDir(projectsDir)
	if err != nil {
		return ""
	}
	var fallback string
	var fallbackLen int
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(projectsDir, entry.Name()))
		if err != nil {
			continue
		}
		var proj struct {
			ID               string `json:"id"`
			ProjectResources struct {
				Resources []struct {
					FolderURI string `json:"folderUri"`
				} `json:"resources"`
			} `json:"projectResources"`
		}
		if json.Unmarshal(raw, &proj) != nil || strings.TrimSpace(proj.ID) == "" {
			continue
		}
		pid := strings.TrimSpace(proj.ID)
		for _, res := range proj.ProjectResources.Resources {
			u := strings.TrimSpace(res.FolderURI)
			if u == "" {
				continue
			}
			if u == wsURI {
				return pid
			}
			p := strings.TrimRight(strings.TrimPrefix(u, "file://"), "/")
			if p != "" && (wantPath == p || strings.HasPrefix(wantPath, p+"/")) && len(p) > fallbackLen {
				fallback = pid
				fallbackLen = len(p)
			}
		}
	}
	return fallback
}

func antigravityFileURI(cwd string) string {
	p := filepath.Clean(cwd)
	if runtime.GOOS == "windows" {
		p = filepath.ToSlash(p)
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
	}
	u := url.URL{Scheme: "file", Path: p}
	return u.String()
}

func encodeAntigravityTrajectoryMeta(cascadeID, wsURI, projectID string, createdAt time.Time) []byte {
	wsMsg := append(agPBBytes(1, []byte(wsURI)), agPBBytes(3, nil)...)
	metaUUID := uuid.NewSHA1(uuid.NameSpaceOID, []byte("antigravity-meta\x00"+cascadeID)).String()
	var b []byte
	b = append(b, agPBBytes(1, wsMsg)...)
	b = append(b, agPBBytes(2, agPBTimestamp(createdAt))...)
	b = append(b, agPBBytes(3, []byte(metaUUID))...)
	b = append(b, agPBBytes(6, []byte(cascadeID))...)
	b = append(b, agPBBytes(7, []byte(wsURI))...)
	if projectID != "" {
		b = append(b, agPBBytes(18, []byte(projectID))...)
	}
	b = append(b, agPBVarint(25, 1)...)
	return b
}

func encodeAntigravityRawSummary(convTitle string, stepCount, lastUserIdx int, trajID, wsURI string, createdAt, lastUserAt, lastModAt time.Time, tmeta []byte) []byte {
	wsMsg := append(agPBBytes(1, []byte(wsURI)), agPBBytes(3, nil)...)
	titleMeta := append(agPBBytes(1, []byte(convTitle)), agPBBytes(7, agPBTimestamp(lastModAt))...)
	var b []byte
	b = append(b, agPBBytes(1, []byte(convTitle))...)
	b = append(b, agPBVarint(2, uint64(stepCount))...)
	b = append(b, agPBBytes(3, agPBTimestamp(lastModAt))...)
	b = append(b, agPBBytes(4, []byte(trajID))...)
	b = append(b, agPBVarint(5, 1)...)
	b = append(b, agPBBytes(7, agPBTimestamp(createdAt))...)
	b = append(b, agPBBytes(9, wsMsg)...)
	b = append(b, agPBBytes(10, agPBTimestamp(lastUserAt))...)
	b = append(b, agPBBytes(15, titleMeta)...)
	if lastUserIdx >= 0 {
		b = append(b, agPBVarint(16, uint64(lastUserIdx))...)
	}
	b = append(b, agPBBytes(17, tmeta)...)
	b = append(b, agPBVarint(22, 4)...)
	b = append(b, agPBVarint(28, 4)...)
	return b
}

func agPBVarint(num int, v uint64) []byte {
	var buf [20]byte
	n := binary.PutUvarint(buf[:], uint64(num)<<3)
	n += binary.PutUvarint(buf[n:], v)
	return append([]byte(nil), buf[:n]...)
}

func agPBBytes(num int, data []byte) []byte {
	var hdr [20]byte
	n := binary.PutUvarint(hdr[:], (uint64(num)<<3)|2)
	n += binary.PutUvarint(hdr[n:], uint64(len(data)))
	out := make([]byte, n+len(data))
	copy(out, hdr[:n])
	copy(out[n:], data)
	return out
}

func agPBTimestamp(t time.Time) []byte {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	out := agPBVarint(1, uint64(u.Unix()))
	if ns := u.Nanosecond(); ns > 0 {
		out = append(out, agPBVarint(2, uint64(ns))...)
	}
	return out
}

func openWriteSQLite(path string) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	db, err := openSQLite(path, "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
