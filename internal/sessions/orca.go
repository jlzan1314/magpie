package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Orca (com.stablyai.orca) keeps its structured agent sessions in one SQLite
// database, agent-session-domain.db, inside its Electron userData folder:
// ~/Library/Application Support/orca on macOS, $XDG_CONFIG_HOME/orca
// (~/.config/orca) on Linux, %APPDATA%\orca on Windows, or $ORCA_USER_DATA_PATH.
//
//	agent_session_records  session_id, record_json (schemaVersion 2 JSON:
//	                       provider, location.workspaceId, conversationName,
//	                       createdAt, updatedAt, providerHandleChain, lease)
//	journal_chat_state     session_id, workspace_id, epoch, last_sequence,
//	                       last_activity_at
//	journal_items          session_id, epoch, item_id, ordinal, sequence,
//	                       sequence_index, hidden, payload_json (message /
//	                       tool-call items)

// OrcaDir is Orca's user data folder.
func OrcaDir() string {
	if p := strings.TrimSpace(os.Getenv("ORCA_USER_DATA_PATH")); p != "" {
		return p
	}
	d, err := os.UserConfigDir()
	if err != nil {
		return ""
	}
	return filepath.Join(d, "orca")
}

func orcaDB() string {
	d := OrcaDir()
	if d == "" {
		return ""
	}
	return filepath.Join(d, "agent-session-domain.db")
}

func orcaSessionPath(dbPath, id string) string {
	return dbPath + "#" + url.QueryEscape(id)
}

func parseOrcaSessionPath(path string) (dbPath, id string, ok bool) {
	i := strings.LastIndexByte(path, '#')
	if i <= 0 || i == len(path)-1 {
		return "", "", false
	}
	decoded, err := url.QueryUnescape(path[i+1:])
	if err != nil || decoded == "" {
		return "", "", false
	}
	return path[:i], decoded, true
}

type orcaStore struct {
	db      *sql.DB
	records map[string]bool
	chat    map[string]bool
	items   map[string]bool
}

type orcaSessionRecord struct {
	SchemaVersion       int    `json:"schemaVersion"`
	SessionID           string `json:"sessionId"`
	Provider            string `json:"provider"`
	ConversationName    string `json:"conversationName,omitempty"`
	LaunchDirectory     string `json:"launchDirectory,omitempty"`
	CreatedAt           int64  `json:"createdAt"`
	UpdatedAt           int64  `json:"updatedAt"`
	Location            struct {
		ExecutionHostID string  `json:"executionHostId"`
		WSLDistro       *string `json:"wslDistro"`
		WorkspaceID     string  `json:"workspaceId"`
		WorkspaceKind   string  `json:"workspaceKind"`
	} `json:"location"`
	Lease struct {
		ClaimStatus string `json:"claimStatus"`
	} `json:"lease"`
	ProviderHandleChain []struct {
		LinkID string `json:"linkId"`
		Handle struct {
			Provider  string `json:"provider"`
			ThreadID  string `json:"threadId,omitempty"`
			SessionID string `json:"sessionId,omitempty"`
			NativeID  string `json:"nativeId,omitempty"`
		} `json:"handle"`
	} `json:"providerHandleChain"`
}

func orcaWorkspaceCwd(workspaceID, launchDir string) string {
	if p := strings.TrimSpace(launchDir); p != "" {
		return p
	}
	if _, after, ok := strings.Cut(workspaceID, "::"); ok {
		if p := strings.TrimSpace(after); p != "" {
			return p
		}
	}
	return ""
}

func orcaMillis(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func orcaFiles() []file {
	if !Reads("orca") {
		return nil
	}
	path := orcaDB()
	if path == "" || !fileExists(path) {
		return nil
	}
	db := openDB(path)
	if db == nil {
		return nil
	}
	st := &orcaStore{
		db:      db,
		records: hermesColumns(db, "agent_session_records"),
		chat:    hermesColumns(db, "journal_chat_state"),
		items:   hermesColumns(db, "journal_items"),
	}
	if !st.records["session_id"] || !st.records["record_json"] || !st.chat["session_id"] || !st.chat["epoch"] || !st.items["session_id"] || !st.items["payload_json"] {
		return nil
	}
	rows, err := db.Query(`
SELECT r.session_id, r.record_json, COALESCE(c.epoch, ''), COALESCE(c.last_activity_at, 0),
       COALESCE(m.n, 0), COALESCE(m.bytes, 0), COALESCE(m.max_seq, 0)
FROM agent_session_records r
LEFT JOIN journal_chat_state c ON c.session_id = r.session_id
LEFT JOIN (
	SELECT session_id, epoch, COUNT(*) AS n, SUM(octet_length(payload_json)) AS bytes, MAX(sequence) AS max_seq
	FROM journal_items
	WHERE COALESCE(hidden, 0) = 0
	GROUP BY session_id, epoch
) m ON m.session_id = r.session_id AND m.epoch = c.epoch`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []file
	for rows.Next() {
		var id, recJSON, epoch string
		var lastAct, n, bytes, maxSeq int64
		if rows.Scan(&id, &recJSON, &epoch, &lastAct, &n, &bytes, &maxSeq) != nil || id == "" {
			continue
		}
		if n == 0 {
			continue
		}
		var rec orcaSessionRecord
		if json.Unmarshal([]byte(recJSON), &rec) != nil {
			continue
		}
		mod := orcaMillis(rec.UpdatedAt)
		if t := orcaMillis(lastAct); t.After(mod) {
			mod = t
		}
		if mod.IsZero() {
			mod = orcaMillis(rec.CreatedAt)
		}
		out = append(out, file{
			agent:    "orca",
			key:      "orca:" + id,
			path:     orcaSessionPath(path, id),
			main:     true,
			size:     bytes,
			mod:      modOf(mod),
			readOnly: true,
			more: &fileMore{
				sid:  id,
				orca: st,
				rev: strings.Join([]string{
					epoch,
					strconv.FormatInt(rec.UpdatedAt, 10),
					strconv.FormatInt(lastAct, 10),
					strconv.FormatInt(n, 10),
					strconv.FormatInt(bytes, 10),
					strconv.FormatInt(maxSeq, 10),
					rec.ConversationName,
				}, "|"),
			},
		})
	}
	return out
}

func parseOrca(f file) *state {
	s := &state{Size: f.size, Mod: f.mod.UnixNano(), StateMore: moreOf(StateMore{DBRevision: f.m().rev})}
	st := f.m().orca
	if st == nil {
		return s
	}
	tx, err := st.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return &state{}
	}
	defer tx.Rollback()

	var recJSON, epoch string
	var lastAct int64
	err = tx.QueryRow(`
SELECT r.record_json, COALESCE(c.epoch, ''), COALESCE(c.last_activity_at, 0)
FROM agent_session_records r
LEFT JOIN journal_chat_state c ON c.session_id = r.session_id
WHERE r.session_id = ?`, f.m().sid).Scan(&recJSON, &epoch, &lastAct)
	if err != nil {
		return &state{}
	}
	var rec orcaSessionRecord
	if json.Unmarshal([]byte(recJSON), &rec) != nil {
		return &state{}
	}
	s.Cwd = orcaWorkspaceCwd(rec.Location.WorkspaceID, rec.LaunchDirectory)
	if named := title(rec.ConversationName); named != "" {
		s.own().Named = named
		s.Title = named
	}
	s.saw(orcaMillis(rec.CreatedAt), false)
	s.saw(orcaMillis(rec.UpdatedAt), false)
	s.saw(orcaMillis(lastAct), false)

	if epoch != "" {
		rows, err := tx.Query(`
SELECT payload_json
FROM journal_items
WHERE session_id = ? AND epoch = ? AND COALESCE(hidden, 0) = 0
ORDER BY ordinal, sequence, sequence_index`, f.m().sid, epoch)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var raw string
				if rows.Scan(&raw) != nil {
					continue
				}
				at, parts := orcaItemParts(raw)
				if !at.IsZero() {
					s.saw(at, false)
				}
				if s.Title == "" {
					for _, p := range parts {
						if p.Role == "user" && p.Kind == "text" {
							if t := title(p.Text); t != "" {
								s.Title = t
								break
							}
						}
					}
				}
			}
		}
	}
	return s
}

type orcaJournalItemPayload struct {
	ObservedAt int64 `json:"observedAt"`
	Body       struct {
		Kind   string `json:"kind"`
		Role   string `json:"role"`
		Name   string `json:"name"`
		Blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"blocks"`
		Input json.RawMessage `json:"input"`
	} `json:"body"`
}

func orcaItemParts(raw string) (time.Time, []Part) {
	var item orcaJournalItemPayload
	if json.Unmarshal([]byte(raw), &item) != nil {
		return time.Time{}, nil
	}
	at := orcaMillis(item.ObservedAt)
	switch item.Body.Kind {
	case "message":
		var texts []string
		for _, b := range item.Body.Blocks {
			if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
				texts = append(texts, b.Text)
			}
		}
		joined := strings.TrimSpace(strings.Join(texts, "\n"))
		if joined == "" {
			return at, nil
		}
		switch item.Body.Role {
		case "user":
			return at, []Part{{Role: "user", Kind: "text", Text: joined}}
		case "assistant":
			return at, []Part{{Role: "assistant", Kind: "text", Text: joined}}
		case "reasoning":
			return at, []Part{{Role: "assistant", Kind: "thinking", Text: joined}}
		}
	case "tool-call":
		name := strings.TrimSpace(item.Body.Name)
		input := strings.TrimSpace(string(item.Body.Input))
		if name != "" || input != "" {
			return at, []Part{{Role: "assistant", Kind: "tool_use", Name: name, Text: input}}
		}
	}
	return at, nil
}

func orcaTranscript(s Session, add func(bool, Part) bool) error {
	dbPath, id, ok := parseOrcaSessionPath(s.Path)
	if !ok {
		dbPath, id = orcaDB(), s.ID
	}
	if dbPath == "" || id == "" || !fileExists(dbPath) {
		return ErrNoTranscript
	}
	db, done, err := openAppStore(dbPath)
	if err != nil {
		return err
	}
	defer done()
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var epoch string
	if err := tx.QueryRow(`SELECT COALESCE(epoch, '') FROM journal_chat_state WHERE session_id = ?`, id).Scan(&epoch); err != nil {
		if err == sql.ErrNoRows {
			return ErrNoTranscript
		}
		return err
	}
	if epoch == "" {
		return ErrNoTranscript
	}
	rows, err := tx.Query(`
SELECT payload_json
FROM journal_items
WHERE session_id = ? AND epoch = ? AND COALESCE(hidden, 0) = 0
ORDER BY ordinal, sequence, sequence_index`, id, epoch)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		if rows.Scan(&raw) != nil {
			continue
		}
		_, parts := orcaItemParts(raw)
		for _, p := range parts {
			if !add(p.Role != "assistant", p) {
				return nil
			}
		}
	}
	return rows.Err()
}

func orcaSessionExists(path string) bool {
	dbPath, id, ok := parseOrcaSessionPath(path)
	if !ok || !fileExists(dbPath) {
		return false
	}
	db, done, err := openAppStore(dbPath)
	if err != nil {
		return false
	}
	defer done()
	var n int
	return db.QueryRow(`SELECT COUNT(*) FROM agent_session_records WHERE session_id = ?`, id).Scan(&n) == nil && n > 0
}
