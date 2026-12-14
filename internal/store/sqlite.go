package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

var (
	ErrNotFound     = errors.New("record not found")
	ErrSlotConflict = errors.New("exclusive slot already assigned")
)

type RawRecord struct {
	ID            string          `json:"id"`
	Partition     string          `json:"partition"`
	ExclusiveSlot string          `json:"exclusive_slot"`
	Status        string          `json:"status"`
	DataJSON      json.RawMessage `json:"data"`
	HLCTS         string          `json:"hlc_ts"`
	UpdatedAt     int64           `json:"updated_at"`
}

type RawMutation struct {
	SeqID            int64           `json:"seq_id"`
	EventID          string          `json:"event_id"`
	OriginTerminalID string          `json:"origin_terminal_id"`
	HLCTS            string          `json:"hlc_ts"`
	RecordID         string          `json:"record_id"`
	Partition        string          `json:"partition"`
	Action           string          `json:"action"`
	NewStatus        string          `json:"new_status"`
	ExclusiveSlot    string          `json:"exclusive_slot"`
	DataJSON         json.RawMessage `json:"data"`
	Signature        string          `json:"signature"`
	CreatedAt        int64           `json:"created_at"`
	IsLocal          bool            `json:"is_local"`
	SyncStatus       string          `json:"sync_status"`
	ConflictReason   string          `json:"conflict_reason,omitempty"`
}

type Store struct {
	db          *sql.DB
	mu          sync.Mutex
	onCollision func(winnerEventID, loserRecordID, slot string)
}

func Open(dsn string, onCollision func(winnerEventID, loserRecordID, slot string)) (*Store, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)

	s := &Store{db: db, onCollision: onCollision}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) migrate() error {
	stmts := []string{
		`PRAGMA journal_mode = WAL;`,
		`PRAGMA synchronous = NORMAL;`,
		`PRAGMA busy_timeout = 5000;`,
		`CREATE TABLE IF NOT EXISTS snapshots (
			snapshot_id TEXT PRIMARY KEY,
			record_count INTEGER NOT NULL,
			applied_at INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS records (
			id TEXT PRIMARY KEY,
			partition TEXT NOT NULL,
			search_tokens TEXT NOT NULL,
			exclusive_slot TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			data_json TEXT NOT NULL,
			hlc_ts TEXT NOT NULL DEFAULT '',
			updated_at INTEGER NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_records_partition ON records(partition, status);`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_unique_slot ON records(partition, exclusive_slot) WHERE exclusive_slot != '';`,
		`CREATE TABLE IF NOT EXISTS outbox_events (
			seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
			event_id TEXT UNIQUE NOT NULL,
			origin_terminal_id TEXT NOT NULL,
			hlc_ts TEXT NOT NULL,
			record_id TEXT NOT NULL,
			partition TEXT NOT NULL,
			action TEXT NOT NULL,
			new_status TEXT NOT NULL,
			exclusive_slot TEXT NOT NULL DEFAULT '',
			data_json TEXT NOT NULL,
			signature TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			is_local INTEGER NOT NULL DEFAULT 1,
			sync_status TEXT NOT NULL DEFAULT 'PENDING',
			conflict_reason TEXT NOT NULL DEFAULT ''
		);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("sqlite migrate (%s): %w", stmt, err)
		}
	}
	return nil
}

func (s *Store) ApplySnapshot(snapshotID string, records []RawRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	pending := map[string]bool{}
	rows, err := tx.Query(`SELECT DISTINCT record_id FROM outbox_events WHERE sync_status = 'PENDING'`)
	if err == nil {
		for rows.Next() {
			var id string
			if rows.Scan(&id) == nil {
				pending[id] = true
			}
		}
		rows.Close()
	}

	for _, r := range records {
		if pending[r.ID] {
			continue
		}
		tokens := strings.ToLower(fmt.Sprintf("%s %s %s %s", r.ID, r.Partition, r.ExclusiveSlot, string(r.DataJSON)))
		_, err := tx.Exec(`
			INSERT INTO records (id, partition, search_tokens, exclusive_slot, status, data_json, hlc_ts, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				partition = excluded.partition,
				search_tokens = excluded.search_tokens,
				exclusive_slot = excluded.exclusive_slot,
				status = excluded.status,
				data_json = excluded.data_json,
				updated_at = excluded.updated_at
		`, r.ID, r.Partition, tokens, strings.ToUpper(r.ExclusiveSlot), r.Status, string(r.DataJSON), r.HLCTS, r.UpdatedAt)
		if err != nil {
			return err
		}
	}

	_, err = tx.Exec(`INSERT OR REPLACE INTO snapshots (snapshot_id, record_count, applied_at) VALUES (?, ?, ?)`,
		snapshotID, len(records), time.Now().Unix())
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Get(id string) (RawRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getLocked(id)
}

func (s *Store) getLocked(id string) (RawRecord, error) {
	var r RawRecord
	var dataStr string
	err := s.db.QueryRow(`SELECT id, partition, exclusive_slot, status, data_json, hlc_ts, updated_at FROM records WHERE id = ?`, id).
		Scan(&r.ID, &r.Partition, &r.ExclusiveSlot, &r.Status, &dataStr, &r.HLCTS, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	if err != nil {
		return r, err
	}
	r.DataJSON = json.RawMessage(dataStr)
	return r, nil
}

func (s *Store) Query(partition, text string) ([]RawRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	q := `SELECT id, partition, exclusive_slot, status, data_json, hlc_ts, updated_at FROM records WHERE 1=1`
	var args []any
	if partition != "" && partition != "ALL" {
		q += ` AND partition = ?`
		args = append(args, partition)
	}
	if strings.TrimSpace(text) != "" {
		q += ` AND search_tokens LIKE ?`
		args = append(args, "%"+strings.ToLower(strings.TrimSpace(text))+"%")
	}
	q += ` ORDER BY partition ASC, id ASC`

	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []RawRecord
	for rows.Next() {
		var r RawRecord
		var dataStr string
		if err := rows.Scan(&r.ID, &r.Partition, &r.ExclusiveSlot, &r.Status, &dataStr, &r.HLCTS, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.DataJSON = json.RawMessage(dataStr)
		out = append(out, r)
	}
	return out, nil
}

func (s *Store) CommitLocal(mut RawMutation) (RawRecord, RawMutation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return RawRecord{}, mut, err
	}
	defer tx.Rollback()

	var cur RawRecord
	var dataStr string
	err = tx.QueryRow(`SELECT id, partition, exclusive_slot, status, data_json, hlc_ts, updated_at FROM records WHERE id = ?`, mut.RecordID).
		Scan(&cur.ID, &cur.Partition, &cur.ExclusiveSlot, &cur.Status, &dataStr, &cur.HLCTS, &cur.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return cur, mut, ErrNotFound
	}
	if err != nil {
		return cur, mut, err
	}

	slot := strings.TrimSpace(strings.ToUpper(mut.ExclusiveSlot))
	if slot != "" {
		var holder string
		err := tx.QueryRow(`SELECT id FROM records WHERE partition = ? AND exclusive_slot = ? AND id != ?`, cur.Partition, slot, cur.ID).Scan(&holder)
		if err == nil {
			return cur, mut, fmt.Errorf("%w: slot %s already held by %s", ErrSlotConflict, slot, holder)
		}
	}

	cur.Status = mut.NewStatus
	cur.ExclusiveSlot = slot
	cur.DataJSON = mut.DataJSON
	cur.HLCTS = mut.HLCTS
	cur.UpdatedAt = mut.CreatedAt

	tokens := strings.ToLower(fmt.Sprintf("%s %s %s %s", cur.ID, cur.Partition, cur.ExclusiveSlot, string(cur.DataJSON)))
	_, err = tx.Exec(`UPDATE records SET status = ?, exclusive_slot = ?, data_json = ?, search_tokens = ?, hlc_ts = ?, updated_at = ? WHERE id = ?`,
		cur.Status, cur.ExclusiveSlot, string(cur.DataJSON), tokens, cur.HLCTS, cur.UpdatedAt, cur.ID)
	if err != nil {
		return cur, mut, err
	}

	mut.Partition = cur.Partition
	mut.ExclusiveSlot = slot
	res, err := tx.Exec(`
		INSERT INTO outbox_events (event_id, origin_terminal_id, hlc_ts, record_id, partition, action, new_status, exclusive_slot, data_json, signature, created_at, is_local, sync_status)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 'PENDING')
	`, mut.EventID, mut.OriginTerminalID, mut.HLCTS, mut.RecordID, mut.Partition, mut.Action, mut.NewStatus, mut.ExclusiveSlot, string(mut.DataJSON), mut.Signature, mut.CreatedAt)
	if err != nil {
		return cur, mut, err
	}
	mut.SeqID, _ = res.LastInsertId()
	mut.IsLocal = true
	mut.SyncStatus = "PENDING"

	if err := tx.Commit(); err != nil {
		return cur, mut, err
	}
	return cur, mut, nil
}

// ApplyPeer applies an incoming LAN gossip mutation using deterministic HLC tie-breaking.
func (s *Store) ApplyPeer(mut RawMutation) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var exists int
	if err := tx.QueryRow(`SELECT 1 FROM outbox_events WHERE event_id = ?`, mut.EventID).Scan(&exists); err == nil {
		return false, nil
	}

	var cur RawRecord
	var dataStr string
	err = tx.QueryRow(`SELECT id, partition, exclusive_slot, status, data_json, hlc_ts, updated_at FROM records WHERE id = ?`, mut.RecordID).
		Scan(&cur.ID, &cur.Partition, &cur.ExclusiveSlot, &cur.Status, &dataStr, &cur.HLCTS, &cur.UpdatedAt)
	if err != nil {
		return false, err
	}

	if cur.HLCTS != "" && cur.HLCTS > mut.HLCTS {
		_, _ = tx.Exec(`
			INSERT INTO outbox_events (event_id, origin_terminal_id, hlc_ts, record_id, partition, action, new_status, exclusive_slot, data_json, signature, created_at, is_local, sync_status)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'SYNCED')
		`, mut.EventID, mut.OriginTerminalID, mut.HLCTS, mut.RecordID, mut.Partition, mut.Action, mut.NewStatus, mut.ExclusiveSlot, string(mut.DataJSON), mut.Signature, mut.CreatedAt)
		return false, tx.Commit()
	}

	slot := strings.TrimSpace(strings.ToUpper(mut.ExclusiveSlot))
	var evictedID string
	if slot != "" {
		var rivalID, rivalHLC string
		err := tx.QueryRow(`SELECT id, hlc_ts FROM records WHERE partition = ? AND exclusive_slot = ? AND id != ?`, cur.Partition, slot, cur.ID).
			Scan(&rivalID, &rivalHLC)
		if err == nil {
			if rivalHLC == "" || mut.HLCTS < rivalHLC {
				_, _ = tx.Exec(`UPDATE records SET exclusive_slot = '', updated_at = ? WHERE id = ?`, time.Now().Unix(), rivalID)
				evictedID = rivalID
			} else {
				slot = ""
			}
		}
	}

	tokens := strings.ToLower(fmt.Sprintf("%s %s %s %s", cur.ID, cur.Partition, slot, string(mut.DataJSON)))
	_, err = tx.Exec(`UPDATE records SET status = ?, exclusive_slot = ?, data_json = ?, search_tokens = ?, hlc_ts = ?, updated_at = ? WHERE id = ?`,
		mut.NewStatus, slot, string(mut.DataJSON), tokens, mut.HLCTS, mut.CreatedAt, cur.ID)
	if err != nil {
		return false, err
	}

	_, err = tx.Exec(`
		INSERT INTO outbox_events (event_id, origin_terminal_id, hlc_ts, record_id, partition, action, new_status, exclusive_slot, data_json, signature, created_at, is_local, sync_status)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'SYNCED')
	`, mut.EventID, mut.OriginTerminalID, mut.HLCTS, mut.RecordID, mut.Partition, mut.Action, mut.NewStatus, slot, string(mut.DataJSON), mut.Signature, mut.CreatedAt)
	if err != nil {
		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}
	if evictedID != "" && s.onCollision != nil {
		s.onCollision(mut.EventID, evictedID, slot)
	}
	return true, nil
}

func (s *Store) PendingLocal() ([]RawMutation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rows, err := s.db.Query(`
		SELECT seq_id, event_id, origin_terminal_id, hlc_ts, record_id, partition, action, new_status, exclusive_slot, data_json, signature, created_at, is_local, sync_status, conflict_reason
		FROM outbox_events WHERE is_local = 1 AND sync_status = 'PENDING' ORDER BY seq_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMutations(rows)
}

func (s *Store) RecentEvents(limit int) ([]RawMutation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rows, err := s.db.Query(`
		SELECT seq_id, event_id, origin_terminal_id, hlc_ts, record_id, partition, action, new_status, exclusive_slot, data_json, signature, created_at, is_local, sync_status, conflict_reason
		FROM outbox_events ORDER BY seq_id DESC LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMutations(rows)
}

func (s *Store) MarkStatus(eventID, status, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE outbox_events SET sync_status = ?, conflict_reason = ? WHERE event_id = ?`, status, reason, eventID)
	return err
}

func scanMutations(rows *sql.Rows) ([]RawMutation, error) {
	var out []RawMutation
	for rows.Next() {
		var m RawMutation
		var dataStr string
		var isLocalInt int
		if err := rows.Scan(&m.SeqID, &m.EventID, &m.OriginTerminalID, &m.HLCTS, &m.RecordID, &m.Partition, &m.Action, &m.NewStatus, &m.ExclusiveSlot, &dataStr, &m.Signature, &m.CreatedAt, &isLocalInt, &m.SyncStatus, &m.ConflictReason); err != nil {
			return nil, err
		}
		m.IsLocal = isLocalInt == 1
		m.DataJSON = json.RawMessage(dataStr)
		out = append(out, m)
	}
	return out, nil
}
