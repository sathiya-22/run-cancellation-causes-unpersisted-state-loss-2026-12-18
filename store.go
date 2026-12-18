package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type CheckpointStore struct {
	db *sql.DB
	mu sync.Mutex
}

type CheckpointRecord struct {
	RunID        string    `json:"run_id"`
	GraphNode    string    `json:"graph_node"`
	SequenceNum  int       `json:"sequence_num"`
	Payload      string    `json:"payload"`
	CapturedAt   time.Time `json:"captured_at"`
	IsPersisted  bool      `json:"is_persisted"`
}

func NewCheckpointStore(dbPath string) (*CheckpointStore, error) {
	db, err := sql.Open("sqlite3", dbPath+"?_journal_mode=WAL&_synchronous=NORMAL")
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite db: %w", err)
	}

	createTableQuery := `
	CREATE TABLE IF NOT EXISTS checkpoints (
		run_id TEXT,
		graph_node TEXT,
		sequence_num INTEGER,
		payload TEXT,
		captured_at DATETIME,
		is_persisted BOOLEAN,
		PRIMARY KEY (run_id, sequence_num)
	);`

	if _, err := db.Exec(createTableQuery); err != nil {
		return nil, fmt.Errorf("failed to create checkpoints table: %w", err)
	}

	return &CheckpointStore{db: db}, nil
}

func (s *CheckpointStore) UpsertPending(record CheckpointRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	query := `
	INSERT INTO checkpoints (run_id, graph_node, sequence_num, payload, captured_at, is_persisted)
	VALUES (?, ?, ?, ?, ?, ?)
	ON CONFLICT(run_id, sequence_num) DO UPDATE SET
		payload = excluded.payload,
		captured_at = excluded.captured_at,
		is_persisted = excluded.is_persisted;
	`
	_, err := s.db.Exec(query, record.RunID, record.GraphNode, record.SequenceNum, record.Payload, record.CapturedAt, record.IsPersisted)
	return err
}

func (s *CheckpointStore) MarkPersisted(runID string, sequenceNum int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	query := `UPDATE checkpoints SET is_persisted = 1 WHERE run_id = ? AND sequence_num = ?;`
	_, err := s.db.Exec(query, runID, sequenceNum)
	return err
}

func (s *CheckpointStore) GetUnpersisted(runID string) ([]CheckpointRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	query := `SELECT run_id, graph_node, sequence_num, payload, captured_at, is_persisted FROM checkpoints WHERE run_id = ? AND is_persisted = 0;`
	rows, err := s.db.Query(query, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var records []CheckpointRecord
	for rows.Next() {
		var r CheckpointRecord
		var rawPayload string
		if err := rows.Scan(&r.RunID, &r.GraphNode, &r.SequenceNum, &rawPayload, &r.CapturedAt, &r.IsPersisted); err != nil {
			return nil, err
		}
		r.Payload = rawPayload
		records = append(records, r)
	}
	return records, nil
}

func (s *CheckpointStore) Close() error {
	return s.db.Close()
}

func StructToJsonString(v interface{}) string {
	b, _ := json.Marshal(v)
	return string(b)
}
