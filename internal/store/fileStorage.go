package store

import (
	"database/sql"
	"fmt"
	"time"
)

// Only attachments in this account's decrypted message history are manageable.
// Relay payloads live in chunks, never in messages. In particular, possession of
// a chunk or a caller-supplied file ID is not proof of ownership.
const personalFilesCTE = `WITH personal_files AS (
 SELECT DISTINCT json_extract(f.value, '$.file_id') AS file_id,
  json_extract(f.value, '$.filename') AS filename
 FROM messages m, json_each(CASE WHEN json_valid(m.data) THEN m.data ELSE '{}' END, '$.files') f
 WHERE json_extract(f.value, '$.file_id') IS NOT NULL
 AND json_extract(f.value, '$.file_id') != ''
)`

type FileStorage struct {
	FileID        string `json:"file_id"`
	Filename      string `json:"filename"`
	ChunkCount    int64  `json:"chunk_count"`
	ChunkBytes    int64  `json:"chunk_bytes"`
	LocalPath     string `json:"local_path"`
	DownloadBytes int64  `json:"download_bytes"`
}

func (s *SQLiteStore) ListPersonalFileStorage() ([]FileStorage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(personalFilesCTE + `
 SELECT p.file_id, COALESCE(MAX(p.filename), ''),
 (SELECT COUNT(*) FROM (SELECT chunk_index FROM chunks WHERE file_id = p.file_id UNION SELECT chunk_index FROM pending_chunks WHERE file_id = p.file_id)),
 COALESCE((SELECT SUM(length(data)) FROM chunks WHERE file_id = p.file_id), 0) + COALESCE((SELECT SUM(length(data)) FROM pending_chunks WHERE file_id = p.file_id), 0),
 COALESCE((SELECT local_path FROM file_downloads WHERE file_id = p.file_id AND completed_at IS NOT NULL), '')
 FROM personal_files p GROUP BY p.file_id ORDER BY MAX(p.filename), p.file_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]FileStorage, 0)
	for rows.Next() {
		var item FileStorage
		if err := rows.Scan(&item.FileID, &item.Filename, &item.ChunkCount, &item.ChunkBytes, &item.LocalPath); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func validatePersonalFiles(tx *sql.Tx, ids []string) error {
	if len(ids) == 0 {
		return fmt.Errorf("select at least one file")
	}
	for _, id := range ids {
		var exists bool
		if err := tx.QueryRow(personalFilesCTE+` SELECT EXISTS(SELECT 1 FROM personal_files WHERE file_id = ?)`, id).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("file is not an attachment sent or received by this account")
		}
	}
	return nil
}

// Recheck the complete selection inside the deletion transaction. A mixed
// selection containing a relay file fails without deleting any payloads.
func (s *SQLiteStore) ClearPersonalFileChunks(ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validatePersonalFiles(tx, ids); err != nil {
		return err
	}
	now := time.Now().Unix()
	for _, id := range ids {
		// Retain a cancellation marker so in-flight replies cannot refill the cache.
		if _, err := tx.Exec(`INSERT INTO file_downloads(file_id, first_seen_at, expires_at, cancelled_at, stopped_at)
   VALUES (?, ?, ?, ?, ?) ON CONFLICT(file_id) DO UPDATE SET cancelled_at = excluded.cancelled_at, stopped_at = excluded.stopped_at`, id, now, now, now, now); err != nil {
			return err
		}
		for _, table := range []string{"chunks", "pending_chunks", "failed_chunks"} {
			if _, err := tx.Exec("DELETE FROM "+table+" WHERE file_id = ?", id); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) ForgetDownloadedFile(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE file_downloads SET local_path = '', completed_at = NULL,
 cancelled_at = ?, stopped_at = ? WHERE file_id = ?`, time.Now().Unix(), time.Now().Unix(), id)
	return err
}
