package store

import (
	"database/sql"
	"time"
)

func (s *SQLiteStore) StoreChunk(fileID string, chunkIndex int, data []byte, ttlSeconds int) error {
	if ttlSeconds <= 0 {
		ttlSeconds = FileChunkTTLSeconds
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Requests may reach several holders. A duplicate reply, particularly
	// one without a remaining TTL from an older peer, must not renew a copy.
	var start time.Time
	var previous int
	err := s.db.QueryRow("SELECT created_at, ttl_seconds FROM chunks WHERE file_id=? AND chunk_index=? AND data=?", fileID, chunkIndex, data).Scan(&start, &previous)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	now := time.Now().UTC()
	if err == nil && RemainingChunkTTL(start, previous, now) > 0 {
		return nil
	}
	_, err = s.db.Exec(
		`INSERT OR REPLACE INTO chunks (file_id, chunk_index, data, created_at, ttl_seconds)
        SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (
            SELECT 1 FROM file_downloads WHERE file_id = ? AND cancelled_at IS NOT NULL)`,
		fileID, chunkIndex, data, now, ttlSeconds, fileID)
	return err
}

func (s *SQLiteStore) GetChunk(fileID string, chunkIndex int) ([]byte, error) {
	data, _, err := s.GetChunkWithTTL(fileID, chunkIndex)
	return data, err
}

// GetChunkWithTTL checks expiry even between periodic cleanup passes.
// A copy in the outbox can recover data removed by older cleanup versions.
func (s *SQLiteStore) GetChunkWithTTL(fileID string, chunkIndex int) ([]byte, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, table := range []string{"chunks", "pending_chunks"} {
		var data []byte
		var created time.Time
		var ttl int
		err := s.db.QueryRow("SELECT data, created_at, ttl_seconds FROM "+table+" WHERE file_id=? AND chunk_index=?", fileID, chunkIndex).Scan(&data, &created, &ttl)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		if remaining := RemainingChunkTTL(created, ttl, time.Now()); remaining > 0 {
			return data, remaining, nil
		}
	}
	return nil, 0, nil
}

func (s *SQLiteStore) DeleteChunks(fileID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec("DELETE FROM chunks WHERE file_id = ?", fileID)
	return err
}

func (s *SQLiteStore) ListChunkFiles() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query("SELECT DISTINCT file_id FROM chunks")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []string
	for rows.Next() {
		var f string
		if err := rows.Scan(&f); err != nil {
			return nil, err
		}
		files = append(files, f)
	}
	return files, rows.Err()
}

func (s *SQLiteStore) ListChunks(fileID string) (map[int][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query("SELECT chunk_index, data, created_at, ttl_seconds FROM chunks WHERE file_id = ?", fileID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[int][]byte)
	now := time.Now()
	for rows.Next() {
		var idx int
		var data []byte
		var created time.Time
		var ttl int
		if err := rows.Scan(&idx, &data, &created, &ttl); err != nil {
			return nil, err
		}
		if RemainingChunkTTL(created, ttl, now) > 0 {
			result[idx] = data
		}
	}
	return result, rows.Err()
}

func (s *SQLiteStore) DeleteExpiredChunks(now time.Time) error {
	return s.deleteExpiredPayloads("chunks", now)
}

func (s *SQLiteStore) DeleteChunksWithMessage() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`DELETE FROM chunks WHERE file_id IN (SELECT message_uid FROM messages)
		 AND file_id NOT IN (SELECT file_id FROM pending_chunks)`)
	return err
}
func (s *SQLiteStore) DeleteChunk(fileID string, index int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec("DELETE FROM chunks WHERE file_id = ? AND chunk_index = ?", fileID, index)
	return err
}
