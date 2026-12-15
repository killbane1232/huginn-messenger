package store

import (
	"math"
	"time"
)

// FileChunkTTLSeconds is independent of the text/manifest delivery setting.
const FileChunkTTLSeconds = 365 * 24 * 60 * 60

// Wire TTLs have whole-second precision. Never restart a lease when a
// previously saved chunk is handed to another peer.
func RemainingChunkTTL(created time.Time, ttl int, now time.Time) int {
	if ttl <= 0 {
		return 0
	}
	remaining := created.Add(time.Duration(ttl) * time.Second).Sub(now)
	if remaining <= 0 {
		return 0
	}
	return min(ttl, int(math.Ceil(remaining.Seconds())))
}

// SQLite julianday does not understand every historical time.Time encoding
// (including the timezone suffix written by the Go SQLite driver).
func (s *SQLiteStore) deleteExpiredPayloads(table string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query("SELECT file_id, chunk_index, created_at, ttl_seconds FROM " + table + " WHERE ttl_seconds > 0")
	if err != nil {
		return err
	}
	type key struct {
		fileID string
		index  int
	}
	var expired []key
	for rows.Next() {
		var k key
		var created time.Time
		var ttl int
		if err := rows.Scan(&k.fileID, &k.index, &created, &ttl); err != nil {
			rows.Close()
			return err
		}
		if !now.Before(created.Add(time.Duration(ttl) * time.Second)) {
			expired = append(expired, k)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(expired) == 0 {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	statement, err := tx.Prepare("DELETE FROM " + table + " WHERE file_id = ? AND chunk_index = ?")
	if err != nil {
		return err
	}
	defer statement.Close()
	for _, k := range expired {
		if _, err := statement.Exec(k.fileID, k.index); err != nil {
			return err
		}
	}
	return tx.Commit()
}
