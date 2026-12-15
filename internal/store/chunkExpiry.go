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
	if err := s.expireTable("inactive_"+table, now); err != nil {
		return err
	}
	return s.expireTable(table, now)
}

func (s *SQLiteStore) expireTable(table string, now time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.Query("SELECT rowid, created_at, ttl_seconds FROM " + table + " WHERE ttl_seconds > 0")
	if err != nil {
		return err
	}
	var expired []int64
	for rows.Next() {
		var k int64
		var created time.Time
		var ttl int
		if err := rows.Scan(&k, &created, &ttl); err != nil {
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
	statement, err := tx.Prepare("DELETE FROM " + table + " WHERE rowid = ?")
	if err != nil {
		return err
	}
	defer statement.Close()
	for _, k := range expired {
		if _, err := statement.Exec(k); err != nil {
			return err
		}
	}
	return tx.Commit()
}
