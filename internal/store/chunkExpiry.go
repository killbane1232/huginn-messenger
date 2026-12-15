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
	_, err := s.expirePayloads(table, now)
	return err
}

func (s *SQLiteStore) ExpirePending(now time.Time) ([][]byte, error) {
	return s.expirePayloads("pending_chunks", now)
}

func (s *SQLiteStore) expirePayloads(table string, now time.Time) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.expireTable("inactive_"+table, now, nil); err != nil {
		return nil, err
	}
	var updates [][]byte
	if err := s.expireTable(table, now, &updates); err != nil {
		return nil, err
	}
	return updates, nil
}

func (s *SQLiteStore) expireTable(table string, now time.Time, updates *[][]byte) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	checkSend := "0"
	if table == "pending_chunks" || table == "inactive_pending_chunks" {
		checkSend = "(placed=0 AND persist=0)"
	}
	rows, err := tx.Query("SELECT rowid, created_at, ttl_seconds, " + checkSend + " FROM " + table + " WHERE ttl_seconds > 0")
	if err != nil {
		return err
	}
	type expiredRow struct {
		id    int64
		check bool
	}
	var expired []expiredRow
	for rows.Next() {
		var k expiredRow
		var created time.Time
		var ttl int
		if err := rows.Scan(&k.id, &created, &ttl, &k.check); err != nil {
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
		if k.check {
			data, err := expireUnconfirmed(tx, table, k.id, now)
			if err != nil {
				return err
			}
			if data != nil && updates != nil {
				*updates = append(*updates, data)
			}
		}
		if _, err := statement.Exec(k.id); err != nil {
			return err
		}
	}
	return tx.Commit()
}
