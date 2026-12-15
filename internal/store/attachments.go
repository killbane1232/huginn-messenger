package store

import (
	"database/sql"
	"time"
)

// Read only messages that have a resumable attachment. Keyset paging keeps
// startup bounded even for a long chat history. Completed files need no I/O.
func (s *SQLiteStore) IncompleteAttachments(after string, limit int) ([]ReplicatedMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT DISTINCT a.message_uid, m.login, m.data
 FROM attachment_refs a JOIN messages m USING(message_uid)
 LEFT JOIN file_downloads d USING(file_id)
 WHERE a.message_uid > ? AND a.original_path = '' AND a.total_chunks > 0
 AND d.completed_at IS NULL AND d.cancelled_at IS NULL AND d.stopped_at IS NULL
 ORDER BY a.message_uid LIMIT ?`, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []ReplicatedMessage
	for rows.Next() {
		var r ReplicatedMessage
		if err := rows.Scan(&r.MessageUID, &r.Login, &r.Data); err != nil {
			return nil, err
		}
		batch = append(batch, r)
	}
	return batch, rows.Err()
}

func (s *SQLiteStore) AttachmentMessage(id string) (ReplicatedMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var r ReplicatedMessage
	err := s.db.QueryRow(`SELECT m.message_uid,m.login,m.data FROM attachment_refs a JOIN messages m USING(message_uid)
 WHERE a.file_id = ? AND a.original_path = '' AND a.total_chunks > 0 LIMIT 1`, id).Scan(&r.MessageUID, &r.Login, &r.Data)
	return r, err
}

func (s *SQLiteStore) RestartFileDownload(id string, now time.Time, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`INSERT INTO file_downloads(file_id,filename,total_chunks,first_seen_at,expires_at)
 SELECT file_id,filename,total_chunks,?,? FROM attachment_refs
 WHERE file_id=? AND original_path='' AND total_chunks>0 LIMIT 1
 ON CONFLICT(file_id) DO UPDATE SET first_seen_at=excluded.first_seen_at, expires_at=excluded.expires_at,
 cancelled_at=NULL,stopped_at=NULL,completed_at=NULL,local_path='',filename=excluded.filename,total_chunks=excluded.total_chunks`,
		now.Unix(), now.Add(ttl).Unix(), id)
	if err != nil {
		return err
	}
	if count, err := result.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		return sql.ErrNoRows
	}
	if _, err = tx.Exec("DELETE FROM download_details WHERE file_id=?", id); err != nil {
		return err
	}
	return tx.Commit()
}

// A corrupt payload can be fetched again twice. A local I/O error keeps the
// valid encrypted data so that retrying after freeing disk space is cheap.
func (s *SQLiteStore) FailDownload(id, reason string, corrupt bool, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var attempts int
	err = tx.QueryRow(`INSERT INTO download_details(file_id,failure,attempts)
 SELECT file_id,?,1 FROM file_downloads WHERE file_id=? AND cancelled_at IS NULL AND completed_at IS NULL
 ON CONFLICT(file_id) DO UPDATE SET failure=excluded.failure,attempts=download_details.attempts+1
 RETURNING attempts`, reason, id).Scan(&attempts)
	if err != nil {
		return false, err
	}
	retry := corrupt && attempts <= 2
	if corrupt {
		if _, err = tx.Exec("DELETE FROM chunks WHERE file_id = ?", id); err != nil {
			return false, err
		}
	}
	if !retry {
		if _, err = tx.Exec("UPDATE file_downloads SET stopped_at = ? WHERE file_id=?", now.Unix(), id); err != nil {
			return false, err
		}
	}
	return retry, tx.Commit()
}

func (s *SQLiteStore) HasFileChunks(id string, total int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow("SELECT COUNT(*) FROM chunks WHERE file_id=? AND chunk_index>=0 AND chunk_index<?", id, total).Scan(&n)
	return err == nil && n == total
}
