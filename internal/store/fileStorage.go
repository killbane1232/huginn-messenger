package store

import (
	"database/sql"
	"fmt"
	"time"
)

// A detached download is retained only when the last chat reference was
// explicitly deleted. Relay-only data never appears in this list.
const personalFilesCTE = `WITH personal_files AS (
 SELECT file_id,filename,total_chunks,original_path,1 AS referenced FROM attachment_refs
 UNION ALL
 SELECT d.file_id,d.filename,d.total_chunks,'',0 FROM download_details x JOIN file_downloads d USING(file_id)
 WHERE x.detached=1 AND (d.local_path!='' OR EXISTS (SELECT 1 FROM chunks c WHERE c.file_id=d.file_id))
)`

type FileStorage struct {
	Status         string `json:"status"`
	CanDelete      bool   `json:"can_delete"`
	CanRetry       bool   `json:"can_retry"`
	TotalChunks    int    `json:"total_chunks"`
	ReceivedChunks int    `json:"received_chunks"`
	OriginalPath   string `json:"-"`
	Fingerprint    string `json:"-"`
	Digest         string `json:"-"`
	Failure        string `json:"failure,omitempty"`
	Referenced     bool   `json:"referenced"`
	FileID         string `json:"file_id"`
	Filename       string `json:"filename"`
	ChunkCount     int64  `json:"chunk_count"`
	ChunkBytes     int64  `json:"chunk_bytes"`
	LocalPath      string `json:"local_path"`
	DownloadBytes  int64  `json:"download_bytes"`
}

func (s *SQLiteStore) ListPersonalFileStorage() ([]FileStorage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(personalFilesCTE+`
 SELECT p.file_id, COALESCE(MAX(p.filename), ''),
 (SELECT COUNT(*) FROM (SELECT chunk_index FROM chunks WHERE file_id = p.file_id UNION SELECT chunk_index FROM pending_chunks WHERE file_id = p.file_id)),
 COALESCE((SELECT SUM(length(data)) FROM chunks WHERE file_id = p.file_id), 0) + COALESCE((SELECT SUM(length(data)) FROM pending_chunks WHERE file_id = p.file_id), 0),
 COALESCE(d.local_path,''),MAX(p.original_path), MAX(p.total_chunks),MAX(p.referenced),
 (SELECT COUNT(*) FROM chunks c WHERE c.file_id=p.file_id AND c.chunk_index>=0 AND c.chunk_index<d.total_chunks),
 COALESCE(x.fingerprint,''),COALESCE(x.digest,''),COALESCE(x.failure,''),
 CASE WHEN d.completed_at IS NOT NULL THEN 'ready'
 WHEN x.removed=1 THEN 'deleted'
 WHEN d.cancelled_at IS NOT NULL THEN 'cancelled'
 WHEN d.stopped_at IS NOT NULL AND x.failure!='' THEN 'failed'
 WHEN d.stopped_at IS NOT NULL OR (d.expires_at<=? AND NOT EXISTS (SELECT 1 FROM saved_message_files f WHERE f.file_id=p.file_id)) THEN 'expired'
 WHEN d.file_id IS NULL THEN 'unavailable'
 ELSE 'downloading' END
 FROM personal_files p LEFT JOIN file_downloads d USING(file_id)
 LEFT JOIN download_details x USING(file_id)
 GROUP BY p.file_id ORDER BY MAX(p.filename), p.file_id`, time.Now().Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]FileStorage, 0)
	for rows.Next() {
		var item FileStorage
		if err := rows.Scan(&item.FileID, &item.Filename, &item.ChunkCount, &item.ChunkBytes, &item.LocalPath, &item.OriginalPath, &item.TotalChunks, &item.Referenced, &item.ReceivedChunks,
			&item.Fingerprint, &item.Digest, &item.Failure, &item.Status); err != nil {
			return nil, err
		}
		if item.Status == "downloading" && item.TotalChunks > 0 && item.TotalChunks == item.ReceivedChunks {
			item.Status = "verifying"
		}
		if item.Status != "failed" {
			item.Failure = ""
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
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	if _, err = tx.Exec(`UPDATE file_downloads SET local_path='',completed_at=NULL,cancelled_at=?,stopped_at=? WHERE file_id=?`, now, now, id); err != nil {
		return err
	}
	if _, err = tx.Exec(`UPDATE download_details SET removed=1,fingerprint='',digest='' WHERE file_id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}
