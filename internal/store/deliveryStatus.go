package store

import (
	"database/sql"
	"time"
)

// RecordPlacement only accepts the actual payload the holder acknowledged.
// A delayed ACK for an expired attempt cannot confirm a later manual retry.
func (s *SQLiteStore) RecordPlacement(batch []PendingChunk, placed bool) ([]byte, error) {
	if len(batch) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	first := batch[0]
	if placed {
		for _, part := range batch {
			if _, err := tx.Exec("UPDATE pending_chunks SET placed=1 WHERE file_id=? AND chunk_index=? AND hash=?", part.FileID, part.ChunkIndex, part.Hash); err != nil {
				return nil, err
			}
		}
	}
	var data []byte
	if !first.Persist {
		status, prior := "registered", "queued"
		if placed {
			status, prior = "placed", "registered"
		}
		err = tx.QueryRow(`UPDATE messages SET data=CAST(json_set(data,'$.delivery_status',?,
 '$.delivery_updated_at',MAX(?,coalesce(json_extract(data,'$.delivery_updated_at'),0)+1)) AS BLOB)
 WHERE message_uid=? AND json_valid(data)
 AND COALESCE(json_extract(data,'$.delivery_status'),'queued') IN ('queued',?)
 AND EXISTS(SELECT 1 FROM pending_chunks WHERE file_id=messages.message_uid AND chunk_index=? AND hash=?)
 AND (?=0 OR NOT EXISTS(SELECT 1 FROM pending_chunks WHERE file_id=messages.message_uid AND placed=0))
 RETURNING data`, status, time.Now().UnixMicro(), first.FileID, prior, first.ChunkIndex, first.Hash, placed).Scan(&data)
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
	}
	return data, tx.Commit()
}

// Expiration describes missing storage confirmation, never proof that direct
// delivery failed. It is local metadata, not a new message revision.
func expireUnconfirmed(tx *sql.Tx, table string, rowID int64, now time.Time) ([]byte, error) {
	messages, owner := "messages", ""
	if table == "inactive_pending_chunks" {
		messages = "inactive_messages"
		owner = " AND account=(SELECT account FROM inactive_pending_chunks WHERE rowid=?2)"
	}
	var data []byte
	err := tx.QueryRow(`UPDATE `+messages+` SET data=CAST(json_set(data,
 '$.delivery_status','expired_unconfirmed','$.send_error','delivery_unconfirmed',
 '$.delivery_updated_at',MAX(?,coalesce(json_extract(data,'$.delivery_updated_at'),0)+1)) AS BLOB)
 WHERE message_uid=(SELECT p.file_id FROM `+table+` p WHERE p.rowid=?2 AND p.persist=0 AND p.placed=0)`+owner+`
 AND json_valid(data) AND COALESCE(json_extract(data,'$.delivery_status'),'queued') IN ('queued','registered')
 AND COALESCE(json_extract(data,'$.send_error'),'')='' RETURNING data`, now.UnixMicro(), rowID).Scan(&data)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return data, err
}
