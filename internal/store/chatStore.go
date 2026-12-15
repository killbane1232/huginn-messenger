package store

import (
	"errors"
	"strings"
	"time"
)

var ErrDeletedMessage = errors.New("message was deleted locally")

// DeleteChat clears local history but preserves peer/group keys and pending
// deliveries. Tombstones prevent another device or the server replaying history.
func (s *SQLiteStore) DeleteChat(chatID string) error {
	_, err := s.DeleteChatWithDownloads(chatID)
	return err
}

func (s *SQLiteStore) DeleteChatWithDownloads(chatID string) ([]string, error) {
	if strings.TrimSpace(chatID) == "" {
		return nil, errors.New("chat id is empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT OR IGNORE INTO deleted_messages (message_uid)
		SELECT message_uid FROM messages WHERE chat_id = ?`, chatID); err != nil {
		return nil, err
	}
	// Do not cancel downloads shared with another chat or outgoing files.
	rows, err := tx.Query(`SELECT DISTINCT a.file_id FROM attachment_refs a JOIN messages m USING(message_uid)
 WHERE m.chat_id=? AND a.original_path='' AND NOT EXISTS (
 SELECT 1 FROM attachment_refs b JOIN messages n USING(message_uid) WHERE b.file_id=a.file_id AND n.chat_id<>?)`, chatID, chatID)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	now := time.Now().Unix()
	for _, id := range ids {
		// Also guard a worker that was queued but has not started yet.
		if _, err = tx.Exec(`INSERT INTO file_downloads(file_id,filename,total_chunks,first_seen_at,expires_at,stopped_at,cancelled_at)
 SELECT file_id,filename,total_chunks,?,?,?,? FROM attachment_refs WHERE file_id=? LIMIT 1
 ON CONFLICT(file_id) DO UPDATE SET stopped_at=?,cancelled_at=? WHERE completed_at IS NULL`, now, now, now, now, id, now, now); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`INSERT INTO download_details(file_id,detached) VALUES(?,1)
 ON CONFLICT(file_id) DO UPDATE SET detached=1`, id); err != nil {
			return nil, err
		}
	}
	if _, err := tx.Exec(`DELETE FROM messages WHERE chat_id = ?`, chatID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`INSERT OR IGNORE INTO hidden_chats (chat_id) VALUES (?)`, chatID); err != nil {
		return nil, err
	}
	return ids, tx.Commit()
}

func (s *SQLiteStore) GetHiddenChatIDs() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT chat_id FROM hidden_chats ORDER BY chat_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
