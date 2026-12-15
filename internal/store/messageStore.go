package store

import (
	"database/sql"
	"fmt"
	"time"
)

func (s *SQLiteStore) GetMessage(msgID string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var data []byte
	err := s.db.QueryRow(`SELECT data FROM messages WHERE message_uid = ?`, msgID).Scan(&data)
	return data, err
}

func (s *SQLiteStore) DeleteOutgoingFailure(msgID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`INSERT OR IGNORE INTO deleted_messages (message_uid)
		SELECT message_uid FROM messages WHERE message_uid = ?
		AND json_valid(data) AND json_extract(data, '$.send_error') != ''`, msgID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return fmt.Errorf("failed message no longer exists")
	}
	if _, err := tx.Exec(`DELETE FROM messages WHERE message_uid = ?`, msgID); err != nil {
		return err
	}
	return tx.Commit()
}

const messageHistorySelect = `
		SELECT data
		FROM (
			SELECT message_uid, data, created_at
			FROM messages
			WHERE chat_id = ?
			AND CASE WHEN json_valid(data) THEN COALESCE(json_extract(data, '$.hidden'), 0) = 0 ELSE 1 END
		)`

func messageHistoryArgs(peerID string) []any {
	return []any{
		peerID,
	}
}

func (s *SQLiteStore) SaveMessage(msg_uid string, login string, senderLogin string, chatID string, data []byte, created_at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.saveMessage(tx, msg_uid, login, senderLogin, chatID, data, created_at); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStore) saveMessage(tx *sql.Tx, msg_uid, login, senderLogin, chatID string, data []byte, created_at time.Time) error {
	result, err := tx.Exec(`
		INSERT INTO messages (message_uid, login, sender_login, chat_id, data, created_at, state_updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		msg_uid, login, senderLogin, chatID, data, created_at.UnixMicro(), time.Now().UTC().UnixMicro())
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count == 0 {
		return ErrDeletedMessage
	}
	if err != nil {
		return err
	}
	if _, _, err := applyPendingMessageEdits(tx, msg_uid, ""); err != nil {
		return err
	}
	// Only newly received messages enter the alert inbox. History imports and
	// outgoing messages use their own transactions and do not replay alerts.
	if _, err := tx.Exec(`INSERT OR IGNORE INTO notification_inbox(message_uid)
		SELECT message_uid FROM messages WHERE message_uid = ?
		AND CASE WHEN json_valid(data) THEN
		  COALESCE(json_extract(data, '$.hidden'), 0) = 0 AND json_extract(data, '$.callback_query') IS NULL
 AND COALESCE(json_extract(data, '$.send_error'), '') = ''
		ELSE 1 END`, msg_uid); err != nil {
		return err
	}
	if err := s.enqueueBotMessage(tx, msg_uid, false); err != nil {
		return err
	}
	return nil
}

func (s *SQLiteStore) GetMessages(peerID string) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(messageHistorySelect+`
		ORDER BY created_at ASC, message_uid ASC`,
		messageHistoryArgs(peerID)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result [][]byte
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		result = append(result, data)
	}
	return result, rows.Err()
}

func (s *SQLiteStore) GetMessagesDesc(peerID string, limit, offset int) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	args := append(messageHistoryArgs(peerID), limit, offset)
	rows, err := s.db.Query(messageHistorySelect+`
		ORDER BY created_at DESC, message_uid DESC
		LIMIT ? OFFSET ?`,
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result [][]byte
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		result = append(result, data)
	}
	return result, rows.Err()
}

func (s *SQLiteStore) FindMessageById(msgID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found bool
	err := s.db.QueryRow(`SELECT EXISTS (
		SELECT message_uid FROM messages WHERE message_uid = ?
		UNION ALL SELECT message_uid FROM deleted_messages WHERE message_uid = ?
 UNION ALL SELECT transport_id FROM message_transport_receipts WHERE transport_id = ?
	)`, msgID, msgID, msgID).Scan(&found)
	return found, err
}

// GetMessageSender returns the authenticated sender key of a received message.
func (s *SQLiteStore) GetMessageSender(msgID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var sender string
	err := s.db.QueryRow(`SELECT login FROM messages WHERE message_uid = ?`, msgID).Scan(&sender)
	return sender, err
}
