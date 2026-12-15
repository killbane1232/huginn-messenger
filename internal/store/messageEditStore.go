package store

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

var ErrMessageConflict = errors.New("message was changed; reload its latest version")

// MessageEdit is a full snapshot of editable fields, not a patch. Revisions are
// Lamport counters; RevisionID deterministically breaks ties between devices.
type MessageEdit struct {
	MessageID   string          `json:"message_id"`
	Revision    int64           `json:"revision"`
	RevisionID  string          `json:"revision_id"`
	EditedAt    time.Time       `json:"edited_at"`
	Text        string          `json:"text"`
	ReplyMarkup json.RawMessage `json:"reply_markup"`
}

func messageVersion(data []byte) (int64, string) {
	var v struct {
		Revision int64  `json:"revision"`
		ID       string `json:"revision_id"`
	}
	_ = json.Unmarshal(data, &v)
	return v.Revision, v.ID
}

func newerMessage(incoming, current []byte) bool {
	a, aid := messageVersion(incoming)
	b, bid := messageVersion(current)
	return a > b || (a == b && aid > bid)
}

// Merge only editable fields. Attachment paths, creation time, author and chat
// belong to the original row and must never be replaced by an edit or replica.
func mergeMessageEdit(current, incoming []byte) ([]byte, error) {
	var old, next map[string]json.RawMessage
	if err := json.Unmarshal(current, &old); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(incoming, &next); err != nil {
		return nil, err
	}
	if old == nil || next == nil {
		return nil, fmt.Errorf("invalid message edit")
	}
	for _, key := range []string{"text", "reply_markup", "revision", "revision_id", "edited_at"} {
		if value, ok := next[key]; ok {
			old[key] = value
		} else {
			delete(old, key)
		}
	}
	return json.Marshal(old)
}

func applyPendingMessageEdits(tx *sql.Tx, id, localKey string) ([]byte, bool, error) {
	var data []byte
	var login, sender, chat string
	err := tx.QueryRow(`SELECT data, login, sender_login, chat_id FROM messages WHERE message_uid = ?`, id).Scan(&data, &login, &sender, &chat)
	if err != nil {
		return nil, false, err
	}
	var metadata struct {
		Author     string          `json:"author_key"`
		Callback   json.RawMessage `json:"callback_query"`
		Invitation json.RawMessage `json:"group_invitation"`
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		return data, false, nil
	}
	author := metadata.Author
	if author == "" {
		author = login
		if localKey != "" && sender == strings.SplitN(localKey, ":", 2)[0] {
			author = localKey
		}
	}
	var edit []byte
	err = tx.QueryRow(`SELECT data FROM pending_message_edits WHERE message_id = ? AND author_key = ? AND chat_id = ?`, id, author, chat).Scan(&edit)
	if err != nil && err != sql.ErrNoRows {
		return nil, false, err
	}
	changed := err == nil && len(metadata.Callback) == 0 && len(metadata.Invitation) == 0 && newerMessage(edit, data)
	if changed {
		data, err = mergeMessageEdit(data, edit)
		if err != nil {
			return nil, false, err
		}
		if _, err := tx.Exec(`UPDATE messages SET data = ?, state_updated_at = ? WHERE message_uid = ?`, data, time.Now().UTC().UnixMicro(), id); err != nil {
			return nil, false, err
		}
	}
	// Once the original is known, mismatched author/chat candidates are invalid.
	if _, err := tx.Exec(`DELETE FROM pending_message_edits WHERE message_id = ?`, id); err != nil {
		return nil, false, err
	}
	return data, changed, nil
}

// ReceiveMessageEdit commits a receipt even for a stale/unauthorized edit. An
// early edit remains pending and can never create an unauthenticated message.
func (s *SQLiteStore) ReceiveMessageEdit(transportID, author, chat, localKey string, edit MessageEdit) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	data, err := json.Marshal(edit)
	if err != nil {
		return nil, false, err
	}
	var previous []byte
	err = tx.QueryRow(`SELECT data FROM pending_message_edits WHERE message_id = ? AND author_key = ? AND chat_id = ?`, edit.MessageID, author, chat).Scan(&previous)
	if err != nil && err != sql.ErrNoRows {
		return nil, false, err
	}
	if err == sql.ErrNoRows || newerMessage(data, previous) {
		_, err = tx.Exec(`INSERT INTO pending_message_edits (message_id, author_key, chat_id, data)
   SELECT ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM deleted_messages WHERE message_uid = ?)
   ON CONFLICT(message_id, author_key, chat_id) DO UPDATE SET data = excluded.data`, edit.MessageID, author, chat, data, edit.MessageID)
		if err != nil {
			return nil, false, err
		}
	}
	final, changed, err := applyPendingMessageEdits(tx, edit.MessageID, localKey)
	if err != nil && err != sql.ErrNoRows {
		return nil, false, err
	}
	if _, err := tx.Exec(`INSERT OR IGNORE INTO message_transport_receipts(transport_id) VALUES (?)`, transportID); err != nil {
		return nil, false, err
	}
	if changed {
		if err := s.enqueueBotMessage(tx, edit.MessageID, true); err != nil {
			return nil, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	return final, changed, nil
}

// QueueMessageEdit atomically replaces the visible row and persists the new
// transport payload. Concurrent changes cause a conflict rather than data loss.
func (s *SQLiteStore) QueueMessageEdit(id, transportID, chat string, previous, next []byte, chunks []PendingChunk) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`UPDATE messages SET data = ?, state_updated_at = ? WHERE message_uid = ? AND CAST(data AS BLOB) = ?`, next, time.Now().UTC().UnixMicro(), id, previous)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrMessageConflict
	}
	if err := queueMessageChunks(tx, chat, chunks); err != nil {
		return err
	}
	if transportID != "" {
		if _, err := tx.Exec(`INSERT INTO message_transport_receipts(transport_id) VALUES (?)`, transportID); err != nil {
			return err
		}
	}
	if err := s.enqueueBotMessage(tx, id, true); err != nil {
		return err
	}
	return tx.Commit()
}

func importReplicatedMessage(tx *sql.Tx, message ReplicatedMessage, importedAt int64) (ReplicatedMessage, bool, error) {
	if safe := redactLegacyInvitation(message.Data); safe != nil {
		message.Data = safe
	}
	var current []byte
	var login, sender, chat string
	err := tx.QueryRow(`SELECT data, login, sender_login, chat_id FROM messages WHERE message_uid = ?`, message.MessageUID).Scan(&current, &login, &sender, &chat)
	if err != nil && err != sql.ErrNoRows {
		return message, false, err
	}
	if err == nil {
		if login != message.Login || sender != message.SenderLogin || chat != message.ChatID {
			return message, false, nil
		}
		if bytes.Contains(current, []byte(`"group_invitation"`)) {
			return importInvitationDecision(tx, current, message)
		}
		if !newerMessage(message.Data, current) {
			return message, false, nil
		}
		message.Data, err = mergeMessageEdit(current, message.Data)
		if err != nil {
			return message, false, err
		}
		message.Updated = true
		_, err = tx.Exec(`UPDATE messages SET data = ?, state_updated_at = ? WHERE message_uid = ?`, message.Data, importedAt, message.MessageUID)
		return message, err == nil, err
	}
	result, err := tx.Exec(`INSERT INTO messages(message_uid, login, sender_login, chat_id, data, created_at, state_updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`, message.MessageUID, message.Login, message.SenderLogin, message.ChatID, message.Data, message.CreatedAt, importedAt)
	if err != nil {
		return message, false, err
	}
	count, err := result.RowsAffected()
	if err != nil || count == 0 {
		return message, false, err
	}
	data, _, err := applyPendingMessageEdits(tx, message.MessageUID, "")
	if err != nil {
		return message, false, err
	}
	message.Data = data
	return message, true, nil
}
