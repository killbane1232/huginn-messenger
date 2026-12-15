package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

var ErrBotCursor = errors.New("update cursor conflict")

// EnableBotUpdates runs before network workers start. Only an explicitly
// enabled client queues events. History imports never replay old commands.
func (s *SQLiteStore) EnableBotUpdates(signingKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.botOwner = signingKey
}

type BotEvent struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type BotStatus struct {
	Connected     bool   `json:"connected"`
	QueueDepth    int64  `json:"queue_depth"`
	LastPollAgeMS *int64 `json:"last_poll_age_ms"`
}

type BotUpdate struct {
	Status *BotStatus `json:"status,omitempty"`
	Cursor int64      `json:"cursor"`
	ID     int64      `json:"update_id,omitempty"`
	Event  *BotEvent  `json:"event"`
}

type BotRequest struct {
	Action   string `json:"action"`
	Consumer string `json:"consumer"`
	Cursor   *int64 `json:"cursor,omitempty"`
	ID       int64  `json:"update_id,omitempty"`
}

// Read the final version in the same transaction, after applying early edits.
// Each event is a snapshot so a later edit cannot change an unacknowledged one.
func (s *SQLiteStore) enqueueBotMessage(tx *sql.Tx, id string, edited bool) error {
	if s.botOwner == "" {
		return nil
	}
	kind := "message"
	if edited {
		kind = "message_edited"
	}
	_, err := tx.Exec(`INSERT INTO bot_updates(owner,kind,data)
        SELECT ?, ?, data FROM messages WHERE message_uid=?
        AND COALESCE(json_extract(data,'$.hidden'),0)=0`, s.botOwner, kind, id)
	return err
}

func (s *SQLiteStore) enqueueBotFile(tx *sql.Tx, id string) error {
	if s.botOwner == "" {
		return nil
	}
	_, err := tx.Exec(`INSERT INTO bot_updates(owner,kind,data)
        SELECT ?, 'file_ready', json_object('file_id', d.file_id, 'file_path', d.local_path,
            'filename', a.filename, 'sender_id', COALESCE(NULLIF(json_extract(m.data,'$.author_key'),''),m.login))
        FROM file_downloads d JOIN attachment_refs a USING(file_id)
        JOIN messages m USING(message_uid) WHERE d.file_id=? LIMIT 1`, s.botOwner, id)
	return err
}

// State notifications are replaceable snapshots. Keep any version already
// offered to a reader unchanged until that reader acknowledges it.
func (s *SQLiteStore) StoreBotSnapshot(kind string, data json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.botOwner == "" || (kind != "peers" && kind != "muninn_connection") || !json.Valid(data) {
		return fmt.Errorf("invalid bot snapshot")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM bot_updates WHERE owner=? AND kind=?
        AND kind IN ('peers','muninn_connection')
        AND id NOT IN (SELECT offered FROM bot_consumers WHERE owner=? AND offered>acknowledged)`,
		s.botOwner, kind, s.botOwner); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO bot_updates(owner,kind,data) VALUES(?,?,?)", s.botOwner, kind, []byte(data)); err != nil {
		return err
	}
	return tx.Commit()
}

// BotUpdate runs one non-blocking operation. The HTTP client owns its wait
// and can cancel it without leaving a blocked native call or advancing a cursor.
func (s *SQLiteStore) BotUpdate(req BotRequest) (BotUpdate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var result BotUpdate
	if s.botOwner == "" || len(req.Consumer) == 0 || len(req.Consumer) > 64 {
		return result, fmt.Errorf("invalid bot consumer")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	owner := s.botOwner
	var offered int64
	err = tx.QueryRow("SELECT acknowledged, offered FROM bot_consumers WHERE owner=? AND name=?", owner, req.Consumer).Scan(&result.Cursor, &offered)
	if err == sql.ErrNoRows {
		if req.Action != "poll" {
			return result, ErrBotCursor
		}
		_, err = tx.Exec("INSERT INTO bot_consumers(owner,name) VALUES(?,?)", owner, req.Consumer)
	}
	if err != nil {
		return result, err
	}
	if req.Cursor != nil && *req.Cursor != result.Cursor {
		return result, ErrBotCursor
	}
	switch req.Action {
	case "poll":
		var event BotEvent
		var data []byte
		err = tx.QueryRow(`SELECT id,kind,data FROM bot_updates
            WHERE owner=? AND id>? ORDER BY id LIMIT 1`, owner, result.Cursor).Scan(&result.ID, &event.Type, &data)
		if err == nil {
			event.Data = data
			result.Event = &event
			if result.ID != offered {
				_, err = tx.Exec("UPDATE bot_consumers SET offered=? WHERE owner=? AND name=?", result.ID, owner, req.Consumer)
			}
		} else if err == sql.ErrNoRows {
			err = nil
		}
	case "ack":
		if req.ID <= 0 || (req.ID != offered && req.ID != result.Cursor) {
			return result, ErrBotCursor
		}
		if req.ID != result.Cursor {
			result.Cursor = req.ID
			_, err = tx.Exec("UPDATE bot_consumers SET acknowledged=? WHERE owner=? AND name=?", req.ID, owner, req.Consumer)
		}
	case "unsubscribe":
		_, err = tx.Exec("DELETE FROM bot_consumers WHERE owner=? AND name=?", owner, req.Consumer)
	default:
		return result, fmt.Errorf("invalid bot update operation")
	}
	if err != nil {
		return result, err
	}
	if req.Action != "poll" {
		// With no remaining readers the minimum is NULL. Keep the unconsumed
		// backlog for the next subscriber, just as on the first startup.
		if _, err := tx.Exec(`DELETE FROM bot_updates WHERE owner=? AND id <=
            (SELECT min(acknowledged) FROM bot_consumers WHERE owner=?)`, owner, owner); err != nil {
			return result, err
		}
	}
	return result, tx.Commit()
}

// BotQueueDepth counts retained events without creating a subscription, offering
// an event, or changing the acknowledgement of an existing reader.
func (s *SQLiteStore) BotQueueDepth() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.botOwner == "" {
		return 0, errors.New("bot updates are not enabled")
	}
	var count int64
	err := s.db.QueryRow("SELECT count(*) FROM bot_updates WHERE owner=?", s.botOwner).Scan(&count)
	return count, err
}
