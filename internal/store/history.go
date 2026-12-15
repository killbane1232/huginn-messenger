package store

import (
	"encoding/json"
	"fmt"
)

type HistoryPosition struct {
	CreatedAt int64  `json:"at"`
	ID        string `json:"id"`
}

// Exclude actions before applying LIMIT. Keep corrupt payloads in the result
// so decoding reports an error instead of silently losing history.
const visibleHistory = `CASE WHEN json_valid(data) THEN
 COALESCE(json_extract(data,'$.hidden'),0) = 0 AND
 json_extract(data,'$.callback_query') IS NULL ELSE 1 END`

func (s *SQLiteStore) HistoryPage(chat string, limit int, before *HistoryPosition) ([][]byte, *HistoryPosition, error) {
	if chat == "" || limit < 1 || limit > 500 {
		return nil, nil, fmt.Errorf("invalid history page request")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	query := `SELECT data, CAST(created_at AS INTEGER), message_uid FROM messages WHERE chat_id=? AND ` + visibleHistory
	args := []any{chat}
	if before != nil {
		query += ` AND (created_at, message_uid) < (?,?)`
		args = append(args, before.CreatedAt, before.ID)
	}
	rows, err := s.db.Query(query+` ORDER BY created_at DESC, message_uid DESC LIMIT ?`, append(args, limit+1)...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	page := make([][]byte, 0, limit)
	var pos HistoryPosition
	for rows.Next() {
		if len(page) == limit {
			return page, &pos, nil
		}
		var data []byte
		if err := rows.Scan(&data, &pos.CreatedAt, &pos.ID); err != nil {
			return nil, nil, err
		}
		page = append(page, data)
	}
	return page, nil, rows.Err()
}

// One indexed seek per requested chat, in one snapshot. json_each avoids
// constructing an IN list that can exceed the SQLite variable limit.
func (s *SQLiteStore) ChatPreviews(chats []string) (map[string][]byte, error) {
	result := make(map[string][]byte, len(chats))
	if len(chats) == 0 {
		return result, nil
	}
	raw, err := json.Marshal(chats)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT c.value,m.data FROM json_each(?) c
 JOIN messages m ON m.rowid=(SELECT rowid FROM messages
 WHERE chat_id=c.value AND `+visibleHistory+`
 ORDER BY created_at DESC,message_uid DESC LIMIT 1)`, string(raw))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var data []byte
		if err := rows.Scan(&id, &data); err != nil {
			return nil, err
		}
		result[id] = data
	}
	return result, rows.Err()
}
