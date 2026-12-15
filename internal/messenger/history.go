package messenger

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

var ErrInvalidHistoryCursor = errors.New("invalid history cursor")

type HistoryPage struct {
	Messages   []ChatMessage `json:"messages"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

type historyCursor struct {
	Chat string `json:"chat"`
	store.HistoryPosition
}

func (m *Messenger) ReadHistoryPage(chat string, limit int, before string) (HistoryPage, error) {
	var pos *store.HistoryPosition
	if before != "" {
		var cur historyCursor
		raw, err := base64.RawURLEncoding.DecodeString(before)
		if err != nil || json.Unmarshal(raw, &cur) != nil || cur.Chat != chat || cur.ID == "" {
			return HistoryPage{}, ErrInvalidHistoryCursor
		}
		pos = &cur.HistoryPosition
	}
	rows, next, err := m.store.HistoryPage(chat, limit, pos)
	if err != nil {
		return HistoryPage{}, fmt.Errorf("read history page: %w", err)
	}
	msgs, err := m.decodeHistory(rows, nil)
	if err != nil {
		return HistoryPage{}, err
	}
	page := HistoryPage{Messages: msgs}
	if next != nil {
		data, err := json.Marshal(historyCursor{chat, *next})
		if err != nil {
			return HistoryPage{}, err
		}
		page.NextCursor = base64.RawURLEncoding.EncodeToString(data)
	}
	return page, nil
}

func (m *Messenger) ReadPreviews(ids []string) (map[string]ChatMessage, error) {
	rows, err := m.store.ChatPreviews(ids)
	if err != nil {
		return nil, fmt.Errorf("read previews: %w", err)
	}
	previews := make(map[string]ChatMessage, len(rows))
	for id, data := range rows {
		msg, err := decodeHistoryMessage(data)
		if err != nil {
			return nil, err
		}
		previews[id] = msg
	}
	return previews, nil
}

func decodeHistoryMessage(data []byte) (ChatMessage, error) {
	var msg ChatMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return msg, fmt.Errorf("decode message: %w", err)
	}
	if msg.MsgID == "" {
		return msg, fmt.Errorf("stored message has no ID")
	}
	return msg, nil
}

func (m *Messenger) decodeHistory(rows [][]byte, err error) ([]ChatMessage, error) {
	if err != nil {
		return nil, fmt.Errorf("read messages: %w", err)
	}
	msgs := make([]ChatMessage, 0, len(rows))
	for _, data := range rows {
		msg, err := decodeHistoryMessage(data)
		if err != nil {
			return nil, err
		}
		m.restoreDownloadedFilePaths(&msg)
		msgs = append(msgs, msg)
	}
	return msgs, nil
}
func (m *Messenger) ReadMessages(chat string) ([]ChatMessage, error) {
	return m.decodeHistory(m.store.GetMessages(chat))
}
func (m *Messenger) ReadMessagesDesc(chat string, limit, offset int) ([]ChatMessage, error) {
	return m.decodeHistory(m.store.GetMessagesDesc(chat, limit, offset))
}
