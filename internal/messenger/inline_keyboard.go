package messenger

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

// InlineKeyboardMarkup implements Telegram's callback-button subset.
type InlineKeyboardMarkup struct {
	InlineKeyboard [][]InlineKeyboardButton `json:"inline_keyboard"`
}

type InlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data"`
}

type ReplyParameters struct {
	MessageID string `json:"message_id"`
}

func (reply *ReplyParameters) Validate() error {
	if reply != nil && (strings.TrimSpace(reply.MessageID) == "" || !utf8.ValidString(reply.MessageID)) {
		return fmt.Errorf("reply_parameters.message_id is required")
	}
	return nil
}

// MessageOptions applies equally to text, attachments and sticker messages.
type MessageOptions struct {
	ReplyMarkup     *InlineKeyboardMarkup `json:"reply_markup,omitempty"`
	ReplyParameters *ReplyParameters      `json:"reply_parameters,omitempty"`
}

// CallbackQuery uses Telegram's data field. ButtonText is a Huginn extension;
// the sender and chat are carried by the enclosing ChatMessage.
type CallbackQuery struct {
	ID                string `json:"id"`
	Data              string `json:"data"`
	ButtonText        string `json:"button_text"`
	MessageRevision   int64  `json:"message_revision,omitempty"`
	MessageRevisionID string `json:"message_revision_id,omitempty"`
}

type CallbackRequest struct {
	MessageID          string `json:"message_id"`
	Row                int    `json:"row"`
	Column             int    `json:"column"`
	ExpectedRevision   *int64 `json:"expected_revision,omitempty"`
	ExpectedRevisionID string `json:"expected_revision_id,omitempty"`
}

func (markup *InlineKeyboardMarkup) Validate() error {
	if markup == nil {
		return nil
	}
	if markup.InlineKeyboard == nil {
		return fmt.Errorf("inline_keyboard is required")
	}
	for _, row := range markup.InlineKeyboard {
		if len(row) == 0 {
			return fmt.Errorf("inline_keyboard rows must not be empty")
		}
		for _, button := range row {
			if strings.TrimSpace(button.Text) == "" || !utf8.ValidString(button.Text) {
				return fmt.Errorf("button text is required")
			}
			if len(button.CallbackData) < 1 || len(button.CallbackData) > 64 || !utf8.ValidString(button.CallbackData) {
				return fmt.Errorf("callback_data must contain 1-64 UTF-8 bytes")
			}
		}
	}
	return nil
}

func (m *Messenger) SendMessageWithMarkup(to, text string, files []string, ttl int, markup *InlineKeyboardMarkup) error {
	_, err := m.SendMessageResult(to, text, files, ttl, markup)
	return err
}

func (m *Messenger) SendMessageResult(to, text string, files []string, ttl int, markup *InlineKeyboardMarkup) (*ChatMessage, error) {
	return m.SendMessageWithOptions(to, text, files, ttl, MessageOptions{ReplyMarkup: markup})
}

func (m *Messenger) SendMessageWithOptions(to, text string, files []string, ttl int, options MessageOptions) (*ChatMessage, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	account := m.account()
	if err := options.ReplyMarkup.Validate(); err != nil {
		return nil, err
	}
	if err := options.ReplyParameters.Validate(); err != nil {
		return nil, err
	}
	msg := ChatMessage{MsgID: uuid.NewString(), From: account.Username, ChatID: to, Text: text, Timestamp: time.Now().UTC(), ReplyMarkup: options.ReplyMarkup, ReplyParameters: options.ReplyParameters}
	return m.queueMessage(msg, files, ttl)
}

func (m *Messenger) queueMessage(msg ChatMessage, files []string, ttl int) (*ChatMessage, error) {
	outgoing, err := m.prepareOutgoingMessage(msg, files, ttl, false)
	if err != nil {
		return nil, err
	}
	if outgoing.message.SendError == "" && outgoing.message.ChatID != SavedMessagesChatID {
		m.async.trySubmit(func() { m.deliverOutgoing(outgoing) })
	}
	return &outgoing.message, nil
}

// SendCallback resolves both the recipient and button from stored history. A
// caller cannot redirect a group's callback or supply arbitrary button data.
func (m *Messenger) SendCallback(messageID string, row, column, ttl int) error {
	return m.SendCallbackRequest(CallbackRequest{MessageID: messageID, Row: row, Column: column}, ttl)
}

func (m *Messenger) SendCallbackRequest(req CallbackRequest, ttl int) error {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	account := m.account()
	messageID, row, column := req.MessageID, req.Row, req.Column
	data, err := m.store.GetMessage(messageID)
	if err != nil {
		return fmt.Errorf("message not found")
	}
	var original ChatMessage
	if err := json.Unmarshal(data, &original); err != nil {
		return fmt.Errorf("invalid message")
	}
	if req.ExpectedRevision != nil && (*req.ExpectedRevision != original.Revision || req.ExpectedRevisionID != original.RevisionID) {
		return store.ErrMessageConflict
	}
	markup := original.ReplyMarkup
	if markup == nil || markup.Validate() != nil || row < 0 || row >= len(markup.InlineKeyboard) || column < 0 || column >= len(markup.InlineKeyboard[row]) {
		return fmt.Errorf("callback button not found")
	}
	sender, err := m.store.GetMessageSender(messageID)
	if original.AuthorKey != "" {
		sender = original.AuthorKey
	}
	if err != nil || sender == account.Key || (original.AuthorKey == "" && original.From == account.Username) || original.ChatID == SavedMessagesChatID || original.SendError != "" {
		return fmt.Errorf("cannot press a button on an outgoing message")
	}
	if m.findPeerByKey(sender) == nil {
		return fmt.Errorf("button sender not found")
	}
	button := markup.InlineKeyboard[row][column]
	id := uuid.NewString()
	_, err = m.queueMessage(ChatMessage{
		MsgID: id, From: account.Username, ChatID: sender, Timestamp: time.Now().UTC(), Hidden: true,
		ReplyParameters: &ReplyParameters{MessageID: messageID},
		CallbackQuery:   &CallbackQuery{ID: id, Data: button.CallbackData, ButtonText: button.Text, MessageRevision: original.Revision, MessageRevisionID: original.RevisionID},
	}, nil, ttl)
	return err
}
