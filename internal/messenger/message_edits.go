package messenger

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

type EditMessageRequest struct {
	MessageID          string          `json:"message_id"`
	ChatID             string          `json:"chat_id,omitempty"`
	Text               *string         `json:"text,omitempty"`
	ReplyMarkup        json.RawMessage `json:"reply_markup,omitempty"`
	ExpectedRevision   *int64          `json:"expected_revision,omitempty"`
	ExpectedRevisionID string          `json:"expected_revision_id,omitempty"`
}

func (m *Messenger) EditMessage(req EditMessageRequest) (*ChatMessage, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	account := m.account()
	m.messageEditMu.Lock()
	defer m.messageEditMu.Unlock()
	if req.Text != nil && strings.HasPrefix(*req.Text, invitePrefix) {
		return nil, store.ErrInvitationInvalid
	}
	if req.MessageID == "" || (req.Text == nil && len(req.ReplyMarkup) == 0) {
		return nil, fmt.Errorf("message_id and text or reply_markup are required")
	}
	if req.ExpectedRevision == nil && req.ExpectedRevisionID != "" {
		return nil, fmt.Errorf("expected_revision_id requires expected_revision")
	}
	if req.ExpectedRevision != nil && (*req.ExpectedRevision < 0 || (*req.ExpectedRevision > 0 && req.ExpectedRevisionID == "")) {
		return nil, fmt.Errorf("invalid expected message version")
	}
	var markup *InlineKeyboardMarkup
	if len(req.ReplyMarkup) > 0 {
		if err := json.Unmarshal(req.ReplyMarkup, &markup); err != nil {
			return nil, fmt.Errorf("invalid reply_markup")
		}
		if err := markup.Validate(); err != nil {
			return nil, err
		}
	}
	for attempt := 0; attempt < 8; attempt++ {
		if err := m.ctx.Err(); err != nil {
			return nil, err
		}
		previous, err := m.store.GetMessage(req.MessageID)
		if err != nil {
			return nil, fmt.Errorf("message not found")
		}
		var msg ChatMessage
		if err := json.Unmarshal(previous, &msg); err != nil {
			return nil, err
		}
		if (msg.AuthorKey != "" && msg.AuthorKey != account.Key) || msg.From != account.Username || msg.Hidden || msg.CallbackQuery != nil || msg.GroupInvitation != nil {
			return nil, fmt.Errorf("only your own messages can be edited")
		}
		if req.ChatID != "" && req.ChatID != msg.ChatID {
			return nil, fmt.Errorf("message belongs to another chat")
		}
		if req.ExpectedRevision != nil && (*req.ExpectedRevision != msg.Revision || req.ExpectedRevisionID != msg.RevisionID) {
			return nil, store.ErrMessageConflict
		}
		if msg.Revision == math.MaxInt64 {
			return nil, fmt.Errorf("message revision exhausted")
		}
		if req.Text != nil {
			msg.Text = *req.Text
		}
		if len(req.ReplyMarkup) > 0 {
			msg.ReplyMarkup = markup
		}
		if msg.Text == "" && len(msg.Files) == 0 {
			return nil, fmt.Errorf("message text is empty")
		}
		now := time.Now().UTC()
		msg.AuthorKey, msg.Revision, msg.RevisionID, msg.EditedAt = account.Key, msg.Revision+1, uuid.NewString(), &now
		transportID := ""
		var chunks []store.PendingChunk
		if msg.ChatID != SavedMessagesChatID && msg.SendError == "" {
			peer := m.findPeerByKey(msg.ChatID)
			if peer == nil {
				if group, err := m.store.GetGroupChat(msg.ChatID); err == nil {
					peer = &muninn.Peer{ID: group.UID, Login: group.UID, EncryptionKey: group.EncPublic, SignatureKey: group.SignPublic, IsFake: true}
				}
			}
			if peer == nil {
				return nil, fmt.Errorf("recipient not found")
			}
			key, err := crypto.DecodeKey(peer.EncryptionKey)
			if err != nil {
				return nil, fmt.Errorf("invalid recipient encryption key")
			}
			rawMarkup, _ := json.Marshal(msg.ReplyMarkup)
			payload, err := json.Marshal(MessagePayload{Edit: &store.MessageEdit{MessageID: msg.MsgID, Revision: msg.Revision, RevisionID: msg.RevisionID, EditedAt: now, Text: msg.Text, ReplyMarkup: rawMarkup}})
			if err != nil {
				return nil, err
			}
			transportID = msg.RevisionID
			envelopes, err := chunk.SplitAndEncrypt(transportID, m.ID, peer.ID, payload, key, account.signPrivate)
			if err != nil {
				return nil, err
			}
			ttl := config.ChunkTTLSeconds(m.Config().ChunkTTL)
			chunks, err = m.pendingEnvelopes(envelopes, peer.Key(), now, ttl, false)
			if err != nil {
				return nil, err
			}
		}
		next, err := json.Marshal(msg)
		if err != nil {
			return nil, err
		}
		err = m.store.QueueMessageEdit(msg.MsgID, transportID, msg.ChatID, previous, next, chunks)
		if errors.Is(err, store.ErrMessageConflict) && req.ExpectedRevision == nil {
			continue
		}
		if err != nil {
			return nil, err
		}
		msg.IsEdit = true
		m.publishOutgoing(msg)
		if len(chunks) > 0 {
			m.async.trySubmit(func() { m.distributeChunks(chunks) })
		}
		return &msg, nil
	}
	return nil, store.ErrMessageConflict
}

func (m *Messenger) receiveMessageEdit(transportID, sender, chat string, edit *store.MessageEdit) error {
	account := m.account()
	if strings.HasPrefix(edit.Text, invitePrefix) || edit.MessageID == "" || edit.Revision <= 0 || edit.RevisionID != transportID || edit.EditedAt.IsZero() {
		return fmt.Errorf("invalid message edit")
	}
	if _, err := uuid.Parse(edit.RevisionID); err != nil {
		return fmt.Errorf("invalid revision id")
	}
	var markup *InlineKeyboardMarkup
	if len(edit.ReplyMarkup) == 0 || json.Unmarshal(edit.ReplyMarkup, &markup) != nil {
		return fmt.Errorf("invalid edited reply_markup")
	}
	if err := markup.Validate(); err != nil {
		return err
	}
	data, changed, err := m.store.ReceiveMessageEdit(transportID, sender, chat, account.Key, *edit)
	if err != nil {
		return err
	}
	if changed {
		var msg ChatMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			return err
		}
		msg.IsEdit = true
		m.restoreDownloadedFilePaths(&msg)
		m.publishOutgoing(msg)
	}
	return nil
}
