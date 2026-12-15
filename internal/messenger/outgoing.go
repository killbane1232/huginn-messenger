package messenger

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

type outgoingMessage struct {
	message ChatMessage
	peer    muninn.Peer
	chunks  []store.PendingChunk
}

func (m *Messenger) prepareOutgoing(to, text string, filePaths []string, ttl int) (*outgoingMessage, error) {
	account := m.account()
	msg := ChatMessage{MsgID: uuid.NewString(), From: account.Username, ChatID: to, Text: text, Timestamp: time.Now().UTC()}
	return m.prepareOutgoingMessage(msg, filePaths, ttl, false)
}

func (m *Messenger) prepareOutgoingMessage(message ChatMessage, filePaths []string, ttl int, retry bool) (*outgoingMessage, error) {
	account := m.account()
	message.AuthorKey = account.Key
	if err := m.ctx.Err(); err != nil {
		return nil, err
	}
	if message.GroupInvitation == nil && strings.HasPrefix(message.Text, invitePrefix) {
		return nil, store.ErrInvitationInvalid
	}
	if message.ChatID == SavedMessagesChatID {
		return m.prepareSavedMessage(message, filePaths)
	}
	if ttl < 0 {
		return nil, fmt.Errorf("TTL must not be negative")
	}
	if ttl == 0 {
		ttl = config.ChunkTTLSeconds(m.Config().ChunkTTL)
	}
	peer := m.findPeerByKey(message.ChatID)
	if peer == nil {
		if group, err := m.store.GetGroupChat(message.ChatID); err == nil {
			peer = &muninn.Peer{ID: group.UID, Login: group.UID, EncryptionKey: group.EncPublic, SignatureKey: group.SignPublic, IsFake: true}
		}
	}
	if peer == nil {
		if retry {
			return nil, fmt.Errorf("recipient not found")
		}
		message.SendError, message.TTLSeconds = "recipient not found", ttl
		for _, path := range filePaths {
			message.Files = append(message.Files, FileMeta{FileID: uuid.NewString(), Filename: filepath.Base(path), FilePath: path})
		}
		data, err := json.Marshal(message)
		if err != nil {
			return nil, err
		}
		if err := m.store.SaveMessage(message.MsgID, message.ChatID, message.From, message.ChatID, data, message.Timestamp); err != nil {
			return nil, fmt.Errorf("save failed message: %w", err)
		}
		m.publishOutgoing(message)
		return &outgoingMessage{message: message}, nil
	}
	recipientKey, err := crypto.DecodeKey(peer.EncryptionKey)
	if err != nil {
		return nil, fmt.Errorf("invalid recipient encryption key")
	}
	sentAt := message.Timestamp
	queuedAt := time.Now().UTC()
	message.Files, message.SendError, message.TTLSeconds = nil, "", ttl
	message.DeliveryStatus = "queued"
	message.DeliveryUpdatedAt = max(queuedAt.UnixMicro(), message.DeliveryUpdatedAt+1)
	outgoing := &outgoingMessage{peer: *peer, message: message}
	for _, path := range filePaths {
		meta, chunks, err := m.prepareFileChunks(path, queuedAt)
		if err != nil {
			return nil, err
		}
		outgoing.message.Files = append(outgoing.message.Files, *meta)
		outgoing.chunks = append(outgoing.chunks, chunks...)
	}
	msg := &outgoing.message
	msg.ChatID = peer.Key()
	if peer.IsFake && peer.ID != "" {
		msg.ChatID = peer.ID
	}
	// Rebuild the legacy wire payload on retry from this profile's group,
	// never from visible history. Only the encrypted chunks contain the keys.
	wireText := msg.Text
	if inv := msg.GroupInvitation; inv != nil {
		if peer.IsFake || inv.Status != store.InvitationSent {
			return nil, store.ErrInvitationInvalid
		}
		group, err := m.store.GetGroupChat(inv.UID)
		if err != nil || group.Validate() != nil {
			return nil, store.ErrInvitationInvalid
		}
		raw, err := json.Marshal(group)
		if err != nil {
			return nil, err
		}
		wireText = invitePrefix + string(raw)
	}
	payload, err := json.Marshal(MessagePayload{Revision: msg.Revision, RevisionID: msg.RevisionID, EditedAt: msg.EditedAt, Text: wireText, Timestamp: sentAt, Files: withoutLocalFilePaths(msg.Files), ReplyMarkup: msg.ReplyMarkup, ReplyParameters: msg.ReplyParameters, CallbackQuery: msg.CallbackQuery})
	if err != nil {
		return nil, fmt.Errorf("encode message: %w", err)
	}
	envelopes, err := chunk.SplitAndEncrypt(msg.MsgID, m.ID, peer.ID, payload, recipientKey, account.signPrivate)
	if err != nil {
		return nil, fmt.Errorf("encrypt message: %w", err)
	}
	chunks, err := m.pendingEnvelopes(envelopes, peer.Key(), queuedAt, ttl, false)
	if err != nil {
		return nil, err
	}
	outgoing.chunks = append(outgoing.chunks, chunks...)
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	queue := m.store.QueueOutgoing
	if retry {
		queue = m.store.RetryOutgoing
	}
	if err := queue(msg.MsgID, peer.Key(), msg.From, msg.ChatID, data, sentAt, outgoing.chunks); err != nil {
		return nil, fmt.Errorf("queue outgoing message: %w", err)
	}
	m.publishOutgoing(*msg)
	return outgoing, nil
}

func (m *Messenger) publishOutgoing(msg ChatMessage) {
	if msg.Hidden {
		return
	}
	m.msgSubsMu.Lock()
	for _, subscriber := range m.msgSubs {
		select {
		case subscriber <- msg:
		default:
		}
	}
	m.msgSubsMu.Unlock()
}

func (m *Messenger) prepareFileChunks(path string, created time.Time) (*FileMeta, []store.PendingChunk, error) {
	account := m.account()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot read attachment")
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, nil, err
	}
	id := uuid.NewString()
	envelopes, err := chunk.SplitAndEncryptFile(id, m.ID, data, key, account.signPrivate)
	if err != nil {
		return nil, nil, err
	}
	chunks, err := m.pendingEnvelopes(envelopes, "", created, store.FileChunkTTLSeconds, true)
	if err != nil {
		return nil, nil, err
	}
	hash := sha256.Sum256(data)
	return &FileMeta{FileID: id, FileHash: crypto.EncodeKey(hash[:]), DecryptionKey: crypto.EncodeKey(key), TotalChunks: len(chunks), Filename: filepath.Base(path), FilePath: path}, chunks, nil
}

func (m *Messenger) pendingEnvelopes(envelopes []chunk.Envelope, recipient string, created time.Time, ttl int, persist bool) ([]store.PendingChunk, error) {
	account := m.account()
	result := make([]store.PendingChunk, 0, len(envelopes))
	for _, envelope := range envelopes {
		data, err := chunk.MarshalEnvelope(envelope)
		if err != nil {
			return nil, err
		}
		hash := chunk.RegisteredHash(data)
		signature := crypto.Sign(account.signPrivate, []byte(fmt.Sprintf("muninn/expected/v1\n%s\n%d\n%s", envelope.MessageID, envelope.ChunkIndex, hash)))
		result = append(result, store.PendingChunk{FileID: envelope.MessageID, ChunkIndex: envelope.ChunkIndex, RecipientID: recipient, SenderID: account.Key, Data: data, Hash: hash, Signature: crypto.EncodeKey(signature), CreatedAt: created, TTLSeconds: ttl, Persist: persist})
	}
	return result, nil
}

func (m *Messenger) deliverOutgoing(outgoing *outgoingMessage) {
	if outgoing.message.AuthorKey != m.account().Key || outgoing.message.ChatID == SavedMessagesChatID {
		return
	}
	peer, msg := outgoing.peer, outgoing.message
	// The direct text frame cannot carry structured metadata. Deliver these
	// messages through the durable encrypted chunk path, including for online peers.
	if msg.GroupInvitation != nil || msg.Revision > 0 || msg.ReplyMarkup != nil || msg.CallbackQuery != nil || msg.ReplyParameters != nil {
		m.distributeChunks(outgoing.chunks)
		return
	}
	if peer.ID == "" && !peer.IsFake && len(msg.Files) == 0 {
		if resolved := m.refreshPeerByKey(m.ctx, peer.Key()); resolved != nil {
			peer = *resolved
		}
	}
	if peer.ID != "" && !peer.IsFake && len(msg.Files) == 0 {
		if !m.IsPeerConnected(peer.ID) {
			if err := m.ConnectPeer(peer.ID); err == nil {
				m.waitForPeerConnection(peer.ID, peerConnectTimeout)
			}
		}
		if m.IsPeerConnected(peer.ID) {
			if err := m.transport.SendMessageTo(peer.ID, peer.Key(), msg.Text, msg.Timestamp, msg.MsgID); err != nil {
				log.Printf("direct send %s deferred to durable queue: %v", msg.MsgID, err)
			}
		}
	}
	m.distributeChunks(outgoing.chunks)
}
