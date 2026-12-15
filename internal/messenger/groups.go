package messenger

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

const invitePrefix = store.InvitationPrefix

// WithAutoAcceptGroupInvites is for unattended clients. A human-facing
// session must explicitly approve an invitation before its keys become active.
func WithAutoAcceptGroupInvites(enabled bool) MessengerOption {
	return func(o *messengerOpts) { o.autoAcceptGroupInvites = enabled }
}

// saveIncomingMessage handles direct frames and encrypted inbox copies
// identically. No message containing wire credentials is ever published.
func (m *Messenger) saveIncomingMessage(msg *ChatMessage) ([]byte, error) {
	if strings.HasPrefix(msg.Text, invitePrefix) {
		group, err := store.ParseGroupInvitation(msg.Text)
		valid := err == nil && msg.AuthorKey != "" && msg.ChatID == msg.AuthorKey && msg.MsgID != "" && msg.CallbackQuery == nil && len(msg.Files) == 0 && msg.ReplyMarkup == nil && msg.ReplyParameters == nil
		*msg = ChatMessage{MsgID: msg.MsgID, AuthorKey: msg.AuthorKey, From: msg.From, ChatID: msg.ChatID, Timestamp: msg.Timestamp, GroupInvitation: &store.GroupInvitation{Status: store.InvitationInvalid}}
		if valid {
			status := store.InvitationPending
			if m.autoAcceptGroupInvites {
				status = store.InvitationAccepted
			}
			msg.Text = group.Name
			msg.GroupInvitation = &store.GroupInvitation{UID: group.UID, Name: group.Name, Status: status}
			data, err := json.Marshal(msg)
			if err != nil {
				return nil, err
			}
			err = m.store.SaveGroupInvitation(msg.MsgID, msg.AuthorKey, msg.From, data, msg.Timestamp, *group, m.autoAcceptGroupInvites)
			if err == nil {
				if m.autoAcceptGroupInvites {
					m.wakeRNS()
				}
				return data, nil
			}
			if !errors.Is(err, store.ErrInvitationConflict) {
				return nil, err
			}
			msg.GroupInvitation.Status = store.InvitationInvalid
		}
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return data, m.store.SaveMessage(msg.MsgID, msg.AuthorKey, msg.From, msg.ChatID, data, msg.Timestamp)
}

func (m *Messenger) GetGroupInvitations() ([]ChatMessage, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	result, err := m.decodeHistory(m.store.PendingGroupInvitations())
	if err != nil {
		return nil, store.ErrInvitationStorage
	}
	return result, nil
}

func (m *Messenger) RespondGroupInvitation(messageID string, accept bool) (*ChatMessage, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	if strings.TrimSpace(messageID) == "" {
		return nil, store.ErrInvitationInvalid
	}
	data, changed, err := m.store.RespondGroupInvitation(messageID, accept)
	if err != nil {
		switch err {
		case store.ErrInvitationNotFound, store.ErrInvitationConflict, store.ErrInvitationInvalid:
			return nil, err
		default:
			return nil, store.ErrInvitationStorage
		}
	}
	msg, err := decodeHistoryMessage(data)
	if err != nil {
		return nil, store.ErrInvitationStorage
	}
	if changed {
		if accept {
			m.wakeRNS()
		}
		msg.IsEdit = true
		m.publishOutgoing(msg)
	}
	return &msg, nil
}

func (m *Messenger) CreateGroupChat(name string) (*store.GroupChat, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	if !store.ValidGroupName(name) {
		return nil, fmt.Errorf("invalid group name")
	}
	if existing, _ := m.store.GetGroupChatByName(name); existing != nil {
		return nil, fmt.Errorf("group chat %q already exists", name)
	}

	signPub, signPriv, err := crypto.GenerateSigningKey()
	if err != nil {
		return nil, fmt.Errorf("generate group signing key: %w", err)
	}
	encPriv, encPub, err := crypto.GenerateEncryptionKey()
	if err != nil {
		return nil, fmt.Errorf("generate group enc key: %w", err)
	}

	uid := uuid.New().String()
	gc := &store.GroupChat{
		UID:         uid,
		Name:        name,
		EncPrivate:  crypto.EncodeKey(encPriv),
		EncPublic:   crypto.EncodeKey(encPub),
		SignPrivate: crypto.EncodeKey(signPriv),
		SignPublic:  crypto.EncodeKey(signPub),
		CreatedAt:   time.Now(),
	}

	if err := m.store.CreateGroupChat(gc); err != nil {
		return nil, fmt.Errorf("save group chat: %w", err)
	}

	m.upsertPeer(uid, uid+":"+gc.SignPublic, name, gc.EncPublic, gc.SignPublic, time.Now(), 86400, true)

	log.Printf("group chat %s created with uid %s", name, uid)
	return gc, nil
}

func (m *Messenger) GetGroupChats() ([]store.GroupChat, error) {
	return m.store.GetGroupChats()
}

func (m *Messenger) registerGroupPeer(gc store.GroupChat) {
	fake := true
	req := &muninn.RegisterRequest{
		ID:            gc.UID,
		Login:         gc.UID,
		EncryptionKey: gc.EncPublic,
		SignatureKey:  gc.SignPublic,
		TTLSeconds:    groupPeerTTLSeconds,
		PeerFlag:      muninn.PeerFlagVeryThick,
		Fake:          &fake,
	}
	key, err := crypto.DecodeKey(gc.SignPrivate)
	if err != nil || len(key) != 64 {
		return
	}
	signRNSRegistration(req, key)
	if err := m.muninnClient.Register(m.ctx, req); err != nil {
		log.Printf("register group peer %s (%s): %v", gc.Name, gc.UID, err)
	}
}

func (m *Messenger) registerStoredGroupPeers() {
	if m.store == nil {
		return
	}
	groups, err := m.store.GetGroupChats()
	if err != nil {
		log.Printf("load group peers for registration: %v", err)
		return
	}
	for _, group := range groups {
		m.registerGroupPeer(group)
	}
}

func (m *Messenger) groupRefreshLoop() {
	m.registerStoredGroupPeers()
	ticker := time.NewTicker(groupRefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.registerStoredGroupPeers()
		case <-m.ctx.Done():
			return
		}
	}
}

func (m *Messenger) InviteToGroupChat(groupUID, memberID string) error {
	_, err := m.InviteToGroupChatResult(groupUID, memberID)
	return err
}

// Return the saved ID even for a rejected send. Never expose the payload
// containing the invitation keys in a control channel response.
func (m *Messenger) InviteToGroupChatResult(groupUID, memberID string) (string, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	if strings.TrimSpace(memberID) == "" || memberID == SavedMessagesChatID {
		return "", store.ErrInvitationInvalid
	}
	gc, err := m.store.GetGroupChat(groupUID)
	if err != nil {
		return "", fmt.Errorf("group not found: %w", err)
	}
	if gc.Validate() != nil {
		return "", store.ErrInvitationInvalid
	}
	inv := &store.GroupInvitation{UID: gc.UID, Name: gc.Name, Status: store.InvitationSent}
	msg, err := m.queueMessage(ChatMessage{MsgID: uuid.NewString(), From: m.account().Username, ChatID: memberID, Timestamp: time.Now().UTC(), Text: gc.Name, GroupInvitation: inv}, nil, 604800)
	if err != nil {
		return "", err
	}
	if msg.SendError != "" {
		return msg.MsgID, fmt.Errorf("invitation %s: %s", msg.MsgID, msg.SendError)
	}
	return msg.MsgID, nil
}
