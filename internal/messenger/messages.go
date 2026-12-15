package messenger

import (
	"crypto/ed25519"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

const peerConnectTimeout = 5 * time.Second

func (m *Messenger) processPeerMessages() {
	for {
		select {
		case msg := <-m.peerMessages:
			m.processDirect(msg)
		case <-m.ctx.Done():
			return
		}
	}
}

func (m *Messenger) processDirect(msg protocol.ChatMessage) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	if msg.RecipientKey != "" && msg.RecipientKey != m.account().Key {
		return
	}
	// The authenticated RNS source is a device address, not a chat
	// key. A temporary directory failure must not create a second
	// conversation or prevent the encrypted copy from being received.
	sender := m.findPeerByID(msg.From)
	if sender == nil {
		select {
		case <-m.ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
		sender = m.findPeerByID(msg.From)
	}
	if sender == nil || sender.SignatureKey == "" || sender.IsFake {
		m.wakeRNS()
		return
	}
	if seen, _ := m.store.FindMessageById(msg.MsgID); seen {
		return
	}
	fromKey, fromLogin := sender.Key(), sender.Login
	displayText := m.checkInviteText(msg.Text)
	receivedAt := msg.Timestamp.UTC()
	if msg.Timestamp.IsZero() {
		receivedAt = time.Now().UTC()
	}

	cm := ChatMessage{
		AuthorKey: fromKey,
		From:      fromLogin,
		ChatID:    fromKey,
		Text:      displayText,
		Timestamp: receivedAt,
		MsgID:     msg.MsgID,
	}
	jsonData, _ := json.Marshal(cm)
	if err := m.store.SaveMessage(msg.MsgID, fromKey, fromLogin, cm.ChatID, jsonData, cm.Timestamp); err != nil {
		log.Printf("save message: %v", err)
		return
	}
	if latest, err := m.store.GetMessage(msg.MsgID); err == nil {
		_ = json.Unmarshal(latest, &cm)
	}
	m.msgSubsMu.Lock()
	for _, sub := range m.msgSubs {
		select {
		case sub <- cm:
		default:
		}
	}
	m.msgSubsMu.Unlock()
}

// SendMessage acknowledges durable local acceptance, not remote delivery.
func (m *Messenger) SendMessage(to, text string, filePaths []string, ttlSeconds int) error {
	return m.SendMessageWithMarkup(to, text, filePaths, ttlSeconds, nil)
}

func (m *Messenger) SendMessageSync(to, text string, filePaths []string, ttlSeconds int) error {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	outgoing, err := m.prepareOutgoing(to, text, filePaths, ttlSeconds)
	if err != nil {
		return err
	}
	if outgoing.message.SendError == "" && outgoing.message.ChatID != SavedMessagesChatID {
		m.deliverOutgoing(outgoing)
	}
	return nil
}

// RetryMessage replaces a saved failure only after its delivery payload is durable.
func (m *Messenger) RetryMessage(msgID string) (*ChatMessage, error) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	m.messageEditMu.Lock()
	defer m.messageEditMu.Unlock()
	data, err := m.store.GetMessage(msgID)
	if err != nil {
		return nil, err
	}
	var msg ChatMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, err
	}
	if msg.SendError == "" {
		return nil, fmt.Errorf("message is not a failed send")
	}
	paths := make([]string, 0, len(msg.Files))
	for _, file := range msg.Files {
		if file.FilePath == "" {
			return nil, fmt.Errorf("attachment is not available")
		}
		paths = append(paths, file.FilePath)
	}
	outgoing, err := m.prepareOutgoingMessage(msg, paths, msg.TTLSeconds, true)
	if err != nil {
		return nil, err
	}
	m.async.trySubmit(func() { m.deliverOutgoing(outgoing) })
	return &outgoing.message, nil
}

func (m *Messenger) DeleteFailedMessage(msgID string) error {
	return m.store.DeleteOutgoingFailure(msgID)
}

func (m *Messenger) waitForPeerConnection(peerID string, timeout time.Duration) bool {
	if m.IsPeerConnected(peerID) {
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return false
		case <-timer.C:
			return m.IsPeerConnected(peerID)
		case <-ticker.C:
			if m.IsPeerConnected(peerID) {
				return true
			}
		}
	}
}

func (m *Messenger) checkPendingMessages() {
	account := m.account()
	log.Printf("check pending messages for %s", account.Key)
	m.checkRecipientMessages(account.Key)

	groups, err := m.store.GetGroupChats()
	if err != nil {
		return
	}
	for _, g := range groups {
		m.checkRecipientMessages(g.UID + ":" + g.SignPublic)
	}
}

func (m *Messenger) checkRecipientMessages(recipientID string) bool {
	lastCheck, err := m.store.GetLastChunkCheck(recipientID)
	if err != nil {
		log.Printf("read inbox cursor: %v", err)
		return false
	}
	chunks, err := m.muninnClient.GetChunksByRecipient(m.ctx, recipientID, lastCheck-1)
	if err != nil {
		log.Printf("check %s: GetChunksByRecipient err: %v", recipientID, err)
		return false
	}
	if len(chunks) == 0 {
		m.retryFailedChunks(recipientID)
		return true
	}
	log.Printf("check %s: got %d chunk records", recipientID, len(chunks))
	newLastCheck := lastCheck
	safeToAdvance := true
	if len(chunks) > 0 {
		byMsg := make(map[string][]muninn.ChunkRecord)
		for _, c := range chunks {
			updated := c.UpdatedAt
			if updated == 0 {
				updated = c.CreatedAt
			}
			if updated > newLastCheck {
				newLastCheck = updated
			}
			failed, err := m.store.IsChunkFailed(c.FileID, c.ChunkIndex)
			if err != nil {
				log.Printf("read failed chunk: %v", err)
				return false
			}
			if failed {
				log.Printf("check %s: skip failed chunk %s/%d", recipientID, c.FileID, c.ChunkIndex)
				continue
			}
			hasMsg, err := m.store.FindMessageById(c.FileID)
			if err != nil {
				log.Printf("read message receipt: %v", err)
				return false
			}
			if hasMsg {
				log.Printf("collecting %s skipped", c.FileID)
				continue
			}
			log.Printf("check %s: chunk %s/%d confirmed=%v peer=%s", recipientID, c.FileID, c.ChunkIndex, c.Confirmed, c.PeerID)
			byMsg[c.FileID] = append(byMsg[c.FileID], c)
		}
		log.Printf("check %s: %d unique messages", recipientID, len(byMsg))
		for msgID, msgChunks := range byMsg {
			if !m.collectAndProcessMessage(msgID, msgChunks) {
				safeToAdvance = false
			}
		}
	}

	if safeToAdvance && newLastCheck > lastCheck {
		m.profileMu.RLock()
		if !m.ownsInbox(recipientID) {
			m.profileMu.RUnlock()
			return false
		}
		err := m.store.SetLastChunkCheck(recipientID, newLastCheck)
		m.profileMu.RUnlock()
		if err != nil {
			log.Printf("save inbox cursor: %v", err)
			return false
		}
	}
	m.retryFailedChunks(recipientID)
	return safeToAdvance
}

func (m *Messenger) tryProcessMsg(msgID string) bool {
	m.processingMu.Lock()
	if m.processingMsg[msgID] {
		m.processingMu.Unlock()
		return false
	}
	m.processingMsg[msgID] = true
	m.processingMu.Unlock()
	return true
}

func (m *Messenger) releaseProcessMsg(msgID string) {
	m.processingMu.Lock()
	delete(m.processingMsg, msgID)
	m.processingMu.Unlock()
}

// Directory results may arrive after an account switch.
func (m *Messenger) ownsInbox(recipient string) bool {
	if recipient == m.account().Key {
		return true
	}
	uid, signature, ok := strings.Cut(recipient, ":")
	if !ok || signature == "" {
		return false
	}
	group, err := m.store.GetGroupChat(uid)
	return err == nil && group.SignPublic == signature
}

func (m *Messenger) collectAndProcessMessage(msgID string, records []muninn.ChunkRecord) (tracked bool) {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	account := m.account()
	if len(records) == 0 || (!records[0].Persist && records[0].RecipientID != "" && !m.ownsInbox(records[0].RecipientID)) {
		return false
	}
	if !m.tryProcessMsg(msgID) {
		return
	}
	defer m.releaseProcessMsg(msgID)
	hasMsg, _ := m.store.FindMessageById(msgID)
	if hasMsg {
		_ = m.store.DeleteFailedMessage(msgID)
		return true
	}
	// Persist retry state before allowing the directory cursor to move past it.
	for _, record := range records {
		if err := m.store.StoreFailedChunk(msgID, record.ChunkIndex, record.RecipientID, record.TTL); err != nil {
			return false
		}
	}
	tracked = true
	log.Printf("collecting %s (%d chunk records, persist=%v)", msgID, len(records), len(records) > 0 && records[0].Persist)

	seen := make(map[int]bool)
	var chunkData [][]byte

	for _, rec := range records {
		if seen[rec.ChunkIndex] {
			continue
		}

		data, ok := m.getChunkData(rec)
		if !ok {
			log.Printf("not collected any data: %s/%d", rec.FileID, rec.ChunkIndex)
			ttl := rec.TTL
			if ttl <= 0 {
				ttl = 604800
			}
			m.store.StoreFailedChunk(rec.FileID, rec.ChunkIndex, rec.RecipientID, ttl)
			continue
		}
		if rec.Hash != "" && chunk.RegisteredHash(data) != rec.Hash {
			_ = m.store.DeleteChunk(rec.FileID, rec.ChunkIndex)
			log.Printf("hash mismatch for chunk %s/%d: got %s, expected %s",
				rec.FileID, rec.ChunkIndex, chunk.RegisteredHash(data), rec.Hash)
			continue
		}
		chunkData = append(chunkData, data)
		seen[rec.ChunkIndex] = true
	}

	if len(chunkData) == 0 {
		log.Printf("not collected any data: %s", msgID)
		return
	}

	var envelopes []chunk.Envelope
	for _, data := range chunkData {
		env, err := chunk.UnmarshalEnvelope(data)
		if err != nil {
			log.Printf("invalid envelope for chunk: %v", err)
			continue
		}
		envelopes = append(envelopes, env)
	}

	if len(envelopes) != len(chunkData) {
		log.Printf("incomplete %s: got %d envelopes", msgID, len(envelopes))
		return
	}

	totalChunks := envelopes[0].TotalChunks
	if len(envelopes) < totalChunks {
		log.Printf("%s: got %d/%d chunks, waiting for more", msgID, len(envelopes), totalChunks)
		return
	}

	// A signed message carries a stable sender identity. A current directory
	// registration is only necessary for connecting to an active device.
	sender := records[0].SenderID
	var senderPeer *muninn.Peer
	if i := strings.LastIndexByte(sender, ':'); i > 0 {
		senderPeer = &muninn.Peer{Login: sender[:i], SignatureKey: sender[i+1:]}
		if senderPeer.Key() != sender {
			return
		}
	} else {
		senderPeer = m.findPeerByKey(sender)
	}
	if senderPeer == nil {
		return
	}
	senderSignKey, err := crypto.DecodeKey(senderPeer.SignatureKey)
	if err != nil || len(senderSignKey) != ed25519.PublicKeySize {
		return
	}
	for _, env := range envelopes {
		if env.MessageID != msgID || env.TotalChunks != totalChunks || env.ChunkIndex < 0 || env.ChunkIndex >= totalChunks {
			return
		}
	}

	if records[0].Persist {
		_ = m.store.DeleteFailedMessage(msgID)
		log.Printf("file chunks %s ready in store (%d envelopes), waiting for message with decryption key", msgID, len(envelopes))
		return
	}

	encPrivate := account.encPrivate
	encPublic := account.encPublic
	recipientID := records[0].RecipientID
	if recipientID != "" && recipientID != account.Key {
		uid := strings.SplitN(recipientID, ":", 2)[0]
		if gc, err := m.store.GetGroupChat(uid); err == nil {
			if priv, err := crypto.DecodeKey(gc.EncPrivate); err == nil {
				encPrivate = priv
			}
			if pub, err := crypto.DecodeKey(gc.EncPublic); err == nil {
				encPublic = pub
			}
		}
	}

	plaintext, err := chunk.AssembleAndDecrypt(envelopes, encPrivate, encPublic, senderSignKey)
	if err != nil {
		log.Printf("assemble/decrypt message %s: %v", msgID, err)
		return
	}

	var payload MessagePayload
	if err := json.Unmarshal(plaintext, &payload); err != nil {
		payload = MessagePayload{Text: string(plaintext)}
	}
	if payload.Timestamp.IsZero() {
		payload.Timestamp = time.Now().UTC()
	} else {
		payload.Timestamp = payload.Timestamp.UTC()
	}
	payload.Files = withoutLocalFilePaths(payload.Files)

	chatID := senderPeer.Key()
	if recipientID != "" && recipientID != account.Key {
		groupUID := strings.SplitN(recipientID, ":", 2)[0]
		if _, err := m.store.GetGroupChat(groupUID); err == nil {
			chatID = groupUID
		} else {
			chatID = recipientID
		}
	}

	if payload.Edit != nil {
		if err := m.receiveMessageEdit(msgID, senderPeer.Key(), chatID, payload.Edit); err != nil {
			return
		}
		_ = m.store.DeleteFailedMessage(msgID)
		return true
	}
	displayText := m.checkInviteText(payload.Text)

	decryptedMsg := ChatMessage{
		AuthorKey: senderPeer.Key(), Revision: payload.Revision, RevisionID: payload.RevisionID, EditedAt: payload.EditedAt,
		From:            senderPeer.Login,
		ChatID:          chatID,
		Text:            displayText,
		Timestamp:       payload.Timestamp,
		MsgID:           msgID,
		Files:           payload.Files,
		ReplyMarkup:     payload.ReplyMarkup,
		ReplyParameters: payload.ReplyParameters,
		CallbackQuery:   payload.CallbackQuery,
	}

	jsonData, _ := json.Marshal(decryptedMsg)
	if err := m.store.SaveMessage(msgID, senderPeer.Key(), senderPeer.Login, chatID, jsonData, decryptedMsg.Timestamp); err != nil {
		log.Printf("save message: %v", err)
		return
	}
	_ = m.store.DeleteFailedMessage(msgID)
	if latest, err := m.store.GetMessage(msgID); err == nil {
		_ = json.Unmarshal(latest, &decryptedMsg)
	}

	m.msgSubsMu.Lock()
	for _, sub := range m.msgSubs {
		select {
		case sub <- decryptedMsg:
		default:
		}
	}
	m.msgSubsMu.Unlock()

	// Publish the durable text before the first storage or directory request.
	if len(decryptedMsg.Files) > 0 {
		m.queueFileDownloads([]store.ReplicatedMessage{{Login: senderPeer.Key(), Data: jsonData}}, "", account.Username)
	}
	log.Printf("message %s delivered from %s", msgID, records[0].SenderID)
	return
}

func withoutLocalFilePaths(files []FileMeta) []FileMeta {
	if len(files) == 0 {
		return nil
	}

	result := make([]FileMeta, len(files))
	copy(result, files)
	for i := range result {
		result[i].FilePath = ""
	}
	return result
}

func (m *Messenger) MarkMessageRead(msgID string) error {
	m.profileMu.RLock()
	defer m.profileMu.RUnlock()
	account := m.account()
	data, err := m.store.GetMessage(msgID)
	if err != nil {
		return fmt.Errorf("read message for receipt: %w", err)
	}
	var msg ChatMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return err
	}
	if msg.ChatID == SavedMessagesChatID {
		return m.store.AckNotification(msgID)
	}
	if _, err := m.store.GetGroupChat(msg.ChatID); err == nil {
		// Muninn has no per-member read receipt for a shared group identity.
		return m.store.AckNotification(msgID)
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	payload := fmt.Sprintf("muninn/read/v1\n%s", msgID)
	sig := crypto.Sign(account.signPrivate, []byte(payload))
	req := muninn.ReadChunkRequest{
		RecipientID: account.Key,
		FileID:      msgID,
		Signature:   base64.StdEncoding.EncodeToString(sig),
	}
	return m.muninnClient.ReadChunk(m.ctx, req)
}

// Deprecated: use ReadMessages to distinguish read failures from empty chats.
func (m *Messenger) GetMessages(peerID string) []ChatMessage {
	messages, err := m.ReadMessages(peerID)
	if err != nil {
		log.Printf("read history: %v", err)
	}
	return messages
}

// Deprecated: use ReadHistoryPage for stable pagination across live inserts.
func (m *Messenger) GetMessagesDesc(peerID string, limit, offset int) []ChatMessage {
	messages, err := m.ReadMessagesDesc(peerID, limit, offset)
	if err != nil {
		log.Printf("read history page: %v", err)
	}
	return messages
}

// Download paths belong to this device, so resolve them from file_downloads
// when reading history instead of depending on a transient file_ready event.
func (m *Messenger) restoreDownloadedFilePaths(msg *ChatMessage) {
	for i := range msg.Files {
		file := &msg.Files[i]
		if file.FilePath != "" {
			continue // Keep the original path of outgoing attachments.
		}
		file.FilePath = m.DownloadedFilePath(file.FileID)
	}
}

func (m *Messenger) SubscribeMessages() chan ChatMessage {
	ch := make(chan ChatMessage, 50)
	m.msgSubsMu.Lock()
	m.msgSubs = append(m.msgSubs, ch)
	m.msgSubsMu.Unlock()
	return ch
}

func (m *Messenger) UnsubscribeMessages(ch chan ChatMessage) {
	m.msgSubsMu.Lock()
	for i, c := range m.msgSubs {
		if c == ch {
			m.msgSubs = append(m.msgSubs[:i], m.msgSubs[i+1:]...)
			close(ch)
			break
		}
	}
	m.msgSubsMu.Unlock()
}
