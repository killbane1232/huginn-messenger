package messenger

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
)

const reloginTimeout = 2 * time.Minute

func (m *Messenger) GenerateReloginSignature() (string, error) {
	account := m.account()
	challenge := make([]byte, 32)
	if _, err := rand.Read(challenge); err != nil {
		return "", fmt.Errorf("generate challenge: %w", err)
	}
	sig := crypto.Sign(account.signPrivate, challenge)
	challengeB64 := base64.StdEncoding.EncodeToString(challenge)
	sigB64 := base64.StdEncoding.EncodeToString(sig)
	return fmt.Sprintf("%s:%s.%s", m.ID, challengeB64, sigB64), nil
}

func (m *Messenger) ApplyReloginSignature(signature string) error {
	parts := strings.SplitN(signature, ":", 2)
	if len(parts) != 2 {
		return fmt.Errorf("invalid signature: missing peer ID")
	}
	peerID := parts[0]

	dataParts := strings.SplitN(parts[1], ".", 2)
	if len(dataParts) != 2 {
		return fmt.Errorf("invalid signature: missing challenge or signature")
	}
	challengeB64, sigB64 := dataParts[0], dataParts[1]

	challenge, err := base64.StdEncoding.DecodeString(challengeB64)
	if err != nil {
		return fmt.Errorf("decode challenge: %w", err)
	}
	sig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil {
		return fmt.Errorf("decode signature: %w", err)
	}

	peer := m.findPeerByID(peerID)
	if peer == nil {
		return fmt.Errorf("peer %s not found", peerID)
	}
	peerSignKey, err := crypto.DecodeKey(peer.SignatureKey)
	if err != nil {
		return fmt.Errorf("decode peer sign key: %w", err)
	}
	if len(peerSignKey) != ed25519.PublicKeySize || !crypto.Verify(ed25519.PublicKey(peerSignKey), challenge, sig) {
		return fmt.Errorf("invalid signature: not authorized")
	}

	if !m.transport.IsConnected(peerID) {
		if err := m.ConnectPeer(peerID); err != nil {
			return fmt.Errorf("connect to %s: %w", peerID, err)
		}
	}

	resultChannel := make(chan reloginResult, 1)
	transfer := &reloginTransferState{
		expectedPeerID: peerID,
		result:         resultChannel,
	}
	m.reloginMu.Lock()
	if m.reloginTransfer != nil {
		m.reloginMu.Unlock()
		return fmt.Errorf("relogin is already in progress")
	}
	m.reloginTransfer = transfer
	m.reloginMu.Unlock()
	defer m.clearReloginTransfer(transfer)

	if err := m.transport.SendReloginRequest(peerID, protocol.ReloginRequest{Signature: signature}); err != nil {
		return fmt.Errorf("send relogin request: %w", err)
	}

	timer := time.NewTimer(reloginTimeout)
	defer timer.Stop()
	var result reloginResult
	select {
	case result = <-resultChannel:
	case <-timer.C:
		return fmt.Errorf("relogin: timed out waiting for replication from %s", peerID)
	case <-m.ctx.Done():
		return fmt.Errorf("relogin: %w", m.ctx.Err())
	}
	if result.err != nil {
		return result.err
	}
	if result.keysData == "" {
		return fmt.Errorf("relogin: source returned empty keys")
	}

	signPublic, signPrivate, encPrivate, encPublic, err := crypto.ParseKeyFile([]byte(result.keysData))
	if err != nil {
		return fmt.Errorf("parse relogin keys: %w", err)
	}
	if crypto.EncodeKey(signPublic) != peer.SignatureKey {
		return fmt.Errorf("relogin: signing key does not match the selected account")
	}
	if peer.Login == "" || peer.IsFake || (peer.EncryptionKey != "" && crypto.EncodeKey(encPublic) != peer.EncryptionKey) {
		return fmt.Errorf("relogin: invalid account identity")
	}
	for _, record := range result.snapshot.Messages {
		var msg ChatMessage
		if record.MessageUID == "" || record.ChatID == "" || json.Unmarshal(record.Data, &msg) != nil ||
			msg.MsgID != record.MessageUID || (msg.ChatID != "" && msg.ChatID != record.ChatID) {
			return fmt.Errorf("relogin: invalid message in snapshot")
		}
	}
	// Muninn binds an RNS destination to one account. Retire our previous
	// registration before changing keys, including the cached failover copy.
	m.registeredMu.Lock()
	defer m.registeredMu.Unlock()
	if m.account().Key != peer.Key() {
		if err := m.muninnClient.Delete(m.ctx, m.ID); err != nil {
			return fmt.Errorf("retire previous RNS registration: %w", err)
		}
		clear(m.registeredMap)
		m.setRNSConnected(false)
		defer m.wakeRNS()
	}
	// Never expose a new identity before the history, keys and settings
	// have all committed. A failed transfer keeps the old local account.
	m.profileMu.Lock()
	defer m.profileMu.Unlock()
	switching := !ed25519.PublicKey(signPublic).Equal(m.account().signPublic)
	m.downloadMu.Lock()
	m.configMu.Lock()
	cfg := copyConfig(m.appConfig)
	cfg.Username = peer.Login
	cfg, err = m.validatedConfig(cfg)
	m.stateSyncMu.Lock()
	if err == nil {
		err = m.store.ImportProfile(result.snapshot, result.keysData, cfg)
	}
	if err != nil {
		m.stateSyncMu.Unlock()
		m.configMu.Unlock()
		m.downloadMu.Unlock()
		return fmt.Errorf("import relogin profile: %w", err)
	}
	m.appConfig = cfg
	peerUsername := peer.Login
	m.identityMu.Lock()
	m.signPublic, m.signPrivate, m.encPrivate, m.encPublic = signPublic, signPrivate, encPrivate, encPublic
	m.Key, m.Username = peer.Key(), peerUsername
	m.identityMu.Unlock()
	clear(m.replicaPeers)
	clear(m.stateSyncRequested)
	clear(m.stateSyncIncoming)
	clear(m.stateSyncOutgoing)
	m.stateSyncMu.Unlock()

	m.configMu.Unlock()
	if switching {
		for _, download := range m.downloadContexts {
			download.cancel()
		}
		clear(m.downloadContexts)
		m.pendingMu.Lock()
		clear(m.pendingFileDownloads)
		m.pendingMu.Unlock()
		m.mu.Lock()
		clear(m.peersMap)
		m.peers = nil
		m.mu.Unlock()
	}
	m.downloadMu.Unlock()
	m.reloadReplicatedPeers()
	m.resumeFileDownloads()
	return nil
}

func (m *Messenger) handleReloginRequest(peerID string, req protocol.ReloginRequest) {
	parts := strings.SplitN(req.Signature, ":", 2)
	log.Printf("relogin: handle")
	if len(parts) != 2 {
		return
	}
	dataParts := strings.SplitN(parts[1], ".", 2)
	if len(dataParts) != 2 {
		return
	}
	challenge, err := base64.StdEncoding.DecodeString(dataParts[0])
	if err != nil {
		return
	}
	sig, err := base64.StdEncoding.DecodeString(dataParts[1])
	if err != nil {
		return
	}
	// A concurrent local profile switch must not substitute a different
	// account between checking the signature and building the snapshot.
	m.profileMu.RLock()
	if !crypto.Verify(m.account().signPublic, challenge, sig) {
		m.profileMu.RUnlock()
		log.Printf("relogin: invalid signature from %s", peerID)
		return
	}
	keysData, err := m.store.GetKeysJSON()
	var replica []byte
	var replicaHash string
	if err == nil {
		replica, replicaHash, err = m.buildReloginReplica()
	}
	m.profileMu.RUnlock()
	if err != nil {
		log.Printf("relogin: build replication snapshot: %v", err)
		_ = m.transport.SendReloginResponse(peerID, protocol.ReloginResponse{Error: "build replication snapshot"})
		return
	}
	transferID := newReloginTransferID()
	chunkCount := (len(replica) + reloginChunkSize - 1) / reloginChunkSize
	response := protocol.ReloginResponse{
		KeysData:   keysData,
		TransferID: transferID,
		ChunkCount: chunkCount,
		SHA256:     replicaHash,
	}
	if err := m.transport.SendReloginResponse(peerID, response); err != nil {
		log.Printf("relogin: send response to %s: %v", peerID, err)
		return
	}
	for index := 0; index < chunkCount; index++ {
		start := index * reloginChunkSize
		end := min(start+reloginChunkSize, len(replica))
		if err := m.transport.SendReloginChunk(peerID, protocol.ReloginChunk{
			TransferID: transferID,
			Index:      index,
			Data:       replica[start:end],
		}); err != nil {
			log.Printf("relogin: send replication chunk %d/%d to %s: %v", index+1, chunkCount, peerID, err)
			return
		}
	}
	log.Printf("relogin: sent %d replication chunks to %s", chunkCount, peerID)
}

func (m *Messenger) handleReloginResponse(peerID string, resp protocol.ReloginResponse) {
	m.acceptReloginResponse(peerID, resp)
}

func (m *Messenger) handleReloginChunk(peerID string, chunk protocol.ReloginChunk) {
	m.acceptReloginChunk(peerID, chunk)
}
