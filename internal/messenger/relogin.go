package messenger

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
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
	if !crypto.Verify(ed25519.PublicKey(peerSignKey), challenge, sig) {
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
	if result.snapshot.Version == reloginSnapshotVersion {
		if err := m.store.ImportReplicationSnapshot(result.snapshot); err != nil {
			return fmt.Errorf("import relogin snapshot: %w", err)
		}
	}
	if err := m.store.SaveKeysJSON(result.keysData); err != nil {
		return fmt.Errorf("save keys: %w", err)
	}
	peerUsername := peer.Login
	m.stateSyncMu.Lock()
	m.identityMu.Lock()
	m.signPublic, m.signPrivate, m.encPrivate, m.encPublic = signPublic, signPrivate, encPrivate, encPublic
	m.Key, m.Username = peer.Key(), peerUsername
	m.identityMu.Unlock()
	clear(m.replicaPeers)
	clear(m.stateSyncRequested)
	clear(m.stateSyncIncoming)
	clear(m.stateSyncOutgoing)
	m.stateSyncMu.Unlock()

	cfg := m.Config()
	cfg.Username = peerUsername
	cfg.PeerID = m.ID
	if err := m.SaveConfig(cfg); err != nil {
		return fmt.Errorf("save config: %w", err)
	}

	m.reloadReplicatedPeers()
	if result.snapshot.Version == reloginSnapshotVersion {
		m.queueFileDownloads(result.snapshot.Messages, peerID, peerUsername)
	}
	return nil
}

func (m *Messenger) handleReloginRequest(peerID string, req protocol.ReloginRequest) {
	account := m.account()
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
	if !crypto.Verify(account.signPublic, challenge, sig) {
		log.Printf("relogin: invalid signature from %s", peerID)
		return
	}
	keysData, err := m.store.GetKeysJSON()
	if err != nil {
		log.Printf("relogin: read keys from db: %v", err)
		_ = m.transport.SendReloginResponse(peerID, protocol.ReloginResponse{Error: "read source keys"})
		return
	}
	replica, replicaHash, err := m.buildReloginReplica()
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
