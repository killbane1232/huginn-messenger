package messenger

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

const (
	reloginSnapshotVersion = 1
	reloginChunkSize       = 32 * 1024
)

type reloginResult struct {
	keysData string
	snapshot store.ReplicationSnapshot
	err      error
}

type reloginTransferState struct {
	expectedPeerID string
	transferID     string
	keysData       string
	expectedHash   string
	chunks         [][]byte
	received       int
	processing     bool
	completed      bool
	result         chan reloginResult
}

func newReloginTransferID() string {
	return uuid.NewString()
}

func (m *Messenger) buildReloginReplica() ([]byte, string, error) {
	snapshot, err := m.store.ExportReplicationSnapshot()
	if err != nil {
		return nil, "", err
	}
	for i := range snapshot.Messages {
		var message ChatMessage
		if err := json.Unmarshal(snapshot.Messages[i].Data, &message); err != nil {
			return nil, "", fmt.Errorf("decode message %s: %w", snapshot.Messages[i].MessageUID, err)
		}
		message.DeliveryStatus, message.DeliveryUpdatedAt = "", 0
		message.TTLSeconds = 0
		message.Files = withoutLocalFilePaths(message.Files)
		for fileIndex := range message.Files {
			message.Files[fileIndex].SourcePeerID = m.ID
		}
		data, err := json.Marshal(message)
		if err != nil {
			return nil, "", fmt.Errorf("encode message %s: %w", snapshot.Messages[i].MessageUID, err)
		}
		snapshot.Messages[i].Data = data
	}

	raw, err := json.Marshal(snapshot)
	if err != nil {
		return nil, "", fmt.Errorf("encode replication snapshot: %w", err)
	}
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(raw); err != nil {
		return nil, "", fmt.Errorf("compress replication snapshot: %w", err)
	}
	if err := writer.Close(); err != nil {
		return nil, "", fmt.Errorf("finish replication compression: %w", err)
	}
	digest := sha256.Sum256(compressed.Bytes())
	return compressed.Bytes(), hex.EncodeToString(digest[:]), nil
}

func decodeReloginReplica(compressed []byte) (store.ReplicationSnapshot, error) {
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return store.ReplicationSnapshot{}, fmt.Errorf("open replication snapshot: %w", err)
	}
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	if err != nil {
		return store.ReplicationSnapshot{}, fmt.Errorf("decompress replication snapshot: %w", err)
	}
	var snapshot store.ReplicationSnapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return store.ReplicationSnapshot{}, fmt.Errorf("decode replication snapshot: %w", err)
	}
	if snapshot.Version != reloginSnapshotVersion {
		return store.ReplicationSnapshot{}, fmt.Errorf("unsupported replication snapshot version %d", snapshot.Version)
	}
	return snapshot, nil
}

func (m *Messenger) acceptReloginResponse(peerID string, response protocol.ReloginResponse) {
	m.reloginMu.Lock()
	transfer := m.reloginTransfer
	if transfer == nil || transfer.expectedPeerID != peerID || transfer.completed {
		m.reloginMu.Unlock()
		return
	}
	if response.Error != "" {
		m.reloginMu.Unlock()
		m.completeReloginTransfer(transfer, reloginResult{err: fmt.Errorf("relogin source: %s", response.Error)})
		return
	}
	if response.KeysData == "" {
		m.reloginMu.Unlock()
		m.completeReloginTransfer(transfer, reloginResult{err: fmt.Errorf("relogin source returned empty keys")})
		return
	}
	if response.TransferID == "" || response.ChunkCount == 0 {
		m.reloginMu.Unlock()
		m.completeReloginTransfer(transfer, reloginResult{keysData: response.KeysData})
		return
	}
	if response.ChunkCount < 0 || response.ChunkCount > 1_000_000 {
		m.reloginMu.Unlock()
		m.completeReloginTransfer(transfer, reloginResult{err: fmt.Errorf("invalid replication chunk count %d", response.ChunkCount)})
		return
	}
	transfer.transferID = response.TransferID
	transfer.keysData = response.KeysData
	transfer.expectedHash = response.SHA256
	transfer.chunks = make([][]byte, response.ChunkCount)
	m.reloginMu.Unlock()
}

func (m *Messenger) acceptReloginChunk(peerID string, chunk protocol.ReloginChunk) {
	m.reloginMu.Lock()
	transfer := m.reloginTransfer
	if transfer == nil || transfer.expectedPeerID != peerID || transfer.transferID != chunk.TransferID || transfer.completed {
		m.reloginMu.Unlock()
		return
	}
	if chunk.Index < 0 || chunk.Index >= len(transfer.chunks) {
		m.reloginMu.Unlock()
		m.completeReloginTransfer(transfer, reloginResult{err: fmt.Errorf("invalid replication chunk index %d", chunk.Index)})
		return
	}
	if transfer.chunks[chunk.Index] == nil {
		transfer.chunks[chunk.Index] = append([]byte(nil), chunk.Data...)
		transfer.received++
	}
	if transfer.received != len(transfer.chunks) || transfer.processing {
		m.reloginMu.Unlock()
		return
	}
	transfer.processing = true
	m.reloginMu.Unlock()

	if !m.async.submit(func() { m.finishReloginTransfer(transfer) }) {
		m.completeReloginTransfer(transfer, reloginResult{err: fmt.Errorf("messenger is shutting down")})
	}
}

func (m *Messenger) finishReloginTransfer(transfer *reloginTransferState) {
	total := 0
	for _, chunk := range transfer.chunks {
		total += len(chunk)
	}
	compressed := make([]byte, 0, total)
	for _, chunk := range transfer.chunks {
		compressed = append(compressed, chunk...)
	}
	digest := sha256.Sum256(compressed)
	if got := hex.EncodeToString(digest[:]); transfer.expectedHash == "" || got != transfer.expectedHash {
		m.completeReloginTransfer(transfer, reloginResult{err: fmt.Errorf("replication snapshot checksum mismatch")})
		return
	}
	snapshot, err := decodeReloginReplica(compressed)
	if err != nil {
		m.completeReloginTransfer(transfer, reloginResult{err: err})
		return
	}
	m.completeReloginTransfer(transfer, reloginResult{
		keysData: transfer.keysData,
		snapshot: snapshot,
	})
}

func (m *Messenger) completeReloginTransfer(transfer *reloginTransferState, result reloginResult) {
	m.reloginMu.Lock()
	if m.reloginTransfer != transfer || transfer.completed {
		m.reloginMu.Unlock()
		return
	}
	transfer.completed = true
	m.reloginMu.Unlock()
	select {
	case transfer.result <- result:
	default:
	}
}

func (m *Messenger) clearReloginTransfer(transfer *reloginTransferState) {
	m.reloginMu.Lock()
	if m.reloginTransfer == transfer {
		m.reloginTransfer = nil
	}
	m.reloginMu.Unlock()
}

func (m *Messenger) reloadReplicatedPeers() {
	peers, err := m.store.GetStoredPeers()
	if err != nil {
		log.Printf("relogin: reload replicated peers: %v", err)
		return
	}
	m.mu.Lock()
	for _, storedPeer := range peers {
		peer := storedPeer.ToMuninnPeer()
		if existing, ok := m.peersMap[peer.Key()]; ok {
			peer.ID = existing.ID
			peer.IDS = existing.IDS
			peer.TTLSeconds = existing.TTLSeconds
		}
		m.peersMap[peer.Key()] = peer
	}
	m.peers = m.PeerSlice()
	m.mu.Unlock()

	m.subsMu.Lock()
	for _, subscriber := range m.peerSubs {
		select {
		case subscriber <- struct{}{}:
		default:
		}
	}
	m.subsMu.Unlock()
}

func (m *Messenger) queueFileDownloads(messages []store.ReplicatedMessage, sourcePeerID, sourceUsername string) {
	account := m.account()
	for _, record := range messages {
		var message ChatMessage
		if err := json.Unmarshal(record.Data, &message); err != nil {
			continue
		}
		senderID := attachmentAuthor(message, record.Login, account.Key, sourceUsername)
		for _, file := range message.Files {
			if file.FileID == "" || file.TotalChunks <= 0 || file.FilePath != "" {
				continue
			}
			m.queueAttachment(file, senderID, sourcePeerID)
		}
	}
}

func attachmentAuthor(message ChatMessage, legacyKey, ownKey, sourceUsername string) string {
	if message.AuthorKey != "" {
		return message.AuthorKey
	}
	// Before author_key, outgoing history stored the recipient in login.
	if message.From == sourceUsername || strings.HasPrefix(message.From, sourceUsername+":") {
		return ownKey
	}
	return legacyKey
}

func (m *Messenger) queueAttachment(file FileMeta, senderID, preferred string) {
	if file.SourcePeerID != "" {
		preferred = file.SourcePeerID
	}
	m.pendingMu.Lock()
	if m.pendingFileDownloads == nil {
		m.pendingFileDownloads = make(map[string]*pendingFileDownload)
	}
	pd := &pendingFileDownload{fileMeta: file, senderID: senderID, preferredPeerID: preferred}
	m.pendingFileDownloads[file.FileID] = pd
	m.pendingMu.Unlock()
	// A full queue is safe: the periodic worker picks up pending entries.
	if m.async != nil {
		m.async.trySubmit(func() { m.processQueuedFile(pd) })
	}
}

func (m *Messenger) resumeFileDownloads() {
	account := m.account()
	after := ""
	for m.ctx == nil || m.ctx.Err() == nil {
		batch, err := m.store.IncompleteAttachments(after, 64)
		if err != nil {
			log.Printf("resume file downloads: %v", err)
			return
		}
		m.queueFileDownloads(batch, "", account.Username)
		if len(batch) < 64 {
			return
		}
		after = batch[len(batch)-1].MessageUID
	}
}
