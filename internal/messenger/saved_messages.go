package messenger

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

const SavedMessagesChatID = store.SavedMessagesChatID

func (m *Messenger) prepareSavedMessage(message ChatMessage, filePaths []string) (*outgoingMessage, error) {
	account := m.account()
	outgoing := &outgoingMessage{message: message}
	for _, path := range filePaths {
		meta, chunks, err := m.prepareFileChunks(path, time.Now().UTC(), 1)
		if err != nil {
			return nil, err
		}
		// Reconstruct from the durable SQLite copy, independent of the source
		// file's lifetime (including temporary files selected by mobile clients).
		meta.FilePath = ""
		outgoing.message.Files = append(outgoing.message.Files, *meta)
		outgoing.chunks = append(outgoing.chunks, chunks...)
	}
	msg := &outgoing.message
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	// This transaction stores private file chunks, but never creates outbox rows
	// or notifications. Normal history replication picks up the message.
	if err := m.store.QueueOutgoing(msg.MsgID, account.Key, msg.From, SavedMessagesChatID, data, msg.Timestamp, outgoing.chunks); err != nil {
		return nil, fmt.Errorf("save private message: %w", err)
	}
	m.publishOutgoing(*msg)
	if len(msg.Files) > 0 {
		m.queueFileDownloads([]store.ReplicatedMessage{{Login: account.Key, Data: data}}, "", account.Username)
	}
	return outgoing, nil
}

func (m *Messenger) requestSavedFileChunk(ctx context.Context, fileID string, index int, preferredPeerID string) {
	m.stateSyncMu.Lock()
	peers := make(map[string]bool, len(m.replicaPeers)+1)
	for peerID := range m.replicaPeers {
		peers[peerID] = true
	}
	m.stateSyncMu.Unlock()
	if preferredPeerID != "" {
		peers[preferredPeerID] = true
	}
	for peerID := range peers {
		if ctx.Err() != nil {
			return
		}
		if !m.isAuthorizedReplicaPeer(peerID) {
			continue
		}
		if m.IsPeerConnected(peerID) {
			_ = m.transport.SendChunkGet(peerID, protocol.ChunkGetRequest{FileID: fileID, ChunkIndex: index})
		} else if index == 0 {
			// The regular download worker retries after the connection is ready.
			m.async.trySubmit(func() { _ = m.ConnectPeer(peerID) })
		}
	}
}
