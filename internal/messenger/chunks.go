package messenger

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

// Older ChunkData replies omitted TTL and recipient metadata. The encrypted
// envelope still distinguishes a message (ephemeral key) from a file.
func legacyChunkTTL(recipient string, data []byte) int {
	if recipient == "" {
		env, err := chunk.UnmarshalEnvelope(data)
		if err != nil || (env.EphemeralKey == "" && env.RecipientID == "") {
			return store.FileChunkTTLSeconds
		}
	}
	return 7 * 24 * 60 * 60
}

func (m *Messenger) handleChunkStore(peerID string, req protocol.ChunkStoreRequest) error {
	account := m.account()
	saved, err := m.store.IsSavedFile(req.FileID)
	if err != nil {
		return err
	}
	if saved && !m.isAuthorizedReplicaPeer(peerID) {
		return fmt.Errorf("private attachment requires an account replica")
	}
	if req.Hash != "" && chunk.RegisteredHash(req.Data) != req.Hash {
		return fmt.Errorf("chunk hash mismatch")
	}
	ttl := req.TTLSeconds
	if ttl <= 0 {
		ttl = legacyChunkTTL(req.RecipientID, req.Data)
	}
	if err := m.store.StoreChunk(req.FileID, req.ChunkIndex, req.Data, ttl); err != nil {
		return err
	}
	// A quality-report outage must neither discard data nor prevent the ACK
	// for data that is already safely stored.
	if !saved && req.RecipientID != "" && req.RecipientID != account.Key && req.Hash != "" && req.SenderID != "" {
		report := func() {
			payload := fmt.Sprintf("muninn/reported/v1\n%s\n%d\n%s\n%s", req.FileID, req.ChunkIndex, req.Hash, peerID)
			request := muninn.ChunkReportRequest{ReporterID: m.ID, FileID: req.FileID, ChunkIndex: req.ChunkIndex, Hash: req.Hash, Signature: crypto.EncodeKey(crypto.Sign(account.signPrivate, []byte(payload)))}
			if err := m.muninnClient.ReportChunk(m.ctx, peerID, request); err != nil {
				log.Printf("chunk %s/%d retained despite report failure", req.FileID, req.ChunkIndex)
			}
		}
		if m.async != nil {
			m.async.trySubmit(report)
		} else {
			report()
		}
	}
	m.scheduleReadyFile(req.FileID)
	return nil
}

func (m *Messenger) handleChunkGet(peerID string, req protocol.ChunkGetRequest) ([]byte, int, bool) {
	saved, err := m.store.IsSavedFile(req.FileID)
	if err != nil || (saved && !m.isAuthorizedReplicaPeer(peerID)) {
		return nil, 0, false
	}
	data, ttl, err := m.store.GetChunkWithTTL(req.FileID, req.ChunkIndex)
	if err != nil || data == nil {
		log.Printf("chunk get err: %v %s %d", err, req.FileID, req.ChunkIndex)
		return nil, 0, false
	}
	log.Printf("sent chunk: %s %d", req.FileID, req.ChunkIndex)
	return data, ttl, true
}

func (m *Messenger) pendingChunkLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.distributePendingChunks()
		case <-m.ctx.Done():
			return
		}
	}
}

func (m *Messenger) chunkCleanupLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			now := time.Now()
			if err := m.store.DeleteExpiredChunks(now); err != nil {
				log.Printf("cleanup expired chunks: %v", err)
			}
			if updates, err := m.store.ExpirePending(now); err != nil {
				log.Printf("cleanup expired pending chunks: %v", err)
			} else {
				for _, data := range updates {
					m.publishPlacement(data)
				}
			}
			if err := m.store.DeleteChunksWithMessage(); err != nil {
				log.Printf("cleanup message chunks: %v", err)
			}
			if err := m.store.DeleteExpiredFailedChunks(time.Now().Unix()); err != nil {
				log.Printf("cleanup expired failed chunks: %v", err)
			}
		case <-m.ctx.Done():
			return
		}
	}
}

func (m *Messenger) retryFailedChunks(recipientID string) {
	failed, err := m.store.ListFailedChunks(recipientID)
	if err != nil || len(failed) == 0 {
		return
	}

	now := time.Now().Unix()
	seenFile := make(map[string]bool)

	for _, fc := range failed {
		if fc.CreatedAt+int64(fc.TTLSeconds) <= now {
			m.store.DeleteFailedChunk(fc.FileID, fc.ChunkIndex)
			continue
		}
		if seenFile[fc.FileID] {
			continue
		}
		seenFile[fc.FileID] = true

		records, err := m.muninnClient.GetChunksByFileID(m.ctx, fc.FileID)
		if err != nil || len(records) == 0 {
			continue
		}

		// Keep the retry record through validation, sender lookup, decryption,
		// and the message transaction. Receiving bytes alone is not delivery.
		m.collectAndProcessMessage(fc.FileID, records)
	}
}

func (m *Messenger) deleteChunksAndReturn(msgID string) {
	if err := m.store.DeleteChunks(msgID); err != nil {
		log.Printf("delete chunks for %s: %v", msgID, err)
	}
}

func (m *Messenger) requestMissingChunk(fileID string, chunkIndex int, senderID string) {
	m.requestMissingChunkWithContext(m.ctx, fileID, chunkIndex, senderID)
}

func (m *Messenger) requestMissingChunkWithContext(ctx context.Context, fileID string, chunkIndex int, senderID string) {
	targets := []string{}
	p := m.findPeerByKeyWithContext(ctx, senderID)
	if p == nil {
		return
	}
	if len(p.IDS) == 0 {
		p = m.refreshPeerByKey(ctx, senderID)
		if p == nil {
			return
		}
	}
	targets = p.IDS
	for _, pid := range targets {
		if ctx.Err() != nil {
			return
		}
		if m.IsPeerConnected(pid) {
			m.transport.SendChunkGet(pid, protocol.ChunkGetRequest{
				FileID: fileID, ChunkIndex: chunkIndex,
			})
		} else if pid == senderID {
			m.async.trySubmit(func() {
				if ctx.Err() != nil {
					return
				}
				if err := m.ConnectPeer(pid); err != nil {
					log.Printf("connect to %s for missing chunk: %v", pid, err)
				}
			})
		}
	}
}

// Fetch the directory manifest once per download pass. A retry refreshes
// the holder list. Private attachments never query the directory.
func (m *Messenger) requestMissingFileChunks(ctx context.Context, f FileMeta, local map[int][]byte, senderID, preferredPeerID string) {
	saved, err := m.store.IsSavedFile(f.FileID)
	if err != nil {
		return
	}
	var holders map[int][]muninn.ChunkRecord
	for i := 0; i < f.TotalChunks; i++ {
		if ctx.Err() != nil {
			return
		}
		if _, ok := local[i]; ok {
			continue
		}
		if saved {
			m.requestSavedFileChunk(ctx, f.FileID, i, preferredPeerID)
			continue
		}
		if holders == nil {
			holders = make(map[int][]muninn.ChunkRecord)
			records, err := m.muninnClient.GetChunksByFileID(ctx, f.FileID)
			if err == nil {
				for _, rec := range records {
					holders[rec.ChunkIndex] = append(holders[rec.ChunkIndex], rec)
				}
			}
		}
		m.requestMissingChunkFromPeer(ctx, f.FileID, i, senderID, preferredPeerID, holders[i])
	}
}

func (m *Messenger) requestMissingChunkFromPeer(ctx context.Context, fileID string, chunkIndex int, senderID, preferredPeerID string, records []muninn.ChunkRecord) {
	if ctx.Err() != nil {
		return
	}
	if preferredPeerID != "" && m.IsPeerConnected(preferredPeerID) {
		_ = m.transport.SendChunkGet(preferredPeerID, protocol.ChunkGetRequest{
			FileID: fileID, ChunkIndex: chunkIndex,
		})
	} else if preferredPeerID != "" && chunkIndex == 0 {
		m.async.trySubmit(func() {
			if ctx.Err() != nil {
				return
			}
			if err := m.ConnectPeer(preferredPeerID); err != nil {
				log.Printf("connect to relogin source %s for file %s: %v", preferredPeerID, fileID, err)
				return
			}
			for attempt := 0; attempt < 50; attempt++ {
				select {
				case <-ctx.Done():
					return
				case <-time.After(100 * time.Millisecond):
				}
				if m.IsPeerConnected(preferredPeerID) {
					_ = m.transport.SendChunkGet(preferredPeerID, protocol.ChunkGetRequest{
						FileID: fileID, ChunkIndex: chunkIndex,
					})
					return
				}
			}
		})
	}

	m.requestMissingChunkWithContext(ctx, fileID, chunkIndex, senderID)
	for _, record := range records {
		if _, ok := m.getChunkDataWithContext(ctx, record); ok {
			return
		}
	}
}

func (m *Messenger) getChunkData(rec muninn.ChunkRecord) ([]byte, bool) {
	return m.getChunkDataWithContext(m.ctx, rec)
}

func (m *Messenger) getChunkDataWithContext(ctx context.Context, rec muninn.ChunkRecord) ([]byte, bool) {
	if ctx.Err() != nil {
		return nil, false
	}
	data, err := m.store.GetChunk(rec.FileID, rec.ChunkIndex)
	if err == nil && data != nil {
		return data, true
	}

	if rec.PeerID == m.ID {
		return nil, false
	}

	log.Printf("send chunk get to %s", rec.PeerID)
	if m.IsPeerConnected(rec.PeerID) {
		m.transport.SendChunkGet(rec.PeerID, protocol.ChunkGetRequest{
			FileID:     rec.FileID,
			ChunkIndex: rec.ChunkIndex,
		})
	} else {
		m.ConnectPeer(rec.PeerID)
		m.async.trySubmit(func() {
			for i := 0; i < 50; i++ {
				select {
				case <-ctx.Done():
					return
				case <-time.After(100 * time.Millisecond):
				}
				if m.IsPeerConnected(rec.PeerID) {
					m.transport.SendChunkGet(rec.PeerID, protocol.ChunkGetRequest{
						FileID:     rec.FileID,
						ChunkIndex: rec.ChunkIndex,
					})
					return
				}
			}
			log.Printf("getChunkData: failed to connect to %s within 5s", rec.PeerID)
		})
	}

	return nil, false
}

func (m *Messenger) StoredChunkData(fileID string, chunkIndex int) ([]byte, bool) {
	data, err := m.store.GetChunk(fileID, chunkIndex)
	if err != nil || data == nil {
		return nil, false
	}
	return data, true
}

func (m *Messenger) InjectChunk(fileID string, chunkIndex int, data []byte) {
	if err := m.store.StoreChunk(fileID, chunkIndex, data, legacyChunkTTL("", data)); err != nil {
		log.Printf("inject chunk: %v", err)
	}
	m.async.submit(func() {
		m.checkPendingMessages()
		m.scheduleReadyFile(fileID)
	})
}

func (m *Messenger) ListFailedChunks() ([]store.FailedChunk, error) {
	account := m.account()
	return m.store.ListFailedChunks(account.Key)
}

func (m *Messenger) IsChunkFailed(fileID string, chunkIndex int) bool {
	failed, err := m.store.IsChunkFailed(fileID, chunkIndex)
	if err != nil {
		log.Printf("read failed chunk state: %v", err)
	}
	return failed
}
