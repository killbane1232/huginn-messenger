package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/rnsnet"
)

// Network is the Reticulum link and RPC surface used by a running core.
type Network interface {
	rnsnet.Caller
	Address() string
	Handle(string, rnsnet.Handler) error
	OnPeers(connected, disconnected func(string))
	OnNotification(func(string, []byte))
	Connect(context.Context, string) error
	IsConnected(string) bool
	Disconnect(string)
	Done() <-chan struct{}
	Close()
}

type Handlers struct {
	AccountKey        func() string
	ChatMsgChan       chan protocol.ChatMessage
	ChunkStore        func(peerID string, req protocol.ChunkStoreRequest) error
	ChunkGet          func(peerID string, req protocol.ChunkGetRequest) (data []byte, ttlSeconds int, ok bool)
	ReloginReq        func(peerID string, req protocol.ReloginRequest)
	ReloginResp       func(peerID string, resp protocol.ReloginResponse)
	ReloginChunk      func(peerID string, chunk protocol.ReloginChunk)
	StateSyncReq      func(peerID string, req protocol.StateSyncRequest)
	StateSyncManifest func(peerID string, manifest protocol.StateSyncManifest)
	StateSyncChunk    func(peerID string, chunk protocol.StateSyncChunk)
	StateSyncAck      func(peerID string, ack protocol.StateSyncAck)
	PeerConnected     func(peerID string)
	PeerDisconnected  func(peerID string)
}

type chunkStoreWaiter struct {
	peerID string
	result chan protocol.ChunkStoreAck
}

type Manager struct {
	Handlers
	network    Network
	workers    sync.WaitGroup
	chunkAckMu sync.Mutex
	chunkAcks  map[string]chunkStoreWaiter
}

func New(network Network, handlers Handlers) (*Manager, error) {
	m := &Manager{network: network, Handlers: handlers, chunkAcks: make(map[string]chunkStoreWaiter)}
	if err := m.listen(); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Manager) onMessage(remoteID string, env protocol.Envelope) {
	switch env.Type {
	case protocol.MsgTypeChat:
		var chat protocol.ChatMessage
		if json.Unmarshal(env.Data, &chat) == nil {
			chat.From = remoteID
			// Bind frames from older senders to the account active at enqueue time.
			if chat.RecipientKey == "" && m.AccountKey != nil {
				chat.RecipientKey = m.AccountKey()
			}
			select {
			case m.ChatMsgChan <- chat:
			default:
			}
		}
	case protocol.MsgTypeChunkStore:
		if m.ChunkStore == nil {
			return
		}
		var req protocol.ChunkStoreRequest
		if json.Unmarshal(env.Data, &req) == nil {
			m.ChunkStore(remoteID, req)
		}
	case protocol.MsgTypeChunkStoreBatch:
		if m.ChunkStore == nil {
			return
		}
		var batch protocol.ChunkStoreBatchRequest
		if json.Unmarshal(env.Data, &batch) == nil {
			m.storeChunkBatch(remoteID, batch)
		}
	case protocol.MsgTypeChunkStoreAck:
		var ack protocol.ChunkStoreAck
		if json.Unmarshal(env.Data, &ack) == nil {
			m.acceptChunkStoreAck(remoteID, ack)
		}
	case protocol.MsgTypeChunkGet:
		if m.ChunkGet == nil {
			return
		}
		var req protocol.ChunkGetRequest
		if json.Unmarshal(env.Data, &req) == nil {
			data, ttl, ok := m.ChunkGet(remoteID, req)
			if ok {
				m.sendEnvelope(remoteID, protocol.MsgTypeChunkData, protocol.ChunkStoreRequest{
					FileID:     req.FileID,
					ChunkIndex: req.ChunkIndex,
					Data:       data,
					TTLSeconds: ttl,
				})
			}
		}
	case protocol.MsgTypeChunkData:
		if m.ChunkStore == nil {
			return
		}
		var msg protocol.ChunkStoreRequest
		if json.Unmarshal(env.Data, &msg) == nil {
			m.ChunkStore(remoteID, msg)
		}
	case protocol.MsgTypeReloginRequest:
		if m.ReloginReq == nil {
			return
		}
		var req protocol.ReloginRequest
		if json.Unmarshal(env.Data, &req) == nil {
			m.ReloginReq(remoteID, req)
		}
	case protocol.MsgTypeReloginResponse:
		if m.ReloginResp == nil {
			return
		}
		var resp protocol.ReloginResponse
		if json.Unmarshal(env.Data, &resp) == nil {
			m.ReloginResp(remoteID, resp)
		}
	case protocol.MsgTypeReloginChunk:
		if m.ReloginChunk == nil {
			return
		}
		var chunk protocol.ReloginChunk
		if json.Unmarshal(env.Data, &chunk) == nil {
			m.ReloginChunk(remoteID, chunk)
		}
	case protocol.MsgTypeStateSyncRequest:
		if m.StateSyncReq == nil {
			return
		}
		var req protocol.StateSyncRequest
		if json.Unmarshal(env.Data, &req) == nil {
			m.StateSyncReq(remoteID, req)
		}
	case protocol.MsgTypeStateSyncManifest:
		if m.StateSyncManifest == nil {
			return
		}
		var manifest protocol.StateSyncManifest
		if json.Unmarshal(env.Data, &manifest) == nil {
			m.StateSyncManifest(remoteID, manifest)
		}
	case protocol.MsgTypeStateSyncChunk:
		if m.StateSyncChunk == nil {
			return
		}
		var chunk protocol.StateSyncChunk
		if json.Unmarshal(env.Data, &chunk) == nil {
			m.StateSyncChunk(remoteID, chunk)
		}
	case protocol.MsgTypeStateSyncAck:
		if m.StateSyncAck == nil {
			return
		}
		var ack protocol.StateSyncAck
		if json.Unmarshal(env.Data, &ack) == nil {
			m.StateSyncAck(remoteID, ack)
		}
	}
}

func (m *Manager) sendEnvelope(remoteID, msgType string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal %s payload: %w", msgType, err)
	}
	env := protocol.Envelope{Type: msgType, Data: data}
	raw, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal %s envelope: %w", msgType, err)
	}

	_, err = m.network.Call(context.Background(), remoteID, protocol.Path, raw)
	return err
}

func (m *Manager) SendMessage(remoteID, text string, timestamp time.Time, msgID string) error {
	return m.SendMessageTo(remoteID, "", text, timestamp, msgID)
}

func (m *Manager) SendMessageTo(remoteID, recipientKey, text string, timestamp time.Time, msgID string) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeChat, protocol.ChatMessage{RecipientKey: recipientKey, From: m.network.Address(), Text: text, Timestamp: timestamp, MsgID: msgID})
}

func (m *Manager) SendChunkStore(remoteID string, req protocol.ChunkStoreRequest) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeChunkStore, req)
}

func (m *Manager) SendChunkStoreBatch(remoteID string, batch protocol.ChunkStoreBatchRequest) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeChunkStoreBatch, batch)
}

func (m *Manager) SendChunkGet(remoteID string, req protocol.ChunkGetRequest) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeChunkGet, req)
}

func (m *Manager) SendReloginRequest(remoteID string, req protocol.ReloginRequest) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeReloginRequest, req)
}

func (m *Manager) SendReloginResponse(remoteID string, resp protocol.ReloginResponse) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeReloginResponse, resp)
}

func (m *Manager) SendReloginChunk(remoteID string, chunk protocol.ReloginChunk) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeReloginChunk, chunk)
}

func (m *Manager) SendStateSyncRequest(remoteID string, req protocol.StateSyncRequest) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeStateSyncRequest, req)
}

func (m *Manager) SendStateSyncManifest(remoteID string, manifest protocol.StateSyncManifest) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeStateSyncManifest, manifest)
}

func (m *Manager) SendStateSyncChunk(remoteID string, chunk protocol.StateSyncChunk) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeStateSyncChunk, chunk)
}

func (m *Manager) SendStateSyncAck(remoteID string, ack protocol.StateSyncAck) error {
	return m.sendEnvelope(remoteID, protocol.MsgTypeStateSyncAck, ack)
}

func (m *Manager) IsConnected(peer string) bool { return m.network.IsConnected(peer) }
func (m *Manager) Close(peer string)            { m.network.Disconnect(peer) }
func (m *Manager) CloseAll() {
	m.network.Close()
	m.workers.Wait()
}
