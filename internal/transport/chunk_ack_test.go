package transport

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

func connectedChunkManagers(t *testing.T, store func(string, protocol.ChunkStoreRequest) error) (*Manager, *Manager) {
	t.Helper()
	a, err := New(rnstest.NamedEndpoint("a"), Handlers{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.CloseAll)
	b, err := New(rnstest.NamedEndpoint("b"), Handlers{ChunkStore: store})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.CloseAll)
	if err := a.Connect(context.Background(), "b"); err != nil {
		t.Fatal(err)
	}
	return a, b
}

func TestChunkStorageAcknowledgementFollowsSuccessfulWrite(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var saved atomic.Int32
	a, _ := connectedChunkManagers(t, func(_ string, req protocol.ChunkStoreRequest) error {
		if fail.Load() {
			return errors.New("disk full")
		}
		saved.Add(1)
		return nil
	})
	batch := protocol.ChunkStoreBatchRequest{Chunks: []protocol.ChunkStoreRequest{{FileID: "file", ChunkIndex: 0, Data: []byte("payload")}}}
	if err := a.SendChunkStoreBatchConfirmed(context.Background(), "b", batch); err == nil {
		t.Fatal("failed write was acknowledged as stored")
	}
	fail.Store(false)
	if err := a.SendChunkStoreBatchConfirmed(context.Background(), "b", batch); err != nil {
		t.Fatal(err)
	}
	if saved.Load() != 1 {
		t.Fatal("ACK arrived before the payload was stored")
	}
	a.chunkAckMu.Lock()
	remaining := len(a.chunkAcks)
	a.chunkAckMu.Unlock()
	if remaining != 0 {
		t.Fatal("acknowledgement waiter leaked")
	}
}

func TestLegacyStorageWithoutAckStaysUnconfirmed(t *testing.T) {
	var saved atomic.Int32
	a, b := connectedChunkManagers(t, func(_ string, _ protocol.ChunkStoreRequest) error { saved.Add(1); return nil })
	// An old peer ignores the additive request_id field and sends no ACK.
	err := b.network.Handle(protocol.Path, func(peer string, data []byte) ([]byte, error) {
		var env protocol.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return nil, err
		}
		var batch protocol.ChunkStoreBatchRequest
		if err := json.Unmarshal(env.Data, &batch); err != nil {
			return nil, err
		}
		batch.RequestID = ""
		env.Data, _ = json.Marshal(batch)
		b.onMessage(peer, env)
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err = a.SendChunkStoreBatchConfirmed(ctx, "b", protocol.ChunkStoreBatchRequest{Chunks: []protocol.ChunkStoreRequest{{FileID: "file", Data: []byte("payload")}}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("missing ACK error=%v", err)
	}
	if saved.Load() != 1 {
		t.Fatal("legacy storage must still receive the compatible payload")
	}
}

func TestChunkStorageAckMustMatchRequestAndPeer(t *testing.T) {
	m := &Manager{chunkAcks: map[string]chunkStoreWaiter{}}
	result := make(chan protocol.ChunkStoreAck, 1)
	m.chunkAcks["request"] = chunkStoreWaiter{peerID: "b", result: result}
	m.acceptChunkStoreAck("other", protocol.ChunkStoreAck{RequestID: "request"})
	m.acceptChunkStoreAck("b", protocol.ChunkStoreAck{RequestID: "different"})
	if len(result) != 0 {
		t.Fatal("unrelated acknowledgement completed a transfer")
	}
	m.acceptChunkStoreAck("b", protocol.ChunkStoreAck{RequestID: "request"})
	if len(result) != 1 {
		t.Fatal("matching acknowledgement was ignored")
	}
}
