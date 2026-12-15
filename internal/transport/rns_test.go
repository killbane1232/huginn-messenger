package transport

import (
	"context"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

// An RNS worker handles the chunk directly, without resubmitting to the application pool.
func TestRNSWorkerStoresChunkData(t *testing.T) {
	stored := make(chan protocol.ChunkStoreRequest, 1)
	a, b := connectedChunkManagers(t, func(peer string, req protocol.ChunkStoreRequest) error {
		if peer != "a" {
			t.Errorf("peer: %s", peer)
		}
		stored <- req
		return nil
	})
	if err := a.sendEnvelope("b", protocol.MsgTypeChunkData, protocol.ChunkStoreRequest{FileID: "file", Data: []byte("ciphertext")}); err != nil {
		t.Fatal(err)
	}
	select {
	case req := <-stored:
		if req.FileID != "file" || string(req.Data) != "ciphertext" {
			t.Fatalf("unexpected chunk: %+v", req)
		}
	case <-time.After(time.Second):
		t.Fatal("chunk not stored")
	}
	a.Close("b")
	if a.IsConnected("b") || b.IsConnected("a") {
		t.Fatal("link stayed open")
	}
}

func TestRNSChatUsesAuthenticatedSender(t *testing.T) {
	received := make(chan protocol.ChatMessage, 1)
	rx, err := New(rnstest.NamedEndpoint("receiver"), Handlers{ChatMsgChan: received})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.CloseAll()
	tx := rnstest.NamedEndpoint("sender")
	defer tx.Close()
	if _, err := tx.Call(context.Background(), "receiver", protocol.Path, []byte(`{"type":"chat","data":{"from":"other","text":"hello"}}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-received:
		if msg.From != "sender" || msg.Text != "hello" {
			t.Fatalf("wrong message: %+v", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("missing chat")
	}
}

func TestRNSReplicationManifestProcessedBeforeChunks(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	chunks := make(chan struct{}, 1)
	rx, err := New(rnstest.NamedEndpoint("rx"), Handlers{
		StateSyncManifest: func(string, protocol.StateSyncManifest) { close(entered); <-release },
		StateSyncChunk:    func(string, protocol.StateSyncChunk) { chunks <- struct{}{} },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rx.CloseAll()
	tx, err := New(rnstest.NamedEndpoint("tx"), Handlers{})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.CloseAll()
	if err := tx.SendStateSyncManifest("rx", protocol.StateSyncManifest{TransferID: "v1", ChunkCount: 1}); err != nil {
		close(release)
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("no manifest")
	}
	if err := tx.SendStateSyncChunk("rx", protocol.StateSyncChunk{TransferID: "v1"}); err != nil {
		close(release)
		t.Fatal(err)
	}
	select {
	case <-chunks:
		close(release)
		t.Fatal("chunk overtook manifest")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case <-chunks:
	case <-time.After(time.Second):
		t.Fatal("missing replication chunk")
	}
}

func TestChunkGetPreservesRemainingTTL(t *testing.T) {
	received := make(chan protocol.ChunkStoreRequest, 1)
	holder, err := New(rnstest.NamedEndpoint("holder"), Handlers{
		ChunkGet: func(peer string, req protocol.ChunkGetRequest) ([]byte, int, bool) {
			return []byte("piece"), 42, true
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer holder.CloseAll()
	receiver, err := New(rnstest.NamedEndpoint("reader"), Handlers{
		ChunkStore: func(peer string, part protocol.ChunkStoreRequest) error {
			received <- part
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.CloseAll()
	if err := receiver.Connect(context.Background(), "holder"); err != nil {
		t.Fatal(err)
	}
	if err := receiver.SendChunkGet("holder", protocol.ChunkGetRequest{FileID: "document", ChunkIndex: 7}); err != nil {
		t.Fatal(err)
	}
	select {
	case part := <-received:
		if part.FileID != "document" || part.ChunkIndex != 7 || string(part.Data) != "piece" || part.TTLSeconds != 42 {
			t.Fatalf("reply lost remaining TTL: %+v", part)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing chunk reply")
	}
}
