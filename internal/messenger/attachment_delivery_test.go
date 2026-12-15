package messenger

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
	"github.com/killbane1232/huginn-messenger/internal/transport"
)

// Deliver the real encrypted message without the separately stored file.
// Keep the manifest request in flight until the caller can see the caption.
func TestAttachmentDeliveryPublishesTextBeforeStorageReply(t *testing.T) {
	request := make(chan string, 1)
	release := make(chan struct{})
	holder := rnstest.NewEndpoint(t.Name() + "-holder")
	chunkRequests := make(chan protocol.ChunkGetRequest, 1)
	storage, err := transport.New(holder, transport.Handlers{
		ChunkGet: func(_ string, req protocol.ChunkGetRequest) ([]byte, int, bool) {
			chunkRequests <- req
			<-release
			return nil, 0, false
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(storage.CloseAll)
	server := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/api/v1/files/") {
			select {
			case request <- r.URL.Path:
			default:
			}
			<-release
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/files/"), "/chunks")
			_ = json.NewEncoder(w).Encode([]muninn.ChunkRecord{{FileID: id, PeerID: holder.Address(), Persist: true}})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	t.Cleanup(server.Close)

	sender := newDeliveryTestMessenger(t, server.URL)
	sender.ID, sender.Username = "sender-device", "sender"
	sender.Key = sender.Username + ":" + crypto.EncodeKey(sender.signPublic)
	receiver := newDeliveryTestMessenger(t, server.URL)
	receiver.downloadsDir = t.TempDir()
	local := rnstest.NewEndpoint(t.Name() + "-receiver")
	receiver.ID = local.Address()
	receiver.transport, err = transport.New(local, transport.Handlers{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(receiver.transport.CloseAll)
	if err := receiver.ConnectPeer(holder.Address()); err != nil {
		t.Fatal(err)
	}
	rememberKeyboardPeer(t, sender, receiver)
	rememberKeyboardPeer(t, receiver, sender)
	path := filepath.Join(t.TempDir(), "notes.txt")
	if err := os.WriteFile(path, []byte("still on the storage peer"), 0600); err != nil {
		t.Fatal(err)
	}
	const caption = "Read this before downloading the file"
	out, err := sender.prepareOutgoing(receiver.Key, caption, []string{path}, 3600)
	if err != nil || len(out.message.Files) != 1 {
		t.Fatalf("prepare outgoing attachment: %v", err)
	}
	msgID, fileID := out.message.MsgID, out.message.Files[0].FileID
	var records []muninn.ChunkRecord
	for _, part := range out.chunks {
		if part.FileID != msgID {
			continue
		}
		if err := receiver.store.StoreChunk(msgID, part.ChunkIndex, part.Data, part.TTLSeconds); err != nil {
			t.Fatal(err)
		}
		records = append(records, muninn.ChunkRecord{FileID: msgID, ChunkIndex: part.ChunkIndex, SenderID: part.SenderID,
			RecipientID: part.RecipientID, PeerID: receiver.ID, Hash: part.Hash, TTL: part.TTLSeconds})
	}
	if len(records) == 0 {
		t.Fatal("expected encrypted message chunks")
	}

	events := receiver.SubscribeMessages()
	receiver.async = newAsyncPool(receiver.ctx, 2, 8)
	t.Cleanup(func() {
		receiver.cancel()
		close(release)
		receiver.async.wait()
		receiver.UnsubscribeMessages(events)
	})
	delivered := make(chan bool, 1)
	receiver.async.submit(func() { delivered <- receiver.collectAndProcessMessage(msgID, records) })
	select {
	case got := <-request:
		if got != "/api/v1/files/"+fileID+"/chunks" {
			t.Fatalf("unexpected manifest request %s", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the receiver did not request the missing attachment")
	}
	check := func(msg ChatMessage) {
		t.Helper()
		if msg.MsgID != msgID || msg.ChatID != sender.Key || msg.Text != caption || len(msg.Files) != 1 ||
			msg.Files[0].FileID != fileID || msg.Files[0].FilePath != "" {
			t.Fatalf("expected caption and pending attachment without sender's local path: %+v", msg)
		}
	}
	select {
	case msg := <-events:
		check(msg)
	default:
		t.Fatal("storage request started before the message event")
	}
	select {
	case ok := <-delivered:
		if !ok {
			t.Fatal("message delivery failed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("delivery blocked on the attachment response")
	}
	// Let the directory reply, then hold the storage peer's response too.
	release <- struct{}{}
	select {
	case req := <-chunkRequests:
		if req.FileID != fileID || req.ChunkIndex != 0 {
			t.Fatalf("unexpected storage request: %+v", req)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("receiver never requested the file from its storage peer")
	}
	history := make(chan []ChatMessage, 1)
	receiver.async.submit(func() { history <- receiver.GetMessagesDesc(sender.Key, 1, 0) })
	select {
	case page := <-history:
		if len(page) != 1 {
			t.Fatalf("history not committed before storage reply: %+v", page)
		}
		check(page[0])
	case <-time.After(3 * time.Second):
		t.Fatal("history is locked while the storage request is pending")
	}
}

func TestAttachmentDeliveryResumeAcrossFullPages(t *testing.T) {
	m := newDeliveryTestMessenger(t, "")
	// No workers: every item past the tiny queue must remain eligible for
	// periodic retries. 129 messages span two full startup pages and a tail.
	m.async = newAsyncPool(m.ctx, 0, 2)
	const count = 129
	for i := count - 1; i >= 0; i-- {
		id := fmt.Sprintf("file-%03d", i)
		saveDownloadTestMessage(t, m.store, ChatMessage{
			MsgID: "message-" + id, Timestamp: time.Now(), From: "alice", AuthorKey: "alice:key", ChatID: "group",
			Files: []FileMeta{{FileID: id, Filename: id + ".txt", TotalChunks: 1}},
		}, "group")
	}
	m.resumeFileDownloads()
	if len(m.pendingFileDownloads) != count {
		t.Fatalf("expected %d downloads, got %d", count, len(m.pendingFileDownloads))
	}
	for i := range count {
		id := fmt.Sprintf("file-%03d", i)
		if pending := m.pendingFileDownloads[id]; pending == nil || pending.senderID != "alice:key" {
			t.Fatalf("missing or misattributed attachment %s: %+v", id, pending)
		}
	}
}
