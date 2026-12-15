package messenger

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/chunk"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/protocol"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func savedTestMessenger(t *testing.T, endpoint string) *Messenger {
	m := newDeliveryTestMessenger(t, endpoint)
	m.downloadsDir = t.TempDir()
	m.pendingFileDownloads = make(map[string]*pendingFileDownload)
	m.replicaPeers = make(map[string]bool)
	m.async = &asyncPool{ctx: m.ctx, jobs: make(chan func(), 20)}
	return m
}

func assertNoSavedDelivery(t *testing.T, m *Messenger) {
	t.Helper()
	queued, err := m.store.GetUnplacedChunks()
	if err != nil || len(queued) != 0 {
		t.Fatalf("private data entered outbox: %d chunks, %v", len(queued), err)
	}
	notifications, err := m.PendingNotifications()
	if err != nil || len(notifications) != 0 {
		t.Fatalf("private messages created notifications: %d, %v", len(notifications), err)
	}
}

func TestSavedMessagesOfflinePersistenceAndReplication(t *testing.T) {
	var requests atomic.Int32
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "offline", http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	m := savedTestMessenger(t, srv.URL)
	events := m.SubscribeMessages()
	defer m.UnsubscribeMessages(events)
	for _, send := range []func(string, string, []string, int) error{m.SendMessage, m.SendMessageSync} {
		if err := send(SavedMessagesChatID, "private note", nil, 1); err != nil {
			t.Fatal(err)
		}
		select {
		case msg := <-events:
			if msg.ChatID != SavedMessagesChatID || msg.SendError != "" {
				t.Fatalf("unexpected saved event: %+v", msg)
			}
			if err := m.MarkMessageRead(msg.MsgID); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("saved message was not published")
		}
	}
	if len(m.async.jobs) != 0 || requests.Load() != 0 {
		t.Fatal("saving a note scheduled delivery or accessed the network")
	}
	assertNoSavedDelivery(t, m)
	if err := m.store.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	m.store, err = store.New(m.appConfig.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := m.GetMessages(SavedMessagesChatID); len(got) != 2 {
		t.Fatalf("saved history after restart: %+v", got)
	}
	if err := m.DeleteChat(SavedMessagesChatID); err == nil {
		t.Fatal("built-in chat can be deleted")
	}
	for _, relogin := range []bool{false, true} {
		replica := savedTestMessenger(t, srv.URL)
		if relogin {
			compressed, _, err := m.buildReloginReplica()
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := decodeReloginReplica(compressed)
			if err != nil {
				t.Fatal(err)
			}
			if err := replica.store.ImportReplicationSnapshot(snapshot); err != nil {
				t.Fatal(err)
			}
		} else {
			delta, err := m.store.ExportMessagesForStateSync(time.Time{}, time.Now().UTC())
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := replica.store.ImportStateSyncMessages(delta.Messages); err != nil {
					t.Fatal(err)
				}
			}
		}
		if got := replica.GetMessages(SavedMessagesChatID); len(got) != 2 {
			t.Fatalf("relogin=%v: replicated history: %+v", relogin, got)
		}
		assertNoSavedDelivery(t, replica)
	}
}

func TestSavedAttachmentsStayPrivateAndSurviveSourceRemoval(t *testing.T) {
	var requests atomic.Int32
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		// Same username, different signing key is not an account replica.
		_ = json.NewEncoder(w).Encode(muninn.Peer{ID: "stranger", Login: "receiver", SignatureKey: "other-key", LastSeen: time.Now(), TTLSeconds: 120})
	}))
	defer srv.Close()
	m := savedTestMessenger(t, srv.URL)
	contents := bytes.Repeat([]byte("private attachment\n"), chunk.ChunkSize)
	path := filepath.Join(t.TempDir(), "note.txt")
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
	if err := m.SendMessageSync(SavedMessagesChatID, "with file", []string{path}, 1); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	for len(m.async.jobs) > 0 {
		(<-m.async.jobs)()
	}
	msg := m.GetMessages(SavedMessagesChatID)[0]
	file := msg.Files[0]
	data, err := os.ReadFile(file.FilePath)
	if err != nil || !bytes.Equal(data, contents) {
		t.Fatalf("saved file was not reconstructed from SQLite: %v", err)
	}
	if requests.Load() != 0 {
		t.Fatal("saving attachment accessed network")
	}
	assertNoSavedDelivery(t, m)
	if err := m.store.DeleteExpiredChunks(time.Now().Add(364 * 24 * time.Hour)); err != nil {
		t.Fatal(err)
	}
	req := protocol.ChunkGetRequest{FileID: file.FileID, ChunkIndex: 0}
	if _, _, ok := m.handleChunkGet("stranger", req); ok {
		t.Fatal("private attachment exposed to another account")
	}
	m.replicaPeers["own-device"] = true
	if _, ttl, ok := m.handleChunkGet("own-device", req); !ok || ttl > 31536000 || ttl < 31535940 {
		t.Fatal("private chunk expired or unavailable to own device")
	}

	delta, err := m.store.ExportMessagesForStateSync(time.Time{}, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.sanitizeStateSyncMessages(delta.Messages); err != nil {
		t.Fatal(err)
	}
	replica := savedTestMessenger(t, srv.URL)
	replica.ID = "replica-endpoint"
	replica.Key, replica.signPublic = m.Key, m.signPublic
	replica.replicaPeers[m.ID] = true
	if _, err := replica.store.ImportStateSyncMessages(delta.Messages); err != nil {
		t.Fatal(err)
	}
	if saved, err := replica.store.IsSavedFile(file.FileID); err != nil || !saved {
		t.Fatalf("import lost attachment privacy: %v, %v", saved, err)
	}
	chunks, err := m.store.ListChunks(file.FileID)
	if err != nil {
		t.Fatal(err)
	}
	for index, data := range chunks {
		req := protocol.ChunkStoreRequest{FileID: file.FileID, ChunkIndex: index, Data: data}
		if err := replica.handleChunkStore("stranger", req); err == nil {
			t.Fatal("accepted private chunks from another account")
		}
		if err := replica.handleChunkStore(m.ID, req); err != nil {
			t.Fatal(err)
		}
	}
	replica.resumeFileDownloads()
	for len(replica.async.jobs) > 0 {
		(<-replica.async.jobs)()
	}
	restored := replica.GetMessages(SavedMessagesChatID)[0].Files[0]
	data, err = os.ReadFile(restored.FilePath)
	if err != nil || !bytes.Equal(data, contents) || restored.FilePath == file.FilePath {
		t.Fatalf("replica did not reconstruct its own copy: %v", err)
	}
	assertNoSavedDelivery(t, replica)
	for _, device := range []*Messenger{m, replica} {
		if err := device.store.DeleteExpiredChunks(time.Now().Add(365 * 24 * time.Hour)); err != nil {
			t.Fatal(err)
		}
		if data, ok := device.StoredChunkData(file.FileID, 0); ok || data != nil {
			t.Fatal("expired private chunk still available")
		}
		if saved, err := device.store.IsSavedFile(file.FileID); err != nil || !saved {
			t.Fatal("expiry removed private marker")
		}
		history := device.GetMessages(SavedMessagesChatID)
		if len(history) != 1 || len(history[0].Files) != 1 {
			t.Fatal("expiry removed saved history")
		}
		if got, err := os.ReadFile(history[0].Files[0].FilePath); err != nil || !bytes.Equal(got, contents) {
			t.Fatal("expiry changed the downloaded file", err)
		}
	}
	// No own peer available: missing chunks must not fall back to Muninn or
	// third-party storage peers. A nil transport would also catch such a fallback.
	replica.replicaPeers = map[string]bool{}
	before := requests.Load()
	replica.requestMissingFileChunks(replica.ctx, file, nil, m.Key, "")
	if requests.Load() != before {
		t.Fatal("private chunk lookup escaped to the directory")
	}
}

func TestSavedMessageAttachmentFailureIsAtomic(t *testing.T) {
	m := savedTestMessenger(t, "rns://00000000000000000000000000000000")
	if err := m.SendMessage(SavedMessagesChatID, "not saved", []string{filepath.Join(t.TempDir(), "missing")}, 0); err == nil {
		t.Fatal("missing attachment was accepted")
	}
	if len(m.GetMessages(SavedMessagesChatID)) != 0 {
		t.Fatal("part of rejected message was saved")
	}
	assertNoSavedDelivery(t, m)
}

func TestHistoryExportRechecksReplicaAfterRemoteSwitch(t *testing.T) {
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(muninn.Peer{ID: "reused", Login: "receiver", SignatureKey: "other", LastSeen: time.Now(), TTLSeconds: 120})
	}))
	defer srv.Close()
	m := savedTestMessenger(t, srv.URL)
	m.replicaPeers["reused"] = true
	m.handleStateSyncRequest("reused", protocol.StateSyncRequest{RequestID: "after-change"})
	if m.replicaPeers["reused"] {
		t.Fatal("retained previous account binding")
	}
}
