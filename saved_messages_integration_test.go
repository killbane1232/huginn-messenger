package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/messenger"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestSavedMessagesReplicateWhileConnectedWithoutDelivery(t *testing.T) {
	mn := newTestMuninnServer()
	t.Cleanup(mn.Close)
	newClient := func(dbPath string) *messenger.Messenger {
		t.Helper()
		m, err := messenger.New("alice", muninn.NewClient(mn.URL()), dbPath,
			messenger.WithICEServers(nil), messenger.WithPoll())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Shutdown)
		if err := m.Register(); err != nil {
			t.Fatal(err)
		}
		return m
	}
	primaryDB := filepath.Join(t.TempDir(), "primary.db")
	primary := newClient(primaryDB)
	keys, err := keysJSONFromDB(t, primaryDB)
	if err != nil {
		t.Fatal(err)
	}
	replicaDB := filepath.Join(t.TempDir(), "replica.db")
	seedReplicaDatabase(t, replicaDB, "alice", "alice-replica", string(keys))
	replica := newClient(replicaDB)
	stranger := newClient(filepath.Join(t.TempDir(), "stranger.db"))
	if stranger.Key == primary.Key {
		t.Fatal("test requires another account with the same username")
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) &&
		(!primary.IsPeerConnected(replica.ID) || !replica.IsPeerConnected(primary.ID) ||
			lastStateCheckFromDB(t, primaryDB, replica.ID).IsZero() || lastStateCheckFromDB(t, replicaDB, primary.ID).IsZero()) {
		time.Sleep(50 * time.Millisecond)
	}
	if lastStateCheckFromDB(t, primaryDB, replica.ID).IsZero() {
		t.Fatal("initial state sync did not finish")
	}
	// Private names must also propagate after the initial checkpoint, both ways.
	if err := primary.SetPeerName("bob:signature", "Мой Боб"); err != nil {
		t.Fatal(err)
	}
	if err := replica.SetPeerName("carol:signature", "Моя Кэрол"); err != nil {
		t.Fatal(err)
	}
	hasName := func(m *messenger.Messenger, key, name string) bool {
		for _, p := range m.GetPeers() {
			if p.Key() == key && p.CustomName == name {
				return true
			}
		}
		return false
	}
	// Save after the initial snapshot has been acknowledged, without disconnecting.
	contents := bytes.Repeat([]byte("private file contents\n"), 300)
	path := filepath.Join(t.TempDir(), "saved.txt")
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
	if err := primary.SendMessage(messenger.SavedMessagesChatID, "from primary", []string{path}, 1); err != nil {
		t.Fatal(err)
	}
	if err := replica.SendMessageSync(messenger.SavedMessagesChatID, "from replica", nil, 1); err != nil {
		t.Fatal(err)
	}
	events := replica.SubscribeMessages()
	defer replica.UnsubscribeMessages(events)
	deadline = time.Now().Add(35 * time.Second)
	var copiedPath string
	for time.Now().Before(deadline) {
		messages := replica.GetMessages(messenger.SavedMessagesChatID)
		for _, msg := range messages {
			if len(msg.Files) > 0 {
				copiedPath = msg.Files[0].FilePath
			}
		}
		if len(messages) == 2 && len(primary.GetMessages(messenger.SavedMessagesChatID)) == 2 && copiedPath != "" && hasName(replica, "bob:signature", "Мой Боб") && hasName(primary, "carol:signature", "Моя Кэрол") {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, m := range []*messenger.Messenger{primary, replica} {
		if !hasName(m, "bob:signature", "Мой Боб") || !hasName(m, "carol:signature", "Моя Кэрол") {
			t.Fatal("private names did not replicate bidirectionally")
		}
		if got := m.GetMessages(messenger.SavedMessagesChatID); len(got) != 2 {
			t.Fatalf("device %s history: %+v", m.ID, got)
		}
		notifications, err := m.PendingNotifications()
		if err != nil || len(notifications) != 0 {
			t.Fatalf("private notes created notifications: %v", err)
		}
	}
	data, err := os.ReadFile(copiedPath)
	if err != nil || !bytes.Equal(data, contents) {
		t.Fatalf("private attachment did not replicate: %v", err)
	}
	select {
	case event := <-events:
		if event.ChatID != messenger.SavedMessagesChatID || event.Text != "from primary" {
			t.Fatalf("unexpected replicated event: %+v", event)
		}
	default:
		t.Fatal("replica did not publish the note to its open chat")
	}
	if got := stranger.GetMessages(messenger.SavedMessagesChatID); len(got) != 0 {
		t.Fatalf("notes leaked to another account: %+v", got)
	}
	if hasName(stranger, "bob:signature", "Мой Боб") || hasName(stranger, "carol:signature", "Моя Кэрол") {
		t.Fatal("private names leaked to another account")
	}
	mn.mu.Lock()
	registeredChunks := len(mn.chunks)
	mn.mu.Unlock()
	if registeredChunks != 0 {
		t.Fatalf("private chunks registered for external delivery: %d", registeredChunks)
	}
	for _, path := range []string{primaryDB, replicaDB} {
		db, err := store.New(path)
		if err != nil {
			t.Fatal(err)
		}
		queued, err := db.GetUnplacedChunks()
		db.Close()
		if err != nil || len(queued) != 0 {
			t.Fatalf("private chunks in outbox: %d, %v", len(queued), err)
		}
	}
}
