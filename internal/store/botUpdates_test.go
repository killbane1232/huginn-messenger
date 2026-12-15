package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func botStore(t *testing.T, path, owner string) *SQLiteStore {
	t.Helper()
	s, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if owner != "" {
		s.EnableBotUpdates(owner)
	}
	return s
}

func botOperation(t *testing.T, s *SQLiteStore, op, consumer string, id int64) BotUpdate {
	t.Helper()
	result, err := s.BotUpdate(BotRequest{Action: op, Consumer: consumer, ID: id})
	if err != nil {
		t.Fatalf("bot operation %s: %v", op, err)
	}
	return result
}

func TestBotIncomingUpdatesSurviveOfflineRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	s := botStore(t, path, "account")
	const count = 135
	for i := range count {
		id := fmt.Sprintf("id-%d", i)
		data := []byte(fmt.Sprintf(`{"msg_id":"%s","text":"fixture"}`, id))
		if err := s.SaveMessage(id, "sender:key", "sender", "sender:key", data, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", count)
	// An unacknowledged offer survives even when no poll was active at exit.
	first := botOperation(t, s, "poll", "second", 0)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = botStore(t, path, "other-account")
	if result := botOperation(t, s, "poll", "first", 0); result.Event != nil {
		t.Fatal("reader from another account saw a pending event")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = botStore(t, path, "account")
	var last int64
	for i := range count {
		event := botOperation(t, s, "poll", "first", 0)
		if event.ID <= last || event.Cursor != last || event.Event == nil || event.Event.Type != "message" {
			t.Fatalf("lost or reordered event %d", i)
		}
		var body struct {
			ID string `json:"msg_id"`
		}
		if err := json.Unmarshal(event.Event.Data, &body); err != nil || body.ID != fmt.Sprintf("id-%d", i) {
			t.Fatalf("wrong event at %d", i)
		}
		if i == 0 {
			if _, err := s.BotUpdate(BotRequest{Action: "ack", Consumer: "first", ID: event.ID + 1}); !errors.Is(err, ErrBotCursor) {
				t.Fatal("skipped an unoffered update")
			}
			if again := botOperation(t, s, "poll", "first", 0); again.ID != event.ID {
				t.Fatal("poll advanced without confirmation")
			}
		}
		last = event.ID
		botOperation(t, s, "ack", "first", last)
		botOperation(t, s, "ack", "first", last)
	}
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", count)
	if again := botOperation(t, s, "poll", "second", 0); again.ID != first.ID {
		t.Fatal("slow subscriber lost its offered event after restart")
	}
	botOperation(t, s, "unsubscribe", "second", 0)
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", 0)
	if err := s.SaveMessage("last", "sender:key", "sender", "sender:key", []byte(`{"msg_id":"last"}`), time.Now()); err != nil {
		t.Fatal(err)
	}
	next := botOperation(t, s, "poll", "first", 0)
	if next.ID <= last {
		t.Fatal("collected update ID was reused")
	}
	botOperation(t, s, "ack", "first", next.ID)
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", 0)
}

func TestBotEventsAreAtomicAndOptIn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.db")
	s := botStore(t, path, "")
	save := func(id string, data []byte) error {
		return s.SaveMessage(id, "sender:key", "sender", "chat", data, time.Now())
	}
	if err := save("ui", []byte(`{"msg_id":"ui"}`)); err != nil {
		t.Fatal(err)
	}
	s.EnableBotUpdates("account")
	if err := save("hidden", []byte(`{"msg_id":"hidden","hidden":true}`)); err != nil {
		t.Fatal(err)
	}
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", 0)
	migrationExec(t, s.db, `CREATE TRIGGER reject_update BEFORE INSERT ON bot_updates BEGIN SELECT RAISE(ABORT,'fixture'); END`)
	data := []byte(`{"msg_id":"file","author_key":"sender:key","files":[{"file_id":"f","filename":"example.txt","total_chunks":1}]}`)
	if err := save("file", data); err == nil {
		t.Fatal("message committed after event failure")
	}
	migrationCount(t, s.db, "SELECT count(*) FROM messages WHERE message_uid='file'", 0)
	migrationExec(t, s.db, "DROP TRIGGER reject_update")
	if err := save("file", data); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TrackFileDownload("f", "example.txt", 1, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteDownload("f", "fixture", time.Now(), "", ""); err != nil {
		t.Fatal(err)
	}
	first := botOperation(t, s, "poll", "one", 0)
	if first.Event == nil || first.Event.Type != "message" {
		t.Fatal("message should precede attachment")
	}
	botOperation(t, s, "ack", "one", first.ID)
	next := botOperation(t, s, "poll", "one", 0)
	var ready map[string]string
	if next.Event == nil || next.Event.Type != "file_ready" || json.Unmarshal(next.Event.Data, &ready) != nil || ready["sender_id"] != "sender:key" || ready["file_id"] != "f" || ready["file_path"] != "fixture" || ready["filename"] != "example.txt" {
		t.Fatal("file notification payload incomplete")
	}
}

func TestBotSnapshotCoalescesWithoutChangingOffers(t *testing.T) {
	s := botStore(t, filepath.Join(t.TempDir(), "snapshots.db"), "account")
	push := func(state string) {
		if err := s.StoreBotSnapshot("muninn_connection", []byte(fmt.Sprintf(`{"state":"%s"}`, state))); err != nil {
			t.Fatal(err)
		}
	}
	push("connected")
	first := botOperation(t, s, "poll", "one", 0)
	for range 5 {
		push("connecting")
	}
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", 2)
	if next := botOperation(t, s, "poll", "one", 0); next.ID != first.ID || string(next.Event.Data) != `{"state":"connected"}` {
		t.Fatal("offered snapshot changed")
	}
	botOperation(t, s, "ack", "one", first.ID)
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates", 1)
}
