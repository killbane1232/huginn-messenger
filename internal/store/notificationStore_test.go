package store

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestNotificationInboxSurvivesRestartAndEventOverflow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	s, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	// More than the native event channel can hold. Never read that channel.
	for i := 0; i < 250; i++ {
		id := fmt.Sprint(i)
		if err := s.SaveMessage(id, "sender", "sender", "chat", []byte(id), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	seen := 0
	for {
		batch, err := s.PendingNotifications(64)
		if err != nil {
			t.Fatal(err)
		}
		if len(batch) == 0 {
			break
		}
		for _, data := range batch {
			if err := s.AckNotification(string(data)); err != nil {
				t.Fatal(err)
			}
			seen++
		}
	}
	if seen != 250 {
		t.Fatalf("notifications recovered: %d", seen)
	}
	if err := s.SaveMessage("deleted", "s", "s", "chat", []byte("deleted"), time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`DELETE FROM messages WHERE message_uid = 'deleted'`); err != nil {
		t.Fatal(err)
	}
	batch, err := s.PendingNotifications(64)
	if err != nil || len(batch) != 0 {
		t.Fatalf("deleted message notified: %q, %v", batch, err)
	}
}

func TestAcknowledgeOnlyVisibleIDs(t *testing.T) {
	s, err := New(filepath.Join(t.TempDir(), "ack.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var ids []string
	for i := range 137 {
		id := fmt.Sprint(i)
		if err := s.SaveMessage(id, "sender", "sender", fmt.Sprint(i%2), []byte(id), time.Now()); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 && i != 136 {
			ids = append(ids, id)
		}
	}
	if _, err := s.db.Exec(`CREATE TRIGGER stop_ack BEFORE DELETE ON notification_inbox WHEN OLD.message_uid='44' BEGIN SELECT RAISE(ABORT,'abort'); END`); err != nil {
		t.Fatal(err)
	}
	if s.AckNotifications(ids) == nil {
		t.Fatal("expected a batch error")
	}
	if rows, err := s.PendingNotifications(200); err != nil || len(rows) != 137 {
		t.Fatal("partial ack", err)
	}
	if _, err = s.db.Exec("DROP TRIGGER stop_ack"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = s.AckNotifications(ids); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.PendingNotifications(200)
	if err != nil || len(rows) != 69 || string(rows[0]) != "1" || string(rows[68]) != "136" {
		t.Fatal("missing unrelated notifications", err)
	}
}
