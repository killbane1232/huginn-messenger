package messenger

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func historyDB(t testing.TB) *Messenger {
	t.Helper()
	s, err := store.New(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return &Messenger{store: s}
}

func TestCursorHistoryConcurrentArrivalAndPreviews(t *testing.T) {
	m := historyDB(t)
	ts := time.Unix(1000, 1234000)
	add := func(id string, at time.Time, hidden bool, cb *CallbackQuery) {
		raw, err := json.Marshal(ChatMessage{ChatID: "chat", MsgID: id, Timestamp: at, Hidden: hidden, CallbackQuery: cb})
		if err != nil {
			t.Fatal(err)
		}
		if err = m.store.SaveMessage(id, "sender", "sender", "chat", raw, at); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"a", "c", "b", "d"} {
		add(id, ts, false, nil)
	}
	add("hidden", ts.Add(time.Minute), true, nil)
	add("button", ts.Add(time.Minute), false, &CallbackQuery{ID: "abc"})
	first, err := m.ReadHistoryPage("chat", 2, "")
	if err != nil || len(first.Messages) != 2 || first.NextCursor == "" || first.Messages[0].MsgID != "d" || first.Messages[1].MsgID != "c" {
		t.Fatalf("first: %+v %v", first, err)
	}
	preview, err := m.ReadPreviews([]string{"chat", "missing"})
	if err != nil || len(preview) != 1 || preview["chat"].MsgID != "d" {
		t.Fatalf("preview %+v %v", preview, err)
	}
	add("new", ts.Add(time.Second), false, nil)
	add("e", ts, false, nil)
	second, err := m.ReadHistoryPage("chat", 2, first.NextCursor)
	if err != nil || len(second.Messages) != 2 || second.Messages[0].MsgID != "b" || second.Messages[1].MsgID != "a" || second.NextCursor != "" {
		t.Fatalf("second: %+v %v", second, err)
	}
	for _, cur := range []string{first.NextCursor, "broken"} {
		if _, err = m.ReadHistoryPage("other", 2, cur); !errors.Is(err, ErrInvalidHistoryCursor) {
			t.Fatal("invalid cursor accepted", err)
		}
	}
}
func TestHistoryUnavailableOrCorruptIsNotEmpty(t *testing.T) {
	m := historyDB(t)
	page, err := m.ReadHistoryPage("chat", 1, "")
	if err != nil || page.Messages == nil || len(page.Messages) != 0 {
		t.Fatal("empty history", err)
	}
	if err = m.store.SaveMessage("bad", "sender", "sender", "chat", []byte("broken"), time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"chat", "missing"} {
		if id == "missing" {
			m.store.Close()
		}
		if _, err = m.ReadHistoryPage(id, 1, ""); err == nil {
			t.Fatal("page error hidden")
		}
		if _, err = m.ReadMessages(id); err == nil {
			t.Fatal("read error hidden")
		}
		if _, err = m.ReadMessagesDesc(id, 1, 0); err == nil {
			t.Fatal("offset error hidden")
		}
		if _, err = m.ReadPreviews([]string{id}); err == nil {
			t.Fatal("preview error hidden")
		}
	}
}

func BenchmarkChatPreviews(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			m := historyDB(b)
			ids := make([]string, n)
			rows := make([]store.ReplicatedMessage, n)
			for i := range ids {
				id := fmt.Sprintf("chat-%d", i)
				ids[i] = id
				raw, _ := json.Marshal(ChatMessage{MsgID: id, ChatID: id, Text: "Hello"})
				rows[i] = store.ReplicatedMessage{MessageUID: id, ChatID: id, Data: raw, CreatedAt: int64(i + 1)}
			}
			if _, err := m.store.ImportStateSyncMessages(rows); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				previews, err := m.ReadPreviews(ids)
				if err != nil || len(previews) != n {
					b.Fatalf("got %d, %v", len(previews), err)
				}
			}
		})
	}
}
