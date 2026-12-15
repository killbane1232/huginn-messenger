package messenger

import (
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestBotStatusTracksLossAndRecoveryWithoutConsumingEvents(t *testing.T) {
	m := newDeliveryTestMessenger(t, "")
	query := store.BotRequest{Action: "status"}
	if _, err := m.BotUpdate(query); err == nil {
		t.Fatal("disabled bot journal reported healthy")
	}
	m.store.EnableBotUpdates("owner")
	if err := m.StoreBotSnapshot("peers", []byte("[]")); err != nil {
		t.Fatal(err)
	}
	check := func(connected, polled bool) *store.BotStatus {
		t.Helper()
		result, err := m.BotUpdate(query)
		s := result.Status
		if err != nil || s == nil || s.QueueDepth != 1 || s.Connected != connected || (s.LastPollAgeMS != nil) != polled || result.Event != nil {
			t.Fatalf("status=%+v err=%v", s, err)
		}
		return s
	}
	check(false, false)
	m.setRNSConnected(true)
	check(true, true)
	m.setRNSConnected(false)
	check(false, true)
	m.setRNSConnected(true)
	check(true, true)
	old := time.Now().Add(-65 * time.Second)
	m.rnsLastSuccess.Store(&old)
	if *check(false, true).LastPollAgeMS < 65000 {
		t.Fatal("stale poll age lost")
	}
	m.setRNSConnected(true)
	check(true, true)
	poll := store.BotRequest{Action: "poll", Consumer: "reader"}
	event, err := m.BotUpdate(poll)
	if err != nil || event.ID == 0 || event.Event == nil {
		t.Fatal("probe consumed event", err)
	}
	check(true, true)
	again, err := m.BotUpdate(poll)
	if err != nil || again.ID != event.ID {
		t.Fatal("probe acknowledged event", err)
	}
	if _, err = m.BotUpdate(store.BotRequest{Action: "ack", Consumer: "reader", ID: event.ID}); err != nil {
		t.Fatal(err)
	}
	if result, err := m.BotUpdate(query); err != nil || result.Status == nil || result.Status.QueueDepth != 0 {
		t.Fatal("probe pinned the queue", err)
	}
}
