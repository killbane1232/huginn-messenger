package main

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/messenger"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

func TestConnectionEventsFollowRNSInbox(t *testing.T) {
	t.Parallel()
	var allowConnection atomic.Bool
	server := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/inbox/watch":
			if !allowConnection.Load() {
				w.WriteHeader(503)
				return
			}
			_, _ = w.Write([]byte(`{"cursor":"ok"}`))
		case "/api/v1/peers":
			w.WriteHeader(201)
		default:
			_, _ = w.Write([]byte("[]"))
		}
	}))
	t.Cleanup(server.Close)
	m, err := messenger.New("alice", muninn.NewClient(server.URL), filepath.Join(t.TempDir(), "huginn.db"), messenger.WithRNSNetwork(rnstest.NewEndpoint(t.Name())))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Shutdown)
	inst := &instance{m: m, events: make(chan Event, 100), done: make(chan struct{}), resetEvents: make(chan chan struct{})}
	finished := make(chan struct{})
	go func() { inst.eventLoop(); close(finished) }()
	t.Cleanup(func() { close(inst.done); <-finished })

	waitForState := func(want string) {
		t.Helper()
		timer := time.NewTimer(8 * time.Second)
		defer timer.Stop()
		for {
			select {
			case event := <-inst.events:
				if event.Type != "muninn_connection" {
					continue
				}
				var data struct {
					State string `json:"state"`
				}
				if err := json.Unmarshal(event.Data, &data); err != nil {
					t.Fatal(err)
				}
				if data.State != want {
					t.Fatalf("connection state = %q, want %q", data.State, want)
				}
				return
			case <-timer.C:
				t.Fatalf("no %q connection event", want)
			}
		}
	}

	// Registration alone does not establish a working inbox.
	waitForState("connecting")
	allowConnection.Store(true)
	m.WakeConnections()
	waitForState("connected")
	allowConnection.Store(false)
	m.WakeConnections()
	waitForState("connecting")
	allowConnection.Store(true)
	m.WakeConnections()
	waitForState("connected")

	// Opening a screen after connection still gets the current state.
	last := ""
	inst.pushConnectionState(&last)
	waitForState("connected")

	// Switching accounts discards buffered events and refreshes the state
	// from the new subscriptions instead of replaying the old inbox.
	inst.pushEvent("message", []byte(`{"msg_id":"old-account"}`))
	reset := make(chan struct{})
	select {
	case inst.resetEvents <- reset:
	case <-time.After(5 * time.Second):
		t.Fatal("reset not accepted")
	}
	select {
	case <-reset:
	case <-time.After(5 * time.Second):
		t.Fatal("reset stalled")
	}
	select {
	case event := <-inst.events:
		if event.Type != "muninn_connection" {
			t.Fatal("stale event", event.Type)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("connection not refreshed")
	}

}

func TestConnectionEventRetriesFullQueueAndSuppressesDuplicates(t *testing.T) {
	inst := &instance{m: &messenger.Messenger{}, events: make(chan Event, 1)}
	inst.pushEvent("message", json.RawMessage(`{}`))
	last := "connected"
	inst.pushConnectionState(&last)
	if last != "connected" {
		t.Fatal("full queue lost a state change")
	}
	<-inst.events
	inst.pushConnectionState(&last)
	if event := <-inst.events; event.Type != "muninn_connection" || last != "connecting" {
		t.Fatalf("missing retried connection event: %+v, %s", event, last)
	}
	inst.pushConnectionState(&last)
	if len(inst.events) != 0 {
		t.Fatal("unchanged connection emitted a duplicate event")
	}
}
