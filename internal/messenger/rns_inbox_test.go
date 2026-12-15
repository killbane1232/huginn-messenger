package messenger

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

// The recorder exercises RNS API semantics without starting unrelated workers.
func TestRNSInboxIdleTrafficAndLostPush(t *testing.T) {
	public, private, _ := ed25519.GenerateKey(rand.Reader)
	key := "alice:" + base64.StdEncoding.EncodeToString(public)
	var scans, watches atomic.Int32
	var changed atomic.Bool
	var legacy atomic.Bool
	var heartbeats atomic.Int32
	changed.Store(true)
	server := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/inbox/watch":
			version := watches.Add(1)
			if legacy.Load() {
				http.NotFound(w, r)
				return
			}
			state := muninn.InboxState{Cursor: "epoch:" + strconv.Itoa(int(version)), Changed: []string{}}
			if changed.Swap(false) {
				state.Changed = []string{key}
			}
			json.NewEncoder(w).Encode(state)
		case "/api/v1/peers/endpoint/heartbeat":
			heartbeats.Add(1)
			w.Write([]byte(`{}`))
		case "/api/v1/recipient/chunks":
			scans.Add(1)
			w.Write([]byte(`[]`))
		default:
			t.Errorf("redundant RNS request: %s", r.URL.Path)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer server.Close()
	st, err := store.New(filepath.Join(t.TempDir(), "inbox.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := &Messenger{ID: "endpoint", Key: key, Username: "alice", signPublic: public, signPrivate: private, store: st, ctx: context.Background(), muninnClient: testClient(server.URL), registeredMap: map[string]bool{key: true}}
	var cursor, recipients string
	var unsupported, sweep time.Time
	check := func() {
		t.Helper()
		if err := m.reconcileRNSInbox(&cursor, &recipients, &unsupported, &sweep); err != nil {
			t.Fatal(err)
		}
	}
	check()
	for i := 0; i < 10; i++ {
		check()
	}
	if scans.Load() != 1 || watches.Load() != 11 {
		t.Fatalf("idle scans=%d watches=%d", scans.Load(), watches.Load())
	}
	// No notification is delivered: a periodic watch alone recovers the update.
	changed.Store(true)
	check()
	if scans.Load() != 2 {
		t.Fatal("lost push prevented delivery reconciliation")
	}
	legacy.Store(true)
	check()
	check()
	if watches.Load() != 13 || heartbeats.Load() != 2 || scans.Load() != 4 {
		t.Fatalf("legacy fallback: watch=%d heartbeat=%d scans=%d", watches.Load(), heartbeats.Load(), scans.Load())
	}
	// Even an entirely blocked scan worker must not block presence renewal or
	// acknowledge a revision whose messages have not been persisted yet.
	legacy.Store(false)
	unsupported = time.Time{}
	m.rnsScanJobs = make(chan rnsInboxScan, 1)
	previousCursor := cursor
	changed.Store(true)
	check()
	check()
	if watches.Load() != 15 || scans.Load() != 4 || len(m.rnsScanJobs) != 1 || cursor != previousCursor {
		t.Fatalf("blocked scan worker: watch=%d scans=%d queued=%d cursor=%q", watches.Load(), scans.Load(), len(m.rnsScanJobs), cursor)
	}
}
