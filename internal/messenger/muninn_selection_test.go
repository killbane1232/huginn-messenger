package messenger

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

type reconnectServer struct {
	server      *rnstest.Server
	delay       atomic.Int64
	healthCalls atomic.Int32
	apiCalls    atomic.Int32
	apiFailed   atomic.Bool
	mu          sync.Mutex
	registered  map[string]bool
}

func newReconnectServer(t *testing.T, delay time.Duration) *reconnectServer {
	t.Helper()
	s := &reconnectServer{registered: make(map[string]bool)}
	s.delay.Store(int64(delay))
	s.server = rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			s.healthCalls.Add(1)
			timer := time.NewTimer(time.Duration(s.delay.Load()))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		s.apiCalls.Add(1)
		if s.apiFailed.Load() {
			http.Error(w, "API unavailable", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/api/v1/inbox/watch" {
			_, _ = w.Write([]byte(`{"cursor":"ok"}`))
			return
		}
		if r.URL.Path == "/api/v1/peers" && r.Method == http.MethodPost {
			var req muninn.RegisterRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			s.mu.Lock()
			s.registered[req.ID] = true
			s.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(s.server.Close)
	return s
}

func newReconnectMessenger(t *testing.T, a, b *reconnectServer) *Messenger {
	t.Helper()
	m, err := testMessenger("alice", testClient(a.server.URL), filepath.Join(t.TempDir(), "huginn.db"), WithMuninnServers([]string{b.server.URL}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Shutdown)
	if err := m.Register(); err != nil {
		t.Fatal(err)
	}
	return m
}

func waitForMuninn(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Muninn connection")
}

func TestMuninnSwitchAfterInboxFailure(t *testing.T) {
	t.Parallel()
	a := newReconnectServer(t, time.Millisecond)
	b := newReconnectServer(t, 40*time.Millisecond)
	m := newReconnectMessenger(t, a, b)
	waitForMuninn(t, time.Second, m.IsMuninnConnected)
	initialA, initialB := a.healthCalls.Load(), b.healthCalls.Load()
	a.delay.Store(int64(45 * time.Millisecond))
	b.delay.Store(int64(time.Millisecond))
	a.apiFailed.Store(true)
	m.WakeConnections()
	waitForMuninn(t, 3*time.Second, func() bool { return m.muninnClient.BaseURL() == b.server.URL })
	waitForMuninn(t, time.Second, m.IsMuninnConnected)
	if a.healthCalls.Load() != initialA+2 || b.healthCalls.Load() != initialB+2 {
		t.Fatal("disconnect did not trigger exactly one selection round")
	}
	saved, err := m.store.LoadAppConfig()
	if err != nil || saved.MuninnAddr != b.server.URL {
		t.Fatalf("selection was not saved: %+v, %v", saved, err)
	}
	b.mu.Lock()
	registered := b.registered[m.ID]
	b.mu.Unlock()
	if !registered {
		t.Fatal("selected server did not receive the endpoint registration")
	}
}

func TestMuninnShutdownCancelsReconnectWait(t *testing.T) {
	a := newReconnectServer(t, time.Millisecond)
	b := newReconnectServer(t, 40*time.Millisecond)
	m := newReconnectMessenger(t, a, b)
	waitForMuninn(t, time.Second, m.IsMuninnConnected)
	a.delay.Store(int64(time.Minute))
	b.delay.Store(int64(time.Minute))
	a.apiFailed.Store(true)
	initial := a.healthCalls.Load()
	m.WakeConnections()
	waitForMuninn(t, time.Second, func() bool { return a.healthCalls.Load() > initial })
	done := make(chan struct{})
	go func() { m.Shutdown(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked by selection")
	}
}
