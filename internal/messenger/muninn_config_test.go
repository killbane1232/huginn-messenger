package messenger

import (
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/config"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

func TestMuninnAddressUsesSavedConfigOrExplicitClient(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		name := "saved address"
		if explicit {
			name = "explicit address overrides saved"
		}
		t.Run(name, func(t *testing.T) {
			var registrations atomic.Int32
			srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/api/v1/peers" {
					registrations.Add(1)
					w.WriteHeader(http.StatusCreated)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte("[]"))
			}))
			defer srv.Close()
			dbPath := filepath.Join(t.TempDir(), "huginn.db")
			st, err := store.New(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			addr := srv.URL
			var client *muninn.Client
			if explicit {
				addr = "rns://00000000000000000000000000000000"
				client = testClient(srv.URL)
			}
			if err := st.SaveAppConfig(&config.Config{Username: "alice", MuninnAddr: addr}); err != nil {
				t.Fatal(err)
			}
			st.Close()
			m, err := testMessenger("alice", client, dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer m.Shutdown()
			if m.Config().MuninnAddr != srv.URL {
				t.Fatalf("config address = %q, want %q", m.Config().MuninnAddr, srv.URL)
			}
			if err := m.EnsureRegistered(); err != nil {
				t.Fatal(err)
			}
			if registrations.Load() != 1 {
				t.Fatal("registration did not reach the configured server")
			}
			stored, err := m.store.LoadAppConfig()
			if err != nil || stored.MuninnAddr != srv.URL {
				t.Fatalf("effective address was not persisted: %v", err)
			}
		})
	}
}

func TestMissingMuninnAddressDoesNotUsePublicServer(t *testing.T) {
	m, err := testMessenger("alice", nil, filepath.Join(t.TempDir(), "huginn.db"))
	if m != nil {
		m.Shutdown()
		t.Fatal("created a messenger without a configured address")
	}
	if !errors.Is(err, ErrMuninnAddressRequired) {
		t.Fatalf("error = %v, want ErrMuninnAddressRequired", err)
	}
}

func TestRegistrationAdvertisesKnownMuninnServers(t *testing.T) {
	registrations := make(chan muninn.RegisterRequest, 4)
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/peers" {
			var advertised muninn.RegisterRequest
			if err := json.NewDecoder(r.Body).Decode(&advertised); err != nil {
				t.Error(err)
			}
			registrations <- advertised
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()
	dbPath := filepath.Join(t.TempDir(), "huginn.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveAppConfig(&config.Config{Username: "alice", MuninnAddr: "rns://22222222222222222222222222222222", MuninnServers: []string{"rns://11111111111111111111111111111111", "rns://11111111111111111111111111111111", srv.URL}}); err != nil {
		t.Fatal(err)
	}
	st.Close()
	m, err := testMessenger("alice", testClient(srv.URL), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	if err := m.EnsureRegistered(); err != nil {
		t.Fatal(err)
	}
	advertised := <-registrations
	want := []string{"rns://22222222222222222222222222222222", "rns://11111111111111111111111111111111"}
	if !reflect.DeepEqual(advertised.MuninnServers, want) {
		t.Fatalf("hints = %v, want %v", advertised.MuninnServers, want)
	}
	saved, err := m.store.LoadAppConfig()
	if err != nil || !reflect.DeepEqual(saved.MuninnServers, want) {
		t.Fatalf("saved hints = %v, %v", saved, err)
	}
}

func TestStartupSelectsFastestMuninnAndPersistsChoice(t *testing.T) {
	var slowRegistrations, fastRegistrations atomic.Int32
	server := func(delay time.Duration, registrations *atomic.Int32) *rnstest.Server {
		return rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				time.Sleep(delay)
				_, _ = w.Write([]byte(`{"status":"ok"}`))
				return
			}
			if r.Method == http.MethodPost && r.URL.Path == "/api/v1/peers" {
				registrations.Add(1)
				w.WriteHeader(201)
				return
			}
			_, _ = w.Write([]byte(`[]`))
		}))
	}
	slow := server(40*time.Millisecond, &slowRegistrations)
	defer slow.Close()
	fast := server(time.Millisecond, &fastRegistrations)
	defer fast.Close()
	m, err := testMessenger("alice", testClient(slow.URL), filepath.Join(t.TempDir(), "huginn.db"), WithMuninnServers([]string{fast.URL}))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	if m.Config().MuninnAddr != fast.URL {
		t.Fatalf("selected = %s", m.Config().MuninnAddr)
	}
	if err := m.EnsureRegistered(); err != nil {
		t.Fatal(err)
	}
	if slowRegistrations.Load() != 0 || fastRegistrations.Load() != 1 {
		t.Fatal("registration did not exclusively use the winner")
	}
	saved, err := m.store.LoadAppConfig()
	if err != nil || saved.MuninnAddr != fast.URL || len(saved.MuninnServers) != 1 || saved.MuninnServers[0] != slow.URL {
		t.Fatalf("saved selection: %+v %v", saved, err)
	}
	cfg := m.Config()
	cfg.MuninnServers[0] = "https://changed.example"
	if m.Config().MuninnServers[0] != slow.URL {
		t.Fatal("configuration alias escaped")
	}
}

func TestMuninnListOnlyStartupAndManualReplacement(t *testing.T) {
	server := func() *rnstest.Server {
		return rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`[]`))
		}))
	}
	first, second := server(), server()
	defer first.Close()
	defer second.Close()
	dbPath := filepath.Join(t.TempDir(), "huginn.db")
	m, err := testMessenger("alice", nil, dbPath, WithMuninnServers([]string{first.URL, first.URL}))
	if err != nil {
		t.Fatal(err)
	}
	cfg := m.Config()
	if cfg.MuninnAddr != first.URL || len(cfg.MuninnServers) != 0 {
		t.Fatalf("initial list: %+v", cfg)
	}
	cfg.MuninnAddr = second.URL
	cfg.MuninnServers = nil
	if err := m.SaveConfig(cfg); err != nil {
		t.Fatal(err)
	}
	saved, err := m.store.LoadAppConfig()
	if err != nil || saved.MuninnAddr != second.URL || len(saved.MuninnServers) != 0 {
		t.Fatalf("removed server was persisted again: %+v, %v", saved, err)
	}
	m.Shutdown()
	m, err = testMessenger("alice", nil, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	if got := m.Config(); got.MuninnAddr != second.URL || len(got.MuninnServers) != 0 {
		t.Fatalf("restart restored removed server: %+v", got)
	}
	invalid := m.Config()
	invalid.MuninnServers = []string{"https://host/path"}
	if err := m.SaveConfig(invalid); err == nil {
		t.Fatal("saved an invalid candidate")
	}
	saved, err = m.store.LoadAppConfig()
	if err != nil || len(saved.MuninnServers) != 0 {
		t.Fatalf("invalid config changed SQLite: %+v, %v", saved, err)
	}
}

func TestExplicitMuninnListReplacesSavedServers(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "huginn.db")
	st, err := store.New(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveAppConfig(&config.Config{Username: "alice", MuninnAddr: "https://removed.example"}); err != nil {
		t.Fatal(err)
	}
	st.Close()
	server := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	}))
	defer server.Close()
	m, err := testMessenger("alice", nil, dbPath, WithMuninnServers([]string{server.URL}))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	if got := m.Config(); got.MuninnAddr != server.URL || len(got.MuninnServers) != 0 {
		t.Fatalf("explicit candidates did not replace saved ones: %+v", got)
	}
}

func testClient(address string) *muninn.Client {
	c := muninn.NewClient(address)
	c.UseRNS(rnstest.Directory{})
	return c
}

func testMessenger(name string, client *muninn.Client, dbPath string, opts ...MessengerOption) (*Messenger, error) {
	return New(name, client, dbPath, append(opts, WithRNSNetwork(rnstest.NewEndpoint(dbPath)))...)
}

func TestUpgradeRequiresRNSAndPreservesAccount(t *testing.T) {
	directory := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/inbox/watch":
			_, _ = w.Write([]byte(`{"cursor":"ok"}`))
		default:
			_, _ = w.Write([]byte("[]"))
		}
	}))
	defer directory.Close()
	path := filepath.Join(t.TempDir(), "existing.db")
	const oldID = "40743c0e-e6f4-4dc5-a320-93e08952d132"
	first, err := testMessenger("alice", testClient(directory.URL), path)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, legacyID := first.AccountInfo(); legacyID != "" {
		t.Fatal("new RNS user unexpectedly has a former endpoint")
	}
	key := first.Key
	if err := first.SendMessageSync(SavedMessagesChatID, "keep my history", nil, 60); err != nil {
		t.Fatal(err)
	}
	first.Shutdown()

	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	legacy := &config.Config{Username: "alice", PeerID: oldID, MuninnAddr: "https://old.example", MuninnServers: []string{"http://alternate.example"}}
	if err := st.SaveAppConfig(legacy); err != nil {
		t.Fatal(err)
	}
	st.Close()
	for _, c := range []*muninn.Client{nil, muninn.NewClient("https://old.example")} {
		if m, err := testMessenger("new-name", c, path); !errors.Is(err, ErrMuninnAddressRequired) || m != nil {
			t.Fatalf("invalid startup: %v", err)
		}
	}
	if m, err := testMessenger("new-name", testClient(directory.URL), path, WithMuninnServers([]string{"https://explicit.example"})); !errors.Is(err, ErrMuninnAddressRequired) || m != nil {
		t.Fatalf("accepted mixed list: %v", err)
	}
	for _, c := range []*muninn.Client{testClient(directory.URL), nil} {
		m, err := testMessenger("new-name", c, path)
		if err != nil {
			t.Fatal(err)
		}
		cfg := m.Config()
		if _, _, legacyID := m.AccountInfo(); m.Key != key || m.Username != "alice" || legacyID != oldID || len(m.ID) != 32 || cfg.PeerID != m.ID || cfg.MuninnAddr != directory.URL || len(cfg.MuninnServers) != 0 {
			t.Fatal("upgrade discarded account or retained obsolete routing information")
		}
		if history := m.GetMessages(SavedMessagesChatID); len(history) != 1 || history[0].Text != "keep my history" {
			t.Fatal("lost saved history")
		}
		m.Shutdown()
	}
	other := Messenger{Key: "other:key", legacy: legacyDevice{Key: key, PeerID: oldID}}
	if _, _, legacyID := other.AccountInfo(); legacyID != "" {
		t.Fatal("device identifier leaked to another account")
	}
}
