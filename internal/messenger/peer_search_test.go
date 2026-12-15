package messenger

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

func TestSearchPeersDoesNotDiscoverRemotePeers(t *testing.T) {
	var requests atomic.Int32
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_ = json.NewEncoder(w).Encode([]muninn.Peer{{Login: "remote-alice", SignatureKey: "remote"}})
	}))
	defer srv.Close()
	m := newDeliveryTestMessenger(t, srv.URL)
	for _, peer := range []struct {
		login, key, signature string
		fake                  bool
	}{
		{"Alice_local", "Alice_local:local", "local", false},
		{"Алиса", "Алиса:unicode", "unicode", false},
		{m.Username, m.Key, strings.SplitN(m.Key, ":", 2)[1], false},
		{"Alice_group", "Alice_group:group", "group", true},
	} {
		if err := m.store.StorePeer(peer.login, peer.key, "encryption", peer.signature, time.Now(), peer.fake); err != nil {
			t.Fatal(err)
		}
	}
	for _, query := range []struct {
		text, want string
	}{
		{" alice_ ", "Alice_local:local"},
		{"АЛИСА", "Алиса:unicode"},
		{"%", ""},
		{"remote-alice", ""},
		{m.Key, ""},
		{"Alice_group", ""},
	} {
		got := m.SearchPeers(query.text)
		if query.want == "" {
			if len(got) != 0 {
				t.Fatalf("%q unexpectedly found %+v", query.text, got)
			}
		} else if len(got) != 1 || got[0].Key() != query.want {
			t.Fatalf("%q = %+v, want %s", query.text, got, query.want)
		}
	}
	if requests.Load() != 0 {
		t.Fatal("local search contacted Muninn")
	}
	if peers := m.SearchPeers(""); len(peers) != 2 {
		t.Fatalf("unexpected local contacts: %+v", peers)
	}
}

func TestSharedPeerKeyResolvesExactlyAndBecomesSearchable(t *testing.T) {
	var listRequests, keyRequests atomic.Int32
	const key = "new-contact:shared-signature"
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/peers" {
			listRequests.Add(1)
			http.Error(w, "directory enumeration disabled", http.StatusForbidden)
			return
		}
		if r.URL.Path == "/api/v1/keys/new-contact" && r.URL.Query().Get("signature") == "shared-signature" {
			keyRequests.Add(1)
			_ = json.NewEncoder(w).Encode([]muninn.Peer{{
				ID: "endpoint", Login: "new-contact", SignatureKey: "shared-signature",
				EncryptionKey: "public-encryption-key", LastSeen: time.Now(),
			}})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	m := newDeliveryTestMessenger(t, srv.URL)
	if got := m.SearchPeers("new-contact"); len(got) != 0 {
		t.Fatalf("remote peer found by name: %+v", got)
	}
	if listRequests.Load() != 0 || keyRequests.Load() != 0 {
		t.Fatal("search made a directory request")
	}
	peer := m.findPeerByKey(key)
	if peer == nil || peer.Key() != key || peer.EncryptionKey != "public-encryption-key" {
		t.Fatalf("exact identity was not resolved: %+v", peer)
	}
	if got := m.SearchPeers("new-contact"); len(got) != 1 || got[0].Key() != key {
		t.Fatalf("resolved contact was not saved: %+v", got)
	}
	if listRequests.Load() != 0 || keyRequests.Load() != 1 {
		t.Fatalf("requests: list=%d key=%d", listRequests.Load(), keyRequests.Load())
	}
}
