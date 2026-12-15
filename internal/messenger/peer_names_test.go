package messenger

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

func TestPrivatePeerNamesSearchRefreshAndRelogin(t *testing.T) {
	var requests atomic.Int32
	server := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); w.Write([]byte("[]")) }))
	defer server.Close()
	m := newDeliveryTestMessenger(t, server.URL)
	m.peerSubs = make(map[string]chan struct{})
	ch := m.SubscribePeers()
	defer m.UnsubscribePeers(ch)
	if err := m.SetPeerName("alice:key", "Моя Алиса"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("no UI update")
	}
	peers := m.GetPeers()
	if len(peers) != 1 || peers[0].CustomName != "Моя Алиса" || peers[0].Key() != "alice:key" {
		t.Fatalf("peers: %+v", peers)
	}
	if m.cachedPeerByKey("alice:key") != nil {
		t.Fatal("UI-only contact polluted delivery cache")
	}
	if requests.Load() != 0 {
		t.Fatal("rename made a network request")
	}
	m.upsertPeer("endpoint", "alice:key", "alice", "enc", "key", time.Now(), 120, false)
	for _, query := range []string{"моя алиса", "ALICE", "alice:key"} {
		found := m.SearchPeers(query)
		if len(found) != 1 || found[0].CustomName != "Моя Алиса" {
			t.Fatalf("search %q: %+v", query, found)
		}
	}
	wire, err := json.Marshal(m.GetPeers())
	if err != nil || strings.Contains(string(wire), "Моя Алиса") || strings.Contains(string(wire), "custom_name") {
		t.Fatalf("private name in directory JSON: %s (%v)", wire, err)
	}
	compressed, _, err := m.buildReloginReplica()
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := decodeReloginReplica(compressed)
	if err != nil || len(snapshot.PeerNames) != 1 || snapshot.PeerNames[0].Name != "Моя Алиса" {
		t.Fatalf("relogin names: %+v, %v", snapshot.PeerNames, err)
	}
	if err := m.SetPeerName("alice:key", ""); err != nil {
		t.Fatal(err)
	}
	if len(m.SearchPeers("моя алиса")) != 0 || m.GetPeers()[0].CustomName != "" {
		t.Fatal("reset failed")
	}
}
