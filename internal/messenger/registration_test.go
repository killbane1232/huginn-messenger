package messenger

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"

	hcrypto "github.com/killbane1232/huginn-messenger/internal/crypto"
	"github.com/killbane1232/huginn-messenger/internal/muninn"
	"github.com/killbane1232/huginn-messenger/internal/rnstest"
)

func TestReregistrationAlwaysSignsFullRequest(t *testing.T) {
	signPublic, signPrivate, err := hcrypto.GenerateSigningKey()
	if err != nil {
		t.Fatal(err)
	}
	_, encPublic, err := hcrypto.GenerateEncryptionKey()
	if err != nil {
		t.Fatal(err)
	}

	var methods []string
	var registered muninn.RegisterRequest
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		switch r.Method {
		case http.MethodPost:
			if err := json.NewDecoder(r.Body).Decode(&registered); err != nil {
				t.Errorf("decode registration: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	const username = "alice"
	key := username + ":" + hcrypto.EncodeKey(signPublic)
	m := &Messenger{
		ID:         "peer-id",
		Username:   username,
		signPublic: signPublic, signPrivate: signPrivate,
		encPublic:     encPublic,
		muninnClient:  testClient(srv.URL),
		registeredMap: map[string]bool{key: true},
		ctx:           context.Background(),
	}

	if err := m.Register(); err != nil {
		t.Fatal(err)
	}
	if want := []string{http.MethodPost}; !reflect.DeepEqual(methods, want) {
		t.Fatalf("request methods = %v, want %v", methods, want)
	}
	if registered.RNSBinding == "" || registered.ID != m.ID || registered.Login != username {
		t.Fatalf("registration identity = %+v", registered)
	}
	if registered.EncryptionKey == "" || registered.SignatureKey == "" {
		t.Fatalf("full registration keys are missing: %+v", registered)
	}
	if registered.TTLSeconds != peerTTLSeconds {
		t.Fatalf("registration TTL = %d, want %d", registered.TTLSeconds, peerTTLSeconds)
	}
}

func TestHeartbeatNotFoundHasTypedError(t *testing.T) {
	srv := rnstest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"peer not found"}`))
	}))
	defer srv.Close()

	err := testClient(srv.URL).Heartbeat(context.Background(), "missing", peerTTLSeconds)
	if !errors.Is(err, muninn.ErrPeerNotFound) {
		t.Fatalf("heartbeat error = %v, want ErrPeerNotFound", err)
	}
}
