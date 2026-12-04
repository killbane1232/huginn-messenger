package messenger

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
)

// WithRNSConfig selects an RNS config file. rns:// Muninn addresses enable
// native RNS for both directory requests and all peer traffic, including FFI.
func WithRNSConfig(path string) MessengerOption {
	return func(o *messengerOpts) { o.rnsConfig = path }
}

func signRNSRegistration(req *muninn.RegisterRequest, key ed25519.PrivateKey) {
	req.RNSBinding = ""
	raw, _ := json.Marshal(req)
	req.RNSBinding = base64.StdEncoding.EncodeToString(ed25519.Sign(key, append([]byte("huginn/rns-registration/v1\n"), raw...)))
}

// StoredChunkCount is a local headless diagnostic; it never exposes ciphertext.
func (m *Messenger) StoredChunkCount(fileID string) (int, error) {
	chunks, err := m.store.ListChunks(fileID)
	return len(chunks), err
}
