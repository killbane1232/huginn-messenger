package messenger

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"log"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/muninn"
)

// WithRNSConfig selects an RNS config file. rns:// Muninn addresses enable
// native RNS for both directory requests and all peer traffic, including FFI.
func WithRNSConfig(path string) MessengerOption {
	return func(o *messengerOpts) { o.rnsConfig = path }
}

func (m *Messenger) rnsMonitor() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		ctx, cancel := context.WithTimeout(m.ctx, 30*time.Second)
		_, err := m.muninnClient.List(ctx)
		cancel()
		m.rnsConnected.Store(err == nil)
		if err != nil && m.ctx.Err() == nil {
			m.selectMuninnAfterDisconnect()
			if err = m.Register(); err != nil {
				log.Printf("RNS Muninn will retry: %v", err)
			}
		}
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
		}
	}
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
