package messenger

import (
	"encoding/json"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

// WithBotUpdates enables a local, durable feed for this Bot API instance.
// Graphical clients use their existing bounded UI notifications instead.
func WithBotUpdates() MessengerOption {
	return func(o *messengerOpts) { o.botUpdates = true }
}

func (m *Messenger) BotUpdate(req store.BotRequest) (store.BotUpdate, error) {
	if req.Action != "status" {
		return m.store.BotUpdate(req)
	}
	depth, err := m.store.BotQueueDepth()
	if err != nil {
		return store.BotUpdate{}, err
	}
	status := &store.BotStatus{QueueDepth: depth}
	if last := m.rnsLastSuccess.Load(); last != nil {
		age := time.Since(*last)
		ms := age.Milliseconds()
		status.LastPollAgeMS = &ms
		// Fail promptly after an error and also during a stuck network call.
		status.Connected = m.IsMuninnConnected() && age < 4*peerHeartbeatInterval
	}
	return store.BotUpdate{Status: status}, nil
}

func (m *Messenger) StoreBotSnapshot(kind string, data json.RawMessage) error {
	return m.store.StoreBotSnapshot(kind, data)
}
