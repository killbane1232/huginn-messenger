package messenger

import (
	"encoding/json"

	"github.com/killbane1232/huginn-messenger/internal/store"
)

// WithBotUpdates enables a local, durable feed for this Bot API instance.
// Graphical clients use their existing bounded UI notifications instead.
func WithBotUpdates() MessengerOption {
	return func(o *messengerOpts) { o.botUpdates = true }
}

func (m *Messenger) BotUpdate(req store.BotRequest) (store.BotUpdate, error) {
	return m.store.BotUpdate(req)
}

func (m *Messenger) StoreBotSnapshot(kind string, data json.RawMessage) error {
	return m.store.StoreBotSnapshot(kind, data)
}
