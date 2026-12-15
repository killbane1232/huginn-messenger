package messenger

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/store"
)

// The device address changes when an existing installation first uses RNS.
// Keep the former UUID locally so clients can reattach device-specific settings.
// This value is never used for routing or shared with the directory.
type legacyDevice struct {
	PeerID string `json:"peer_id"`
	Key    string `json:"peer_key"`
}

func rememberLegacyDevice(st *store.SQLiteStore, previousID, key string) (legacyDevice, error) {
	const setting = "legacy_device"
	var device legacyDevice
	raw, err := st.GetConfigValue(setting)
	switch {
	case err == nil:
		if err := json.Unmarshal([]byte(raw), &device); err != nil {
			return legacyDevice{}, fmt.Errorf("read previous device: %w", err)
		}
	case !errors.Is(err, store.ErrConfigNotFound):
		return legacyDevice{}, err
	case len(previousID) == 36 && uuid.Validate(previousID) == nil:
		// Persist before replacing peer_id. A restart can safely repeat this step.
		device = legacyDevice{PeerID: previousID, Key: key}
		data, err := json.Marshal(device)
		if err != nil {
			return legacyDevice{}, err
		}
		if err = st.SetConfigValue(setting, string(data)); err != nil {
			return legacyDevice{}, err
		}
	}
	return device, nil
}

// AccountInfo returns the local account and its optional pre-RNS device ID
// together so a concurrent relogin cannot mix identifiers from two accounts.
func (m *Messenger) AccountInfo() (username, key, legacyID string) {
	account := m.account()
	if m.legacy.Key == account.Key {
		legacyID = m.legacy.PeerID
	}
	return account.Username, account.Key, legacyID
}
