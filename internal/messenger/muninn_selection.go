package messenger

import "log"

// Health probes are the only requests sent to alternatives.
func (m *Messenger) selectMuninnAfterDisconnect() bool {
	changed, err := m.muninnClient.SelectAfterDisconnect(m.ctx)
	if err != nil {
		if m.ctx.Err() == nil {
			log.Printf("select Muninn: %v", err)
		}
		return false
	}
	if !changed {
		return false
	}
	address := m.muninnClient.BaseURL()
	m.configMu.Lock()
	cfg := copyConfig(m.appConfig)
	if !selectConfiguredMuninn(cfg, address) {
		// A manual replacement has been saved and is awaiting recreation.
		m.configMu.Unlock()
		return false
	}
	m.appConfig = cfg
	if err := m.store.SaveAppConfig(cfg); err != nil {
		log.Printf("save selected Muninn: %v", err)
	}
	m.configMu.Unlock()
	log.Printf("selected Muninn: %s", address)
	return true
}
