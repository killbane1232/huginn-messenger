package messenger

// IsMuninnConnected reports the signaling connection, independently of cached
// peers, successful health probes, or connections to other Huginn clients.
func (m *Messenger) IsMuninnConnected() bool {
	if m.rnsNetwork != nil {
		return m.rnsConnected.Load()
	}
	return m.wsClient != nil && m.wsClient.IsConnected()
}

func (m *Messenger) IsRNS() bool                        { return m.rnsNetwork != nil }
func (m *Messenger) ConnectionChanges() <-chan struct{} { return m.connectionChanges }
func (m *Messenger) setRNSConnected(connected bool) {
	if m.rnsConnected.Swap(connected) == connected {
		return
	}
	select {
	case m.connectionChanges <- struct{}{}:
	default:
	}
}

// WakeConnections reacts to OS network changes without destroying the core.
func (m *Messenger) WakeConnections() {
	if m.IsRNS() {
		m.wakeRNS()
	}
}
