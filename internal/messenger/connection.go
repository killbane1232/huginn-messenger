package messenger

// IsMuninnConnected reports whether the last RNS inbox reconciliation succeeded.
func (m *Messenger) IsMuninnConnected() bool { return m.rnsConnected.Load() }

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
	m.wakeRNS()
}
