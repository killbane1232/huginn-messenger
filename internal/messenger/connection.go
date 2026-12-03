package messenger

// IsMuninnConnected reports the signaling connection, independently of cached
// peers, successful health probes, or connections to other Huginn clients.
func (m *Messenger) IsMuninnConnected() bool {
	if m.rnsNetwork != nil {
		return m.rnsConnected.Load()
	}
	return m.wsClient != nil && m.wsClient.IsConnected()
}
