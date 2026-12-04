package messenger

func (m *Messenger) PendingNotifications() ([][]byte, error) { return m.store.PendingNotifications(64) }
func (m *Messenger) AckNotification(id string) error         { return m.store.AckNotification(id) }
