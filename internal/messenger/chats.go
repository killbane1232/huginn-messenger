package messenger

import "fmt"

func (m *Messenger) DeleteChat(chatID string) error {
	if chatID == SavedMessagesChatID {
		return fmt.Errorf("saved messages chat cannot be deleted")
	}
	m.downloadMu.Lock()
	defer m.downloadMu.Unlock()
	detached, err := m.store.DeleteChatWithDownloads(chatID)
	if err != nil {
		return err
	}
	for _, id := range detached {
		m.cancelDownloadLocked(id)
	}
	return nil
}

func (m *Messenger) GetHiddenChatIDs() ([]string, error) {
	return m.store.GetHiddenChatIDs()
}
