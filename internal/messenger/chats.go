package messenger

import "fmt"

func (m *Messenger) DeleteChat(chatID string) error {
	if chatID == SavedMessagesChatID {
		return fmt.Errorf("saved messages chat cannot be deleted")
	}
	return m.store.DeleteChat(chatID)
}

func (m *Messenger) GetHiddenChatIDs() ([]string, error) {
	return m.store.GetHiddenChatIDs()
}
