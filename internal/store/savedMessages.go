package store

// SavedMessagesChatID is reserved for the account's private, replicated history.
const SavedMessagesChatID = "__saved_messages__"

// Keep this marker even after history/chunk cleanup: leftover private chunks
// must never become available to ordinary peers.
func (s *SQLiteStore) IsSavedFile(fileID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var saved bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM saved_message_files WHERE file_id = ?)`, fileID).Scan(&saved)
	return saved, err
}
