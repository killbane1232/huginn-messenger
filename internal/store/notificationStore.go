package store

// Notification data remains in SQLite until the platform accepts the alert.
// Bounded event channels are wake hints, never the source of truth.
func (s *SQLiteStore) PendingNotifications(limit int) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT m.data FROM notification_inbox n
		JOIN messages m ON m.message_uid = n.message_uid ORDER BY m.rowid LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result [][]byte
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		result = append(result, data)
	}
	return result, rows.Err()
}

func (s *SQLiteStore) AckNotification(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM notification_inbox WHERE message_uid = ?`, id)
	return err
}
