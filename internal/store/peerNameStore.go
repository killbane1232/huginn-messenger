package store

import (
	"database/sql"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Empty names are tombstones: resetting a name must reach offline devices too.
type PeerName struct {
	PeerKey   string `json:"peer_key"`
	Name      string `json:"name"`
	UpdatedAt int64  `json:"updated_at"`
}

func validatePeerName(key, name string) error {
	login, signature, ok := strings.Cut(key, ":")
	if !ok || strings.TrimSpace(login) == "" || signature == "" || strings.Contains(signature, ":") || strings.TrimSpace(key) != key {
		return fmt.Errorf("a full peer key is required")
	}
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) > 128 {
		return fmt.Errorf("peer name must be at most 128 characters")
	}
	return nil
}

func (s *SQLiteStore) SetPeerName(key, name string) error {
	name = strings.TrimSpace(name)
	if err := validatePeerName(key, name); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC().UnixMicro()
	_, err := s.db.Exec(`INSERT INTO peer_names (peer_key, name, updated_at, state_updated_at)
		VALUES (?, ?, ?, ?) ON CONFLICT(peer_key) DO UPDATE SET
		name = excluded.name, updated_at = MAX(peer_names.updated_at + 1, excluded.updated_at),
		state_updated_at = excluded.state_updated_at`, key, name, now, now)
	return err
}

type peerNameQuerier interface {
	Query(string, ...any) (*sql.Rows, error)
}

func readPeerNames(q peerNameQuerier, since, until int64) ([]PeerName, error) {
	rows, err := q.Query(`SELECT peer_key, name, updated_at FROM peer_names
		WHERE state_updated_at >= ? AND state_updated_at <= ? ORDER BY peer_key`, since, until)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []PeerName
	for rows.Next() {
		var name PeerName
		if err := rows.Scan(&name.PeerKey, &name.Name, &name.UpdatedAt); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

func (s *SQLiteStore) GetPeerNames() ([]PeerName, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return readPeerNames(s.db, 0, 1<<63-1)
}

func importPeerNames(tx *sql.Tx, names []PeerName, importedAt int64) error {
	for _, name := range names {
		if err := validatePeerName(name.PeerKey, name.Name); err != nil {
			return err
		}
		if name.UpdatedAt <= 0 {
			return fmt.Errorf("invalid peer name revision")
		}
		// Timestamp + name form a total order, so concurrent edits converge even
		// when two devices write in the same clock tick. Import time is separate
		// from the revision so a change can be forwarded to a third device.
		_, err := tx.Exec(`INSERT INTO peer_names (peer_key, name, updated_at, state_updated_at)
			VALUES (?, ?, ?, ?) ON CONFLICT(peer_key) DO UPDATE SET
			name = excluded.name, updated_at = excluded.updated_at, state_updated_at = excluded.state_updated_at
			WHERE excluded.updated_at > peer_names.updated_at OR
			(excluded.updated_at = peer_names.updated_at AND excluded.name > peer_names.name)`,
			name.PeerKey, name.Name, name.UpdatedAt, importedAt)
		if err != nil {
			return err
		}
	}
	return nil
}
