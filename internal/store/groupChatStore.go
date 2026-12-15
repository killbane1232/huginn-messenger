package store

import (
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/killbane1232/huginn-messenger/internal/crypto"
)

type GroupChat struct {
	UID         string    `json:"uid"`
	Name        string    `json:"name"`
	EncPrivate  string    `json:"enc_private,omitempty"`
	EncPublic   string    `json:"enc_public"`
	SignPrivate string    `json:"sign_private,omitempty"`
	SignPublic  string    `json:"sign_public"`
	CreatedAt   time.Time `json:"created_at"`
}

func (g GroupChat) Validate() error {
	if strings.TrimSpace(g.UID) == "" || g.UID == "__saved_messages__" || strings.ContainsAny(g.UID, ":\x00\r\n") || strings.TrimSpace(g.Name) == "" {
		return fmt.Errorf("invalid group identity")
	}
	var keys [4][]byte
	for i, raw := range []string{g.SignPublic, g.SignPrivate, g.EncPrivate, g.EncPublic} {
		key, err := crypto.DecodeKey(raw)
		if err != nil {
			return fmt.Errorf("invalid group key")
		}
		keys[i] = key
	}
	return crypto.ValidateKeyPairs(keys[0], keys[1], keys[2], keys[3])
}

func (s *SQLiteStore) CreateGroupChat(gc *GroupChat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := mergeGroup(tx, *gc, time.Now().UnixMicro()); err != nil {
		return err
	}
	return tx.Commit()
}

// A repeated invite may repair an incomplete legacy row but cannot change
// the keys of a working group. Unchanged imports do not echo back forever.
func mergeGroup(tx *sql.Tx, g GroupChat, updated int64) error {
	if err := g.Validate(); err != nil {
		return err
	}
	var old GroupChat
	old.UID = g.UID
	err := tx.QueryRow("SELECT name,enc_private,enc_public,sign_private,sign_public FROM group_chats WHERE uid=?", g.UID).Scan(&old.Name, &old.EncPrivate, &old.EncPublic, &old.SignPrivate, &old.SignPublic)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if err == nil {
		if old.Validate() == nil {
			if old.EncPublic != g.EncPublic || old.SignPublic != g.SignPublic {
				return fmt.Errorf("group key conflict")
			}
			return nil
		}
		if old.SignPublic != "" && old.SignPublic != g.SignPublic {
			return fmt.Errorf("group signing identity changed")
		}
	}
	_, err = tx.Exec(`INSERT INTO group_chats(uid,name,enc_private,enc_public,sign_private,sign_public,created_at,state_updated_at)
 VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(uid) DO UPDATE SET name=excluded.name,enc_private=excluded.enc_private,enc_public=excluded.enc_public,sign_private=excluded.sign_private,sign_public=excluded.sign_public,created_at=excluded.created_at,state_updated_at=excluded.state_updated_at`, g.UID, g.Name, g.EncPrivate, g.EncPublic, g.SignPrivate, g.SignPublic, g.CreatedAt, updated)
	return err
}

func usableGroup(g GroupChat) bool {
	if err := g.Validate(); err != nil {
		log.Printf("skipping damaged group %q: %v; request a fresh invitation to restore it", g.UID, err)
		return false
	}
	return true
}

func (s *SQLiteStore) GetGroupChats() ([]GroupChat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT uid, name, enc_private, enc_public, sign_private, sign_public, created_at FROM group_chats ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []GroupChat
	for rows.Next() {
		var gc GroupChat
		if err := rows.Scan(&gc.UID, &gc.Name, &gc.EncPrivate, &gc.EncPublic, &gc.SignPrivate, &gc.SignPublic, &gc.CreatedAt); err != nil {
			return nil, err
		}
		if usableGroup(gc) {
			result = append(result, gc)
		}
	}
	return result, rows.Err()
}

func (s *SQLiteStore) GetGroupChatByName(name string) (*GroupChat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.db.QueryRow(`SELECT uid, name, enc_private, enc_public, sign_private, sign_public, created_at FROM group_chats WHERE name = $1`, name)
	var gc GroupChat
	if err := row.Scan(&gc.UID, &gc.Name, &gc.EncPrivate, &gc.EncPublic, &gc.SignPrivate, &gc.SignPublic, &gc.CreatedAt); err != nil {
		return nil, err
	}
	return &gc, nil
}

func (s *SQLiteStore) GetGroupChat(uid string) (*GroupChat, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.db.QueryRow(`SELECT uid, name, enc_private, enc_public, sign_private, sign_public, created_at FROM group_chats WHERE uid = $1`, uid)
	var gc GroupChat
	if err := row.Scan(&gc.UID, &gc.Name, &gc.EncPrivate, &gc.EncPublic, &gc.SignPrivate, &gc.SignPublic, &gc.CreatedAt); err != nil {
		return nil, err
	}
	return &gc, nil
}

func (s *SQLiteStore) DeleteGroupChat(uid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM group_chats WHERE uid = $1`, uid)
	return err
}
