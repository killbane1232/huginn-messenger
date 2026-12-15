package store

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
)

const (
	InvitationPrefix   = "__group_invite__:"
	InvitationPending  = "pending"
	InvitationAccepted = "accepted"
	InvitationDeclined = "declined"
	InvitationSent     = "sent"
	InvitationInvalid  = "invalid"
)

var (
	ErrInvitationNotFound = errors.New("invitation_not_found")
	ErrInvitationConflict = errors.New("invitation_conflict")
	ErrInvitationInvalid  = errors.New("invitation_invalid")
	ErrInvitationStorage  = errors.New("invitation_storage")
)

// GroupInvitation is the only invitation data exposed to clients.
type GroupInvitation struct {
	UID    string `json:"uid"`
	Name   string `json:"name"`
	Status string `json:"status"`
}

type invitationReceipt struct {
	Invitation *GroupInvitation `json:"group_invitation"`
	ID         string           `json:"msg_id"`
	Author     string           `json:"author_key"`
	Chat       string           `json:"chat_id"`
}

func (r invitationReceipt) valid(id, author, chat string) bool {
	return r.Invitation != nil && r.ID == id && author != "" && r.Author == author && r.Chat == chat && chat == author
}

func ValidGroupName(name string) bool {
	return strings.TrimSpace(name) != "" && strings.IndexFunc(name, unicode.IsControl) == -1 && !strings.HasPrefix(name, InvitationPrefix)
}

func ParseGroupInvitation(text string) (*GroupChat, error) {
	var group GroupChat
	raw, ok := strings.CutPrefix(text, InvitationPrefix)
	if !ok || json.Unmarshal([]byte(raw), &group) != nil || group.Validate() != nil {
		return nil, ErrInvitationInvalid
	}
	id, err := uuid.Parse(group.UID)
	if err != nil || id == uuid.Nil || id.String() != group.UID || !ValidGroupName(group.Name) {
		return nil, ErrInvitationInvalid
	}
	group.CreatedAt = time.Now().UTC()
	return &group, nil
}

// Invitations share the transaction with their visible message and alert. A
// duplicate delivery, tombstone or failed write cannot leave a group behind.
func (s *SQLiteStore) SaveGroupInvitation(id, author, sender string, data []byte, created time.Time, group GroupChat, accept bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == "" || author == "" || group.Validate() != nil {
		return ErrInvitationInvalid
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.saveMessage(tx, id, author, sender, author, data, created); err != nil {
		return err
	}
	if accept {
		if err := mergeGroup(tx, group, time.Now().UnixMicro()); err != nil {
			return err
		}
	} else {
		payload, err := json.Marshal(group)
		if err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO pending_group_invitations(message_uid,author_key,group_data) VALUES(?,?,?)", id, author, payload); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) PendingGroupInvitations() ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT m.data FROM pending_group_invitations p
 JOIN messages m USING(message_uid) WHERE m.login=p.author_key AND m.chat_id=p.author_key
 ORDER BY m.created_at DESC, m.message_uid DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result [][]byte
	for rows.Next() {
		var data []byte
		if err = rows.Scan(&data); err != nil {
			return nil, err
		}
		result = append(result, data)
	}
	return result, rows.Err()
}

// The caller supplies only a message ID and decision. Never consume a group
// identity from the UI, or from the public receipt without its protected row.
func (s *SQLiteStore) RespondGroupInvitation(id string, accept bool) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	var data, secret []byte
	var author, chat string
	err = tx.QueryRow(`SELECT m.data, m.login, m.chat_id, p.group_data FROM messages m
 LEFT JOIN pending_group_invitations p ON p.message_uid=m.message_uid AND p.author_key=m.login
 WHERE m.message_uid=?`, id).Scan(&data, &author, &chat, &secret)
	if err == sql.ErrNoRows {
		return nil, false, ErrInvitationNotFound
	}
	if err != nil {
		return nil, false, err
	}
	var row invitationReceipt
	if json.Unmarshal(data, &row) != nil || !row.valid(id, author, chat) {
		return nil, false, ErrInvitationInvalid
	}
	status := InvitationDeclined
	if accept {
		status = InvitationAccepted
	}
	switch row.Invitation.Status {
	case status:
		return data, false, nil
	case InvitationAccepted, InvitationDeclined:
		return nil, false, ErrInvitationConflict
	case InvitationPending:
	default:
		return nil, false, ErrInvitationInvalid
	}
	if len(secret) == 0 {
		return nil, false, ErrInvitationInvalid
	}
	if accept {
		var group GroupChat
		if json.Unmarshal(secret, &group) != nil || group.Validate() != nil || group.UID != row.Invitation.UID || group.Name != row.Invitation.Name {
			return nil, false, ErrInvitationInvalid
		}
		if err := mergeGroup(tx, group, time.Now().UnixMicro()); err != nil {
			return nil, false, err
		}
	}
	data, err = recordInvitationDecision(tx, id, status)
	if err != nil {
		return nil, false, err
	}
	if err = s.enqueueBotMessage(tx, id, true); err != nil {
		return nil, false, err
	}
	if err = tx.Commit(); err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// Older senders saved wire text, including both private keys. Redact upgraded
// histories, unconsumed bot events and imports from legacy linked devices.
func redactLegacyInvitation(data []byte) []byte {
	if !bytes.Contains(data, []byte(InvitationPrefix)) {
		return nil
	}
	var fields map[string]json.RawMessage
	var text string
	if json.Unmarshal(data, &fields) != nil || json.Unmarshal(fields["text"], &text) != nil || !strings.HasPrefix(text, InvitationPrefix) {
		return nil
	}
	inv := GroupInvitation{Status: InvitationInvalid}
	if g, err := ParseGroupInvitation(text); err == nil {
		inv = GroupInvitation{UID: g.UID, Name: g.Name, Status: InvitationSent}
	}
	fields["group_invitation"], _ = json.Marshal(inv)
	fields["text"], _ = json.Marshal(inv.Name)
	safe, _ := json.Marshal(fields)
	return safe
}

func redactLegacyInvitations(tx *sql.Tx) error {
	for _, table := range []string{"messages", "inactive_messages", "bot_updates", "pending_message_edits", "inactive_pending_message_edits"} {
		// Read one bounded batch at a time. Never mutate the table mid-scan.
		var last int64
		for {
			rows, err := tx.Query("SELECT rowid, data FROM "+table+" WHERE rowid>? AND instr(data,?)>0 ORDER BY rowid LIMIT 128", last, InvitationPrefix)
			if err != nil {
				return err
			}
			safe := make(map[int64][]byte)
			count := 0
			for rows.Next() {
				var data []byte
				if err := rows.Scan(&last, &data); err != nil {
					rows.Close()
					return err
				}
				count++
				if redacted := redactLegacyInvitation(data); redacted != nil {
					safe[last] = redacted
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			if err := rows.Close(); err != nil {
				return err
			}
			for id, data := range safe {
				if _, err := tx.Exec("UPDATE "+table+" SET data=? WHERE rowid=?", data, id); err != nil {
					return err
				}
			}
			if count < 128 {
				break
			}
		}
	}
	return nil
}

func recordInvitationDecision(tx *sql.Tx, id, status string) ([]byte, error) {
	// The receipt is immutable except for this one revision. Existing clients
	// can order the edited event even if the original arrives late.
	var data []byte
	err := tx.QueryRow(`UPDATE messages SET data=json_set(data,'$.group_invitation.status',?,
 '$.revision',1,'$.revision_id',?),state_updated_at=? WHERE message_uid=? RETURNING data`, status, uuid.NewString(), time.Now().UnixMicro(), id).Scan(&data)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec("DELETE FROM pending_group_invitations WHERE message_uid=?", id); err != nil {
		return nil, err
	}
	if _, err := tx.Exec("DELETE FROM notification_inbox WHERE message_uid=?", id); err != nil {
		return nil, err
	}
	return data, nil
}

// An authenticated replica can carry a decision made on another device that
// received the same invite. Only merge its status into the local receipt.
// Group credentials arrive through the normal, validated group sync.
func importInvitationDecision(tx *sql.Tx, current []byte, message ReplicatedMessage) (ReplicatedMessage, bool, error) {
	var old, next invitationReceipt
	if json.Unmarshal(current, &old) != nil || !old.valid(message.MessageUID, message.Login, message.ChatID) ||
		old.Invitation.Status != InvitationPending || json.Unmarshal(message.Data, &next) != nil ||
		!next.valid(message.MessageUID, message.Login, message.ChatID) || next.Invitation.UID != old.Invitation.UID ||
		next.Invitation.Name != old.Invitation.Name || (next.Invitation.Status != InvitationAccepted && next.Invitation.Status != InvitationDeclined) {
		return message, false, nil
	}
	data, err := recordInvitationDecision(tx, message.MessageUID, next.Invitation.Status)
	if err != nil {
		return message, false, err
	}
	message.Data = data
	message.Updated = true
	return message, true, nil
}
