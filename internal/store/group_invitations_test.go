package store

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/killbane1232/huginn-messenger/internal/config"
)

func storeTestInvitation(t *testing.T, s *SQLiteStore, g GroupChat) {
	t.Helper()
	data, err := json.Marshal(map[string]any{"msg_id": "invite", "author_key": "sender:key", "chat_id": "sender:key", "text": g.Name, "group_invitation": GroupInvitation{UID: g.UID, Name: g.Name, Status: InvitationPending}})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.SaveGroupInvitation("invite", "sender:key", "sender", data, time.Now(), g, false); err != nil {
		t.Fatal(err)
	}
}

func TestGroupInvitationProfileIsolationAndRollback(t *testing.T) {
	s := botStore(t, filepath.Join(t.TempDir(), "inbox.db"), "a")
	const a, b = `{"sign_public":"a"}`, `{"sign_public":"b"}`
	if err := s.SaveKeysJSON(a); err != nil {
		t.Fatal(err)
	}
	switchTo := func(keys string) {
		t.Helper()
		if err := s.ImportProfile(ReplicationSnapshot{}, keys, &config.Config{PeerID: "local", Username: "test"}); err != nil {
			t.Fatal(err)
		}
	}
	g := validTestGroup(t, uuid.NewString(), "Friends", time.Now())
	storeTestInvitation(t, s, g)
	switchTo(b)
	migrationCount(t, s.db, "SELECT count(*) FROM pending_group_invitations", 0)
	if _, _, err := s.RespondGroupInvitation("invite", true); err != ErrInvitationNotFound {
		t.Fatal("other account could answer", err)
	}
	// An identical message ID in a second account must have an independent decision.
	storeTestInvitation(t, s, validTestGroup(t, uuid.NewString(), "Other", time.Now()))
	if _, changed, err := s.RespondGroupInvitation("invite", false); err != nil || !changed {
		t.Fatal("could not decline", err)
	}
	switchTo(a)
	migrationExec(t, s.db, `CREATE TRIGGER reject_invitation BEFORE UPDATE OF data ON messages BEGIN SELECT RAISE(ABORT,'no space'); END`)
	if _, _, err := s.RespondGroupInvitation("invite", true); err == nil {
		t.Fatal("missing failure")
	}
	migrationCount(t, s.db, "SELECT count(*) FROM group_chats", 0)
	migrationCount(t, s.db, "SELECT count(*) FROM pending_group_invitations", 1)
	migrationCount(t, s.db, "SELECT count(*) FROM notification_inbox", 1)
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates WHERE owner='a'", 1)
	migrationExec(t, s.db, "DROP TRIGGER reject_invitation")
	if _, changed, err := s.RespondGroupInvitation("invite", true); err != nil || !changed {
		t.Fatal("retry failed", err)
	}
	if found, err := s.GetGroupChat(g.UID); err != nil || found.SignPrivate != g.SignPrivate {
		t.Fatal("wrong group", err)
	}
	migrationCount(t, s.db, "SELECT count(*) FROM pending_group_invitations", 0)
	migrationCount(t, s.db, "SELECT count(*) FROM notification_inbox", 0)
	migrationCount(t, s.db, "SELECT count(*) FROM bot_updates WHERE owner='a' AND kind='message_edited'", 1)
	switchTo(b)
	migrationCount(t, s.db, "SELECT count(*) FROM group_chats", 0)
	if _, changed, err := s.RespondGroupInvitation("invite", false); err != nil || changed {
		t.Fatal("lost other decision", err)
	}
}

func TestGroupInvitationConflictingKeys(t *testing.T) {
	s := botStore(t, filepath.Join(t.TempDir(), "groups.db"), "")
	g := validTestGroup(t, uuid.NewString(), "Friends", time.Now())
	if err := s.CreateGroupChat(&g); err != nil {
		t.Fatal(err)
	}
	storeTestInvitation(t, s, validTestGroup(t, g.UID, g.Name, time.Now()))
	if _, _, err := s.RespondGroupInvitation("invite", true); err != ErrInvitationConflict {
		t.Fatal("wrong keys accepted", err)
	}
	if _, _, err := s.RespondGroupInvitation("invite", false); err != nil {
		t.Fatal("could not decline", err)
	}
	if found, err := s.GetGroupChat(g.UID); err != nil || found.SignPrivate != g.SignPrivate {
		t.Fatal("original group replaced", err)
	}
}

func TestGroupInvitationMigrationAndLegacyImport(t *testing.T) {
	db, path, _ := beforeMigration(t, "028")
	group := validTestGroup(t, uuid.NewString(), "Old room", time.Now())
	raw, _ := json.Marshal(group)
	legacy, _ := json.Marshal(map[string]string{"msg_id": "legacy", "text": InvitationPrefix + string(raw)})
	migrationExec(t, db, `INSERT INTO messages(message_uid,login,sender_login,chat_id,data,created_at) VALUES('legacy','other:key','me','other:key',?,100)`, legacy)
	migrationExec(t, db, `INSERT INTO inactive_messages(account,message_uid,login,sender_login,chat_id,data,created_at) VALUES('old','legacy','other:key','me','other:key',?,100)`, legacy)
	migrationExec(t, db, `INSERT INTO bot_updates(owner,kind,data) VALUES ('me','message',?)`, legacy)
	migrationExec(t, db, `CREATE TRIGGER reject_upgrade BEFORE UPDATE ON bot_updates BEGIN SELECT RAISE(ABORT,'no space'); END`)
	if err := runMigrations(db); err == nil {
		t.Fatal("ignored failed migration")
	}
	migrationCount(t, db, "SELECT count(*) FROM sqlite_schema WHERE name='pending_group_invitations'", 0)
	migrationCount(t, db, "SELECT count(*) FROM messages WHERE instr(data,'sign_private')>0", 1)
	migrationExec(t, db, "DROP TRIGGER reject_upgrade")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	s := botStore(t, path, "me")
	for _, table := range []string{"messages", "inactive_messages", "bot_updates"} {
		migrationCount(t, s.db, "SELECT count(*) FROM "+table+" WHERE instr(data,'private')=0 AND json_extract(data,'$.group_invitation.status')='sent' AND json_extract(data,'$.text')='Old room'", 1)
	}
	imported, err := s.ImportStateSyncMessages([]ReplicatedMessage{{MessageUID: "imported", Login: "other:key", SenderLogin: "me", ChatID: "other:key", Data: legacy, CreatedAt: 100}})
	if err != nil || len(imported) != 1 || bytes.Contains(imported[0].Data, []byte("private")) {
		t.Fatal("legacy sync leaked credentials", err)
	}
	migrationCount(t, s.db, "SELECT count(*) FROM messages WHERE instr(data,'private')>0", 0)
}

func TestGroupInvitationDecisionOnLinkedDevice(t *testing.T) {
	for _, accept := range []bool{false, true} {
		a := botStore(t, filepath.Join(t.TempDir(), "a.db"), "")
		b := botStore(t, filepath.Join(t.TempDir(), "b.db"), "")
		group := validTestGroup(t, uuid.NewString(), "Friends", time.Now())
		storeTestInvitation(t, a, group)
		storeTestInvitation(t, b, group)
		if _, _, err := a.RespondGroupInvitation("invite", accept); err != nil {
			t.Fatal(err)
		}
		snapshot, err := a.ExportReplicationSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err = b.ImportReplicationSnapshot(snapshot); err != nil {
				t.Fatal(err)
			}
		}
		migrationCount(t, b.db, "SELECT count(*) FROM pending_group_invitations", 0)
		migrationCount(t, b.db, "SELECT count(*) FROM notification_inbox", 0)
		if groups, err := b.GetGroupChats(); err != nil || (len(groups) == 1) != accept {
			t.Fatal("wrong synced group", err)
		}
		if _, changed, err := b.RespondGroupInvitation("invite", accept); err != nil || changed {
			t.Fatal("decision not replay safe", err)
		}
	}
}
