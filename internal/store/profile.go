package store

import (
	"database/sql"
	"fmt"
	"strings"
)

// Move rows only on an actual change of signing identity, before importing
// its snapshot. The order preserves notifications, tombstones, hidden chats
// and private file markers across the normal message triggers. Rebuild the
// attachment index from messages. Bot events already have their own owner.
var profileTables = []string{
	"notification_inbox",
	"pending_group_invitations",
	"deleted_messages",
	"pending_message_edits",
	"saved_message_files",
	"messages",
	"hidden_chats",
	"group_chats",
	"stored_peers",
	"peer_names",
	"message_transport_receipts",
	"file_downloads",
	"download_details",
	"last_check",
	"last_state_check",
	"failed_chunks",
	"chunks",
	"pending_chunks",
}

func switchProfile(tx *sql.Tx, current, next string) error {
	if current == next {
		return nil
	}
	if current == "" || next == "" {
		return fmt.Errorf("missing account identity")
	}
	// Read column names rather than relying on their physical order in
	// upgraded databases. Never remove the active rows on a failed copy.
	columns := make(map[string]string, len(profileTables))
	for _, name := range profileTables {
		rows, err := tx.Query("SELECT * FROM " + name + " LIMIT 0")
		if err != nil {
			return err
		}
		names, err := rows.Columns()
		rows.Close()
		if err != nil {
			return err
		}
		for i, s := range names {
			names[i] = `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
		}
		cols := strings.Join(names, ",")
		columns[name] = cols
		if _, err = tx.Exec("INSERT INTO inactive_"+name+" (account,"+cols+") SELECT ?,"+cols+" FROM "+name, current); err != nil {
			return fmt.Errorf("archive %s: %w", name, err)
		}
	}
	for _, name := range profileTables {
		if _, err := tx.Exec("DELETE FROM " + name); err != nil {
			return fmt.Errorf("deactivate %s: %w", name, err)
		}
	}
	for _, name := range profileTables {
		cols := columns[name]
		if _, err := tx.Exec("INSERT INTO "+name+" ("+cols+") SELECT "+cols+" FROM inactive_"+name+" WHERE account=? ORDER BY rowid", next); err != nil {
			return fmt.Errorf("restore %s: %w", name, err)
		}
		if _, err := tx.Exec("DELETE FROM inactive_"+name+" WHERE account=?", next); err != nil {
			return err
		}
	}
	return nil
}
