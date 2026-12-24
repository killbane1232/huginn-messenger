CREATE TABLE message_transport_receipts (transport_id TEXT PRIMARY KEY);
-- Keep the newest early edit per author until the original authenticates it.
CREATE TABLE pending_message_edits (
    message_id TEXT NOT NULL,
    author_key TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    data BLOB NOT NULL,
    PRIMARY KEY (message_id, author_key, chat_id)
);
CREATE TRIGGER remove_pending_message_edits AFTER INSERT ON deleted_messages
BEGIN
    DELETE FROM pending_message_edits WHERE message_id = NEW.message_uid;
END;
