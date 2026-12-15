-- Only the receiving profile needs the secret while a decision is pending.
-- Keep it out of message JSON, notification payloads and the bot journal.
CREATE TABLE pending_group_invitations (
    message_uid TEXT PRIMARY KEY,
    author_key TEXT NOT NULL,
    group_data BLOB NOT NULL
);
CREATE TABLE inactive_pending_group_invitations AS
    SELECT '' AS account, * FROM pending_group_invitations WHERE 0;
CREATE TRIGGER delete_pending_group_invitation AFTER DELETE ON messages
BEGIN
    DELETE FROM pending_group_invitations WHERE message_uid=OLD.message_uid;
END;
