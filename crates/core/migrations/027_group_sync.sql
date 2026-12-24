-- Send existing group identities once to already linked devices, even
-- when they have acknowledged all earlier messages in those groups.
ALTER TABLE group_chats ADD COLUMN state_updated_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE inactive_group_chats ADD COLUMN state_updated_at INTEGER NOT NULL DEFAULT 0;
UPDATE group_chats SET state_updated_at = unixepoch('subsec') * 1000000;
UPDATE inactive_group_chats SET state_updated_at = unixepoch('subsec') * 1000000;
CREATE INDEX idx_group_chats_sync ON group_chats(state_updated_at);
