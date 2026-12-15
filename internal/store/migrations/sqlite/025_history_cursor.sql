-- A message ID breaks ties even when several messages share a microsecond.
CREATE INDEX idx_messages_chat_cursor ON messages(chat_id, created_at DESC, message_uid DESC);
DROP INDEX IF EXISTS idx_messages_chat_id_created_at;
