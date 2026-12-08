CREATE TABLE IF NOT EXISTS saved_message_files (
    file_id TEXT PRIMARY KEY
);

-- Imports and local saves acquire the same privacy boundary atomically.
CREATE TRIGGER IF NOT EXISTS saved_message_files_insert
AFTER INSERT ON messages
WHEN NEW.chat_id = '__saved_messages__' AND json_valid(NEW.data)
BEGIN
    INSERT OR IGNORE INTO saved_message_files(file_id)
    SELECT json_extract(value, '$.file_id') FROM json_each(NEW.data, '$.files')
    WHERE COALESCE(json_extract(value, '$.file_id'), '') != '';
END;

CREATE TRIGGER IF NOT EXISTS saved_message_files_update
AFTER UPDATE ON messages
WHEN NEW.chat_id = '__saved_messages__' AND json_valid(NEW.data)
BEGIN
    INSERT OR IGNORE INTO saved_message_files(file_id)
    SELECT json_extract(value, '$.file_id') FROM json_each(NEW.data, '$.files')
    WHERE COALESCE(json_extract(value, '$.file_id'), '') != '';
END;
