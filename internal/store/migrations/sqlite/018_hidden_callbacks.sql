-- A background button press must not reopen a chat the user has hidden.
DROP TRIGGER reopen_chat_on_message;
CREATE TRIGGER reopen_chat_on_message AFTER INSERT ON messages
WHEN CASE WHEN json_valid(NEW.data)
    THEN COALESCE(json_extract(NEW.data, '$.hidden'), 0) = 0
    ELSE 1 END
BEGIN
    DELETE FROM hidden_chats WHERE chat_id = NEW.chat_id;
END;
