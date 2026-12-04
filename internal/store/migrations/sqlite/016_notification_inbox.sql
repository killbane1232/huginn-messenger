CREATE TABLE notification_inbox (
    message_uid TEXT PRIMARY KEY NOT NULL
);

CREATE TRIGGER remove_message_notification AFTER DELETE ON messages
BEGIN
    DELETE FROM notification_inbox WHERE message_uid = OLD.message_uid;
END;
