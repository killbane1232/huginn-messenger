-- Only local message attachments belong in the download manager. A relay
-- chunk by itself must never grant the right to remove a file.
CREATE TABLE IF NOT EXISTS attachment_refs (
    message_uid TEXT NOT NULL,
    file_id TEXT NOT NULL,
    filename TEXT NOT NULL,
    total_chunks INTEGER NOT NULL,
    original_path TEXT NOT NULL,
    PRIMARY KEY (message_uid, file_id)
);
CREATE INDEX IF NOT EXISTS attachment_file ON attachment_refs(file_id);
CREATE VIEW IF NOT EXISTS message_attachments AS
SELECT m.message_uid, json_extract(f.value, '$.file_id') AS file_id,
    COALESCE(json_extract(f.value, '$.filename'), '') AS filename,
    COALESCE(json_extract(f.value, '$.total_chunks'), 0) AS total_chunks,
    COALESCE(json_extract(f.value, '$.file_path'), '') AS original_path
FROM messages m, json_each(CASE WHEN json_valid(m.data) THEN m.data ELSE '{}' END, '$.files') f
WHERE f.type = 'object' AND COALESCE(json_extract(f.value, '$.file_id'), '') != '';

INSERT OR IGNORE INTO attachment_refs SELECT * FROM message_attachments;
CREATE TRIGGER IF NOT EXISTS attachment_insert AFTER INSERT ON messages BEGIN
    INSERT OR IGNORE INTO attachment_refs SELECT * FROM message_attachments WHERE message_uid = NEW.message_uid;
END;
CREATE TRIGGER IF NOT EXISTS attachment_update AFTER UPDATE OF data ON messages BEGIN
    DELETE FROM attachment_refs WHERE message_uid = OLD.message_uid;
    INSERT OR IGNORE INTO attachment_refs SELECT * FROM message_attachments WHERE message_uid = NEW.message_uid;
END;
CREATE TRIGGER IF NOT EXISTS attachment_delete AFTER DELETE ON messages BEGIN
    DELETE FROM attachment_refs WHERE message_uid = OLD.message_uid;
END;

-- A completed path in an older database could be a user's pre-existing file.
-- Only newly published copies get a receipt authorizing deletion.
CREATE TABLE IF NOT EXISTS download_details (
    file_id TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL DEFAULT '',
    digest TEXT NOT NULL DEFAULT '',
    failure TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    removed INTEGER NOT NULL DEFAULT 0,
    detached INTEGER NOT NULL DEFAULT 0
);

-- A failed outgoing attempt is local history, never an incoming alert.
DELETE FROM notification_inbox WHERE message_uid IN (
    SELECT message_uid FROM messages
    WHERE CASE WHEN json_valid(data) THEN json_extract(data, '$.send_error') <> '' ELSE 0 END
);

-- Older versions allowed different attachments to share a single path.
-- A digest without a fingerprint permits a lazy content check, never deletion.
-- Avoid opening any files or hashing the whole history during the upgrade.
INSERT OR IGNORE INTO download_details(file_id,digest)
SELECT d.file_id, COALESCE(NULLIF(json_extract(f.value, '$.file_hash'), ''), 'unknown')
FROM file_downloads d JOIN attachment_refs a ON a.file_id=d.file_id
JOIN messages m ON m.message_uid=a.message_uid
JOIN json_each(CASE WHEN json_valid(m.data) THEN m.data ELSE '{}' END, '$.files') f
WHERE d.completed_at IS NOT NULL AND d.local_path IN (
    SELECT local_path FROM file_downloads WHERE completed_at IS NOT NULL AND local_path <> ''
    GROUP BY local_path HAVING COUNT(*) > 1
) AND f.type = 'object' AND json_extract(f.value,'$.file_id')=d.file_id;
