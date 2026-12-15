-- Start a full 365-day lease at upgrade for rows that had no expiry.
-- These dates are lease starts, not timestamps on chat messages or files.
-- Existing positive TTLs keep both their original start and their deadline.
UPDATE chunks
SET ttl_seconds = 31536000, created_at = CURRENT_TIMESTAMP
WHERE ttl_seconds IS NULL OR ttl_seconds <= 0;

UPDATE pending_chunks
SET ttl_seconds = 31536000, created_at = CURRENT_TIMESTAMP
WHERE ttl_seconds IS NULL OR ttl_seconds <= 0;

UPDATE failed_chunks
SET ttl_seconds = 31536000, created_at = unixepoch()
WHERE ttl_seconds IS NULL OR ttl_seconds <= 0;
