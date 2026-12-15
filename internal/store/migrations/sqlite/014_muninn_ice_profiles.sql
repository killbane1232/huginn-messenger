-- This retired migration once provisioned a relay profile. Keep the ID
-- reserved without installing obsolete credentials on upgraded databases.
-- Migration 021 removes profiles from databases that ran the original 014.
SELECT 1;
