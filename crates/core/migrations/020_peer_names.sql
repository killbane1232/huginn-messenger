CREATE TABLE peer_names (
    peer_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    state_updated_at INTEGER NOT NULL
);
CREATE INDEX peer_names_state_updated ON peer_names(state_updated_at);
