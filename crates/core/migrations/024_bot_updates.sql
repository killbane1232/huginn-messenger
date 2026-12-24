-- Only a Bot API instance opts in. A cursor must never point to a later
-- event after acknowledged rows have been collected, including on restart.
CREATE TABLE bot_updates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner TEXT NOT NULL,
    kind TEXT NOT NULL,
    data BLOB NOT NULL
);
CREATE INDEX bot_updates_owner ON bot_updates(owner, id);
CREATE INDEX bot_updates_snapshot ON bot_updates(owner, kind)
    WHERE kind IN ('peers', 'muninn_connection');

CREATE TABLE bot_consumers (
    owner TEXT NOT NULL,
    name TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0,
    offered INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (owner, name),
    CHECK (offered >= acknowledged AND acknowledged >= 0)
);
