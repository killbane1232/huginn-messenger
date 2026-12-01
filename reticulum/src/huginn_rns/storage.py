"""SQLite transactions shared by application and RNS callback threads."""
from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import threading


class Database:
    def __init__(self, path):
        self.lock = threading.RLock()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.db = sqlite3.connect(path, timeout=30, check_same_thread=False)
        os.chmod(path, 0o600)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS contacts(account TEXT PRIMARY KEY, card BLOB NOT NULL);
          CREATE TABLE IF NOT EXISTS events(
            sender TEXT, id TEXT, peer TEXT NOT NULL, kind TEXT NOT NULL,
            payload BLOB NOT NULL, created INTEGER NOT NULL, direction TEXT NOT NULL,
            status TEXT NOT NULL, PRIMARY KEY(sender,id));
          CREATE TABLE IF NOT EXISTS outbox(
            id TEXT PRIMARY KEY, envelope BLOB NOT NULL, hash TEXT NOT NULL,
            expires INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'queued',
            attempts INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL DEFAULT 0,
            last_error TEXT);
          CREATE TABLE IF NOT EXISTS inbox(
            sender TEXT, id TEXT, hash TEXT NOT NULL, expires INTEGER NOT NULL,
            receipt BLOB, PRIMARY KEY(sender,id));
          CREATE TABLE IF NOT EXISTS mail(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
            recipient TEXT NOT NULL, owner TEXT NOT NULL, envelope BLOB NOT NULL,
            hash TEXT NOT NULL, expires INTEGER NOT NULL, acked INTEGER NOT NULL DEFAULT 0);
          CREATE INDEX IF NOT EXISTS mail_recipient ON mail(recipient,acked,seq);
          CREATE TABLE IF NOT EXISTS cursors(peer TEXT PRIMARY KEY, cursor INTEGER NOT NULL);
        """)

    @contextmanager
    def transaction(self):
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield self.db
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise

    def close(self):
        with self.lock:
            self.db.close()
