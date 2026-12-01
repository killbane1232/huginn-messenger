"""Bounded ciphertext mailbox and explicit server-to-server replication."""
from pathlib import Path
import logging
import time
import uuid

from .keys import load_identity, state_lock
from .protocol import (MAILBOX, ProtocolError, b64, canonical, decode, destination,
                       digest, identity_from_public, validate_card, validate_envelope)
from .storage import Database

LOG = logging.getLogger(__name__)


def descriptor(identity):
    return {"service": MAILBOX, "destination": destination(identity, MAILBOX),
            "identity": b64(identity.get_public_key())}


def validate_descriptor(value):
    identity = identity_from_public(value["identity"])
    if value["service"] != MAILBOX or destination(identity, MAILBOX) != value["destination"]:
        raise ProtocolError("invalid Muninn descriptor")
    return identity


class Muninn:
    def __init__(self, state, peers=(), max_messages=10000, max_bytes=64*1024*1024, per_sender=1000):
        with state_lock(state, "setup.lock", blocking=True):
            self.identity = load_identity(state)
        self.store = Database(Path(state) / "muninn.sqlite3")
        self.peers = list(peers)
        self.allowed = {validate_descriptor(peer).hash for peer in peers}
        self.max_messages, self.max_bytes, self.per_sender = max_messages, max_bytes, per_sender
        if min(max_messages, max_bytes, per_sender) < 1:
            raise ValueError("quotas must be positive")
        with self.store.transaction() as db:
            db.execute("CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            db.execute("INSERT OR IGNORE INTO metadata VALUES('epoch',?)", (str(uuid.uuid4()),))
            self.epoch = db.execute("SELECT value FROM metadata WHERE key='epoch'").fetchone()[0]

    def put(self, envelope, remote):
        sender = validate_envelope(envelope)
        if remote.hash != sender.hash and remote.hash not in self.allowed:
            raise ProtocolError("unauthorized mailbox deposit")
        body = envelope["body"]
        item_id = body["sender"]["body"]["account_id"] + ":" + body["event_id"]
        owner = body["sender"]["body"]["account_id"]
        recipient = validate_card(body["recipient"]).hash.hex()
        raw, content_hash = canonical(envelope), digest(envelope)
        with self.store.transaction() as db:
            db.execute("DELETE FROM mail WHERE expires<=?", (time.time(),))
            old = db.execute("SELECT hash FROM mail WHERE id=?", (item_id,)).fetchone()
            if old:
                if old[0] != content_hash:
                    raise ProtocolError("mailbox ID conflict")
            else:
                count, size = db.execute("SELECT count(*),coalesce(sum(length(envelope)),0) FROM mail").fetchone()
                owned = db.execute("SELECT count(*) FROM mail WHERE owner=?", (owner,)).fetchone()[0]
                if count >= self.max_messages or size + len(raw) > self.max_bytes or owned >= self.per_sender:
                    raise ProtocolError("mailbox quota exceeded")
                db.execute("INSERT INTO mail(id,recipient,owner,envelope,hash,expires) VALUES(?,?,?,?,?,?)",
                           (item_id, recipient, owner, raw, content_hash, body["expires_at"]))
        return {"status": "relay_accepted", "id": item_id, "hash": content_hash, "expires_at": body["expires_at"]}

    def handle(self, operation, data, remote):
        if operation == "deposit":
            return self.put(data, remote)
        if operation == "fetch":
            cursor = data.get("after", 0)
            if type(cursor) is not int or cursor < 0:
                raise ProtocolError("invalid cursor")
            with self.store.lock:
                rows = self.store.db.execute(
                    "SELECT seq,id,envelope FROM mail WHERE recipient=? AND acked=0 AND expires>? AND seq>? ORDER BY seq LIMIT 1",
                    (remote.hash.hex(), time.time(), cursor)).fetchall()
            return {"items": [{"id": row["id"], "envelope": decode(row["envelope"])} for row in rows],
                    "cursor": rows[-1]["seq"] if rows else cursor}
        if operation == "ack":
            ids = data.get("ids")
            if not isinstance(ids, list) or not 1 <= len(ids) <= 16 or not all(isinstance(item, str) for item in ids):
                raise ProtocolError("invalid acknowledgement")
            with self.store.transaction() as db:
                for item in ids:
                    # Recipient identity comes from the authenticated RNS link.
                    db.execute("UPDATE mail SET acked=1 WHERE id=? AND recipient=?", (item, remote.hash.hex()))
            return {"status": "acknowledged"}
        if operation == "changes":
            if remote.hash not in self.allowed:
                raise ProtocolError("replication peer is not allowed")
            cursor = data.get("cursor", 0)
            if type(cursor) is not int or cursor < 0:
                raise ProtocolError("invalid replication cursor")
            if data.get("epoch") != self.epoch:
                cursor = 0
            with self.store.lock:
                row = self.store.db.execute(
                    "SELECT seq,envelope FROM mail WHERE seq>? AND expires>? ORDER BY seq LIMIT 1",
                    (cursor, time.time())).fetchone()
            return {"epoch": self.epoch, "cursor": row["seq"] if row else cursor,
                    "items": [decode(row["envelope"])] if row else []}
        if operation == "publish":
            device = validate_card(data)
            if remote.hash != device.hash:
                raise ProtocolError("card publisher must identify the device")
            account = data["body"]["account_id"]
            with self.store.transaction() as db:
                old = db.execute("SELECT card FROM contacts WHERE account=?", (account,)).fetchone()
                if old:
                    previous = decode(old[0])
                    if previous["body"]["revision"] > data["body"]["revision"]:
                        raise ProtocolError("stale card")
                    if previous["body"]["revision"] == data["body"]["revision"] and previous != data:
                        raise ProtocolError("conflicting card revision")
                elif db.execute("SELECT count(*) FROM contacts").fetchone()[0] >= self.max_messages:
                    raise ProtocolError("directory quota exceeded")
                db.execute("INSERT OR REPLACE INTO contacts VALUES(?,?)", (account, canonical(data)))
            return {"status": "published"}
        if operation == "lookup":
            with self.store.lock:
                row = self.store.db.execute("SELECT card FROM contacts WHERE account=?", (data.get("account"),)).fetchone()
            if not row:
                raise ProtocolError("not found")
            card = decode(row[0])
            validate_card(card)
            return card
        if operation == "capabilities":
            return {"protocol": 1, "delivery": "rns-custom", "max_bytes": self.max_bytes,
                    "roles": ["mailbox", "directory", "replication"]}
        raise ProtocolError("unknown Muninn operation")

    def replicate(self, network):
        from .network import NetworkError
        failures = []
        for peer in self.peers:
            try:
                self._replicate_peer(network, peer)
            except (NetworkError, ProtocolError) as exc:
                failures.append(str(exc))
                LOG.warning("replication will retry %s: %s", peer["destination"], exc)
        return failures

    def _replicate_peer(self, network, peer):
        remote = validate_descriptor(peer)
        key = peer["destination"]
        for _ in range(8):
            with self.store.lock:
                row = self.store.db.execute("SELECT value FROM metadata WHERE key=?", ("cursor:"+key,)).fetchone()
            cursor = decode(row[0].encode()) if row else {"cursor": 0, "epoch": None}
            response = network.call(key, MAILBOX, "changes", cursor, remote)
            # Only advance after every ciphertext has committed locally. A full
            # node retries the same page after capacity becomes available.
            for envelope in response["items"]:
                self.put(envelope, remote)
            with self.store.transaction() as db:
                db.execute("INSERT OR REPLACE INTO metadata VALUES(?,?)",
                           ("cursor:"+key, canonical({"cursor": response["cursor"], "epoch": response["epoch"]}).decode()))
            if not response["items"]:
                break
