"""Durable application delivery: outbox, deduplication and commit receipts."""
import hashlib
from pathlib import Path
import time

from .keys import load_account
from .protocol import (DEFAULT_TTL, MAX_FILE, ProtocolError, b64, canonical,
                       decode, decrypt_payload, digest, make_envelope,
                       validate_card, validate_envelope)
from .storage import Database

MAX_OUTBOX = 10000
MAX_OUTBOX_BYTES = 64 * 1024 * 1024


class Core:
    def __init__(self, state, name=None):
        self.state = Path(state)
        self.identity, self.card = load_account(state, name)
        self.account = self.card["body"]["account_id"]
        self.store = Database(self.state / "core.sqlite3")

    def import_contact(self, card):
        validate_card(card)
        account = card["body"]["account_id"]
        with self.store.transaction() as db:
            old = db.execute("SELECT card FROM contacts WHERE account=?", (account,)).fetchone()
            if old:
                old_card = decode(old[0])
                if card["body"]["revision"] < old_card["body"]["revision"]:
                    raise ProtocolError("stale contact")
                if card["body"]["revision"] == old_card["body"]["revision"] and card != old_card:
                    raise ProtocolError("conflicting contact revision")
            db.execute("INSERT OR REPLACE INTO contacts VALUES(?,?)", (account, canonical(card)))
        return account

    def contact(self, account):
        with self.store.lock:
            row = self.store.db.execute("SELECT card FROM contacts WHERE account=?", (account,)).fetchone()
        if row is None:
            raise ProtocolError("unknown contact; import its signed card first")
        return decode(row[0])

    @staticmethod
    def _enqueue(db, envelope):
        body = envelope["body"]
        raw = canonical(envelope)
        existing = db.execute("SELECT hash FROM outbox WHERE id=?", (body["event_id"],)).fetchone()
        if existing:
            if existing[0] != digest(envelope):
                raise ProtocolError("outbox ID conflict")
            db.execute("UPDATE outbox SET next_attempt=0 WHERE id=?", (body["event_id"],))
            return
        count, size = db.execute("SELECT count(*),coalesce(sum(length(envelope)),0) FROM outbox").fetchone()
        if count >= MAX_OUTBOX or size + len(raw) > MAX_OUTBOX_BYTES:
            raise ProtocolError("outbox quota exceeded")
        db.execute("INSERT INTO outbox(id,envelope,hash,expires) VALUES(?,?,?,?)",
                   (body["event_id"], raw, digest(envelope), body["expires_at"]))

    def send(self, recipient, text=None, file=None, ttl=DEFAULT_TTL):
        if (text is None) == (file is None):
            raise ProtocolError("provide either text or a file")
        if file is not None:
            file = Path(file)
            with file.open("rb") as stream:
                data = stream.read(MAX_FILE + 1)
            if len(data) > MAX_FILE:
                raise ProtocolError("file exceeds 64 KiB prototype limit")
            payload = {"filename": file.name, "data": b64(data), "sha256": hashlib.sha256(data).hexdigest()}
            kind = "chat.file"
        else:
            if not isinstance(text, str) or len(text.encode()) > 4096:
                raise ProtocolError("text exceeds 4096 UTF-8 bytes")
            payload, kind = {"text": text}, "chat.text"
        envelope = make_envelope(self.identity, self.card, self.contact(recipient), kind, payload, ttl)
        body = envelope["body"]
        with self.store.transaction() as db:
            self._enqueue(db, envelope)
            db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?)",
                       (self.account, body["event_id"], recipient, kind, canonical(payload),
                        body["created_at"], "out", "queued"))
        return body["event_id"]

    def receive(self, envelope):
        validate_envelope(envelope)
        body = envelope["body"]
        sender = body["sender"]["body"]["account_id"]
        if (body["recipient"]["body"]["account_id"] != self.account or
                body["recipient"]["body"]["device_key"] != self.card["body"]["device_key"]):
            raise ProtocolError("wrong recipient")
        # Import is an explicit trust action. Network directory data cannot pin a key.
        pinned = self.contact(sender)
        if pinned["body"]["device_key"] != body["sender"]["body"]["device_key"]:
            raise ProtocolError("unapproved sender device")
        payload = decrypt_payload(self.identity, envelope)
        event_hash = digest(envelope)
        with self.store.transaction() as db:
            seen = db.execute("SELECT hash,receipt FROM inbox WHERE sender=? AND id=?",
                              (sender, body["event_id"])).fetchone()
            if seen:
                if seen[0] != event_hash:
                    raise ProtocolError("event ID reused with different content")
                if seen[1]:
                    receipt = decode(seen[1])
                    if receipt["body"]["expires_at"] <= time.time():
                        receipt = make_envelope(self.identity, self.card, body["sender"], "receipt.committed",
                                                {"event_id": body["event_id"], "envelope_hash": event_hash})
                        db.execute("UPDATE inbox SET receipt=? WHERE sender=? AND id=?",
                                   (canonical(receipt), sender, body["event_id"]))
                    self._enqueue(db, receipt)
                return {"status": "committed", "event_id": body["event_id"]}
            receipt = None
            if body["kind"] == "receipt.committed":
                original = db.execute("SELECT envelope,hash FROM outbox WHERE id=?", (payload["event_id"],)).fetchone()
                if original:
                    original_body = decode(original[0])["body"]
                    if (original_body["kind"] == "receipt.committed" or
                            original_body["recipient"]["body"]["account_id"] != sender or
                            original_body["recipient"]["body"]["device_key"] != body["sender"]["body"]["device_key"] or
                            original[1] != payload["envelope_hash"]):
                        raise ProtocolError("receipt does not match recipient and original event")
                    db.execute("UPDATE events SET status='committed' WHERE sender=? AND id=?",
                               (self.account, payload["event_id"]))
                    db.execute("DELETE FROM outbox WHERE id=?", (payload["event_id"],))
            else:
                receipt = make_envelope(self.identity, self.card, body["sender"], "receipt.committed",
                                        {"event_id": body["event_id"], "envelope_hash": event_hash})
                self._enqueue(db, receipt)
                db.execute("INSERT INTO events VALUES(?,?,?,?,?,?,?,?)",
                           (sender, body["event_id"], sender, body["kind"], canonical(payload),
                            body["created_at"], "in", "committed"))
            db.execute("INSERT INTO inbox VALUES(?,?,?,?,?)",
                       (sender, body["event_id"], event_hash, body["expires_at"], canonical(receipt) if receipt else None))
        return {"status": "committed", "event_id": body["event_id"]}

    def handle(self, operation, data, remote):
        if operation != "deliver":
            raise ProtocolError("unknown core operation")
        device = validate_envelope(data)
        if remote.hash != device.hash:
            raise ProtocolError("delivery link must identify the sender")
        return self.receive(data)

    def pending(self, limit=8):
        with self.store.transaction() as db:
            now = time.time()
            expired = db.execute("SELECT id FROM outbox WHERE expires<=?", (now,)).fetchall()
            for row in expired:
                db.execute("UPDATE events SET status='expired' WHERE sender=? AND id=? AND status!='committed'",
                           (self.account, row[0]))
            db.execute("DELETE FROM outbox WHERE expires<=?", (now,))
            db.execute("DELETE FROM inbox WHERE expires<=?", (now - 7 * 86400,))
            return [dict(row) for row in db.execute(
                "SELECT * FROM outbox WHERE next_attempt<=? ORDER BY next_attempt,id LIMIT ?", (now, limit))]

    def attempted(self, row, relay_accepted=False, receipt_delivered=False, error=None):
        with self.store.transaction() as db:
            if receipt_delivered:
                db.execute("DELETE FROM outbox WHERE id=?", (row["id"],))
                return
            # A concurrent commit receipt may already have removed this row.
            delay = min(60, 2 ** min(row["attempts"], 6))
            db.execute("UPDATE outbox SET attempts=attempts+1,next_attempt=?,last_error=?,"
                       "status=CASE WHEN ? THEN 'relay_accepted' ELSE status END WHERE id=?",
                       (time.time() + delay, error, relay_accepted, row["id"]))
            if relay_accepted:
                db.execute("UPDATE events SET status='relay_accepted' WHERE sender=? AND id=? AND status='queued'",
                           (self.account, row["id"]))

    def history(self):
        with self.store.lock:
            rows = self.store.db.execute("SELECT * FROM events ORDER BY created,id").fetchall()
        return [{**dict(row), "payload": decode(row["payload"])} for row in rows]

    def status(self):
        with self.store.lock:
            return [dict(row) for row in self.store.db.execute(
                "SELECT id,status,attempts,next_attempt,last_error FROM outbox ORDER BY id")]
