import copy
import json
import time

import pytest

from huginn_rns.core import Core
from huginn_rns.delivery import Delivery
from huginn_rns.muninn import Muninn, descriptor
from huginn_rns.protocol import (MAX_TTL, ProtocolError, b64, canonical, decode,
                                 digest, make_envelope, signing_bytes, validate_card,
                                 validate_envelope)


@pytest.fixture
def clients(tmp_path):
    values = [Core(tmp_path / name, name) for name in ("alice", "bob", "eve")]
    for client in values:
        for other in values:
            if client is not other:
                client.import_contact(other.card)
    yield values
    for client in values:
        client.store.close()


def pending(core):
    with core.store.lock:
        return [decode(row[0]) for row in core.store.db.execute("SELECT envelope FROM outbox ORDER BY rowid")]


def test_commit_receipt_and_dedup_survive_restart(clients):
    alice, bob, _ = clients
    event_id = alice.send(bob.account, "hello")
    envelope = pending(alice)[0]
    bob.receive(envelope)
    bob.receive(envelope)
    assert len(bob.history()) == 1
    assert alice.history()[0]["status"] == "queued"
    assert len(pending(bob)) == 1
    bob.store.close()
    bob.store = __import__("huginn_rns.storage", fromlist=["Database"]).Database(bob.state / "core.sqlite3")
    bob.receive(envelope)
    alice.receive(pending(bob)[0])
    assert alice.history()[0]["id"] == event_id
    assert alice.history()[0]["status"] == "committed"
    assert pending(alice) == []
    assert len(bob.history()) == 1


def test_sender_restart_keeps_exact_ciphertext_and_event_id(clients):
    alice, bob, _ = clients
    alice.send(bob.account, "durable")
    before = pending(alice)
    restarted = Core(alice.state)
    try:
        assert pending(restarted) == before
        assert restarted.card == alice.card
    finally:
        restarted.store.close()


def test_forged_receipt_cannot_mark_committed(clients):
    alice, bob, eve = clients
    event = alice.send(bob.account, "hello")
    forged = make_envelope(eve.identity, eve.card, alice.card, "receipt.committed",
                           {"event_id": event, "envelope_hash": digest(pending(alice)[0])})
    with pytest.raises(ProtocolError, match="receipt does not match"):
        alice.receive(forged)
    assert alice.history()[0]["status"] == "queued"
    assert len(pending(alice)) == 1


def test_same_event_id_changed_content_rejected(clients):
    alice, bob, _ = clients
    event = alice.send(bob.account, "first")
    bob.receive(pending(alice)[0])
    conflict = make_envelope(alice.identity, alice.card, bob.card, "chat.text", {"text": "different"}, event_id=event)
    with pytest.raises(ProtocolError, match="reused"):
        bob.receive(conflict)
    assert bob.history()[0]["payload"]["text"] == "first"


def test_untrusted_contact_not_silently_imported(clients):
    alice, bob, _ = clients
    with bob.store.transaction() as db:
        db.execute("DELETE FROM contacts WHERE account=?", (alice.account,))
    alice.send(bob.account, "unknown")
    with pytest.raises(ProtocolError, match="unknown contact"):
        bob.receive(pending(alice)[0])
    assert bob.history() == []


def test_transaction_rolls_back_history_when_receipt_queue_full(clients, monkeypatch):
    alice, bob, _ = clients
    alice.send(bob.account, "atomic")
    monkeypatch.setattr("huginn_rns.core.MAX_OUTBOX", 0)
    with pytest.raises(ProtocolError, match="quota"):
        bob.receive(pending(alice)[0])
    assert bob.history() == []
    with bob.store.lock:
        assert bob.store.db.execute("SELECT count(*) FROM inbox").fetchone()[0] == 0


def test_tampering_card_and_envelope_rejected(clients):
    alice, bob, _ = clients
    card = copy.deepcopy(alice.card)
    card["body"]["display_name"] = "Bob"
    with pytest.raises(ProtocolError):
        validate_card(card)
    alice.send(bob.account, "secret")
    envelope = pending(alice)[0]
    envelope["body"]["expires_at"] += 1
    with pytest.raises(ProtocolError, match="signature"):
        validate_envelope(envelope)


@pytest.mark.parametrize("ttl", [0, -1, MAX_TTL + 1, True])
def test_invalid_ttl(clients, ttl):
    alice, bob, _ = clients
    with pytest.raises(ProtocolError):
        alice.send(bob.account, "hello", ttl=ttl)
    assert alice.history() == []


def test_expiry_does_not_claim_delivery(clients, monkeypatch):
    alice, bob, _ = clients
    alice.send(bob.account, "short lived", ttl=1)
    later = time.time() + 2
    monkeypatch.setattr("time.time", lambda: later)
    assert alice.pending() == []
    assert alice.history()[0]["status"] == "expired"


def test_long_lived_message_gets_fresh_receipt_after_receipt_expiry(clients, monkeypatch):
    alice, bob, _ = clients
    alice.send(bob.account, "long lived", ttl=MAX_TTL)
    envelope = pending(alice)[0]
    bob.receive(envelope)
    original_receipt = pending(bob)[0]
    later = time.time() + 8 * 86400
    monkeypatch.setattr("time.time", lambda: later)
    bob.pending()  # expire the original receipt
    bob.receive(envelope)
    receipt = pending(bob)[0]
    assert receipt["body"]["event_id"] != original_receipt["body"]["event_id"]
    alice.receive(receipt)
    assert len(bob.history()) == 1
    assert alice.history()[0]["status"] == "committed"


def test_small_file_roundtrip(clients, tmp_path):
    alice, bob, _ = clients
    file = tmp_path / "sample.bin"
    file.write_bytes(bytes(range(256)) * 256)
    alice.send(bob.account, file=file)
    bob.receive(pending(alice)[0])
    assert bob.history()[0]["payload"]["data"] == b64(file.read_bytes())
    file.write_bytes(b"x" * (65536 + 1))
    with pytest.raises(ProtocolError, match="64 KiB"):
        alice.send(bob.account, file=file)


def test_json_duplicate_keys_and_nonfinite_rejected():
    for raw in (b'{"a":1,"a":2}', b'{"a":NaN}'):
        with pytest.raises(ProtocolError):
            decode(raw)


def test_mailbox_auth_quota_dedup_and_restart(clients, tmp_path):
    alice, bob, eve = clients
    node = Muninn(tmp_path / "node", max_messages=1)
    alice.send(bob.account, "ciphertext only")
    envelope = pending(alice)[0]
    try:
        with pytest.raises(ProtocolError, match="unauthorized"):
            node.put(envelope, eve.identity)
        accepted = node.put(envelope, alice.identity)
        assert node.put(envelope, alice.identity) == accepted
        assert "ciphertext only" not in canonical(envelope).decode()
        assert node.handle("fetch", {}, eve.identity)["items"] == []
        node.handle("ack", {"ids": [accepted["id"]]}, eve.identity)
        assert len(node.handle("fetch", {}, bob.identity)["items"]) == 1
        alice.send(bob.account, "second")
        with pytest.raises(ProtocolError, match="quota"):
            node.put(pending(alice)[1], alice.identity)
        node.store.close()
        node = Muninn(tmp_path / "node", max_messages=1)
        assert len(node.handle("fetch", {}, bob.identity)["items"]) == 1
        node.handle("ack", {"ids": [accepted["id"]]}, bob.identity)
        assert node.handle("fetch", {}, bob.identity)["items"] == []
        # Retained tombstone prevents federation/retry from reviving an ACKed item.
        node.put(envelope, alice.identity)
        assert node.handle("fetch", {}, bob.identity)["items"] == []
    finally:
        node.store.close()


def test_replication_authorization_cursor_and_new_database_epoch(clients, tmp_path):
    alice, bob, eve = clients
    a = Muninn(tmp_path / "a")
    b = Muninn(tmp_path / "b", peers=[descriptor(a.identity)])
    a.allowed.add(b.identity.hash)
    alice.send(bob.account, "replicate")
    envelope = pending(alice)[0]
    a.put(envelope, alice.identity)
    class LocalNetwork:
        def call(self, address, service, op, data, identity):
            return a.handle(op, data, b.identity)
    try:
        with pytest.raises(ProtocolError, match="not allowed"):
            a.handle("changes", {}, eve.identity)
        b.replicate(LocalNetwork())
        b.replicate(LocalNetwork())
        assert len(b.handle("fetch", {}, bob.identity)["items"]) == 1
        page = a.handle("changes", {"cursor": 9999, "epoch": "old-database"}, b.identity)
        assert page["items"] == [envelope]
    finally:
        a.store.close()
        b.store.close()


def test_failed_replication_does_not_advance_cursor(clients, tmp_path):
    alice, bob, _ = clients
    a = Muninn(tmp_path / "a")
    b = Muninn(tmp_path / "b", peers=[descriptor(a.identity)], max_bytes=1)
    a.allowed.add(b.identity.hash)
    alice.send(bob.account, "replicate")
    a.put(pending(alice)[0], alice.identity)
    class LocalNetwork:
        def call(self, address, service, op, data, identity):
            return a.handle(op, data, b.identity)
    try:
        assert b.replicate(LocalNetwork()) == ["mailbox quota exceeded"]
        with b.store.lock:
            assert b.store.db.execute("SELECT count(*) FROM metadata WHERE key LIKE 'cursor:%'").fetchone()[0] == 0
    finally:
        a.store.close()
        b.store.close()


def test_receipt_not_downgraded_by_late_storage_callback(clients):
    alice, bob, _ = clients
    alice.send(bob.account, "race")
    row = alice.pending()[0]
    bob.receive(pending(alice)[0])
    alice.receive(pending(bob)[0])
    alice.attempted(row, relay_accepted=True)
    assert alice.history()[0]["status"] == "committed"
    assert alice.status() == []


def test_untrusted_mail_does_not_starve_later_contacts(clients, tmp_path):
    alice, bob, eve = clients
    node = Muninn(tmp_path / "node")
    with bob.store.transaction() as db:
        db.execute("DELETE FROM contacts WHERE account=?", (eve.account,))
    for i in range(17):
        envelope = make_envelope(eve.identity, eve.card, bob.card, "chat.text", {"text": str(i)})
        node.put(envelope, eve.identity)
    alice.send(bob.account, "reachable after unknown mail")
    node.put(pending(alice)[0], alice.identity)
    class LocalNetwork:
        def call(self, address, service, op, data, identity):
            return node.handle(op, data, bob.identity)
    try:
        relay = descriptor(node.identity)
        delivery = Delivery(bob, LocalNetwork(), [relay])
        delivery.fetch(relay)
        assert bob.history() == []
        delivery.fetch(relay)
        assert bob.history()[0]["payload"]["text"] == "reachable after unknown mail"
    finally:
        node.store.close()


def test_failed_neighbor_does_not_block_replication(clients, tmp_path):
    from huginn_rns.network import NetworkError
    alice, bob, _ = clients
    offline, available = Muninn(tmp_path / "offline"), Muninn(tmp_path / "available")
    receiver = Muninn(tmp_path / "receiver", peers=[descriptor(offline.identity), descriptor(available.identity)])
    available.allowed.add(receiver.identity.hash)
    alice.send(bob.account, "available neighbor")
    available.put(pending(alice)[0], alice.identity)
    class LocalNetwork:
        def call(self, address, service, op, data, identity):
            if identity.hash == offline.identity.hash:
                raise NetworkError("offline")
            return available.handle(op, data, receiver.identity)
    try:
        assert receiver.replicate(LocalNetwork()) == ["offline"]
        assert len(receiver.handle("fetch", {}, bob.identity)["items"]) == 1
    finally:
        for node in (offline, available, receiver):
            node.store.close()
