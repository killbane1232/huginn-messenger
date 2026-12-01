"""Versioned, signed envelopes; only recipients can decrypt the payload.

Signatures cover canonical UTF-8 JSON with a domain separator. The root signs
the single-device card; the device signs the complete encrypted envelope.
Names are presentation only. Contacts are pinned by root-key fingerprint.
"""
import base64
import hashlib
import json
import time
import uuid

import RNS
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

VERSION = 1
MAX_TTL = 30 * 86400
DEFAULT_TTL = 7 * 86400
CLOCK_SKEW = 300
MAX_FILE = 64 * 1024
MAX_WIRE = 160 * 1024
MAX_RPC = 2 * MAX_WIRE + 4096
DELIVERY = "huginn.delivery.v1"
MAILBOX = "muninn.mailbox.v1"


class ProtocolError(ValueError):
    pass


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def _unique_pairs(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ProtocolError("duplicate JSON key")
        value[key] = item
    return value


def decode(raw, limit=MAX_RPC):
    if not isinstance(raw, bytes) or len(raw) > limit:
        raise ProtocolError("invalid size")
    try:
        return json.loads(raw, object_pairs_hook=_unique_pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(ProtocolError("non-finite number")))
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ProtocolError("invalid JSON") from exc


def b64(raw):
    return base64.b64encode(raw).decode("ascii")


def unb64(value, size=None):
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as exc:
        raise ProtocolError("invalid base64") from exc
    if size is not None and len(raw) != size:
        raise ProtocolError("invalid key or signature size")
    return raw


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def signing_bytes(domain, value):
    payload = canonical(value)
    return domain.encode("ascii") + b"\x00" + len(payload).to_bytes(4, "big") + payload


def identity_from_public(value):
    identity = RNS.Identity(create_keys=False)
    identity.load_public_key(unb64(value, 64))
    if identity.get_public_key() is None:
        raise ProtocolError("invalid RNS identity")
    return identity


def destination(identity, service=DELIVERY):
    return RNS.Destination.hash_from_name_and_identity(service, identity).hex()


def make_card(root, device, name, now=None):
    now = int(time.time()) if now is None else now
    public = root.public_key().public_bytes_raw()
    body = {"version": VERSION, "account_id": hashlib.sha256(public).hexdigest(),
            "root_key": b64(public), "revision": 1, "display_name": name,
            "device_key": b64(device.get_public_key()), "destination": destination(device),
            "valid_until": now + 365 * 86400}
    return {"body": body, "signature": b64(root.sign(signing_bytes("huginn.account.v1", body)))}


def validate_card(card, now=None):
    now = int(time.time()) if now is None else now
    try:
        body = card["body"]
        if set(card) != {"body", "signature"} or set(body) != {
                "version", "account_id", "root_key", "revision", "display_name",
                "device_key", "destination", "valid_until"}:
            raise ProtocolError("invalid card fields")
        if type(body["version"]) is not int or body["version"] != VERSION or type(body["revision"]) is not int or body["revision"] < 1:
            raise ProtocolError("unsupported card")
        if type(body["valid_until"]) is not int or body["valid_until"] <= now:
            raise ProtocolError("expired card")
        if not isinstance(body["display_name"], str) or len(body["display_name"].encode()) > 128:
            raise ProtocolError("invalid display name")
        public = unb64(body["root_key"], 32)
        if hashlib.sha256(public).hexdigest() != body["account_id"]:
            raise ProtocolError("account fingerprint mismatch")
        Ed25519PublicKey.from_public_bytes(public).verify(
            unb64(card["signature"], 64), signing_bytes("huginn.account.v1", body))
        device = identity_from_public(body["device_key"])
        if destination(device) != body["destination"]:
            raise ProtocolError("destination mismatch")
        return device
    except ProtocolError:
        raise
    except Exception as exc:
        raise ProtocolError("invalid signed card") from exc


def make_envelope(device, sender, recipient, kind, payload, ttl=DEFAULT_TTL, event_id=None, now=None):
    now = int(time.time()) if now is None else now
    if type(ttl) is not int or not 1 <= ttl <= MAX_TTL:
        raise ProtocolError("invalid TTL")
    receiver = validate_card(recipient, now)
    body = {"version": VERSION, "event_id": event_id or str(uuid.uuid4()),
            "kind": kind, "sender": sender, "recipient": recipient,
            "created_at": now, "expires_at": now + ttl,
            "ciphertext": b64(receiver.encrypt(canonical(payload)))}
    envelope = {"body": body, "signature": b64(device.sign(signing_bytes("huginn.event.v1", body)))}
    validate_envelope(envelope, now)
    return envelope


def validate_envelope(envelope, now=None):
    now = int(time.time()) if now is None else now
    try:
        if len(canonical(envelope)) > MAX_WIRE:
            raise ProtocolError("envelope too large")
        body = envelope["body"]
        if set(envelope) != {"body", "signature"} or set(body) != {
                "version", "event_id", "kind", "sender", "recipient",
                "created_at", "expires_at", "ciphertext"}:
            raise ProtocolError("invalid envelope fields")
        if type(body["version"]) is not int or body["version"] != VERSION or body["kind"] not in {"chat.text", "chat.file", "receipt.committed"}:
            raise ProtocolError("unsupported event")
        if str(uuid.UUID(body["event_id"])) != body["event_id"]:
            raise ProtocolError("invalid event ID")
        created, expires = body["created_at"], body["expires_at"]
        if (type(created) is not int or type(expires) is not int or
                not 0 < expires - created <= MAX_TTL or created > now + CLOCK_SKEW or expires <= now):
            raise ProtocolError("invalid event lifetime")
        sender = validate_card(body["sender"], now)
        validate_card(body["recipient"], now)
        if not sender.validate(unb64(envelope["signature"], 64), signing_bytes("huginn.event.v1", body)):
            raise ProtocolError("invalid event signature")
        unb64(body["ciphertext"])
        return sender
    except ProtocolError:
        raise
    except Exception as exc:
        raise ProtocolError("invalid envelope") from exc


def decrypt_payload(device, envelope):
    raw = device.decrypt(unb64(envelope["body"]["ciphertext"]))
    payload = decode(raw, MAX_WIRE)
    if not isinstance(payload, dict):
        raise ProtocolError("invalid payload")
    kind = envelope["body"]["kind"]
    if kind == "chat.text":
        if set(payload) != {"text"} or not isinstance(payload["text"], str) or len(payload["text"].encode()) > 4096:
            raise ProtocolError("invalid text")
    elif kind == "chat.file":
        if set(payload) != {"filename", "data", "sha256"}:
            raise ProtocolError("invalid file")
        data = unb64(payload["data"])
        if len(data) > MAX_FILE or hashlib.sha256(data).hexdigest() != payload["sha256"]:
            raise ProtocolError("invalid file content")
        if not isinstance(payload["filename"], str) or not 1 <= len(payload["filename"].encode()) <= 255:
            raise ProtocolError("invalid filename")
    else:
        if set(payload) != {"event_id", "envelope_hash"}:
            raise ProtocolError("invalid receipt")
        try:
            if str(uuid.UUID(payload["event_id"])) != payload["event_id"]:
                raise ValueError()
            if len(bytes.fromhex(payload["envelope_hash"])) != 32:
                raise ValueError()
        except (ValueError, TypeError, AttributeError) as exc:
            raise ProtocolError("invalid receipt identifiers") from exc
    return payload
