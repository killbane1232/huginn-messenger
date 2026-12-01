"""Private state and separate root/device keys, with interprocess locking."""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import tempfile

import RNS
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from .protocol import canonical, decode, make_card, validate_card


def private_write(path, data, replace=True):
    path = Path(path)
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".pending-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if replace:
            os.replace(temporary, path)
        else:
            os.link(temporary, path)
            os.unlink(temporary)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


@contextmanager
def state_lock(state, name="run.lock", blocking=False):
    state = Path(state)
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    with open(state / name, "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError as exc:
            raise RuntimeError("this state directory already has a running process") from exc
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def load_identity(state):
    path = Path(state) / "device.key"
    if path.exists():
        identity = RNS.Identity.from_file(str(path))
        if identity is None:
            raise ValueError("corrupt device identity; refusing to replace it")
        return identity
    identity = RNS.Identity()
    private_write(path, identity.get_private_key())
    return identity


def load_account(state, name=None):
    state = Path(state)
    with state_lock(state, "setup.lock", blocking=True):
        identity = load_identity(state)
        key_path, card_path = state / "root.key", state / "contact.json"
        if key_path.exists():
            root = Ed25519PrivateKey.from_private_bytes(key_path.read_bytes())
        else:
            if card_path.exists():
                raise ValueError("missing root key")
            root = Ed25519PrivateKey.generate()
            private_write(key_path, root.private_bytes_raw())
        if card_path.exists():
            card = decode(card_path.read_bytes())
            device = validate_card(card)
            if device.get_public_key() != identity.get_public_key():
                raise ValueError("device identity does not match contact card")
            from .protocol import unb64
            if unb64(card["body"]["root_key"]) != root.public_key().public_bytes_raw():
                raise ValueError("root key does not match contact card")
        else:
            card = make_card(root, identity, name or "Huginn")
            validate_card(card)
            private_write(card_path, canonical(card))
    return identity, card
