"""JSON-producing command line API for the independently released fork."""
import argparse
import json
import logging
from pathlib import Path
import signal
import sys
import threading
import time

from . import __version__
from .core import Core
from .delivery import Delivery
from .keys import private_write, state_lock
from .muninn import Muninn, descriptor
from .network import Network, NetworkError
from .protocol import DELIVERY, MAILBOX, ProtocolError, decode, unb64

LOG = logging.getLogger(__name__)


def output(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)


def load_descriptors(paths):
    return [decode(Path(path).read_bytes()) for path in paths]


def parser(role):
    result = argparse.ArgumentParser(prog=role)
    result.add_argument("--version", action="version", version=__version__)
    result.add_argument("--state", type=Path, default=Path(".huginn-rns" if role == "huginn-core" else ".muninn-rns"))
    commands = result.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init")
    if role == "huginn-core":
        init.add_argument("--name", default="Huginn")
        commands.add_parser("export-contact")
        contact = commands.add_parser("import-contact")
        contact.add_argument("file", type=Path)
        send = commands.add_parser("send")
        send.add_argument("--to", required=True, help="contact account fingerprint")
        content = send.add_mutually_exclusive_group(required=True)
        content.add_argument("--text")
        content.add_argument("--file", type=Path)
        send.add_argument("--ttl", type=int, default=7*86400)
        commands.add_parser("history")
        commands.add_parser("outbox")
        export = commands.add_parser("export-file")
        export.add_argument("event_id")
        export.add_argument("output", type=Path)
    run = commands.add_parser("run")
    run.add_argument("--rns-config", type=Path, help="directory containing RNS config")
    run.add_argument("--timeout", type=float, default=10)
    run.add_argument("--interval", type=float, default=2)
    if role == "huginn-core":
        run.add_argument("--relay", action="append", default=[], help="Muninn descriptor JSON; repeat for redundancy")
    else:
        run.add_argument("--peer", action="append", default=[], help="allowed replication peer descriptor JSON")
        run.add_argument("--max-messages", type=int, default=10000)
        run.add_argument("--max-bytes", type=int, default=64*1024*1024)
        run.add_argument("--per-sender", type=int, default=1000)
    return result


def run_service(args, service, kind, relays=()):
    if args.interval <= 0:
        raise ValueError("interval must be positive")
    stop = threading.Event()
    with state_lock(args.state):
        network = Network(service.identity, kind, args.rns_config or args.state / "rns", service.handle, args.timeout, stop)
        # RNS installs its own signal handlers during construction. Override
        # afterwards so our worker stops before SQLite and links are closed.
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
        delivery = Delivery(service, network, relays) if kind == DELIVERY else None
        output({"status": "ready", "destination": network.destination.hash.hex(),
                "version": __version__, "rns_version": __import__("RNS").__version__})
        announce_at = time.monotonic() + 30
        try:
            while not stop.is_set():
                try:
                    if delivery:
                        delivery.tick()
                    else:
                        service.replicate(network)
                except (NetworkError, ProtocolError) as exc:
                    LOG.warning("will retry: %s", exc)
                if time.monotonic() >= announce_at:
                    network.destination.announce()
                    announce_at = time.monotonic() + 30
                stop.wait(args.interval)
        finally:
            network.close()


def core_main():
    return _main("huginn-core")


def muninn_main():
    return _main("muninn-rns")


def _main(role):
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(levelname)s %(message)s")
    args = parser(role).parse_args()
    service = None
    try:
        if role == "muninn-rns":
            service = Muninn(args.state, load_descriptors(getattr(args, "peer", [])),
                             getattr(args, "max_messages", 10000), getattr(args, "max_bytes", 64*1024*1024),
                             getattr(args, "per_sender", 1000))
            if args.command == "init":
                output(descriptor(service.identity))
            else:
                run_service(args, service, MAILBOX)
        else:
            service = Core(args.state, getattr(args, "name", None))
            if args.command in ("init", "export-contact"):
                output(service.card)
            elif args.command == "import-contact":
                output({"account_id": service.import_contact(decode(args.file.read_bytes()))})
            elif args.command == "send":
                output({"event_id": service.send(args.to, args.text, args.file, args.ttl), "status": "queued"})
            elif args.command == "history":
                output(service.history())
            elif args.command == "outbox":
                output(service.status())
            elif args.command == "export-file":
                matches = [event for event in service.history() if event["id"] == args.event_id and event["kind"] == "chat.file"]
                if len(matches) != 1:
                    raise ProtocolError("file event not found or ambiguous")
                # The destination is supplied by the local user, never by a remote filename.
                if args.output.exists():
                    raise ProtocolError("output already exists")
                private_write(args.output, unb64(matches[0]["payload"]["data"]), replace=False)
                output({"saved": str(args.output)})
            else:
                run_service(args, service, DELIVERY, load_descriptors(args.relay))
    except (ValueError, OSError, RuntimeError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    finally:
        if service:
            service.store.close()
    return 0
