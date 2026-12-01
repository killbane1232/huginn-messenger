"""One active worker per device, with durable retries and explicit relays."""
import logging

from .muninn import validate_descriptor
from .network import NetworkError
from .protocol import DELIVERY, MAILBOX, ProtocolError, decode, digest, validate_card

LOG = logging.getLogger(__name__)


class Delivery:
    def __init__(self, core, network, relays=()):
        self.core, self.network = core, network
        self.relays = list(relays)
        for relay in self.relays:
            validate_descriptor(relay)
        self.published = set()
        self.fetch_cursors = {}

    def tick(self):
        # Fetch receipts before retrying previously accepted messages.
        for relay in self.relays:
            try:
                self.fetch(relay)
            except (NetworkError, ProtocolError) as exc:
                LOG.debug("mailbox unavailable: %s", exc)
        for row in self.core.pending():
            envelope = decode(row["envelope"])
            body = envelope["body"]
            accepted, error, delivered = False, None, False
            try:
                target = body["recipient"]["body"]["destination"]
                response = self.network.call(target, DELIVERY, "deliver", envelope, validate_card(body["recipient"]))
                if response.get("status") != "committed" or response.get("event_id") != row["id"]:
                    raise ProtocolError("invalid delivery response")
                delivered = True
            except (NetworkError, ProtocolError) as exc:
                error = str(exc)
            if not delivered:
                for relay in self.relays:
                    try:
                        response = self.network.call(relay["destination"], MAILBOX, "deposit", envelope, validate_descriptor(relay))
                        if response.get("status") != "relay_accepted" or response.get("hash") != digest(envelope):
                            raise ProtocolError("invalid storage acknowledgement")
                        accepted = True
                    except (NetworkError, ProtocolError) as exc:
                        error = str(exc)
            self.core.attempted(row, relay_accepted=accepted,
                                receipt_delivered=delivered and body["kind"] == "receipt.committed",
                                error=error)

    def fetch(self, relay):
        target, identity = relay["destination"], validate_descriptor(relay)
        if target not in self.published:
            self.network.call(target, MAILBOX, "publish", self.core.card, identity)
            self.published.add(target)
        cursor = self.fetch_cursors.get(target, 0)
        for _ in range(16):
            response = self.network.call(target, MAILBOX, "fetch", {"after": cursor}, identity)
            if not response["items"]:
                self.fetch_cursors[target] = 0
                break
            cursor = response["cursor"]
            self.fetch_cursors[target] = cursor
            for item in response["items"]:
                try:
                    self.core.receive(item["envelope"])
                except ProtocolError as exc:
                    # Do not destroy untrusted/unimported messages. Continue the
                    # page scan so one invalid sender cannot block other contacts.
                    LOG.warning("mailbox message not accepted: %s", exc)
                    continue
                self.network.call(target, MAILBOX, "ack", {"ids": [item["id"]]}, identity)
