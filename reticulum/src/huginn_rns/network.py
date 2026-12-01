"""Official RNS API adapter. Paths, links and Resource transfer belong to RNS."""
import logging
from pathlib import Path
import threading
import time

import RNS

from .protocol import MAX_RPC, ProtocolError, canonical, decode, destination

LOG = logging.getLogger(__name__)


class NetworkError(RuntimeError):
    pass


class Network:
    def __init__(self, identity, service, configdir, handler, timeout=10, stop=None):
        self.identity, self.timeout, self.handler = identity, timeout, handler
        self.stop = stop or threading.Event()
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        configdir = Path(configdir)
        configdir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not (configdir / "config").exists():
            (configdir / "config").write_text("[reticulum]\n  share_instance = No\n[interfaces]\n")
        self.rns = RNS.Reticulum(configdir=str(configdir), loglevel=RNS.LOG_ERROR,
                                 logdest=lambda message: LOG.error("%s", message))
        app, *aspects = service.split(".")
        self.destination = RNS.Destination(identity, RNS.Destination.IN, RNS.Destination.SINGLE, app, *aspects)
        self.destination.set_max_request_size(MAX_RPC)
        self.destination.register_request_handler("/v1/rpc", self._receive, RNS.Destination.ALLOW_ALL)
        self.links = {}
        self.destination.announce()

    def _receive(self, path, raw, request_id, link_id, remote_identity, requested_at):
        try:
            if remote_identity is None:
                raise ProtocolError("identified RNS link required")
            request = decode(raw)
            if not isinstance(request, dict) or set(request) != {"operation", "data"}:
                raise ProtocolError("invalid RPC envelope")
            result = self.handler(request["operation"], request["data"], remote_identity)
            return canonical({"ok": True, "result": result})
        except (ProtocolError, KeyError, TypeError, ValueError) as exc:
            return canonical({"ok": False, "error": str(exc)})
        except Exception:
            LOG.exception("RPC storage or service failure")
            return canonical({"ok": False, "error": "temporarily unavailable"})

    def call(self, address, service, operation, data, identity=None):
        if self.stop.is_set():
            raise NetworkError("network stopping")
        try:
            target = bytes.fromhex(address)
        except (TypeError, ValueError) as exc:
            raise ProtocolError("invalid destination") from exc
        if len(target) != RNS.Reticulum.TRUNCATED_HASHLENGTH // 8:
            raise ProtocolError("invalid destination size")
        raw = canonical({"operation": operation, "data": data})
        if len(raw) > MAX_RPC - 128:
            raise ProtocolError("request too large")
        deadline = time.monotonic() + self.timeout
        if not RNS.Transport.has_path(target):
            RNS.Transport.request_path(target)
            while not RNS.Transport.has_path(target):
                if time.monotonic() >= deadline:
                    raise NetworkError("destination has no RNS path")
                if self.stop.wait(0.05):
                    raise NetworkError("network stopping")
        identity = identity or RNS.Identity.recall(target)
        if identity is None or destination(identity, service) != address:
            raise NetworkError("destination identity mismatch or not known")
        link = self.links.get(address)
        if link is None or link.status != RNS.Link.ACTIVE:
            if link:
                link.teardown()
            app, *aspects = service.split(".")
            remote = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, app, *aspects)
            link = RNS.Link(remote)
            self.links[address] = link
            while link.status != RNS.Link.ACTIVE:
                if link.status == RNS.Link.CLOSED or time.monotonic() >= deadline:
                    link.teardown()
                    raise NetworkError("RNS link establishment timed out")
                if self.stop.wait(0.05):
                    link.teardown()
                    raise NetworkError("network stopping")
            link.identify(self.identity)
        done, result = threading.Event(), {}

        def received(receipt):
            result["raw"] = receipt.response
            done.set()

        request = link.request("/v1/rpc", raw, response_callback=received,
                               failed_callback=lambda _: done.set(), timeout=self.timeout,
                               max_response_size=MAX_RPC)
        request_deadline = time.monotonic() + self.timeout + 1
        while request and not done.is_set() and time.monotonic() < request_deadline:
            if self.stop.wait(0.05):
                break
        if not request or not done.is_set() or "raw" not in result:
            link.teardown()
            self.links.pop(address, None)
            raise NetworkError("RNS request failed or timed out")
        response = decode(result["raw"])
        if not response.get("ok"):
            raise ProtocolError(response.get("error", "remote error"))
        return response["result"]

    def close(self):
        self.stop.set()
        for link in self.links.values():
            link.teardown()
        RNS.Reticulum.exit_handler()
