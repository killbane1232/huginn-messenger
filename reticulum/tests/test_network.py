"""Five independent processes, real RNS TCP interfaces, no transport mocks.

Topology: Alice--A--B--C--Bob. Only A and C replicate mailboxes. Bob starts
offline, A and Alice are stopped after C has a durable copy, then restarted.
This is a loopback failure test, not a NAT, radio or mobile background test.
"""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import pytest

from huginn_rns.core import Core
from huginn_rns.muninn import Muninn, descriptor
from huginn_rns.protocol import b64


def wait_for(predicate, processes, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        for process, log in processes.values():
            if process.poll() is not None:
                raise AssertionError(f"process exited {process.returncode}: {log.read_text()}")
        time.sleep(0.2)
    raise AssertionError("RNS scenario timed out\n" + "\n".join(log.read_text() for _, log in processes.values()))


@pytest.mark.network
def test_offline_replication_restart_and_online_file(tmp_path):
    processes = {}
    stores = []
    ports = []
    sockets = []
    for _ in range(3):
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        ports.append(sock.getsockname()[1])
        sockets.append(sock)

    def config(name, listen=None, connect=None, transport=False):
        path = tmp_path / name / "rns"
        path.mkdir(parents=True, exist_ok=True)
        text = f"[reticulum]\n  share_instance = No\n  enable_transport = {'Yes' if transport else 'No'}\n[interfaces]\n"
        if listen:
            text += f"  [[Inbound]]\n    type = TCPServerInterface\n    enabled = Yes\n    listen_ip = 127.0.0.1\n    listen_port = {listen}\n"
        if connect:
            text += f"  [[Outbound]]\n    type = TCPClientInterface\n    enabled = Yes\n    target_host = 127.0.0.1\n    target_port = {connect}\n"
        (path / "config").write_text(text)

    def start(name, server=False, extra=()):
        log = tmp_path / (name + ".log")
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"), PYTHONUNBUFFERED="1")
        command = [sys.executable, "-m", "huginn_rns"] + (["muninn"] if server else [])
        command += ["--state", str(tmp_path / name), "run", "--timeout", "3", "--interval", "0.3", *map(str, extra)]
        with log.open("w") as stream:
            process = subprocess.Popen(command, stdout=stream, stderr=subprocess.STDOUT, env=env)
        processes[name] = (process, log)
        wait_for(lambda: '"status": "ready"' in log.read_text(), processes, 15)

    def stop(name, verify=True):
        process, _ = processes.pop(name)
        process.terminate()
        try:
            process.wait(12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(5)
            if verify:
                raise AssertionError(f"{name} did not shut down gracefully")
        if verify:
            assert process.returncode == 0

    try:
        alice, bob = Core(tmp_path / "alice", "Alice"), Core(tmp_path / "bob", "Bob")
        stores += [alice.store, bob.store]
        alice.import_contact(bob.card)
        bob.import_contact(alice.card)
        nodes = [Muninn(tmp_path / name) for name in ("a", "b", "c")]
        stores += [node.store for node in nodes]
        a, _, c = nodes
        for name, node in zip(("a", "b", "c"), nodes):
            (tmp_path / (name + ".json")).write_text(json.dumps(descriptor(node.identity)))
        config("c", ports[2], transport=True)
        config("b", ports[1], ports[2], True)
        config("a", ports[0], ports[1], True)
        config("alice", connect=ports[0])
        config("bob", connect=ports[2])
        for sock in sockets:
            sock.close()
        start("c", True, ["--peer", tmp_path / "a.json"])
        start("b", True)
        start("a", True, ["--peer", tmp_path / "c.json"])
        event = alice.send(bob.account, "offline over real RNS")
        start("alice", extra=["--relay", tmp_path / "a.json"])
        wait_for(lambda: bool(c.handle("fetch", {}, bob.identity)["items"]), processes)
        assert alice.history()[0]["status"] == "relay_accepted"
        # Neither the sender nor its original mailbox can serve this delivery.
        stop("alice")
        stop("a")
        start("bob", extra=["--relay", tmp_path / "c.json"])
        wait_for(lambda: len(bob.history()) == 1, processes)
        assert bob.history()[0]["id"] == event
        assert bob.history()[0]["payload"]["text"] == "offline over real RNS"
        wait_for(lambda: bool(c.handle("fetch", {}, alice.identity)["items"]), processes)
        start("a", True, ["--peer", tmp_path / "c.json"])
        start("alice", extra=["--relay", tmp_path / "a.json"])
        wait_for(lambda: alice.history()[0]["status"] == "committed", processes)
        # Multi-hop online transfer exceeds packet MDU and uses RNS Resources.
        # Restart sender without any mailbox fallback to prove direct delivery.
        stop("alice")
        start("alice")
        sample = tmp_path / "data.bin"
        sample.write_bytes(os.urandom(64 * 1024))
        file_id = alice.send(bob.account, file=sample)
        wait_for(lambda: any(item["id"] == file_id for item in bob.history()), processes)
        wait_for(lambda: any(item["id"] == file_id and item["status"] == "committed" for item in alice.history()), processes)
        assert len(bob.history()) == 2
        assert next(item for item in bob.history() if item["id"] == file_id)["payload"]["data"] == b64(sample.read_bytes())
        # Keep a machine-readable report next to pytest's logs for diagnosis.
        (tmp_path / "report.json").write_text(json.dumps({
            "rns": __import__("RNS").__version__, "processes": 5,
            "offline_replicated": True, "sender_and_mailbox_restart": True,
            "file_bytes": sample.stat().st_size, "duplicate_history_rows": 0,
        }, indent=2))
    finally:
        for name in list(processes):
            stop(name, verify=False)
        for store in stores:
            store.close()
        for sock in sockets:
            sock.close()
