# SPDX-License-Identifier: BUSL-1.1
"""Verify ordered delivery, routing, rejection and cold state over real sockets."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from network import Client, serve
from reactor_group import shard

repo = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(repo/"tools"), str(repo/"ci")]
from cycle_ledger import key, requests
from socket_routing import MODES
from stream_check import verify


class Reopened(Client):
    def info(self):
        return dict(line.split(":", 1) for line in self("INFO").decode().splitlines() if ":" in line)

    def get(self, k):
        return self("GET", k)


def run(port, mode, *, clients=20, owners=2, password="guard", ok=True):
    cmd = [sys.argv[2], "--churn-ms", "100", "--preload-msetnx", str(owners),
           "--windows-stream", "--owner-sockets", mode, "--poll-workers", "2",
           "--auth", str(port), str(clients), "1220", "1", "200"]
    result = subprocess.run(cmd, env=dict(os.environ, TOWER_PASSWORD=password),
                            capture_output=True, timeout=20)
    assert (result.returncode == 0) == ok, (result.returncode, result.stderr)
    return result.stdout if ok else result.stderr


def reject(path, data):
    path.write_bytes(data)
    try:
        verify(path)
    except ValueError:
        return
    raise AssertionError("incorrect route counters accepted")


if hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
    sys.exit(77)
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    opts = dict(reactor=True, ring=True, shards=2, cache_mib=0, password="guard")
    digests = set()
    for mode in MODES:
        path = str(root/mode)
        with serve(path, rotate=True, **opts) as (port, proc):
            raw = run(port, mode)
            proc.kill()
            proc.wait()
        log = root/(mode+".txt")
        log.write_bytes(raw)
        with serve(path, **opts) as (port, _):
            client = Reopened(port)
            assert client("AUTH", "guard") == b"+OK"
            result = verify(log, client, deadlines=True, wait_bounds=True)
            client.close()
        digests.add(result["digest"])
        assert result["checked"] == 200 and result["commands"] == 1220
        route = result["routing"]
        assert route["mode"] == mode and route["sockets"] == (20 if mode == "single" else 40)
        measured = route["forwarded"]
        expected = dict.fromkeys(("to0", "to1", "gets", "sets"), 0)
        for slot, (key_id, write) in enumerate(requests(200, 1220)):
            owner = shard(key(key_id))
            lane = slot % 20
            if mode == "single":
                origin = measured[f"lane{lane}"]
            else:
                delta = {"local": 0, "next": 1, "mixed": lane + slot//400}[mode]
                origin = (owner+delta) % 2
            if origin != owner:
                expected[f"to{owner}"] += 1
                expected["sets" if write else "gets"] += 1
        assert all(measured[k] == v for k, v in expected.items())
        reject(log, raw.replace(b"ROUTES ", b"ROUTES to2=1 "))
        reject(log, raw.replace(b" sockets=", b" sockets=9"))
        reject(log, b"".join(line for line in raw.splitlines(True) if not line.startswith(b"ROUTES ")))
    assert len(digests) == 1
    with serve(str(root/"ordinary"), **opts) as (port, _):
        run(port, "unknown", ok=False)
        run(port, "local", clients=40, ok=False)
        run(port, "local", owners=1, ok=False)
        run(port, "local", password="incorrect", ok=False)
        assert b"--rotate-accept" in run(port, "local", ok=False)
        client = Client(port)
        assert client("AUTH", "guard") == b"+OK" and client("DBSIZE") == b":0"
        client.close()
