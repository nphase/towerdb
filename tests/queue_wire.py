# SPDX-License-Identifier: BUSL-1.1
"""Exercise the client runner locally on port 6502 inside the isolated Linux test image."""
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from cycle_wire import issue, wire_order
from queue_origins import inspect_client
from tls import certificates

with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    certificates(root)
    os.environ["TOWER_PASSWORD"] = secrets.token_hex(24)
    env = dict(os.environ, TOWER_SERVER_PEM=str(root/"server.pem"), TOWER_CLIENT_CA=str(root/"client-ca.crt"))
    args = SimpleNamespace(host="127.0.0.1", certs=root, separate_kernels=False, queue_origins=root)
    case = wire_order("nativecheck")[0]
    cmd = ["./towerd", "--file", root/"db", "--pages", "65536", "--keys", "16384", "--reactor",
           "--shards", "4", "--rotate-accept", "--adaptive-wake", "--durability", "durable",
           "--mtls-bind", args.host, "--port", "6502"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, env=env) as server:
        try:
            assert b"ready mtls://127.0.0.1:6502" in server.stdout.readline()
            meta, client = issue(args, case)
            path = root/(case+".jsonl")
            summary = inspect_client(path, client, 20)
            assert meta["status"] == 0 and summary["gets"] == 81600 and summary["sets"] == 14400
            changed = client.replace(b"blocked_ns=", b"blocked_ns=99", 1)
            assert changed != client
            try:
                inspect_client(path, changed, 20)
            except ValueError:
                pass
            else:
                raise AssertionError("different window report accepted")
            prior = path.read_bytes()
            try:
                issue(args, case)
            except ValueError:
                pass
            else:
                raise AssertionError("overwriting diagnostic file succeeded")
            assert prior == path.read_bytes()
        finally:
            server.terminate()
            server.wait(timeout=15)
        assert server.returncode == 0
print("Verified 96,000 authenticated requests, mismatch rejection and exclusive creation")
