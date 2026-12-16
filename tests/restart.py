# SPDX-License-Identifier: BUSL-1.1
"""Verify acknowledged RESP writes across repeated process crashes."""
import subprocess
import sys
import tempfile
from network import Client, serve


def run(path, direct):
    oracle = {}
    sizes = [0, 1, 128, 1024, 4070, 4096, 8100, 8192]
    for epoch in range(4):
        with serve(path, shards=4, direct=direct, cache_mib=1 if direct else None,
                   overlap="--overlap-reads" in sys.argv, prefill="--prefill" in sys.argv) as (port, server):
            c = Client(port)
            try:
                for k, expected in oracle.items():
                    assert c("GET", k) == expected, (epoch, k)
                if epoch == 3:
                    break
                for i in range(256):
                    key = bytes([i]) * (256 if i % 2 else 4)
                    if epoch and (epoch + i) % 7 == 0:
                        assert c("DEL", key) == b":1"
                        oracle[key] = None
                    else:
                        value = bytes([i, epoch, 0, 255]) * 2048
                        value = value[:sizes[(i + epoch) % len(sizes)]]
                        assert c("SET", key, value) == b"+OK"
                        oracle[key] = value
                server.kill()
                assert server.wait(10) == -9
            finally:
                c.close()
    print("verified 768 acknowledged mutations across 3 process crashes", flush=True)


with tempfile.TemporaryDirectory() as root:
    run(root + "/db", "--direct" in sys.argv)
    with serve(root + "/bench", shards=4, mode="periodic") as (port, _):
        args = [sys.argv[2], str(port), "2", "100", "1", "32"]
        subprocess.run(args + ["8192"], check=True, timeout=15)
        assert subprocess.run(args + ["8193"]).returncode == 2
