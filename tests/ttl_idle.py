# SPDX-License-Identifier: BUSL-1.1
"""Measure TTL sweep page reads on an otherwise idle Linux O_DIRECT server."""
from network import Client, serve
import sys
import tempfile
import time


def fields(client):
    result = {}
    for line in client("INFO").splitlines():
        key, _, value = line.partition(b":")
        if value.isdigit():
            result[key] = int(value)
    return result


with tempfile.TemporaryDirectory() as d:
    with serve(d + "/store", mode="periodic", direct=True) as (port, _):
        c = Client(port)
        for i in range(512):
            assert c("SET", i, b"x" * 128, "EX", 3600) == b"+OK"
        assert c("TOWER.COMMIT") == b"+OK"
        c.close()
    for binary in sys.argv[1:]:
        sys.argv[1] = binary
        with serve(d + "/store", mode="periodic", direct=True) as (port, _):
            c = Client(port)
            assert c("GET", "0") == b"x" * 128
            before = fields(c)
            time.sleep(2)
            after = fields(c)
            assert after[b"keys"] == before[b"keys"] == 512
            assert after[b"checkpoints"] == before[b"checkpoints"] == 0
            assert after[b"cache_mib"] == 0
            delta = after[b"pages_read"] - before[b"pages_read"]
            print(f"server={binary} keys=512 ttl_s=3600 idle_s=2 pages_read_delta={delta}",
                  flush=True)
            if len(sys.argv) == 2:
                assert delta == 0, "unexpected idle reads before the first TTL"
            assert c("GET", "511") == b"x" * 128
            c.close()
