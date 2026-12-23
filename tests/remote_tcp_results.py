# SPDX-License-Identifier: BUSL-1.1
"""Reconcile every saved restart with the traced endpoints and generated tables."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import remote_tcp
import reply_tcp


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent remote recording")


items = list(map(json.loads, (repo/"docs/results/gce-reply-tcp.jsonl").read_text().splitlines()))
remote_tcp.verify(items)
doc = (repo/"docs/remote-tcp.md").read_text()
for table in "\n".join(remote_tcp.tables(items)).split("\n\n"):
    assert table in doc
rows = [item["row"] for item in items]
assert len(rows) == 8 and sum(r["checked"] for r in rows) == 464000
assert sum(r["SET"]["samples"] for r in rows) == 1152000
traced = [x for x in items if "tcp" in x]
assert [x["row"]["cache_trial"] for x in traced] == [1, 2, 5, 6]
assert sum(x["tcp"]["requests"] for x in traced) == 3840000
for key in ("trace_sha256", "client_tcp_sha256", "reply_tcp_sha256", "socket_sha256", "gaps_sha256"):
    assert len({x["tcp"][key] for x in traced}) == 4
reject(remote_tcp.schedule, rows[::-1])
reject(remote_tcp.schedule, [dict(rows[0], digest="other"), *rows[1:]])
reject(remote_tcp.verify, [dict(items[0], tcp=items[1]["tcp"]), *items[1:]])
for item in traced:
    row, tcp = item["row"], item["tcp"]
    reject(reply_tcp.verify, row, dict(tcp, open_ends=0))
    changed = deepcopy(tcp)
    changed["outside"]["4096"]["rtt"] += 1
    reject(reply_tcp.verify, row, changed)
    changed = deepcopy(tcp)
    changed["longest_rtt_get"]["gap_ns"] = 0
    reject(reply_tcp.verify, row, changed)
