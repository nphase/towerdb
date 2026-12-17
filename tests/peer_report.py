# SPDX-License-Identifier: BUSL-1.1
"""Check published paired trace results and negative controls."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from peer_report import collect, report
from control_report import compare_proxy

rows = [json.loads(s) for s in (root / "docs/results/gce-peer.jsonl").read_text().splitlines()]
starts = [f"PEER_START {r['index']} {r['plan']['rate']} {'hot_keys' in r['plan']} {r['trace']}" for r in rows]
server = "\n".join(starts + ["PEER_RESULT " + json.dumps(r) for r in rows] + ["PEER_COMPLETE server"])
client = "\n".join(starts + ["PEER_COMPLETE client"])
assert collect(server, client) == rows
out = StringIO()
with redirect_stdout(out):
    report(rows)
assert out.getvalue().strip() in (root / "docs/network.md").read_text()
poll = deepcopy(rows)
for r in poll:
    r["plan"]["poll_workers"] = 2
with redirect_stdout(StringIO()):
    report(poll, workers=2)
    for data, workers in ((poll, 0), (rows, 2)):
        try:
            report(data, workers=workers)
        except ValueError:
            continue
        raise AssertionError("incorrect polling mode accepted")
for i in range(7):
    changed = deepcopy(rows)
    try:
        if i == 0:
            collect(server, client.replace("PEER_COMPLETE client", ""))
        elif i == 1:
            collect(server, client.replace("4500", "100", 1))
        elif i == 2:
            changed[0]["commits"] -= 1
        elif i == 3:
            changed[2]["longest"]["queue"] += 1
        elif i == 4:
            changed[3]["backend"]["eresp"] += 1
        elif i == 5:
            changed[4]["load"]["completed"] -= 1
        else:
            changed.pop()
        with redirect_stdout(StringIO()):
            report(changed)
    except ValueError:
        continue
    raise AssertionError("accepted invalid peer measurements")


def stored(name):
    lines = (root / f"docs/results/docker-{name}.jsonl").read_text().splitlines()
    return list(map(json.loads, lines))


def reject(fn):
    with redirect_stdout(StringIO()):
        try:
            fn()
        except ValueError:
            return
    raise AssertionError("incorrect proxy accepted")


busy = stored("peer-busy")
labels = [f"PEER_START {r['index']} 1000 {'hot_keys' in r['plan']} {r['trace']} proxy=1" for r in busy]
busy_server = "\n".join(labels + ["PEER_RESULT " + json.dumps(r) for r in busy] + ["PEER_COMPLETE server"])
busy_client = "\n".join(labels + ["PEER_COMPLETE client"])
assert collect(busy_server, busy_client) == busy
reject(lambda: collect(busy_server, busy_client.replace("proxy=1", "proxy=0")))
reject(lambda: collect(busy_server.replace("proxy=1", "proxy=0"), busy_client.replace("proxy=1", "proxy=0")))
reject(lambda: report(busy, True, 2))
reject(lambda: report(poll, workers=2, poll_proxy=True))
with redirect_stdout(StringIO()) as table:
    report(busy, True, 2, poll_proxy=True)
assert table.getvalue().strip() in (root / "docs/proxy.md").read_text()
busy[1]["proxy_settings"]["Nbthread"] = 2
reject(lambda: report(busy, True, 2, poll_proxy=True))

wait = stored("controls-wait")
polled = stored("controls-poll")
with redirect_stdout(StringIO()) as table:
    compare_proxy(wait, polled)
assert table.getvalue().strip() in (root / "docs/proxy.md").read_text()
reject(lambda: compare_proxy(polled, wait))
reject(lambda: compare_proxy(stored("wire-controls"), polled))
reject(lambda: compare_proxy(wait, polled[:-1]))
polled[1]["proxy_settings"]["BusyPolling"] = 0
reject(lambda: compare_proxy(wait, polled))
