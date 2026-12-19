# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the two restart scans and reconcile the controller and queue reports."""
from copy import deepcopy
import json
from hashlib import sha256
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import compare
from capacity_plan import set_geometry
from live_stages import Waits
from owner_watch import EVENT
from set_commands import summarize
from set_layout_report import callbacks, check_layout, tables
import set_queue
from stream_check import verify


def rejects(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid run accepted")


def events(kinds):
    for i, op in enumerate(kinds):
        a = 1 + 10*i
        yield ord(op), a, a+9, 2, a+5, 5


def publication(kinds, cut=False):
    result, _ = summarize(events(kinds), interrupted=cut)
    raw = b"".join(EVENT.pack(*e) for e in events(kinds))
    return raw, dict(result, sha256=sha256(raw).hexdigest())


for invalid in ("", "B", "BF", "BFD", "FBDF", "BFF", "FDFBB", "FDFD", "BFDFFBD"):
    rejects(lambda: publication(invalid))
for kinds, pending in (("FDFB", 0), ("FDFBF", 1), ("FDFBFD", 2)):
    _, r = publication(kinds, True)
    assert r["pending"] == pending
    assert callbacks(r, 1, interrupted=True) == 0
    if pending:
        assert callbacks(r, 2, interrupted=True) == 1
        rejects(lambda: callbacks(r, 1, interrupted=False))
    rejects(lambda: callbacks(r, 0, interrupted=True))
    rejects(lambda: callbacks(r, 3, interrupted=True))
bad = list(events("BFDF"))
bad[1] = bad[1][:1] + (3,) + bad[1][2:]
rejects(lambda: summarize(bad, interrupted=True))

with tempfile.TemporaryDirectory() as d:
    path = Path(d)/"commands.bin"
    raw, receipt = publication("BBFDFFDF")
    path.write_bytes(raw)
    owner = set_queue.Publications(path, receipt)
    # A queue can precede the trace row for a SET that has already been
    # matched to a later slot on another connection.
    waits = Waits([8, 41])
    owner.charge(waits, 0, 5, 63)
    row = (1, 0, 2, 0, 0, 1, 1, 1, 20, 30, 40, 50)
    for _ in range(8):
        assert len(owner.match(row)) == 5
    rejects(lambda: owner.match(row))
    rejects(lambda: owner.match((*row[:9], 29, 40, 50)))
    rejects(lambda: owner.match((*row[:8], 51, 60, 70, 80)))
    joined = set_queue.overlaps([owner])
    assert joined["set"]["commands"] == dict(payload=11, first_flush=9, descriptor=9, final_flush=18)
    assert joined["background"]["commands"] == dict(payload=0, first_flush=18, descriptor=4, final_flush=0)
    rejects(lambda: set_queue.Publications(path, dict(receipt, sha256="0"*64)))
    path.write_bytes(raw[:-1])
    rejects(lambda: set_queue.Publications(path, receipt))

data = root/"docs/results"
doc = (root/"docs/set-layout.md").read_text()
plain, short, rotated = list(map(json.loads, (data/"docker-set-preflight.jsonl").read_text().splitlines()))
assert short == dict(physical=16624, logical=16112, required=16624, written=0)
for result, reserved in ((plain, 0), (rotated, 512)):
    assert result["count"] == 16384 and result["first"]+result["count"] == 100_000_000_000
    assert result["action"] == "verify" and result["payload_bytes"] == 134217728
    route = result["routing"]
    assert route["nvme_set"] == set_geometry(4, 4, 16624, reserved)
    assert route["expected_keys"] == route["observed_keys"] == [4105, 4010, 4115, 4154]
    assert route["pages_per_shard"] == route["required_pages"] == 16624

checked = commands = 0
for tag, order in (("pilot", "RO"), ("partial", "orRO"), ("minute", "orROORro"), ("joined", "OR")):
    folder = data/"reclaim-reads"/f"set-{tag}"
    mode = "full" if tag == "joined" else "cut"
    rows = compare(folder, order, settled=True, post_cleanup=mode)
    assert "\n".join(tables(rows)) in doc
    for row, label in zip(rows, order, strict=True):
        assert row["keys"] == row["pass"]["checked"] == 16000
        assert row["p99_ms"] >= .250 and row["trial_pct"] == 75
        assert ("callbacks" in row["layout"]) == label.isupper()
        assert row["seconds"] == (3 if tag == "pilot" else 60)
        if tag != "pilot":
            assert row["sets"] == 27000 and row["gets"] == 153000 and row["expired"] == 999
            assert row["settlement"]["repeated"] == 11000
            assert min(row["settlement"]["wraps"]) >= 1 and row["settlement"]["min_foreground_turns"] > 1
        checked += 2*row["pass"]["checked"]
        commands += row["sets"] + row["gets"]
assert checked == 512000 and commands == 2538000

sample = json.loads((folder/"1-O/verified.json").read_text())
identities = set()
check_layout(sample, "O", rows[0], identities, "full")
rejects(lambda: check_layout(sample, "O", rows[0], identities, "full"))
rejects(lambda: check_layout(sample, "R", rows[0], set(), "full"))
for field in ("geometry", "source", "identity", "installed", "queue", "flush", "recovered", "late"):
    b = deepcopy(sample)
    layout = b["layout"]
    if field == "geometry":
        layout["geometry"]["nvme_namespace_pages"] += 512
    elif field == "source":
        layout["files"][0]["bytes"] -= 4096
    elif field == "identity":
        layout["members"][2] = layout["id"]
    elif field == "installed":
        layout["installed"][0] += 4096
    elif field == "queue":
        b["final"]["groups"][0]["completed_nvme_io"] += 1
    elif field == "flush":
        b["commands"][3]["stages"]["first_flush"]["count"] -= 1
    elif field == "recovered":
        b["pass"]["reopened"][0]["commit_generations"] += 1
    else:
        b["commands"][1]["stages"]["descriptor"]["frequent"] = 2**32
    rejects(lambda: check_layout(b, "O", rows[0], set(), "full"))

joined = list(map(json.loads, (folder/"queue.jsonl").read_text().splitlines()))
assert "\n".join(set_queue.tables(joined)) in doc
for row, q in zip(rows, joined, strict=True):
    assert q["trial"] == row["trial"]
    trial = folder/q["trial"]
    stream = verify(trial/"stream.txt", deadlines=True, timing=True)
    receipt = json.loads((trial/"verified.json").read_text())
    set_queue.validate(q, stream, receipt)
    for path in (("totals", "wait"), ("heads", "reads"), ("sets", "head_ns"),
                 ("heads", "phases", "writes", "data"), ("totals", "commands", "payload"),
                 ("groups", 0), ("overlap", "set", "commands", "descriptor"), ("tail", "queued"),
                 ("tail", "accounted_ns"), ("tail", "overlap", "set", "commands", "payload")):
        bad = deepcopy(q)
        current = bad
        for k in path[:-1]:
            current = current[k]
        current[path[-1]] = 10**18
        rejects(lambda: set_queue.validate(bad, stream, receipt))
    assert q["tail"]["queued"]*100 >= q["tail"]["gets"]*99
    assert sum(p["queue"] for p in q["totals"]["phases"].values())*2 > q["totals"]["wait"]
