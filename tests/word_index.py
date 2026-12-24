# SPDX-License-Identifier: BUSL-1.1
"""Check small live scans independently, then reconcile the archived large scans."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys

from reactor_group import key_hash

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import word_report as w


def routes(ids, owners):
    counts = [0]*owners
    total = 0
    for key in ids:
        h = key_hash(key.to_bytes(8, "little"))
        counts[(h >> 48) % owners] += 1
        total += h
    return dict(counts=counts, hash_sum=total & w.MASK)


def small():
    count, owners, keys = 65003, 7, 10000
    expected = routes(range(count), owners)
    misses = routes(range(w.LIMIT, w.LIMIT+count, 1024), owners)
    reference = None
    for workers in (1, 3, 7):
        raw = subprocess.check_output([sys.argv[1], *map(str, [count, owners, keys, w.SPAN, workers])])
        scan = list(map(json.loads, raw.splitlines()))
        assert [r["stage"] for r in scan] == ["fill", "verify", "miss"]
        for i, r in enumerate(scan):
            sample = misses if i == 2 else expected
            assert r["counts"] == sample["counts"] and r["hash_sum"] == sample["hash_sum"]
            assert r["entries"] == sum(sample["counts"]) and r["tag_bits"] == 8
            assert r["location_sum"] == (0 if i == 2 else w.address_sum(sample["counts"], keys, w.SPAN))
            assert r["expiring"] == (0 if i == 2 else sum((n+15)//16 for n in sample["counts"]))
            assert r["bytes"] == 8*r["slots"] == 8*owners*(keys+(keys+7)//8)
            for field in ("anon_kib", "rss_kib", "swap_kib", "elapsed_ms", "workers"):
                del r[field]
        assert reference is None or reference == scan
        reference = scan
    for args in [(0,1,1,32,1), (8,2,3,32,1), (17,2,12,35,1), (20,2,12,36,3), (10,1,10,1<<33,1)]:
        assert subprocess.run([sys.argv[1], *map(str, args)], capture_output=True).returncode != 0
    def trial(name):
        return json.loads(subprocess.check_output([sys.argv[2], name, "0", str(count), str(owners), "3", str(w.SPAN)]))
    aligned, packed = trial("word"), trial("word-shared")
    assert (aligned["tag_bits"], packed["tag_bits"]) == (16, 8)
    for phase in ("insert", "lookup", "bounded", "verify"):
        a, b = aligned[phase], packed[phase]
        assert a["probes"] == b["probes"] and a["aliased"] < b["aliased"] <= b["extra"]


def rejects(validate, data):
    try:
        validate(data)
    except ValueError:
        return
    raise AssertionError("damaged evidence accepted")


def archive():
    with redirect_stdout(StringIO()) as text:
        w.report()
    doc = (root/"docs/word-index.md").read_text()
    for table in text.getvalue().strip().split("\n\n"):
        assert table in doc
    runs = w.rows(w.ARCHIVE/"resident.jsonl")
    full = w.parse(w.FULL.read_text())
    absent = json.loads((w.ARCHIVE/"misses.json").read_text())
    def check(r):
        w.resident(r, full, absent)
    rejects(check, runs[:2])
    for field in ("bytes", "expiry_bytes", "entries", "hash_sum", "location_sum", "expiring",
                  "probes", "swap_kib", "tag_bits"):
        edited = deepcopy(runs)
        edited[1][field] += 1
        rejects(check, edited)
    for i in range(3):
        edited = deepcopy(runs)
        edited[i]["counts"][0] += 1
        edited[i]["counts"][1] -= 1
        rejects(check, edited)
    runs[2]["anon_kib"] = 0
    rejects(check, runs)
    data = w.rows(w.ARCHIVE/"live.jsonl")
    data[1]["verify"]["aligned_bits"] = 8
    rejects(w.recovery, data)
    data = w.rows(w.ARCHIVE/"precision.jsonl")
    data[2]["bounded"]["aliased"] = w.SAMPLE
    rejects(w.precision, data)
    data = w.rows(w.ARCHIVE/"spans.jsonl")
    data[1]["rejected"] -= 1
    rejects(w.spans, data)
    measured = w.read(w.ARCHIVE/"profile.json")
    measured["word"]["saturated"] = measured["word"]["slots"]+1
    rejects(lambda row: list(w.placement(row, full)), measured)


if __name__ == "__main__":
    if sys.argv[1:] == ["--misses"]:
        print(json.dumps(routes(range(w.LIMIT, 2*w.LIMIT, 1024), 64), separators=(",", ":")))
    else:
        small()
        if w.FULL.exists():
            archive()
