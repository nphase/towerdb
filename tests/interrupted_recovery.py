# SPDX-License-Identifier: BUSL-1.1
"""Check an interrupted ring independently, then reconcile the saved runtime comparisons."""
import hashlib
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root/"ci"), str(root/"tools")]
from interrupted_image import DESCRIPTOR, HEADER, PAGE, WORD, check_expiry, records, sealed
from live_cut import prefixes
from live_schedule import Versions
from stream_check import fields, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent interruption evidence")


def descriptor(generation, pages):
    return sealed(DESCRIPTOR.pack(b"TOWERR02", generation, 26, pages, 32, 0, 0, 0, 1).ljust(PAGE-4, b"\0"))


def record(key, body=b"", deadline=0):
    size = len(body) if body else 65535
    raw = sealed(HEADER.pack(b"TDR1", 8, size, deadline) + WORD.pack(key) + body)
    return raw.ljust(3*PAGE if body else PAGE, b"\0")


# High three pages, one skipped wrap page, low three pages. Uncommitted
# data beyond the tail and garbage in the wrap gap cannot hide a bad CRC.
image = bytearray(32*PAGE)
image[:PAGE] = descriptor(10, 7)
image[28*PAGE:31*PAGE] = record(1, b"A"*8192, 42)
image[31*PAGE:] = b"?"*PAGE
image[2*PAGE:5*PAGE] = record(2, b"B"*8192)
image[5*PAGE:6*PAGE] = record(2)
offline = dict(generation=10, pages=7, indexed=2)
assert records(image, offline) == {1: (b"A"*8192, 42), 2: (b"B"*8192, 0)}
for pos in (10, 2*PAGE, 4*PAGE+50, 30*PAGE):
    bad = image.copy()
    bad[pos] ^= 1
    reject(records, bad, offline)
after = image.copy()
after[PAGE:2*PAGE] = descriptor(11, 8)
after[5*PAGE:6*PAGE] = record(1)
assert check_expiry(image, after, {1})["tombstones"] == [1]
reject(check_expiry, image, after, {2})
reject(check_expiry, image, after, set())
for pos in (PAGE+8, 5*PAGE+24, 7*PAGE, 31*PAGE):
    bad = after.copy()
    bad[pos] ^= 1
    reject(check_expiry, image, bad, {1})


def inspect(folder, writer, window):
    path = folder/"stream.txt"
    row = json.loads((folder/"verified.json").read_text())
    assert row["writer"] == writer and row["after_window"] == window
    before = row["before"]
    assert before["storage_refusals"] == before["cache_mib"] == 0 and before["checkpoints"] > 0
    assert row["written_bytes"] > 4096**2
    receipt = row["recovered"]
    assert receipt["complete"] is False and "deadlines" not in receipt and "turnover" not in receipt
    reject(verify, path)
    body, seal = path.read_bytes().rsplit(b"CUT_SHA256 ", 1)
    assert hashlib.sha256(body).hexdigest() == receipt["witness_sha256"] == seal.decode().strip()
    lines = body.decode("ascii").splitlines()
    p = fields(lines[0].split())
    fingerprint = fields(lines[-1].split()[1:])
    assert lines[-1].startswith("INTERRUPTED_END ")
    assert b"".join(fingerprint[f"seed{i}"].to_bytes(8, "little") for i in range(4)).hex() == receipt["live"]["seed_sha256"]
    assert p["keys"] == receipt["checked"] == 1000 and p["live_first"] == 10**11-1000
    assert p["clients"] == (60 if window == 6 else 20) and p["rate"] == 1600
    assert p["churn_ms"] == (0 if window == 6 else 100) and p["seconds"] == 12
    assert p.get("read_seconds", 0) == (0 if window == 6 else 2)
    windows = [fields(s.split()[1:]) for s in lines if s.startswith("WINDOW ")]
    assert [w["second"] for w in windows] == list(range(1, len(windows)+1))
    assert len(windows) >= window and all(w["refused"] == 0 for w in windows)
    lanes = [fields(s.split()[1:]) for s in lines if s.startswith("INTERRUPTED ")]
    cut = prefixes(p, lanes, len(windows))
    assert json.loads(json.dumps(cut)) == receipt["interrupted"]
    assert cut["acknowledged_sets"] >= 1440 and cut["unresolved_commands"] >= 1
    assert sum(receipt["pending_" + k] for k in ("previous", "attempted", "indistinguishable")) == len(cut["pending"])
    assert receipt["owner_counts"]["sets"] == [cut["acknowledged_sets"]]
    assert receipt["persistent"] + receipt["expired"] == 1000
    assert receipt["owner_counts"]["observed_keys"] == [receipt["persistent"]]
    offline = row["offline"]
    assert offline["generation"] >= before["commit_generations"] and 0 < offline["pages"] < 4096
    assert row["offline_counters"]["bytes_written"] == [0]*4 and row["offline_counters"]["bytes_read"][0] > 0
    n = offline["indexed"] - receipt["persistent"]
    assert 0 <= n <= receipt["expired"]
    assert set(row["scans"]) == {"native", "seastar"}
    schedule = Versions(1000, 1600*(p["seconds"]-p.get("read_seconds", 0)))
    for scan in row["scans"].values():
        end = scan["after"]
        assert end["keys"] == receipt["persistent"] and not end["checkpoints"]
        assert end["commit_generations"] == offline["generation"]+n
        assert end["reactor_expired"] == len(set(scan["tombstones"])) == len(scan["tombstones"]) == n
        assert scan["written_bytes"] == n*8192 == end["pages_written"]*4096
        assert scan["read_bytes"] > 0 and scan["recovery_scan_ns"] > 0
        assert (scan["image_sha256"] == row["image_sha256"]) == (n == 0)
        for key in scan["tombstones"]:
            offset = key-p["live_first"]
            last, _, _ = schedule.history(offset, cut["prefix"], interrupted=True)
            assert p["churn_ms"] and any(v and (v-1)//20 % 16 == 0 for v in (last, cut["pending"].get(offset)))
    assert sorted(row["scans"]["native"]["tombstones"]) == sorted(row["scans"]["seastar"]["tombstones"])
    return row


base = root/"docs/results/live-interruption"
rows = [inspect(base/f"{writer}-{window}", writer, window) for window in (6, 8) for writer in ("native", "seastar")]
