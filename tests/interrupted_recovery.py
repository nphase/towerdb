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


def verify_prefix(path, receipt):
    assert receipt["complete"] is False and "deadlines" not in receipt and "turnover" not in receipt
    reject(verify, path)
    body, seal = path.read_bytes().rsplit(b"CUT_SHA256 ", 1)
    assert hashlib.sha256(body).hexdigest() == receipt["witness_sha256"] == seal.decode().strip()
    lines = body.decode("ascii").splitlines()
    p = fields(lines[0].split())
    fingerprint = fields(lines[-1].split()[1:])
    assert lines[-1].startswith("INTERRUPTED_END ")
    assert b"".join(fingerprint[f"seed{i}"].to_bytes(8, "little") for i in range(4)).hex() == receipt["live"]["seed_sha256"]
    windows = [fields(s.split()[1:]) for s in lines if s.startswith("WINDOW ")]
    assert [w["second"] for w in windows] == list(range(1, len(windows)+1))
    lanes = [fields(s.split()[1:]) for s in lines if s.startswith("INTERRUPTED ")]
    cut = prefixes(p, lanes, len(windows))
    # Older receipts expose the SET outcomes, but no per-owner GET counts.
    routed = cut.pop("by_owner")
    assert len(routed) == p["preload_owners"] and all(not o["refusals"] for o in routed)
    assert sum(o["pending_sets"] + o["pending_gets"] for o in routed) == cut["unresolved_commands"]
    for i, o in enumerate(routed):
        assert o["pending_sets"] == sum(receipt["owner_counts"]["pending_" + k][i]
                                        for k in ("previous", "attempted", "indistinguishable"))
    assert json.loads(json.dumps(cut)) == receipt["interrupted"]
    return p, windows, cut


def inspect(folder, writer, window):
    path = folder/"stream.txt"
    row = json.loads((folder/"verified.json").read_text())
    assert row["writer"] == writer and row["after_window"] == window
    before = row["before"]
    assert before["storage_refusals"] == before["cache_mib"] == 0 and before["checkpoints"] > 0
    assert row["written_bytes"] > 4096**2
    receipt = row["recovered"]
    p, windows, cut = verify_prefix(path, receipt)
    assert p["keys"] == receipt["checked"] == 1000 and p["live_first"] == 10**11-1000
    assert p["clients"] == (60 if window == 6 else 20) and p["rate"] == 1600
    assert p["churn_ms"] == (0 if window == 6 else 100) and p["seconds"] == 12
    assert p.get("read_seconds", 0) == (0 if window == 6 else 2)
    assert len(windows) >= window and all(w["refused"] == 0 for w in windows)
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
timeout = base/"timeout"
assert not (timeout/"verified.json").exists()
row = json.loads((timeout/"interrupted.json").read_text())
receipt = row["recovered"]
p, windows, cut = verify_prefix(timeout/"stream.txt", receipt)
assert p["keys"] == receipt["checked"] == 16000 and p["live_first"] == 10**11-16000
assert p["prepare_depth"] == 16 and p["capture_first"] == 1 and p["capture_last"] == 3
assert p["rate"] == 16000 and p["seconds"] == 70 and p["read_seconds"] == 10
assert len(windows) == 1 and not windows[0]["refused"]
assert cut["acknowledged_sets"] == sum(receipt["owner_counts"]["sets"]) == 2595
assert cut["replies"] == 17335 and cut["unresolved_commands"] == 20
assert len(cut["pending"]) == receipt["pending_attempted"] == 12
assert receipt["pending_previous"] == receipt["pending_indistinguishable"] == 0
assert receipt["persistent"] == 15833 and receipt["expired"] == 167
assert sum(row["recovery"]["bytes_written"]) == 40960
assert "SET TCP receive timeout" in (timeout/"timeout.txt").read_text()
assert b"CAPTURE " not in (timeout/"stream.txt").read_bytes()

delayed = base/"late-exit"
row = json.loads((delayed/"interrupted.json").read_text())
receipt = row["recovered"]
p, windows, cut = verify_prefix(delayed/"stream.txt", receipt)
assert p["keys"] == receipt["checked"] == 16000 and p["live_first"] == 10**11-16000
assert p["capture_cpu"] == 1 and (p["capture_first"], p["capture_last"]) == (1, 3)
assert p["rate"] == 16000 and p["seconds"] == 70 and p["read_seconds"] == 10
assert len(windows) == 1 and not windows[0]["refused"]
assert cut["acknowledged_sets"] == sum(receipt["owner_counts"]["sets"]) == 2424
assert cut["replies"] == 16163 and cut["unresolved_commands"] == 20
assert len(cut["pending"]) == receipt["pending_attempted"] == 3
assert receipt["pending_previous"] == receipt["pending_indistinguishable"] == 0
assert receipt["persistent"] == 15847 and receipt["expired"] == 153
assert row["recovery"]["bytes_written"] == [0]*4
assert not (delayed/"verified.json").exists() and b"CAPTURE " not in (delayed/"stream.txt").read_bytes()
log = (delayed/"timeout.txt").read_text().splitlines()
assert len(log) == 5 and "GET TCP receive timeout" in log[0]
assert log[1:3] == ["late shutdown confirmation, waiting for process exit"]*2
assert log[3] == "confirmed server and target exits after simulated wait timeouts"

rows = [inspect(base/f"{writer}-{window}", writer, window) for window in (6, 8) for writer in ("native", "seastar")]

# Replacements are created with a fresh target, a distinct namespace and
# the original deliberately absent. Both readers start at the same restore.
restored = []
for window in (6, 8):
    for writer in ("native", "seastar"):
        row = inspect(base/"replacement"/f"{writer}-{window}", writer, window)
        before = row["before"]
        assert before["headroom"] and before["samples"] >= 1
        assert before["checkpoint_active_pages"] <= 4096*90//100
        assert row["offline"]["pages"] + row["offline"]["indexed"] - row["recovered"]["persistent"] < 3885
        replacement = row["replacement"]
        assert replacement["restore_ns"] > 0 and 0 <= replacement["gap_pages"] <= 2
        assert replacement["installed_bytes"] == (row["offline"]["pages"]-replacement["gap_pages"]+2)*4096
        assert replacement["manifest_sha256"] == replacement["reexport_sha256"]
        assert replacement["source_sha256"] != row["image_sha256"] == replacement["replacement_sha256"]
        for key in ("source_sha256", "replacement_sha256", "manifest_sha256"):
            assert len(bytes.fromhex(replacement[key])) == 32
        restored.append(row)
assert len({r["recovered"]["witness_sha256"] for r in rows+restored}) == 8

# Keep the diagnostic failure apart from the passing comparison. Its
# values matched, but the server reclaimed data at the reopen threshold.
# The archived short comparison timed out without a deliberate stall.
# Tie the timed-out SET back to its own pending version and key.
actual = base.parent/"reclaim-reads"/"live-capture-short"/"7-F"
row = json.loads((actual/"interrupted.json").read_text())
receipt = row["recovered"]
p, windows, cut = verify_prefix(actual/"stream.txt", receipt)
assert p["rate"] == 3000 and p["seconds"] == 16 and p["read_seconds"] == 4
assert p["capture_first"] == 7 and p["capture_last"] == 10 and len(windows) == 3
assert not (actual/"verified.json").exists() and not (actual.parent/"8-G").exists()
assert receipt["checked"] == p["keys"] == 16000 and p["live_first"] == 10**11-16000
assert cut["replies"] == 9963 and cut["unresolved_commands"] == 18
assert cut["acknowledged_sets"] == sum(receipt["owner_counts"]["sets"]) == 1491
assert receipt["persistent"] == 15904 and receipt["expired"] == 96
assert not any(row["recovery"]["bytes_written"])
assert receipt["pending_previous"] == receipt["pending_indistinguishable"] == 0
assert len(cut["pending"]) == receipt["pending_attempted"] == 10
line = (actual/"timeout.txt").read_text().split()
timeout = fields([s for s in line if "=" in s])
slot = (timeout["lane"]-1) + timeout["seq"]*20
assert timeout["no_progress_ns"] >= 5_000_000_000 and timeout["unsent_bytes"] == 0
assert timeout["live_id"] == 99999994814 and slot == 9874
assert cut["pending"][timeout["live_id"] - p["live_first"]] == slot+1

# A real stalled request after bounded send prioritization. Stop the
# comparison and reconcile the exact SET with its interrupted lane.
due = base.parent/"reclaim-reads"/"due-timeout"/"3-T"
row = json.loads((due/"interrupted.json").read_text())
receipt = row["recovered"]
p, windows, cut = verify_prefix(due/"stream.txt", receipt)
assert not (due/"verified.json").exists() and not (due.parent/"4-G").exists()
assert p["due_sends"] == p["poll_workers"] == 2 and p["prepare_depth"] == 16
assert len(windows) == 1 and p["capture_first"] == 6 and p["capture_last"] == 11
assert receipt["checked"] == p["keys"] == 16000 and (receipt["persistent"], receipt["expired"]) == (15941, 59)
assert cut["replies"] == 6177 and cut["unresolved_commands"] == 19
assert cut["acknowledged_sets"] == sum(receipt["owner_counts"]["sets"]) == 921
assert len(cut["pending"]) == receipt["pending_attempted"] == sum(receipt["owner_counts"]["pending_attempted"]) == 11
assert receipt["pending_previous"] == receipt["pending_indistinguishable"] == 0
assert row["recovery"]["bytes_written"] == [0]*4 and min(row["recovery"]["bytes_read"]) > 0
timeout = fields([s for s in (due/"timeout.txt").read_text().split() if "=" in s])
assert timeout["no_progress_ns"] >= 5_000_000_000 and timeout["unsent_bytes"] == 0
assert timeout["expected_bytes_left"] == 5 and timeout["live_id"] == 99999998436
assert cut["pending"][timeout["live_id"]-p["live_first"]] == timeout["lane"] + timeout["seq"]*20 == 5837

pilot = base/"diagnostic"
inspect(pilot/"first-native", "native", 6)
assert not (pilot/"first-seastar"/"verified.json").exists()
reject(verify, pilot/"first-seastar"/"stream.txt")
failure = json.loads((pilot/"repeat-native"/"failure.json").read_text())
assert not (pilot/"repeat-native"/"verified.json").exists()
assert failure["checked"] == failure["offline"]["indexed"] == 1000 and failure["timed"] == 0
assert failure["offline"]["pages"] - failure["replacement"]["gap_pages"] >= 3885
assert failure["after"]["commit_generations"] - failure["offline"]["generation"] == failure["after"]["checkpoints"] == 19
assert failure["after"]["pages_written"] == 178 and failure["counters"]["bytes_written"] == [0, 178*4096, 0, 0]
assert failure["after"]["reactor_expired"] == 0 and failure["image_sha256"] != failure["observed_sha256"]
