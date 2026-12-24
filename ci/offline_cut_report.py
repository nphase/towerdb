# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the sealed interruption, stopped receipts and restarted scans without any private seeds."""
from pathlib import Path
import sys

from compact_report import ARCHIVE as INDEX, check, hashes, read, rows, table
from cycle_ledger import expires, shard
from compare_cut import compare
from live_schedule import Versions

ARCHIVE = INDEX.parent/"offline-cut"


def verify(folder, stopped, online, device=0):
    cut = compare(folder/"stream.txt", stopped, online)
    live = online["live"]
    n, size = live["owners"], live["count"]
    check(live["first"] == 10**11-size and size == (1000 if n == 1 else 16000)
          and n in (1, 4) and stopped["index"] == "dense" and stopped["bitmap_bytes"] == 8*((size+63)//64)
          and stopped["target_writes"] == [0]*4, "wrong stopped fixture or storage writes")
    expected = [0]*4
    for r in stopped["owners"]:
        check(r["format"] == "TOWERR02", "wrong storage format")
        expected[device+r["owner"]] = (r["replay_reads"] + r["scan_reads"] + 6)*4096
    check(expected == stopped["read_bytes"] and len(stopped["read_ops"]) == 4 and all(
        0 <= ops <= b//4096 and bool(ops) == bool(b) for ops, b in zip(stopped["read_ops"], expected)),
        "incorrect controller reads")
    # Replay the small published fixtures in ID order, independently of storage order.
    schedule = Versions(size, live["commands"], first=live["first"], owner_lanes=n if live["format"] == 5 else 0)
    resolved = {a["offset"]: a["outcome"] for a in stopped["pending"]}
    totals = {k: [0]*n for k in ("keys", "sets", "changed", "expired")}
    for off in range(size):
        owner = shard((live["first"]+off).to_bytes(8, "little"), n)
        version, visits, _ = schedule.history(off, cut["prefix"], interrupted=True)
        if resolved.get(off) == "attempted":
            version = cut["pending"][off]
        totals["keys"][owner] += 1
        totals["sets"][owner] += visits
        totals["changed"][owner] += bool(visits)
        totals["expired"][owner] += bool(live["ttl_ms"]) and expires(version)
    check(all(online["owner_counts"][k] == v for k, v in totals.items()), "wrong interrupted schedule")
    return cut


def single(folder, stopped, saved):
    writer, second = folder.name.split("-")
    online = saved["recovered"]
    live = online["live"]
    sockets, gap, ttl = (60, 0, 0) if second == "6" else (20, 2, 100)
    check((saved["writer"], saved["after_window"]) == (writer, int(second))
          and (live["sockets"], live["read_seconds"], live["ttl_ms"], live["rate"]) == (sockets, gap, ttl, 1600)
          and online["interrupted"]["complete_seconds"] >= int(second)
          and saved["before"]["headroom"] and saved["before"]["checkpoints"] > 0
          and saved["offline_counters"]["bytes_written"] == [0]*4, "incorrect interruption or writer")
    row, = stopped["owners"]
    restored = read(folder/"offline-replacement.json")
    verify(folder, restored, online, 1)
    install = saved["replacement"]
    check(restored == dict(stopped, read_ops=restored["read_ops"], read_bytes=restored["read_bytes"])
          and {k: row[k] for k in ("generation", "pages", "indexed")} == saved["offline"]
          and install["manifest_sha256"] == install["reexport_sha256"]
          and hashes([install["manifest_sha256"], install["source_sha256"], install["replacement_sha256"]])
          and install["replacement_sha256"] == saved["image_sha256"]
          and row["pages"]-row["scan_reads"] == install["gap_pages"]
          and install["installed_bytes"] == (row["scan_reads"]+2)*4096, "different replacement image")
    count = row["retained"]
    scans = saved["scans"]
    check(set(scans) == {"native", "seastar"}
          and sorted(scans["native"]["tombstones"]) == sorted(scans["seastar"]["tombstones"]),
          "different runtime removals")
    for r in scans.values():
        end = r["after"]
        check(r["written_bytes"] == count*8192 == end["pages_written"]*4096 and not end["checkpoints"]
              and end["keys"] == row["persistent"] and end["commit_generations"] == row["generation"]+count
              and (saved["image_sha256"] == r["image_sha256"]) == (count == 0)
              and end["reactor_expired"] == len(set(r["tombstones"])) == len(r["tombstones"]) == count,
              "unexplained online storage change")


def multi(folder, stopped, saved):
    online = saved["recovered"]
    live = online["live"]
    lanes = folder.name == "1-owner"
    check((live["format"], live["sockets"], live["rate"], live["read_seconds"]) ==
          ((5, 480, 4000, 0) if lanes else (4, 20, 16000, 10))
          and online["interrupted"]["complete_seconds"] >= 1
          and rows(folder/"failure.jsonl")[0]["phase"] == "run" and not (folder/"verified.json").exists()
          and all(a > b for a, b in zip(saved["recovery"]["bytes_read"], stopped["read_bytes"])),
          "missing timeout or recovery evidence")
    if lanes:
        reference = read(folder/"reference.json")
        check(reference == dict(online, recovery_scan_ns=reference["recovery_scan_ns"])
              and live["owner_window"] == 16 and live["paired_pttl"], "independent verification disagrees")


def results(root):
    data = []
    for label in ("native-6", "seastar-6", "native-8", "seastar-8", "lanes/1-owner", "pause/1-G"):
        folder = root/label
        one = "/" not in label
        saved = read(folder/("verified.json" if one else "interrupted.json"))
        stopped, online = read(folder/"offline-cut.json"), saved["recovered"]
        cut = verify(folder, stopped, online)
        (single if one else multi)(folder, stopped, saved)
        data.append((label, online["live"]["sockets"], online["checked"], cut["acknowledged_sets"],
                     cut["unresolved_commands"]-len(cut["pending"]), online["pending_previous"],
                     online["pending_attempted"], online["pending_indistinguishable"],
                     sum(r["retained"] for r in stopped["owners"]), sum(r["absent"] for r in stopped["owners"]),
                     sum(stopped["read_bytes"])//4096))
    table(["Case", "Sockets", "IDs", "Acked SETs", "Pending GETs", "Previous", "Attempted",
           "Both expired", "Retained expired", "Absent", "Source pages read"], data)


if __name__ == "__main__":
    if len(sys.argv) > 1:
        results(Path(sys.argv[1]))
    else:
        results(ARCHIVE)
        results(ARCHIVE/"repeat")
