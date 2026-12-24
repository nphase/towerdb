# SPDX-License-Identifier: BUSL-1.1
"""Match the fenced inspection, network verification and independent target counters."""
from pathlib import Path
import sys

from compact_report import ARCHIVE as INDEX, check, hashes, mixed, read, rows, table
from join_report import boundary
from live_schedule import Versions, rotations
import offline_live
from stream_check import verify

ARCHIVE = INDEX.parent/"offline-live"


def schedule(r):
    n, commands = r["count"], r["commands"]
    check((n, commands, r["workers"]) == (100_000_000_000, 1_000_000_000_000, 8)
          and r["elapsed_ns"] > 0, "wrong schedule")
    v = Versions(n, commands)
    expected = v.coverage(100)
    check(all(r[k] == expected[k] for k in ("sets", "changed", "expired")), "wrong logical coverage")
    # Sum the last width writes in each lane independently. Each of its
    # three rotations has a period of 400 slots. No 100B Python loop.
    def prefix(lane, total):
        result = 0
        for i, start in enumerate(rotations(lane)):
            count = (total+2-i)//3
            result += count*(20*start+lane+1) + 400*(count*(count-1)//2)
        return result
    version_sum = sum(prefix(lane, end)-prefix(lane, max(0, end-v.width))
                      for lane, end in enumerate(v.counts))
    check(r["version_sum"] == version_sum % 2**64, "wrong final version sum")
    return (n, commands, r["sets"], r["changed"], r["expired"], r["version_sum"], f'{r["elapsed_ns"]/1e9:.3f}')


def match(receipt, online, index):
    live, counts = online["live"], online["owner_counts"]
    check(receipt["index"] == index and receipt["checked"] == online["checked"] == live["count"]
          and receipt["digest"] == online["digest"] and receipt["bitmap_bytes"] == 8*((live["count"]+63)//64)
          and all(receipt[k] == live[k] for k in ("commands", "ttl_ms", "seed_sha256", "first")),
          "offline inputs disagree with stream")
    owners = receipt["owners"]
    offline_live.validate(owners, live["owners"], live["count"], live["commands"], live["ttl_ms"])
    check(all(o["format"] == "TOWERR02" for o in owners)
          and [o["persistent"] for o in owners] == counts["persistent"]
          and [o["retained"]+o["absent"] for o in owners] == counts["expired"]
          and sum(counts["persistent"]) == online["persistent"]
          and sum(counts["expired"]) == online["expired"], "wrong per-owner results")
    return owners


def prestart(arm, row, r):
    scan = read(arm/"offline.json")
    check(scan == row["audit"]["offline"] and scan["target_writes"] == [0]*4
          and scan["elapsed_ns"] > 0, "missing pre-start receipt")
    owners = match(scan, r, "standard")
    # inspect_images reads both descriptors three times outside the
    # replay view. No other attachment I/O on this four-device layout.
    check(scan["read_bytes"] == [(o["replay_reads"]+o["scan_reads"]+6)*4096 for o in owners]
          and len(scan["read_ops"]) == 4 and all(0 < ops <= size//4096
              for ops, size in zip(scan["read_ops"], scan["read_bytes"])), "target read mismatch")
    return scan, owners


def multi(folder):
    for name, r, _, _ in mixed(folder, "SD"):
        row = read(folder/name/"verified.json")
        scan, owners = prestart(folder/name, row, r)
        yield ("dense" if row["dense"] else "standard", r["persistent"],
               sum(o["retained"] for o in owners), sum(o["absent"] for o in owners),
               sum(o["replay_reads"] for o in owners), sum(o["scan_reads"] for o in owners),
               sum(scan["read_ops"]), f'{scan["elapsed_ns"]/1e6:,.3f}', sum(row["recovery_bytes"]),
               f'{r["get_p99_ns"]/1e6:,.3f}', r["deadlines"]["missed_seconds"])


def single(folder):
    row = read(folder/"verified.json")
    online = row["online"]
    stream = verify(folder/"stream.txt", deadlines=True)
    check(folder.name == row["writer"] and (online["checked"], online["commands"]) == (1000, 4000)
          and online["live"]["ttl_ms"] == 2000 and hashes([row["original"], row["cleaned"]])
          and row["original"] != row["cleaned"]
          and all(online[k] == v for k, v in stream.items() if k != "checked"), "wrong runtime stream")
    before, = match(row["before"], online, "compact")
    after, = match(row["after"], online, "standard")
    for scan, io in ((before, row["before_io"]), (after, row["after_io"])):
        # Include the target's baseline reads, also present on unused members.
        baseline = io["bytes_read"][1]
        check(io["bytes_written"] == [0]*4 and baseline >= 0 and baseline % 4096 == 0 and
              io["bytes_read"] == [baseline+4096*(scan["replay_reads"]+scan["scan_reads"]+6)] + [baseline]*3,
              "unexpected inspection I/O")
    n = before["retained"]
    check(n > 0 and after["retained"] == 0 and n == after["absent"]-before["absent"]
          == after["generation"]-before["generation"] == after["pages"]-before["pages"]
          and row["writes"] == [8192*n, 0, 0, 0], "unexpected expiry activity")
    return (row["writer"], online["persistent"], before["absent"], n, after["absent"],
            row["writes"][0], before["generation"], after["generation"])


def thresholds(records):
    result = list(boundary(records))
    for row in records:
        for key, state in (("before", "start"), ("after", "end")):
            scan = row[key]
            owners = scan["owners"]
            offline_live.validate(owners, 4, 1, 0, 0)
            check(scan["index"] == "dense" and scan["commands"] == 0 and scan["checked"] == 1 and
                  all(all(o[k] == a[k] for k in a) for o, a in zip(owners, row["audit"][state])),
                  "wrong offline threshold verification")
        check(row["before"]["seed_sha256"] == row["after"]["seed_sha256"], "changed witness")
    return result


def results(root):
    print("### Four owners after process loss\n")
    table(["Writer index", "Persistent", "Retained expired", "Absent", "Replay pages", "Second pass pages",
           "Target reads", "Offline ms", "Online writes B", "GET p99 ms", "Seconds over budget"], multi(root))
    print("### Single-owner runtime changes\n")
    table(["Run", "Writer", "Persistent", "Absent before", "Retained expired", "Absent after",
           "Online writes B", "Generation before", "Generation after"],
          ((i, *single(folder/name)) for i, folder in enumerate((root, root/"repeat"), 1)
           for name in ("native", "seastar")))
    print("### Trigger with one live value\n")
    table(["Initial pages", "Final pages", "Online writes B", "Quiet audit"], thresholds(rows(root/"boundary.jsonl")))
    print("### Full ID range, schedule calculation only\n")
    table(["IDs", "Commands", "SETs", "Changed", "Final timed SETs", "Version sum mod 2⁶⁴", "Seconds"],
          [schedule(read(root/"schedule.json"))])


if __name__ == "__main__":
    results(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE)
