# SPDX-License-Identifier: BUSL-1.1
"""Verify publication counters against GET storage intervals on the same owner."""
import argparse
from bisect import bisect_right
from collections import defaultdict
from hashlib import sha256
from itertools import accumulate
import json
from pathlib import Path

from durable_report import check
from follower_report import result
from follower_trial import overlap_cases
from inbox_report import read
from live_stages import REQUEST

COUNTERS = ("probe_reads", "overlap_publications", "overlap_readers", "overlap_unchecked",
            "overlap_checked_prefix", "overlap_conflicts")


def intersect(reads, groups):
    # Each read spans submission up to the owner's completion callback.
    # A later GET must never extend the lifetime of the original batch.
    reads = sorted(reads)
    check(all(0 < a <= b for a, b in reads), "invalid GET interval")
    starts = [a for a, b in reads]
    ends = sorted(b for a, b in reads)
    last = list(accumulate((b for a, b in reads), max))
    pubs = readers = data = ready = remaining = 0
    for submitted, written, done in groups:
        check(0 < submitted <= written <= done, "invalid SET interval")
        issued = bisect_right(starts, submitted)
        active = issued - bisect_right(ends, submitted)
        if active:
            pubs += 1
            readers += active
            end = last[issued-1]
            remaining += end - submitted
            data += end > written
            ready += end > done
    return pubs, readers, data, ready, remaining


def replay(folder, profile, trial):
    raw = read(folder, "requests.bin.gz", trial["recovered"]["commands"] * REQUEST.size)
    digest = sha256(raw).hexdigest()
    check(digest == profile["server_sha256"], "different recording")
    reads = [[] for _ in range(4)]
    groups = [defaultdict(list) for _ in range(4)]
    for r in REQUEST.iter_unpack(raw):
        if r[2] == 1:
            if r[7]:
                reads[r[4]].append((r[7], r[8]))
        else:
            groups[r[4]][r[8:12]].append(r[7])
    counts = []
    for i, o in enumerate(trial["owners"]):
        check(len(groups[i]) == o["async_commits"], "different publication count")
        intervals = [(max(times), stamps[0], stamps[3]) for stamps, times in groups[i].items()]
        counts.append(list(intersect(reads[i], intervals)))
    return dict(digest=digest, counts=counts)


def measure(root, case, save=False, raw=False):
    row = result(root, case, save=save, raw=raw)
    folder = root/case.name
    trial = json.loads((folder/"verified.json").read_bytes())
    owners = trial["followers"]["owners"]
    totals = {k: sum(o.get(k, 0) for o in owners) for k in COUNTERS}
    tail = None
    if row["profile"]:
        path = folder/"overlap.json"
        if save or raw:
            sample = replay(folder, row["profile"], trial)
            if save:
                path.write_text(json.dumps(sample, sort_keys=True)+"\n")
            else:
                check(sample == json.loads(path.read_bytes()), "different GET replay")
        else:
            sample = json.loads(path.read_bytes())
        check(sample["digest"] == row["profile"]["server_sha256"] and len(sample["counts"]) == 4,
              "different trace or owner count")
        for counts, o in zip(sample["counts"], owners, strict=True):
            pubs, readers, data, ready, ns = counts
            check(all(type(x) is int and x >= 0 for x in counts) and ready <= data <= pubs and
                  (pubs, readers) == (o.get("overlap_publications", 0), o.get("overlap_readers", 0)) and
                  ns >= pubs and bool(ns) == bool(pubs), "overlap differs from counters")
        tail = [sum(col) for col in zip(*(c[2:] for c in sample["counts"]), strict=True)]
    return dict(row, **totals, tail=tail)


def pairs(rows):
    check([r["name"] for r in rows] == [c.name for c in overlap_cases()], "unexpected pair order")
    check(all(r["hashes"] == rows[0]["hashes"] and r["digest"] == rows[0]["digest"]
              and r["schedule"] == rows[0]["schedule"] for r in rows), "different images or workload")
    return [tuple(sorted((a, b), key=lambda r: r["name"][4])) for a, b in zip(rows[::2], rows[1::2], strict=True)]


def series(root, **options):
    rows = [measure(root, c, **options) for c in overlap_cases()]
    pairs(rows)
    return rows


def table(rows):
    yield "| Trial | GET p99 ms | SET p99 ms | Timely SETs | Probed groups | Started during GET | Active GETs | Unchecked | Prefix | Past data | Past final flush |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        data, ready = r["tail"][:2] if r["tail"] else ("–", "–")
        yield (f"| {r['name']} | {r['get_ms']:,.2f} | {r['set_ms']:,.2f} | {r['timely']:,} | "
               f"{r['probe_reads']:,} | {r['overlap_publications']:,} | {r['overlap_readers']:,} | "
               f"{r['overlap_unchecked']} | {r['overlap_checked_prefix']} | {data} | {ready} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--save", action="store_true")
    action.add_argument("--replay", action="store_true")
    cli.add_argument("--table", action="store_true")
    args = cli.parse_args()
    rows = series(args.root, save=args.save, raw=args.replay)
    if args.table:
        print("\n".join(table(rows)))
    else:
        for row in rows:
            print(json.dumps(row, sort_keys=True))
