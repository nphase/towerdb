# SPDX-License-Identifier: BUSL-1.1
"""Count a group's preparation once and separate asynchronous probe intervals."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from follower_trial import cases
from inbox_report import read
from live_stages import REQUEST
from owner_lanes_report import summarize
from pcie_queue import union

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/followers"


def validate(trial, mode, depth=8):
    f = trial["followers"]
    deferred = mode in ("D", "O")
    check(f["depth"] == depth and f["policy"] == mode and [o["cpu"] for o in f["owners"]] == [2, 4, 6, 8]
          and all([g["cpu"] for g in trial[k]["groups"]] == [1] for k in ("opening", "closed"))
          and not any(trial["opening"]["bytes_written"])
          and trial["closed"]["bytes_written"] == trial["controller_bytes"], "different probe configuration")
    counts = trial["recovered"]["owner_counts"]
    check(counts["changed"] == counts["sets"], "expected one overwrite per changed key")
    for i, (o, p) in enumerate(zip(trial["owners"], f["owners"], strict=True)):
        commits, joined = o["async_commits"], o["joined_sets"]
        # Every scheduled write targets a distinct preloaded record.
        # A timed SET is always a singleton without a leader probe here.
        check(commits + joined == counts["sets"][i] and commits == p["probe_reads"]+counts["expired"][i]
              and 0 <= joined <= 7*commits, "incorrect publication count")
        check(("group_probe_reads" in p) == ("group_probe_joins" in p) == ("group_probe_cached" in p)
              == (mode != "S") and ("deferred_follower_probes" in p) == deferred and
              all(type(n) is int and n >= 0 for n in p.values()) and not p.get("group_probe_cached", 0),
              "inconsistent probe counters")
        check(p.get("group_probe_joins", 0) <= min(joined, p.get("group_probe_reads", 0))
              and p.get("group_probe_reads", 0) <= (depth-2)*p["probe_reads"] and
              (not deferred or (joined == p["group_probe_joins"] and
                                p["deferred_follower_probes"] <= p["probe_reads"])),
              "unexpected unchecked follower or excess checks")
        extra = {"overlap_publications", "overlap_readers", "overlap_unchecked",
                 "overlap_checked_prefix", "overlap_conflicts"}
        check({k for k in p if k.startswith("overlap_")} == (extra if mode == "O" else set()),
              "incorrect overlap policy")
        if mode == "O":
            started = p["overlap_publications"]
            check(started <= p["overlap_readers"] <= started * (depth-1)
                  and p["overlap_checked_prefix"] <= min(p["overlap_unchecked"], p["group_probe_reads"])
                  and started + p["overlap_unchecked"] + p["overlap_conflicts"] <= p["probe_reads"],
                  "inconsistent overlap decisions")


def replay(path, profile, trial):
    raw = read(path, "requests.bin.gz", trial["recovered"]["commands"] * REQUEST.size)
    check(sha256(raw).hexdigest() == profile["server_sha256"], "different owner timing")
    groups = [defaultdict(list) for _ in range(4)]
    for r in REQUEST.iter_unpack(raw):
        if r[2] == 2:
            groups[r[4]][r[8:12]].append((r[6], r[7], *r[13:15]))
    times, busy, longest = [], 0, 0
    for i, records in enumerate(groups):
        o, p = trial["owners"][i], trial["followers"]["owners"][i]
        check(len(records) == o["async_commits"], "different publication stamps")
        ready = probes = joined = 0
        for stamps, members in sorted(records.items()):
            start, submit = min(r[0] for r in members), max(r[1] for r in members)
            check(ready <= start <= submit <= stamps[0] and 1 <= len(members) <= 8,
                  "overlapping or invalid groups")
            ready = stamps[-1]
            intervals = []
            for a, b, x, y in members:
                check(start <= a <= b <= submit and ((x == y == 0) or (a <= x <= y <= b and x)),
                      "probe outside member")
                if x:
                    intervals.append((x, y))
            probes += len(intervals)
            joined += len(members)-1
            if len(members) > 1:
                check(intervals, "no leader check")
                times.append(submit-start)
                busy += sum(b-a for a, b in union(intervals))
                longest = max(longest, len(members))
        check(joined == o["joined_sets"] and probes == p["probe_reads"]+p.get("group_probe_joins", 0),
              "unaccounted checks or members")
    times.sort()
    check(times, "no shared commit")
    return dict(groups=len(times), largest=longest, ns=sum(times), probe_ns=busy,
                p99_ns=times[(99*len(times)-1)//100], max_ns=times[-1],
                digest=profile["server_sha256"])


def result(root, case, save=False, raw=False):
    path = root/case.name
    data = summarize(path, case, save=save, raw=raw)
    trial = json.loads((path/"verified.json").read_bytes())
    validate(trial, case.followers, case.follower_depth)
    owners = trial["owners"]
    measured = trial["followers"]["owners"]
    joined = sum(o["joined_sets"] for o in owners)
    prep = None
    if data["profile"]:
        dest = path/"preparation.json"
        if save or raw:
            prep = replay(path, data["profile"], trial)
            if save:
                dest.write_text(json.dumps(prep, sort_keys=True)+"\n")
            else:
                check(prep == json.loads(dest.read_bytes()), "different preparation times")
        else:
            prep = json.loads(dest.read_bytes())
        check(prep["digest"] == data["profile"]["server_sha256"] and
              2 <= prep["largest"] <= (case.follower_depth-1 if case.followers in ("D", "O") else 8) and
              prep["groups"] <= joined <= prep["groups"]*(prep["largest"]-1) and
              0 <= prep["probe_ns"] <= prep["ns"] and 0 < prep["p99_ns"] <= prep["max_ns"] <= prep["ns"],
              "unexpected group timing")
    return dict(data, preparation=prep, joined=joined, written=sum(trial["controller_bytes"]),
                reused=sum(p.get("group_probe_joins", 0) for p in measured),
                deferred=sum(p.get("deferred_follower_probes", 0) for p in measured),
                commits=sum(o["async_commits"] for o in owners),
                missed=trial["recovered"]["over_budget_seconds"], digest=trial["recovered"]["digest"])


def series(root, extra_slot=False, **options):
    rows = [result(root, c, **options) for c in cases(extra_slot)]
    check(all(r["hashes"] == rows[0]["hashes"] and r["digest"] == rows[0]["digest"]
              and r["schedule"] == rows[0]["schedule"] for r in rows), "different baseline or workload")
    return rows


def table(rows):
    yield "| Run | GET p99 ms | SET p99 ms | Timely SETs | Commits | Joined | Checked joins | Deferred | Group prep p99 ms |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        prep = r["preparation"]
        time = f"{prep['p99_ns']/1e6:,.3f}" if prep else "–"
        yield (f"| {r['name']} | {r['get_ms']:,.2f} | {r['set_ms']:,.2f} | {r['timely']:,} | "
               f"{r['commits']:,} | {r['joined']:,} | {r['reused']:,} | {r['deferred']:,} | {time} |")


def compare(rows):
    check(len(rows) == 24, "missing comparison")
    comparisons = []
    for i in range(0, len(rows), 3):
        block = rows[i:i+3]
        check(len({r["name"][3::2] for r in block}) == 1, "mixed cleaning or tracing")
        arm = {r["name"][4]: r for r in block}
        check(set(arm) == set("SPD"), "incomplete comparison")
        comparisons.append(arm)
    return comparisons


def depth_pairs(rows):
    check(len(rows) == 16, "missing depth comparison")
    pairs = []
    for a, b in zip(rows[::2], rows[1::2], strict=True):
        check(a["name"][4:] == b["name"][4:] and {a["name"][3], b["name"][3]} == {"8", "9"},
              "mixed policies in depth comparison")
        pairs.append(tuple(sorted((a, b), key=lambda r: r["name"][3])))
    return pairs


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument("--extra-slot", action="store_true")
    cli.add_argument("--table", action="store_true")
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--save", action="store_true")
    action.add_argument("--replay", action="store_true")
    args = cli.parse_args()
    rows = series(args.root, args.extra_slot, save=args.save, raw=args.replay)
    (depth_pairs if args.extra_slot else compare)(rows)
    if args.table:
        print("\n".join(table(rows)))
    else:
        for row in rows:
            print(json.dumps(row, sort_keys=True))
