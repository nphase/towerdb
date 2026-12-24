# SPDX-License-Identifier: BUSL-1.1
"""Check live-page estimates against full-size records, controller deltas and equal final occupancy."""
from pathlib import Path
import sys

from compact_report import ARCHIVE as INDEX, FULL, LIMIT, check, mixed, parse, plan, read, rows, table
from capacity_plan import headroom_trigger, trigger
from client_placement import masks
from join_report import deadlines, publication, settled
from offline_report import prestart
from poll_report import reply_bounds
from settle_cleaning import verify_pass

ARCHIVE = INDEX.parent/"headroom"
ORDER = "SHFFHS"
PAYLOAD = 27000 * 8192


def thresholds(row, mode):
    stages, pages = row["headroom"], row["pages_per_owner"]
    check(set(stages) == {"initial", "settled"}, "missing headroom observations")
    for name, key in (("initial", "initial"), ("settled", "verified")):
        current = stages[name]
        if mode not in ("H", "T"):
            check(current is None, "adaptive policy in control")
            continue
        expected = [dict(indexed_pages=3*o["keys"], trigger_pages=headroom_trigger(pages, 75, 3*o["keys"]))
                    for o in row["settlement"][key]]
        check(current == expected, "incorrect indexed pages or cleaning trigger")
    if mode in ("H", "T"):
        return [o["trigger_pages"] for o in stages["settled"]]


def runs(folder, order=ORDER):
    expected = {f"{i}-{mode}" for i, mode in enumerate(order, 1)}
    check({p.name for p in folder.iterdir() if p.is_dir()} == expected, "wrong trial set")
    topology = None
    data = []
    for name, r, get, peak in mixed(folder, order):
        arm = folder/name
        row = read(arm/"verified.json")
        prestart(arm, row, r)
        check(r["pinned_cpus"] == row["poll_cpus"] == masks(row["poll_topology"], prepare=True)["G"]
              and r["preparation"]["total"] == 180000 and "poll_policy" not in r
              and "due_sends" not in r, "different client policy")
        check(topology is None or topology == row["poll_topology"], "changed topology")
        topology = row["poll_topology"]
        mode = name[-1]
        check(("trim" in row) == (mode == "T"), "wrong prefix policy")
        pct = 85 if mode == "F" else 75
        limits = thresholds(row, mode)
        idle = settled(row, trial_pct=pct, thresholds=limits)
        lap = verify_pass(row, "full", dict(stale_pages=idle[3]))
        pub = publication(row, False)
        latency, waiting = deadlines(arm/"stream.txt", r, get, peak)
        check(waiting[-2] == sum(r["owner_counts"]["sets_in_window"]) and
              r["turnover"]["after_drain"] and r["checked"] == 16000, "incomplete workload")
        cold = row["pass"]["reopened"]
        check([o["ring_data_pages"] for o in cold] == [3*n for n in r["owner_counts"]["persistent"]],
              "unequal final occupancy")
        controller = sum(row["controller_bytes"])
        total = controller+lap["written"]
        data.append(dict(name=name, controller=controller, total=total, r=r,
                         moved=pub[8], flushes=pub[7], commits=pub[4], stale=lap["released"],
                         thresholds=limits or [trigger(row["pages_per_owner"], pct)]*4,
                         latency=latency, waiting=waiting, idle_ms=idle[0],
                         **reply_bounds(arm/"stream.txt", r, get)))
    return data


def runtime(records):
    check([(row["seastar"], row["dense"]) for row in records] ==
          [(s, d) for s in (False, True) for d in (False, True)], "missing runtime or index")
    for row in records:
        check((row["checked"], row["overwrites"], row["pages"], row["below"], row["threshold"],
               row["cold_threshold"]) == (120, 1224, 360, 429, 432, 480)
              and (row["inserts"], row["deletes"], row["low"], row["high"]) == (60, 60, 379, 455)
              and row["cleanups"] > 0 and row["wraps"] >= 2, "runtime counter mismatch")
    return records


def waves(records):
    """Independently reconstruct all mutations, data pages, commits and final occupancy."""
    check([r["mode"] for r in records] == list("FHTTHF"), "missing changing-size trial")
    data = []
    for i, row in enumerate(records, 1):
        mode = row["mode"]
        pct = {"F": 85, "T": 90, "H": 75}[mode]
        check(len(row["stages"]) == 5 and row["checked"] == 276 and row["recovered"] == 180,
              "incomplete changing-size recovery")
        prev = row["initial"]
        check(prev["pages_written"] == prev["commit_generations"] == 1 and
              not any(prev[k] for k in ("keys", "checkpoint_active_pages", "ring_relocated_pages",
                                       "ring_async_commits", "ring_wraps", "checkpoint_retired_pages")),
              "nonempty target")
        mutations = payload = written = 0
        for j, n in enumerate((180, 276, 240, 276, 180, 180)):
            end = j == 5
            sizes = {180: (3584,), 240: (3584, 5632, 8192), 276: (8192,)}[n]
            live = sum((20+256+size+4095)//4096 for size in sizes)*(n//len(sizes))
            if end:
                current = row["final"]
            else:
                sample = row["stages"][j]
                current = sample["sample"]
                deletes = max(0, prev["keys"]-n)
                count = 7*n + deletes
                amount = 7*sum(sizes)*(n//len(sizes))
                check((sample["deletes"], sample["mutations"], sample["gets"], sample["payload"]) ==
                      (deletes, count, count//3*17, amount), "wrong command or payload count")
                written += 7*live + deletes
                payload += amount
                mutations += count
            check(current["keys"] == n and current["ring_start_pct"] == pct and
                  current["reclaim_headroom"] == (mode == "H") and
                  current["storage_refusals"] == current["key_limit_refusals"] == 0,
                  "wrong policy or refused command")
            limit = trigger(1024, pct)
            if mode == "H":
                limit = headroom_trigger(1024, pct, live)
                check(current["ring_indexed_pages"] == live and current["ring_trigger_pages"] == limit,
                      "wrong changing-size threshold")
            occupied = current["checkpoint_active_pages"]-current["ring_gap_pages"]
            copied, commits = current["ring_relocated_pages"], current["commit_generations"]
            check(0 <= current["ring_gap_pages"] <= 2 and live <= occupied < limit and
                  0 < current["checkpoint_min_free_pages"] <= 1022 and
                  occupied == written+copied-current["checkpoint_retired_pages"] and
                  current["pages_written"] == written+copied+commits and
                  current["ring_async_commits"] == current["checkpoints"] == commits-mutations-1 and
                  current["checkpoints"] > prev["checkpoints"] and copied >= prev["ring_relocated_pages"]
                  and current["ring_wraps"] >= prev["ring_wraps"] + int(not end),
                  "changing-size publication accounting")
            if end:
                check(occupied == live == copied-prev["ring_relocated_pages"] and
                      current["checkpoint_retired_pages"]-prev["checkpoint_retired_pages"] ==
                      prev["checkpoint_active_pages"]-prev["ring_gap_pages"], "incomplete final pass")
            prev = current
        pages = current["pages_written"]-1
        check(row["before"] == [4096, 0, 0, 0] and row["after"] == [(pages+1)*4096, 0, 0, 0],
              "unexpected controller writes")
        data.append((f"{i}-{mode}", mutations, mutations//3*17, current["checkpoints"], copied,
                     current["checkpoint_min_free_pages"], pages, f"{pages*4096/payload:.3f}"))
    return data

def capacity():
    routes = parse(FULL.read_text())
    check((routes["first"], routes["count"]) == (0, LIMIT), "incomplete routing population")
    for owners in (4, 16, 64):
        sizing = plan(routes["bins"], owners)
        pages, used = sizing["pages"], 3*sizing["peak"]
        fixed = trigger(pages, 75)
        adjusted = headroom_trigger(pages, 75, used)
        check(trigger(pages-1, 75) <= used < fixed <= adjusted, "different geometry")
        yield (owners, pages, used, fixed, adjusted, (adjusted-1-used)//3)


def report(data, records, changing):
    table(["Run", "Trigger pages at rest", "Cleanup commits", "Flushes", "Relocated pages",
           "Stale pages", "Idle ms", "Write ratio", "With full pass"],
          [(a["name"], " / ".join(map(str, a["thresholds"])), a["commits"], a["flushes"], a["moved"],
            a["stale"], a["idle_ms"], f'{a["controller"]/PAYLOAD:.3f}', f'{a["total"]/PAYLOAD:.3f}')
           for a in data])
    table(["Run", "GET p99 ms", "Dispatch p99 ms", "RTT p99 ms", "SET p99 ms", "Seconds missed",
           "GETs late", "Peak backlog", "Final backlog", "SETs by cutoff"],
          [(a["name"], *a["latency"][:4], a["latency"][-1], a["waiting"][0], a["waiting"][-3],
            a["r"]["deadlines"]["final_backlog"], a["waiting"][-2]) for a in data])
    table(["Run", "Late GETs blocked", "Prior waits in seconds", "Waited ≥47.186 ms",
           "Seconds missed on dispatch", "On RTT", "After removing prior waits"],
          [(a["name"], late["blocked"], f'{late["blocked_ns"]/1e9:.3f}', a["prior"],
            b["dispatch"], b["rtt"], b["still_missed"])
           for a in data for late, b in [(a["late"], a["bounds"])]])
    table(["Comparison", "Change in cleaner commits", "In pages moved", "In bytes at rest",
           "In bytes with full pass", "GET p99 change ms"],
          [(a["name"]+" vs "+b["name"], *(f'{a[k]/b[k]-1:+.1%}' for k in ("commits", "moved", "controller", "total")),
            f'{(a["r"]["get_p99_ns"]-b["r"]["get_p99_ns"])/1e6:+.3f}')
           for i, j in ((1, 0), (1, 2), (4, 5), (4, 3)) for a, b in [(data[i], data[j])]])
    table(["Writer", "Index", "Overwrites", "Cleanups", "Wraps", "Cold keys"],
          [("Seastar" if r["seastar"] else "Native", "Dense" if r["dense"] else "Compact",
            r["overwrites"], r["cleanups"], r["wraps"], r["checked"]) for r in runtime(records)])
    table(["Run", "Mutations", "GETs", "Cleanup commits", "Relocated pages", "Min free pages",
           "Target pages", "Write ratio"], waves(changing))
    table(["Owners", "Pages per owner", "Busiest owner live pages", "Fixed trigger", "Adjusted trigger",
           "Overwrites before cleaning"], capacity())


if __name__ == "__main__":
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE
    report(runs(root), rows(root/"runtime.jsonl"), rows(root/"wave.jsonl"))
