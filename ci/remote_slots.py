# SPDX-License-Identifier: BUSL-1.1
"""Compare reply paths at the same cache setting, preserving all eight minutes."""
import argparse
import json
from pathlib import Path
import tempfile

from pcie_routes import replay as replay_routes
from admission_report import exact_deadlines
from cycle_ledger import expires, replay, write_volume
from cycle_report import space_arm, wire_order
from durable_report import check
from fill_report import read
from pcie_wait import no_prior_wait
from wire_hosts import same_pair
from wire_report import verify


def pairs(rows):
    check([r["case"] for r in rows] == wire_order("pcie-slots"), "missing or reordered minute")
    same_pair(rows, required=True)
    check(len({r["info"]["scratch_device_pages"] for r in rows}) == 1, "changed device size")
    check(len({r["digest"] for r in rows}) == 1, "different final versions")
    for r in rows:
        mode = space_arm(r["case"])
        m = r["info"]
        check(r["checked"] == sum(r["verified_by_owner"]) == 58000 and
              r["CAPACITY"]["refused"] == m["storage_refusals"] == r["status"] == 0 and
              r["SET"]["samples"] == 144000 and r["GET"]["samples"] == 816000,
              "load, refusals or recovery")
        check(m["scratch_slot"] == mode["slot"] and m["reply_slots"] == mode["reply_slots"] and
              m["cache_mib"] == 4*mode["cache"] and r["reopened_cache_mib"] == r["reopened_reply_slots"] == 0
              and m["early_replies"] == m["reuse_replies"] == 0 and
              sum(o["reply_slots"] for o in m["owners"]) == 21*m["reply_slots"], "invalid reply arm")
        check(sum(o["forwarded"] for o in m["owners"]) == m["reactor_forwarded"] > 0 and
              all(o["ring_async_commits"] > 0 for o in m["owners"]), "forwarding and cleaning required")
    # Each owner accepts five timed sockets. Its one extra connection
    # identifies the preloader and thus the origin of every serial lane.
    routes = {tuple((o["accepted"], o["forwarded"]) for o in r["info"]["owners"]) for r in rows}
    check(len(routes) == 1, "socket placement changed between runs")
    result = []
    for cache in (0, 512):
        for block in (rows[:4], rows[4:]):
            matched = [r for r in block if r["info"]["cache_mib"] == cache]
            base, slot = sorted(matched, key=lambda r: r["info"]["reply_slots"])
            result.append((base, slot))
    return result


def check_clients(rows, folder):
    """Re-read the compact server evidence and compare each original client ledger."""
    pairs(rows)
    with tempfile.TemporaryDirectory() as tmp:
        for row in rows:
            case = row["case"]
            original = folder/case
            check(json.loads((original/"verified").read_text()) == row, "different recovery report")
            # Give the parser only the case name. Every other field it
            # returns must come from the client, including all versions.
            work = Path(tmp)/case
            work.mkdir()
            (work/"result").write_text(json.dumps(dict(case=case)))
            (work/"client").write_bytes((original/"client").read_bytes())
            client = read(work)
            _, versions, digest = replay(client)
            check(client.pop("VERSIONS") == {f"k{i}": v for i, v in enumerate(versions)}
                  and digest == row["digest"], "client version ledger")
            check(all(row[k] == v for k, v in client.items()), "client summary differs")


ORIGINAL = 47_185_920


def following_gets(row):
    """Lower bounds from a SET's scheduled time through client verification."""
    p = row["plan"]
    check(p["clients"] == 20 and p["rate"] == 16000 and "key_lanes" not in p and
          p["mixed_records"] == 1 and not row["CAPACITY"]["refused"], "need the serial 85/15 schedule")
    duration = row["SET"]["max_ns"]
    drain = row["LOAD"]["drain_ns"]
    check(0 <= drain <= max(duration, row["GET"]["max_ns"]) and
          duration <= p["seconds"]*10**9 + drain, "impossible elapsed time")
    # The SET finished no later than the scheduled end plus the drain.
    # Only count followers strictly before that end in the worst case.
    stride = 1_250_000
    slots = max(0, (duration - drain - 1) // stride)
    possibilities = []
    for phase in (0, 7, 14):
        waits = [duration - d*stride for d in range(1, slots+1) if (phase+d) % 20 not in (0, 7, 14)]
        possibilities.append((len(waits), sum(w >= ORIGINAL for w in waits), sum(waits)))
    count, long, total = map(min, zip(*possibilities))
    if slots:
        check(duration - stride <= row["GET"]["max_ns"] and total <= row["DISPATCH"]["blocked_ns"],
              "GETs cannot accommodate the longest SET")
    return count, long, total


def report(rows):
    comparisons = pairs(rows)
    for r in rows:
        verify(r)
    bounds = [no_prior_wait(r) for r in rows]
    owner, _, direct, remote = replay_routes(rows[0])
    _, versions, _ = replay(rows[0])
    expired = sum(map(expires, versions))
    print(f"Each minute used owner {owner} for preload. During the schedule the server forwarded "
          f"{remote[0]:,} GETs and {remote[1]:,} SETs. The other {direct[0]:,} GETs and {direct[1]:,} SETs "
          f"ran on the socket owner. Each restart check covered {len(versions)-expired:,} persistent keys "
          f"and {expired:,} expected absences.")
    print()
    print("| Run | Cache MiB | Slots | GET p99 µs | RTT p99 µs | 8 KiB GET p99 µs | SET p99 µs | Late GETs | Late on RTT alone | Missed seconds |")
    print("|---:|---:|---|"+"---:|"*7)
    for r, wait in zip(rows, bounds, strict=True):
        m, d, g = r["info"], exact_deadlines(r), r["GET"]
        print(f'| {r["cache_trial"]} | {m["cache_mib"]} | {"on" if m["reply_slots"] else "off"} | '
              f'{g["p99_ns"]/1000:,.1f} | {g["rtt_p99_ns"]/1000:,.1f} | {r["GET_8192"]["p99_ns"]/1000:,.1f} | '
              f'{r["SET"]["p99_ns"]/1000:,.1f} | {d["late"]:,} | {wait["late_lower"]:,} | {d["missed_seconds"]} |')
    print()
    # At most one RTT miss per forwarded GET, no matter which GETs
    # missed. No request timestamps or synchronization assumptions needed.
    minimum = min(b["late_lower"] for r, b in zip(rows, bounds, strict=True) if r["info"]["cache_mib"] == 0)
    print(f"The uncached runs each had at least {minimum:,} GET round trips at or above 250 µs. "
          f"Even assigning a miss to every forwarded GET leaves at least {max(0, minimum-remote[0]):,} "
          f"such misses among the {direct[0]:,} GETs handled on the socket owner.")
    print()
    print("| Cache MiB | Off run | On run | GET p99 change µs | Late GET change | Server CPU change s | Prior wait change s |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for base, slot in comparisons:
        def delta(fn):
            return fn(slot)-fn(base)
        print(f'| {base["info"]["cache_mib"]} | {base["cache_trial"]} | {slot["cache_trial"]} | '
              f'{delta(lambda r: r["GET"]["p99_ns"])/1000:+,.1f} | {delta(lambda r: exact_deadlines(r)["late"]):+,} | '
              f'{delta(lambda r: r["ticks"]/r["hz"]):+.2f} | {delta(lambda r: r["DISPATCH"]["blocked_ns"])/1e9:+.3f} |')
    print()
    print("| Run | GET p99.9 µs | Max GET ms | Seconds reaching 47.186 ms | Worst second p99 µs | Prior wait s |")
    print("|"+"---:|"*6)
    for r in rows:
        above = sum(w["max_ns"] >= ORIGINAL for w in r["windows"])
        worst = max(w["p99_ns"] for w in r["windows"])
        print(f'| {r["cache_trial"]} | {r["GET"]["p999_ns"]/1000:,.1f} | {r["GET"]["max_ns"]/1e6:,.3f} | '
              f'{above} | {worst/1000:,.1f} | {r["DISPATCH"]["blocked_ns"]/1e9:,.3f} |')
    print()
    for r in rows:
        count, long, total = following_gets(r)
        if not long:
            continue
        duration = r["SET"]["max_ns"]
        print(f'In run {r["cache_trial"]} the slowest SET took {duration/1e6:.6f} ms from scheduled arrival. '
              f'At least {count} later GETs on its connection fell due before the acknowledgment. '
              f'At least {long} had already waited 47.185920 ms or more. '
              f'Together those followers accumulated at least {total/1e9:.6f} seconds before that reply, '
              f'{100*total/r["DISPATCH"]["blocked_ns"]:.2f}% of the minute’s cumulative prior wait.')
        print()
    print("| Run | CPU µs per forwarded command | Mean server cores | Peak unfinished | Unfinished at 60 s | Drain ms | GET p99 without prior waits µs |")
    print("|"+"---:|"*7)
    for r, wait in zip(rows, bounds, strict=True):
        cpu = r["ticks"]/r["hz"]
        load = r["LOAD"]
        peak = max(w["backlog"] for w in r["windows"])
        print(f'| {r["cache_trial"]} | {cpu*1e6/r["info"]["reactor_forwarded"]:.2f} | '
              f'{cpu*1e9/r["server_elapsed_ns"]:.2f} | {peak:,} | {load["completed"]-load["in_window"]:,} | '
              f'{load["drain_ns"]/1e6:,.3f} | {wait["p99_lower_ns"]/1000:,.3f}–{wait["p99_upper_ns"]/1000:,.3f} |')
    print()
    print("| Run | Forwarded | Slots allocated | Server CPU s | Page reads | Cleaner commits | Written MiB | Write ratio | Reset ms | Reopen ms | Checked |")
    print("|"+"---:|"*11)
    for r in rows:
        m = r["info"]
        payload, _ = write_volume(r)
        written = m["pages_written"]*4096
        print(f'| {r["cache_trial"]} | {m["reactor_forwarded"]:,} | {sum(o["reply_slots"] for o in m["owners"])} | '
              f'{r["ticks"]/r["hz"]:.2f} | {m["trial_pages_read"]:,} | {m["checkpoints"]:,} | '
              f'{written/2**20:,.2f} | {written/payload:.2f} | {r["rebind_ns"]/1e6:,.1f} | {r["reopen_ns"]/1e6:,.1f} | {r["checked"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    cli.add_argument("--clients", type=Path, help="also compare the original client logs and restart records")
    args = cli.parse_args()
    rows = list(map(json.loads, args.results.read_text().splitlines()))
    if args.clients:
        check_clients(rows, args.clients)
    report(rows)
