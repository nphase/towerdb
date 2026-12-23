# SPDX-License-Identifier: BUSL-1.1
"""Compare matched arrival schedules with and without ring reclamation."""
from functools import lru_cache

from admission_report import exact_deadlines
from cycle_ledger import expires, layout, socket_counts, stream, width
from cycle_report import space_arm, wire_order
from durable_report import check


@lru_cache(maxsize=2)
def occupancy(seconds):
    # Count the worst case without copying. Charge each SET separately,
    # even when commits pack several records. One tombstone per TTL SET.
    owners = layout(58000)
    initial = [0] * 4
    for i, owner in enumerate(owners):
        initial[owner] += width(i) + 1
    usage = initial.copy()
    for slot, (key, write) in enumerate(stream(len(owners), 16000 * seconds)):
        if write:
            usage[owners[key]] += width(key) + 1 + expires(slot + 1)
    return tuple(initial), tuple(usage)


def threshold(pages):
    # Two descriptors, two wrap pages and three relocation pages.
    return ((pages - 7) * 93 + 99) // 100


def report(rows, suite="pcie-space"):
    check([r["case"] for r in rows] == wire_order(suite), "space schedule")
    print("| Slot | Region MiB | Sockets | Trace | Seconds | GET p99 µs | Dispatch p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Missed seconds | Refused |")
    print("|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    versions = {}
    for r in rows:
        mode = space_arm(r["case"])
        if suite == "pcie-sockets":
            socket_counts(r)
        m = r["info"]
        seconds = r["plan"]["seconds"]
        initial, maximum = occupancy(seconds)
        check(tuple(e["pages"] for e in r["model"]) == initial and
              max(initial) < threshold(32768) and max(maximum) < threshold(131072),
              "unexpected control occupancy")
        check((m["checkpoints"] == 0) == (mode["pages"] == 524288), "unexpected cleaning")
        # A refusal changes the expected state. Never assume it succeeded.
        if not r["CAPACITY"]["refused"]:
            check(versions.setdefault(seconds, r["digest"]) == r["digest"], "changed schedule")
        for o in m["owners"]:
            activity = [o[key] for key in ("ring_retired_pages", "ring_relocated_pages",
                                           "ring_async_reads", "ring_async_writes")]
            if suite in ("pcie-cache", "pcie-slots") and m["cache_mib"]:
                check(activity.pop(2) == 0, "resident cleaner read")
            check((min(activity) > 0) if m["checkpoints"] else (not any(activity)), "cleaner counters")
        g, d = r["GET"], exact_deadlines(r)
        trace = "yes" if mode["trace"] else "no"
        print(f'| {mode["slot"]} | {mode["pages"]//256} | {mode["clients"]} | {trace} | {seconds} | '
              f'{g["p99_ns"]/1000:,.1f} | {g["dispatch_p99_ns"]/1000:,.1f} | '
              f'{g["rtt_p99_ns"]/1000:,.1f} | {r["SET"]["p99_ns"]/1000:,.1f} | '
              f'{d["late"]:,} | {d["missed_seconds"]} | {r["CAPACITY"]["refused"]:,} |')

    if suite == "pcie-sockets":
        print()
        print("| Slot | Sockets | Blocked GETs | Wait after GET | Wait after SET | Blocked s | Other dispatch s | "
              "8 KiB GET p99 µs | Worst second p99 ms |")
        print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for r in rows:
            d = r["DISPATCH"]
            print(f'| {r["info"]["scratch_slot"]} | {r["plan"]["clients"]} | '
                  f'{d["after_get"]+d["after_set"]:,} | {d["after_get"]:,} | {d["after_set"]:,} | '
                  f'{d["blocked_ns"]/1e9:,.3f} | {d["other_ns"]/1e9:,.3f} | '
                  f'{r["GET_8192"]["p99_ns"]/1000:,.1f} | {max(w["p99_ns"] for w in r["windows"])/1e6:,.3f} |')
