# SPDX-License-Identifier: BUSL-1.1
"""Reconcile page pacing, idle catch-up, controller writes and the restart ledger."""
import argparse
import json
from pathlib import Path

from durable_report import check
from reclaim_reads_report import compare, DRAIN_MS, DRAIN_ORDERS, IDLE_MODES, PACED_MODES, ROOM_ORDERS

import read_interval

ORDERS = DRAIN_ORDERS + ROOM_ORDERS + tuple(o for o in read_interval.ORDERS if o not in ROOM_ORDERS)


def reconcile(t, row):
    settled = t["settlement"]
    sample = row["settlement"]
    n = t["keys"]
    mode = t["trial"].split("-")[1]
    check(n in (16000, 1000000) and sample["timeout_s"] == (600 if n == 16000 else 1800),
          "wrong fixture or settlement timeout")
    check(row.get("reclaim_idle_ms", 0) == (DRAIN_MS if mode in IDLE_MODES else 0)
          and row["paced"] == (mode in PACED_MODES), "unexpected drain policy")
    if row["paced"]:
        for cleaner, reasons in zip(row["cleaner"], row["pacing"], strict=True):
            # One unclassified start per lap. In the settled sample there
            # can be no outstanding slice accounting for another start.
            count = cleaner["commits"]
            check(not count or sum(reasons.values()) < count, "no first slice")
    active = sample["stop"]
    threshold = t["bounds"]["trigger_pages"]
    excess = 0
    for o, limit, start in zip(active, t["bounds"]["owners"], sample["initial"], strict=True):
        check(3 * (start["keys"] - limit["ttls"]) <= o["ring_data_pages"] <= limit["max_pages"],
              "impossible occupancy during cleanup")
        excess += max(0, o["ring_data_pages"] - threshold + 1)
    quiet = sample["quiet"]
    check(sum(o["ring_data_pages"] for o in quiet) == 3*(n-t["expired"]) + settled["stale_pages"]
          and settled["new_pages"] + settled["descriptors"] + settled["relocated"]
          == t["write_bytes"] // 4096, "unbalanced final pages")
    check(0 <= settled["after_rpc_bytes"] <= settled["later_bytes"] < t["write_bytes"]
          and (settled["retired"] - settled["relocated"]
               == settled["new_pages"] + 3*t["expired"] - settled["stale_pages"]),
          "unbalanced retirement or late writes")
    by_owner = []
    for limit, start, end in zip(t["bounds"]["owners"], sample["initial"], quiet, strict=True):
        copied, retired = end["ring_relocated_pages"], end["ring_retired_pages"]
        by_owner.append(dict(sets=limit["sets"], room=threshold - 1 - start["ring_data_pages"],
                             left=threshold - 1 - end["ring_data_pages"], copied=copied,
                             released=retired - copied, written=end["pages_written"] * 4096,
                             ratio=end["pages_written"] * 4096 / (8200 * limit["sets"])))
    return dict(t, by_owner=by_owner, excess=excess, pending=sum(o["ring_cleanup_pending"] for o in active),
                recovery_ns=row["recovered"]["recovery_scan_ns"], reopen_ns=row["reopen_ns"])


def load(folder, order):
    check(order in ORDERS, "need a matched cleanup comparison")
    trials = compare(folder, order, settled=True)
    return [reconcile(t, json.loads((folder/t["trial"]/"verified.json").read_text())) for t in trials]


def tables(trials):
    overloaded = all(t["p99_ms"] >= 1000 for t in trials)
    if overloaded:
        yield "| Run | GET p99 s | GET RTT p99 ms | SET p99 s | Late GETs | Failing seconds | Peak backlog |"
    else:
        yield "| Run | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | Failing seconds | Peak backlog |"
    yield "|---|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        scale, rtt_scale = (.001, 1) if overloaded else (1000, 1000)
        yield (f'| {t["trial"]} | {t["p99_ms"]*scale:,.1f} | {t["rtt_p99_ms"]*rtt_scale:,.1f} | '
               f'{t["set_p99_ms"]*scale:,.1f} | {t["late"]:,} | {t["missed"]} | {t["peak_backlog"]:,} |')
    yield ""
    yield "| Run | First ratio | Final ratio | Controller bytes | Written later | Pages to release | Idle confirmed s |"
    yield "|---|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        s = t["settlement"]
        yield (f'| {t["trial"]} | {s["stop_ratio"]:.3f} | {t["controller_write_ratio"]:.3f} | '
               f'{t["write_bytes"]:,} | {s["later_fraction"]:.1%} | {t["excess"]:,} | {s["confirmed_ms"]/1000:,.2f} |')
    yield ""
    yield "| Run | Retired pages | Copied pages | Stale pages | Cleanup commits | Timer | Growth | Pressure | Open s | Scan s |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        s = t["settlement"]
        counts = "— | — | —"
        if "pacing" in t:
            counts = " | ".join(f'{t["pacing"][k]:,}' for k in ("timer", "growth", "pressure"))
        yield (f'| {t["trial"]} | {s["retired"]:,} | {s["relocated"]:,} | {s["stale_pages"]:,} | '
               f'{t["commits"]:,} | {counts} | {t["reopen_ns"]/1e9:.2f} | {t["recovery_ns"]/1e9:.2f} |')


    if "halves" in trials[0]:
        yield ""
        yield "| Run | Trigger | First late | Second late | First failing s | Second failing s | Worst second-half p99 µs |"
        yield "|---|---:|---:|---:|---:|---:|---:|"
        for t in trials:
            a, b = t["halves"]["first"], t["halves"]["second"]
            yield (f'| {t["trial"]} | {t["trial_pct"]}% | {a["late"]:,} | {b["late"]:,} | '
                   f'{a["missed"]} | {b["missed"]} | {b["worst_ns"]/1000:,.1f} |')
        yield ""
        yield "| Run | Sampled SETs | Owners cleaning so far | First bytes | Later bytes | First copies in pages | Later copies in pages |"
        yield "|---|---:|---:|---:|---:|---:|---:|"
        for t in trials:
            h = t["halves"]
            yield (f'| {t["trial"]} | {h["observed_sets"]:,} | {h["cleaning_owners"]} | '
                   f'{h["written"]:,} | {h["later"]:,} | {h["copied"]:,} | {h["later_copied"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=ORDERS)
    args = cli.parse_args()
    print("\n".join(tables(load(args.folder, args.order))))
