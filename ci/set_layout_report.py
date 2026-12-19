# SPDX-License-Identifier: BUSL-1.1
"""Check replacement identity, write ordering and the two independent cold scans."""
import re

from durable_report import check
from nvme_activity import queue_activity
from owner_watch import BUDGET, PUBLICATION_LIMIT
from set_commands import STAGES


def callbacks(owner, advanced, *, interrupted):
    counts, pending = owner["stages"], owner["pending"]
    check(set(counts) == set(STAGES) and re.fullmatch("[0-9a-f]{64}", owner["sha256"])
          and type(pending) is int and pending in (0, 1, 2), "invalid publication record")
    for s in counts.values():
        n = s["count"]
        check(all(type(v) is int and v >= 0 for v in s.values()) and
              0 <= s["frequent"] <= s["late"] <= n and
              s["p99_ns"] <= s["max_ns"] and s["gap_ns"] <= s["max_ns"] and
              bool(n) == bool(s["p99_ns"]) == bool(s["gap_ns"]) == bool(s["max_ns"]) and
              (s["max_ns"] >= BUDGET) == bool(s["late"]) and
              (s["p99_ns"] >= BUDGET) == (s["late"] > n//100), "impossible command latency")
    data, first, descriptors, final = [counts[k]["count"] for k in STAGES]
    check(0 < data+first+descriptors+final <= PUBLICATION_LIMIT and
          first == final + (pending >= 1) and descriptors == final + (pending == 2),
          "unbalanced flush or descriptor counts")
    # SIGKILL can precede the callback for an already durable descriptor.
    # Only one publication per owner can be in flight, and the first
    # barrier must have been observed before submitting that descriptor.
    check(final <= advanced <= first and (interrupted or not pending),
          "cold generation outside publication interval")
    return advanced-final


def check_layout(row, mode, summary, identities, post_cleanup):
    layout = row["layout"]
    ids = [layout["id"], *layout["members"]]
    check(len(ids) == len(set(ids)) == 5 and not identities.intersection(ids)
          and all(re.fullmatch("[0-9a-f]{32}", s) and int(s, 16) for s in ids),
          "missing or reused replacement identity")
    identities.update(ids)
    pages = row["pages_per_owner"]
    reserve = 512 if mode.upper() == "R" else 0
    check(layout["reserved"] == reserve and
          layout["geometry"] == dict(nvme_set_members=4, nvme_shard_pages=pages,
                                     nvme_set_pages=4*(pages+reserve),
                                     nvme_namespace_pages=pages+reserve, reserved=reserve),
          "mismatched physical and logical capacities")
    loaded = row["load"]
    if "nvme_set" in loaded["routing"]:
        check(loaded["routing"]["nvme_set"] == dict(nvme_set_members=4, nvme_shard_pages=pages,
              nvme_set_pages=4*pages, nvme_namespace_pages=pages, reserved=0), "wrong seed capacity")
    files = layout["files"]
    check(len(files) == len(layout["installed"]) == 4, "incomplete export")
    for i, f in enumerate(files):
        keys = loaded["routing"]["observed_keys"][i]
        generation = 1 + loaded["msetnx_by_owner"][i]
        check(f == dict(bytes=pages*4096, sha256=row["hashes"][i], id=i,
                        commit=f"format=TOWERR02 generation={generation} pages={3*keys} indexed={keys}"),
              "logical image or generation mismatch")
        # Ordinary install writes a marker then a descriptor. Rotation
        # writes two permanent guards then the first descriptor.
        check(layout["installed"][i] == (3*keys + (3 if reserve else 2))*4096,
              "wrong replacement write volume")
    start, end = row["initial"], row["final"]
    _, writes, flushes, read_us, write_us = queue_activity(1, start, end)
    commits = summary["settlement"]["descriptors"]
    check(flushes == 2*commits and writes >= commits, "target flush or write count")
    result = dict(reserved=reserve, writes=writes, flushes=flushes, read_us=read_us, write_us=write_us)
    lap = row["pass"]
    check(("commands" in row) == ("commands" in lap), "missing checkpoint recording")
    if "commands" in row:
        logs, checks = row["commands"], lap["commands"]
        check(len(logs) == len(checks) == 4 and mode.isupper(), "wrong recording policy")
        extra = 0
        for i, (log, checkpoint) in enumerate(zip(logs, checks)):
            settlement = row["settlement"]
            live = settlement["quiet"][i]["commit_generations"] - settlement["initial"][i]["commit_generations"]
            callbacks(log, live, interrupted=False)
            check(end["num_write_ops"][i] == live + log["stages"]["payload"]["count"],
                  "controller writes disagree with owner callbacks")
            advanced = lap["reopened"][i]["commit_generations"] - lap["start"][i]["commit_generations"]
            extra += callbacks(checkpoint, advanced, interrupted=post_cleanup == "cut")
        result["recovered_ahead"] = extra
        result["callbacks"] = {k: dict(
            count=sum(o["stages"][k]["count"] for o in logs),
            late=sum(o["stages"][k]["late"] for o in logs),
            frequent=sum(o["stages"][k]["frequent"] for o in logs),
            worst_p99_ns=max(o["stages"][k]["p99_ns"] for o in logs),
            max_ns=max(o["stages"][k]["max_ns"] for o in logs)) for k in STAGES}
    return result


def tables(rows):
    yield "| Trial | Slots | Traced | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Host writes / payload |"
    yield "| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        meta = r["layout"]
        yield (f"| {r['trial']} | {meta['reserved'] or 2} | {'yes' if 'callbacks' in meta else 'no'} | "
               f"{r['p99_ms']:,.3f} | {r['rtt_p99_ms']:,.3f} | {r['set_p99_ms']:,.3f} | "
               f"{r['late']:,} | {r['peak_backlog']:,} | {r['drain_ms']:,.3f} | "
               f"{r['controller_write_ratio']:.3f} |")
    yield ""
    yield "| Trial | Writes | Flushes | Commits | Retired pages | Mean read µs | Mean write µs | Pass commits | Ahead | Checked twice |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        meta, settled, lap = r["layout"], r["settlement"], r["pass"]
        yield (f"| {r['trial']} | {meta['writes']:,} | {meta['flushes']:,} | {settled['descriptors']:,} | "
               f"{settled['retired']:,} | {meta['read_us']:.1f} | {meta['write_us']:.1f} | "
               f"{lap['generations']:,} | {meta.get('recovered_ahead', '—')} | {lap['checked']:,} |")
    if any("callbacks" in r["layout"] for r in rows):
        yield ""
        yield "| Trial | Command | Count | ≥250 µs | Of those, gaps <50 µs | Highest owner p99 ms | Max ms |"
        yield "| --- | --- | ---: | ---: | ---: | ---: | ---: |"
        for r in rows:
            for k, s in r["layout"].get("callbacks", {}).items():
                yield (f"| {r['trial']} | {k.replace('_', ' ')} | {s['count']:,} | {s['late']:,} | "
                       f"{s['frequent']:,} | {s['worst_p99_ns']/1e6:,.3f} | {s['max_ns']/1e6:,.3f} |")


if __name__ == "__main__":
    import argparse
    from pathlib import Path
    from reclaim_reads_report import compare, LAYOUT_ORDERS

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=LAYOUT_ORDERS)
    cli.add_argument("pass_mode", choices=("cut", "full"))
    args = cli.parse_args()
    print("\n".join(tables(compare(args.folder, args.order, settled=True, post_cleanup=args.pass_mode))))
