# SPDX-License-Identifier: BUSL-1.1
"""Verify matched client sweep orders and measure both dispatch and reply progress."""
import argparse
import json
from pathlib import Path

from capture_paths import Gaps, SSD_FLOOR
from client_placement import PRIORITY, PRIORITY_PILOTS
from durable_report import check
import live_pair
from live_capture import NS, percentile
from read_interval_report import compare
from reply_gaps import Clocks
from request_delivery import RATE_ERROR
from stream_check import TARGET_NS, verify


def after_send(rows):
    """Lower bounds after the server's send returned, in client time."""
    # Only readiness precedes client completion unconditionally. A send
    # may return after the client saw the bytes. Never constrain it with
    # this command's completion when constructing the clock map.
    clock = Clocks(([r.sent for r, s in rows], [r.finish for r, s in rows],
                    [s.admitted for r, s in rows], [s.ready for r, s in rows], None), RATE_ERROR)
    attempts = []
    for worker in (0, 1):
        # Only the longest socket attempt per request is retained. When
        # it starts at dispatch, we know it was the first attempt.
        group = [r for r, s in rows if r.slot % 2 == worker and r.inside_start < r.inside_end]
        attempts.append((Gaps((r.inside_start, r.inside_end) for r in group),
                         Gaps((r.sent, r.inside_end) for r in group if r.sent == r.inside_start)))
    result = {op: dict(samples=0, ready=0, sent=0, gap=0, busy=0, first=0, retry=0) for op in ("get", "set")}
    for r, s in rows:
        item = result["get" if r.get else "set"]
        ready, sent = clock.latest(s.ready), clock.latest(s.sent)
        check(r.sent <= ready <= r.finish and ready <= sent, "inconsistent reply bounds")
        item["samples"] += 1
        item["ready"] += r.finish-ready >= TARGET_NS
        item["sent"] += r.finish-sent >= TARGET_NS
        start, end = max(r.written, r.away_start, sent), r.away_end
        if end-start < TARGET_NS:
            continue
        busy, first = [a.elapsed(start, end) for a in attempts[r.slot % 2]]
        check(0 <= first <= busy <= end-start, "invalid reply gap overlap")
        item["gap"] += 1
        item["busy"] += busy >= TARGET_NS
        item["first"] += first >= TARGET_NS
        item["retry"] += busy-first >= TARGET_NS
    return result


class Progress:
    def __init__(self, rate):
        self.rate = rate
        self.rows = []
        self.ready = []
        self.replies = [[], []]
        self.gaps = [0, 0]
        self.long = self.inherited = self.reads = self.blocked = 0

    def observe(self, r, server, parts):
        # The longest gap between visits might be a partial write retry.
        # Only count gaps wholly after the final request write.
        check(r.sent <= r.written <= r.finish and
              (r.away_end <= r.written or r.away_start >= r.written),
              "visit gap straddles request completion")
        self.rows.append((r, server))
        self.replies[r.get].append(r.finish-r.written)
        self.gaps[r.get] += r.away_start >= r.written and r.away_end-r.away_start >= TARGET_NS
        if r.get:
            due = r.slot * NS // self.rate
            available = max(due, r.previous, r.prepared)
            check(r.sent >= available, "early send")
            self.ready.append(r.sent-available)
            self.blocked += r.previous-due >= TARGET_NS
            self.long += r.finish-due >= SSD_FLOOR
            self.inherited += r.previous-due >= SSD_FLOOR
            self.reads += r.finish-due >= SSD_FLOOR and parts["data"] >= SSD_FLOOR

    def totals(self):
        sets, gets = self.replies
        check(len(gets) == len(self.ready) and max(self.inherited, self.reads) <= self.long,
              "inconsistent GET progress")
        return dict(gets=len(gets), sets=len(sets), ready=sum(d >= TARGET_NS for d in self.ready),
                    ready_ns=percentile(self.ready), blocked=self.blocked,
                    get_ns=percentile(gets), set_ns=percentile(sets),
                    get_gaps=self.gaps[1], set_gaps=self.gaps[0],
                    long=self.long, inherited=self.inherited, reads=self.reads)


def rejected(folder, order):
    """Recheck every restart in a failed pilot. Never return a comparison."""
    from client_placement import verify as placement, verify_hosts
    from drain_report import reconcile
    from reclaim_reads_report import cleaning_plan, read_interval, validate

    check(order in PRIORITY_PILOTS, "expected eight trials for a rejected pilot")
    baseline = window = None
    results = []
    for i, mode in enumerate(order, 1):
        name = f"{i}-{mode}"
        path = folder/name
        row = json.loads((path/"verified.json").read_text())
        stream = verify(path/"stream.txt", deadlines=True, timing=True)
        timing = stream.pop("timing")
        plan = stream["live"]
        verify_hosts(row, order)
        recorded = i in (3, 4, 7, 8)
        check((plan["count"], plan["rate"], plan["read_seconds"], stream["seconds"]) == (16000, 3000, 4, 16)
              and stream["pinned_cpus"] == placement(row["placement"], mode)
              and "preparation" in stream and ("due_sends" in stream) == (mode == "T")
              and ("capture" in stream) == ("paired" in row) == recorded, "different pilot plan")
        identity = (row["load"], row["hashes"], row["initial"], row["placement"], row["kernels"], stream["digest"])
        if baseline is None:
            baseline = identity
        check(identity == baseline, "different images, hosts or schedule")
        check(row["read_interval"]["start_ns"] == stream["start_ns"], "wrong observation origin")
        summary = validate(row, stream, False, paced=True, settled=True, extra_room=True)
        reconcile(dict(summary, trial=name, keys=plan["count"], seconds=stream["seconds"]), row)
        item = dict(trial=name, keys=plan["count"], sets=summary["sets"], late=summary["late"],
                    missed=summary["missed"], p99_ms=summary["p99_ms"], set_p99_ms=summary["set_p99_ms"],
                    dispatch_p99_ms=timing["dispatch_p99_ns"]/1e6, rtt_p99_ms=timing["rtt_p99_ns"]/1e6)
        half = cleaning_plan(dict(plan, commands=plan["commands"]//2),
                             dict(row["load"]["routing"], ring_start_pct=row["trial_pct"]), plan["rate"])
        try:
            read_interval.verify(row, stream, summary, half)
        except ValueError as error:
            # Only attribute a failure to a missed sampling boundary if
            # independently visible in the raw client and observer times.
            sample = row["read_interval"]
            early = stream["phases"][0]["last_reply_ns"] - sample["samples"][0]["start_ns"]
            late = sample["rpc_end_ns"] - 10*NS
            if str(error) not in ("reads do not bracket cleanup", "wrong sample time or SET prefix") or max(early, late) <= 0:
                raise
            item["rejection"] = dict(reason=str(error), reply_ns=max(0, early), rpc_ns=max(0, late))
        if recorded:
            capture = stream["capture"]
            if window is None:
                window = (capture["first"], capture["last"])
            check((capture["first"], capture["last"]) == window and window in ((1, 16), (6, 11))
                  and "worker_cpu" in capture and "poller" in row["paired"], "unexpected diagnostic capture")
        measurements(item, path, stream, row)
        results.append(item)
    check(any("rejection" in r for r in results), "expected failed phase sampling")
    return results


def measurements(item, path, stream, evidence):
    if "due_sends" in stream:
        counts = stream["due_sends"]
        item["moved"] = {k: counts[k+"0"] + counts[k+"1"] for k in ("turns", "doubles", "gets", "sets")}
    if "capture" in stream:
        check("paired" in evidence, "need paired request traces")
        from live_pair_report import Paths
        progress = Progress(stream["live"]["rate"])
        full = stream["capture"]["rows"] == stream["commands"]
        paths = Paths(progress.rate) if full else None
        gaps = None

        def observe(r, s, parts):
            progress.observe(r, s, parts)
            if paths:
                paths.observe(r, s, parts)

        def target(origin, trace):
            nonlocal gaps
            if paths:
                paths.target(origin, trace)
                gaps = Gaps((origin+a, origin+b) for a, b, cpu in trace["gaps"])

        check(live_pair.inspect(path, stream, observe, target=target) == evidence["paired"],
              "changed paired trace")
        item["progress"] = progress.totals()
        item["after_send"] = after_send(progress.rows)
        if paths and gaps is not None:
            # A full schedule has no unknown queue entering the recording.
            from live_queue_replay import replay
            result = replay(progress.rows, stream["live"]["rate"], gaps)
            actual = result["results"]["actual"]
            check(result["carry"] == 0 and result["gets"] == item["progress"]["gets"]
                  and actual["late"] == item["late"] and actual["p99"] == stream["get_p99_ns"]
                  and actual["long"] == item["progress"]["long"], "incomplete queue replay")
            item["replay"] = result["results"]
            counts = paths.counts[SSD_FLOOR]
            check(not counts["clipped"] and counts["get_head"] + counts["set_head"] == actual["long"]
                  and counts["wait"] == item["progress"]["inherited"]
                  and counts["data"] == item["progress"]["reads"], "inconsistent queue origins")
            item["queues"] = dict(heads=len(paths.heads), gets=counts["get_head"], sets=counts["set_head"],
                                  peak=paths.poller["peak"])


def report(folder, order):
    check(order in PRIORITY, "expected round robin and priority sends")
    results = []
    for t in compare(folder, order):
        name = t["trial"]
        item = {key: t[key] for key in ("trial", "keys", "sets", "late", "missed", "p99_ms",
                                        "set_p99_ms", "dispatch_p99_ms", "rtt_p99_ms")}
        path = folder/name
        stream = verify(path/"stream.txt")
        check(stream["digest"] == t["paired"]["digest"] if "paired" in t else "capture" not in stream,
              "missing or changed matched requests")
        measurements(item, path, stream, t)
        results.append(item)
    return results


def table(results):
    lines = ["| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in results:
        traced = "yes" if "progress" in r else "no"
        moved = r.get("moved")
        counts = f'{moved["gets"]:,} | {moved["sets"]:,}' if moved else "— | —"
        lines.append(f'| {r["trial"]} | {traced} | {counts} | {r["p99_ms"]:.3f} | {r["dispatch_p99_ms"]:.3f} | '
                     f'{r["rtt_p99_ms"]:.3f} | {r["set_p99_ms"]:.3f} | {r["late"]:,} | {r["missed"]} |')
    if any("progress" in r for r in results):
        lines.extend(["", "| Trial | Prior reply | Ready GETs delayed | Ready p99 µs | GET reply p99 µs | SET reply p99 µs | GET gaps | SET gaps | Long GETs | Inherited | Storage |",
                      "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"])
        for r in results:
            if "progress" not in r:
                continue
            p = r["progress"]
            lines.append(f'| {r["trial"]} | {p["blocked"]:,} | {p["ready"]:,} | {p["ready_ns"]/1000:,.1f} | '
                         f'{p["get_ns"]/1000:,.1f} | {p["set_ns"]/1000:,.1f} | {p["get_gaps"]:,} | '
                         f'{p["set_gaps"]:,} | {p["long"]:,} | {p["inherited"]:,} | {p["reads"]:,} |')
        lines.extend(["", "| Trial | Command | Samples | After ready | After send | Between visits | Other attempts | First attempts | Later attempts |",
                      "|---|---|---:|---:|---:|---:|---:|---:|---:|"])
        for r in results:
            for op, counts in r.get("after_send", {}).items():
                values = " | ".join(f"{counts[k]:,}" for k in ("samples", "ready", "sent", "gap", "busy", "first", "retry"))
                lines.append(f'| {r["trial"]} | {op.upper()} | {values} |')
    if any("replay" in r for r in results):
        lines.extend(["", "| Trial | Queues | GET at front | SET at front | Peak read slot | Read ms | Target gaps ms |",
                      "|---|---:|---:|---:|---:|---:|---:|"])
        for r in results:
            if "queues" in r:
                q = r["queues"]
                p = q["peak"]
                detail = (f'{p["slot"]:,} | {p["data"]/1e6:.3f} | {p["gaps"]/1e6:.3f}' if p else "— | — | —")
                lines.append(f'| {r["trial"]} | {q["heads"]} | {q["gets"]:,} | {q["sets"]:,} | {detail} |')
        lines.extend(["", "| Trial | Time removed | GET p99 ms | Late GETs | Long GETs |",
                      "|---|---|---:|---:|---:|"])
        for r in results:
            if "replay" not in r:
                continue
            for mode, title in (("actual", "None"), ("queues", "All owner queues"),
                                ("target", "Target gaps during service"), ("worker", "Client worker gaps"),
                                ("service", "All server service"), ("rtt", "All round trips"),
                                ("dispatch", "Round trips and dispatch gaps")):
                m = r["replay"][mode]
                lines.append(f'| {r["trial"]} | {title} | {m["p99"]/1e6:.3f} | {m["late"]:,} | {m["long"]:,} |')
    if any("rejection" in r for r in results):
        lines[:0] = ["**Rejected comparison.** These are individual observations only.", "",
                     "| Trial | Failed check | Reply overrun ms | Controller overrun ms |",
                     "|---|---|---:|---:|",
                     *(f'| {r["trial"]} | {f["reason"]} | {f["reply_ns"]/1e6:.3f} | {f["rpc_ns"]/1e6:.3f} |'
                       for r in results if (f := r.get("rejection"))), ""]
    return lines


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=PRIORITY)
    cli.add_argument("--json", action="store_true")
    cli.add_argument("--rejected", action="store_true", help="audit a failed eight-run pilot, still exit nonzero")
    args = cli.parse_args()
    if args.rejected and args.order not in PRIORITY_PILOTS:
        cli.error("--rejected requires GTTGTGGT or TGGTGTTG")
    results = rejected(args.folder, args.order) if args.rejected else report(args.folder, args.order)
    print(json.dumps(results, indent=2) if args.json else "\n".join(table(results)))
    if args.rejected:
        raise SystemExit(1)
