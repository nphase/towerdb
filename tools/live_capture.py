# SPDX-License-Identifier: BUSL-1.1
"""Replay selected scheduled seconds using only the live client's clock."""
from collections import namedtuple
import gzip
import hashlib
import struct

from durable_report import check

LIMIT = 262144
NS = 1_000_000_000
ROW = struct.Struct("<16q")
CPU = struct.Struct("<q")
ATTEMPT = struct.Struct("<22q")
KINDS = ("write", "read", "write_retry", "read_retry")
Bucket = namedtuple("Bucket", "calls wall active off")
Peak = namedtuple("Peak", "start stop active off kind uncertain")
Row = namedtuple("Row", "slot get previous generated prepared empty sent written finish calls "
                        "away_start away_end inside_start inside_end worker_start worker_end")


def sidecar(path):
    return path.with_name(path.name + ".capture")


def percentile(values, basis=9900):
    # Match Histogram::percentile, including the upper bin edge and maximum clamp.
    if not values:
        return 0
    ordered = sorted(values)
    x = ordered[(len(values) * basis - 1) // 10000]
    return min(ordered[-1], x | ((1 << max(0, x.bit_length()-10)) - 1))


def is_get(slot, begin, end):
    if begin <= slot < end:
        return True
    logical = slot if slot < begin else slot - (end - begin)
    return (logical // 20 + logical % 20) % 20 not in (0, 7, 14)


def details(r, due, worker, root):
    return dict(slot=r.slot, poller=worker, root_slot=root, due_ns=due, previous_ns=r.previous,
                generated_ns=r.generated, prepared_ns=r.prepared, empty=r.empty,
                sent_ns=r.sent, written_ns=r.written, finish_ns=r.finish, calls=r.calls,
                away=[r.away_start, r.away_end], inside=[r.inside_start, r.inside_end])


def cpu_mode(trace):
    return 2 if "attempt_cpu" in trace else int("worker_cpu" in trace)


def size(count, cpu=False):
    return count * (ROW.size + (CPU.size if cpu else 0) + (ATTEMPT.size if cpu == 2 else 0))


def attempt(data, index, row):
    raw = ATTEMPT.unpack_from(data, index*ATTEMPT.size)
    groups = [Bucket(*raw[i:i+4]) for i in range(0, 16, 4)]
    peak = Peak(*raw[16:])
    duration = peak.stop - peak.start
    check(min(raw) >= 0 and peak.kind < len(groups) and peak.uncertain <= row.calls
          and row.sent <= peak.start <= peak.stop <= row.finish
          and peak.active + peak.off <= duration <= row.inside_end-row.inside_start
          and (peak.stop <= row.away_start or peak.start >= row.away_end)
          and (peak.stop <= row.written if peak.kind % 2 == 0 else peak.start >= row.written),
          "invalid attempt interval")
    check(groups[0].calls and groups[1].calls and sum(b.calls for b in groups) == row.calls
          and all(b.active+b.off <= b.wall <= duration*b.calls for b in groups)
          and groups[0].wall+groups[2].wall <= row.written-row.sent
          and groups[1].wall+groups[3].wall <= row.finish-row.written
          and sum(b.wall for b in groups) <= row.finish-row.sent-(row.away_end-row.away_start),
          "invalid attempt totals")
    group = groups[peak.kind]
    check(group.calls and group.wall >= duration and group.active >= peak.active and group.off >= peak.off
          and (group.calls > 1 or group.wall == duration)
          and group.active+group.off-peak.active-peak.off <= group.wall-duration,
          "largest attempt outside totals")
    return groups, peak


def read_data(path, count, cpu=False):
    check(0 < count <= LIMIT, "invalid capture length")
    raw = sidecar(path)
    archive = raw.with_suffix(".capture.gz")
    check(raw.is_file() != archive.is_file(), "missing or ambiguous capture file")
    with (raw.open("rb") if raw.is_file() else gzip.open(archive, "rb")) as f:
        data = f.read(size(count, cpu) + 1)
    check(len(data) == size(count, cpu), "wrong capture size")
    return data


def replay(path, plan, receipt, windows, preparation, budget, late_totals):
    first, last = plan["capture_first"], plan["capture_last"]
    rate, pause = plan["rate"], plan["read_seconds"]
    begin = (plan["seconds"] - pause) // 2 * rate
    end = begin + pause * rate
    count = (last - first + 1) * rate
    check(0 < count <= LIMIT and len(windows) == last-first+1, "wrong capture bounds")
    cpu = plan.get("capture_cpu", 0)
    check(cpu in (0, 1, 2), "invalid CPU capture")
    data = read_data(path, count, cpu)
    digest = hashlib.sha256(data).digest()
    expected = dict(format=1+cpu, rows=count)
    expected.update({f"sha{i}": v for i, v in enumerate(struct.unpack("<4Q", digest))})
    check(receipt == expected, "capture digest or format mismatch")
    cpu_totals = dict(gaps=0, wall_ns=0, off_ns=0)
    if cpu == 2:
        attempts = memoryview(data)[size(count, 1):]
        by_kind = {k: dict(calls=0, wall=0, active=0, off=0) for k in KINDS}
        uncertain = 0
        intervals = [[] for _ in range(plan["poll_workers"])]
    tail = memoryview(data)[size(count):]
    data = memoryview(data)[:size(count)]
    records = ROW.iter_unpack(data)
    prior = [None] * 20
    roots = [None] * 20
    deferred = overdue = 0
    workers = plan["poll_workers"]
    output, extra = [], []
    measured = {key: 0 for key in ("dispatch_only", "rtt_only", "both", "combined", "dispatch_ns",
                                  "rtt_ns", "blocked", "blocked_ns")}
    # A worker's longest gap is attached to its next captured completion.
    # That completion may belong to another lane or scheduled second.
    pauses = [[] for _ in range(workers)]
    completions = [[] for _ in range(workers)]
    for second, w in enumerate(windows, first):
        check(w["second"] == second, "missing captured second")
        gets, dispatch, rtt, sets = [], [], [], []
        blocked = after_get = after_set = late = independent = 0
        clipped = late_wait_ns = 0
        payload = dispatch_only = long_away = long_inside = long_rtt = 0
        first_late = worst = None
        progress = [[0, 0] for _ in range(workers)]
        for slot in range((second-1)*rate, second*rate):
            r = Row(*next(records))
            lane = slot % 20
            worker = lane % workers
            due = slot * NS // rate
            ready = max(due, r.previous)
            check(r.slot == slot and r.get == is_get(slot, begin, end)
                  and (r.previous > (slot-20)*NS//rate if slot >= 20 else r.previous == 0)
                  and (prior[lane] is None or r.previous == prior[lane])
                  and (slot < 20 or r.previous <= r.prepared)
                  and max(r.prepared, ready) <= r.sent <= r.written <= r.finish
                  and r.finish > r.sent and r.calls >= 2, "invalid capture schedule or timing")
            check((r.empty in (0, 1, 2) and r.generated <= r.prepared
                   and (r.empty != 2 or r.prepared >= due)) if preparation else
                  r.empty == r.generated == 0, "invalid capture preparation")
            deferred += r.empty > 0
            overdue += r.empty == 2
            away = r.away_end - r.away_start
            inside = r.inside_end - r.inside_start
            check((r.away_start == r.away_end == 0 or r.sent <= r.away_start < r.away_end <= r.finish)
                  and (r.inside_start == r.inside_end == 0 or r.sent <= r.inside_start < r.inside_end <= r.finish)
                  and (not away or not inside or r.away_end <= r.inside_start or r.inside_end <= r.away_start)
                  and (r.worker_start == r.worker_end == 0 or 0 <= r.worker_start < r.worker_end <= r.finish),
                  "invalid capture poll intervals")
            completions[worker].append((r.finish, r.worker_start, r.worker_end))
            gap = r.worker_end - r.worker_start
            if cpu:
                bound, = CPU.unpack_from(tail, (slot-(first-1)*rate)*CPU.size)
                check(bound >= 0 if gap >= budget else bound == -1, "invalid worker CPU bound")
                if gap >= budget:
                    cpu_totals["gaps"] += 1
                    cpu_totals["wall_ns"] += gap
                    cpu_totals["off_ns"] += max(0, gap-bound)
            if cpu == 2:
                groups, peak = attempt(attempts, slot-(first-1)*rate, r)
                for name, group in zip(KINDS, groups):
                    for k, v in zip(Bucket._fields, group):
                        by_kind[name][k] += v
                uncertain += peak.uncertain
                intervals[worker].append((peak.start, peak.stop))
            if gap >= budget:
                pauses[worker].append((r.worker_start, r.worker_end))
            peak = progress[worker]
            if r.worker_end - r.worker_start > peak[1] - peak[0]:
                progress[worker] = [r.worker_start, r.worker_end]
            prior[lane] = r.finish
            wait = ready - due
            if not wait:
                roots[lane] = slot
            elapsed = r.finish - due
            if not r.get:
                sets.append(elapsed)
                continue
            gets.append(elapsed)
            dispatch.append(r.sent - due)
            rtt.append(r.finish - r.sent)
            blocked += wait
            if elapsed < budget:
                continue
            late += 1
            kind = ("both" if rtt[-1] >= budget else "dispatch_only") if dispatch[-1] >= budget else (
                "rtt_only" if rtt[-1] >= budget else "combined")
            measured[kind] += 1
            measured["blocked"] += wait > 0
            measured["blocked_ns"] += wait
            measured["dispatch_ns"] += dispatch[-1]
            measured["rtt_ns"] += rtt[-1]
            late_wait_ns += wait
            clipped += roots[lane] is None
            if wait:
                if is_get(slot-20, begin, end):
                    after_get += 1
                else:
                    after_set += 1
            independent += elapsed - wait >= budget
            payload += bool(preparation) and r.generated > ready
            dispatch_only += r.sent - ready >= budget
            long_rtt += rtt[-1] >= budget
            long_away += away >= budget
            long_inside += inside >= budget
            if first_late is None:
                first_late = details(r, due, worker, roots[lane])
            if worst is None or elapsed > worst["finish_ns"] - worst["due_ns"]:
                worst = details(r, due, worker, roots[lane])
        totals = dict(gets=len(gets), sets=len(sets), late=late, max_ns=max(gets),
                      blocked_ns=blocked, other_ns=sum(dispatch)-blocked,
                      p99_ns=percentile(gets), p999_ns=percentile(gets, 9990),
                      dispatch_p99_ns=percentile(dispatch), rtt_p99_ns=percentile(rtt),
                      set_p99_ns=percentile(sets))
        check(all(w[k] == v for k, v in totals.items()), "capture differs from stream window")
        output.append(dict(second=second, late=late, after_get=after_get, after_set=after_set,
                           late_without_wait=independent,
                           generated_after_ready=payload,
                           long_dispatch_after_wait=dispatch_only, long_rtt=long_rtt,
                           long_away=long_away, long_inside=long_inside,
                           first_late=first_late, worst=worst, worker_gaps=progress))
        extra.append(dict(late_wait_ns=late_wait_ns, clipped=clipped))
    for group in completions:
        previous = 0
        for finish, start, stop in sorted(group):
            check(not stop or start >= previous, "overlapping worker gaps")
            previous = finish
    for key, observed in measured.items():
        check(observed <= late_totals[key] and (count < plan["seconds"]*rate or observed == late_totals[key]),
              "capture differs from full late GET totals")
    if preparation:
        check(overdue <= preparation["overdue"] and deferred - overdue <=
              preparation["deferred"] - preparation["overdue"] and
              count - deferred <= preparation["total"] - preparation["deferred"],
              "capture differs from preparation totals")
    count_paused(data, extra, pauses, rate, first, budget)
    result = dict(first=first, last=last, rows=count, sha256=digest.hex(), windows=output)
    if cpu:
        result["worker_cpu"] = cpu_totals
    if cpu == 2:
        for samples in intervals:
            previous = 0
            for begin, end in sorted(samples):
                check(previous <= begin, "overlapping attempts on one worker")
                previous = end
        result["attempt_cpu"] = dict(groups=by_kind, uncertain=uncertain)
    return result, extra


def count_paused(data, output, pauses, rate, first, budget):
    """Count late GETs spanning a full budget without an observed worker visit.

    Inspect only time after the lane is available. Otherwise one stall would
    be attributed to every follower waiting behind that reply. An interval
    can straddle both dispatch and the first attempt at writing.
    """
    from bisect import bisect_left
    for group in pauses:
        group.sort()
    for w in output:
        w["progress_gap"] = 0
    for row in ROW.iter_unpack(data):
        slot, get, previous = row[:3]
        finish = row[8]
        due = slot * NS // rate
        ready = max(due, previous)
        if not get or finish - ready < budget:
            continue
        group = pauses[slot % 20 % len(pauses)]
        # The last interval starting at or before finish-budget is the
        # only candidate needed. Earlier disjoint intervals end sooner.
        i = bisect_left(group, (finish-budget+1,))
        if i and group[i-1][1] >= ready + budget:
            output[slot // rate + 1 - first]["progress_gap"] += 1
