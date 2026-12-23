# SPDX-License-Identifier: BUSL-1.1
"""Bound client and server contributions without assuming synchronized clocks."""
import argparse
from array import array
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from hashlib import sha256
from itertools import accumulate
import json
from pathlib import Path

from cycle_ledger import layout, requests
from dispatch_report import TARGET
from durable_report import check
from endpoint_report import CLIENT, LOAD, groups
from pcie_trace import REQUEST, durations, later_wait
from slow_chain import FLOOR, PERIOD

DIRECTORY = Path(__file__).resolve().parents[1] / "docs/results"
SOURCES = ("gce-pcie-maintenance", "gce-pcie-commands", "gce-rotation", "gce-cache",
           "docker-host-progress")
STAGES = ("before", "work", "reply", "after", "unknown")
OPS = ("GET", "SET")


class Bound:
    """Maximum lower bound on sign * (client time - server time), in hundredths of ns."""
    def __init__(self, server, client, rate, sign):
        check(len(server) == len(client) > 0 and sign in (-1, 1) and type(rate) is int and 0 <= rate < 100,
              "bad clock constraints")
        self.rate = rate
        order = sorted(range(len(server)), key=server.__getitem__)
        self.t = t = [server[i] for i in order]
        self.v = v = [(client[i]-server[i])*100*sign for i in order]
        # The unknown offset changes by at most rate * elapsed in either direction.
        for i in range(1, len(t)):
            v[i] = max(v[i], v[i-1]-rate*(t[i]-t[i-1]))
        for i in range(len(t)-2, -1, -1):
            v[i] = max(v[i], v[i+1]-rate*(t[i+1]-t[i]))

    def at(self, stamp):
        i = bisect_left(self.t, stamp)
        if i == len(self.t):
            return self.v[-1]-self.rate*(stamp-self.t[-1])
        right = self.v[i]-self.rate*(self.t[i]-stamp)
        if not i or self.t[i] == stamp:
            return right
        return max(right, self.v[i-1]-self.rate*(stamp-self.t[i-1]))


def partition(start, end, admit, ready, sent, lower, upper, rate):
    """Guaranteed durations within one RTT, rounded down separately."""
    before = admit + lower(admit)//100 - start
    work = (ready-admit)*(100-rate)//100
    # A reply may be received while the server is still in send(). Count
    # ready -> send only up to the client's finish, never constrain send to it.
    latest_ready = ready - upper(ready)//100
    reply = min((sent-ready)*(100-rate)//100, end-latest_ready)
    after = max(0, end-sent + upper(sent)//100)
    unknown = end-start-before-work-reply-after
    check(min(before, work, reply, after, unknown) >= 0, "negative round-trip budget")
    return before, work, reply, after, unknown


def majority(parts):
    total = sum(parts)
    for name, duration in zip(STAGES[:-1], parts[:-1], strict=True):
        if 2*duration > total:
            return name
    return "unknown"


def charges(arrivals, sums, due, start, end, parts):
    """Lower bounds on waiting by later GETs, clipped at their scheduled arrivals."""
    before, work, reply, after, _ = parts
    # Move each server interval to its earliest possible position. Moving
    # a fixed-length interval later can only increase the charged waiting.
    a = start+before
    b = a+work
    c = b+reply

    def charge(x, y):
        return later_wait(arrivals, sums, due, x, y)

    return charge(start, a), charge(a, b), charge(b, c), charge(end-after, end), charge(c, end-after)


def blank():
    return dict.fromkeys(STAGES, 0)


def add(total, parts):
    for k, v in zip(STAGES, parts, strict=True):
        total[k] += v


def recordings(sources=SOURCES):
    for source in sources:
        for item in map(json.loads, (DIRECTORY/(source+".jsonl")).read_text().splitlines()):
            if "trace" in item:
                yield item


def load(folder, item, *, receive_times=None):
    samples, client, origin, routes = read_samples(folder, item, LOAD, 58000, receive_times=receive_times)
    return samples, groups(client, ()), origin, routes


def read_samples(folder, item, count, keys, *, receive_times=None):
    check(0 < count <= LOAD and count % 16000 == 0 and keys in (800, 58000), "invalid recording geometry")
    row, trace = item["row"], item["trace"]
    root = folder/row["case"]
    raw = (root/"requests.bin").read_bytes()
    client = (root/"client").read_bytes()
    check(len(raw) == count*REQUEST.size and sha256(raw).hexdigest() == trace["trace_sha256"]
          and sha256(client).hexdigest() == trace["client_sha256"], "recording mismatch")
    offsets = array("i", [-1])*count
    for i, x in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*x[1]+x[0]-1
        check(1 <= x[0] <= 20 and slot < count and offsets[slot] < 0, "server order")
        offsets[slot] = i*REQUEST.size
    front = None
    if "endpoints" in item:
        front = (root/"client-io.bin").read_bytes()
        check(len(front) == count*CLIENT.size and
              sha256(front).hexdigest() == item["endpoints"]["client_io_sha256"], "endpoint mismatch")
    owners = layout(keys)
    starts, ends, admits, ready, sends = (array("q") for _ in range(5))
    origin, routes = None, [None]*20
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    for slot, ((key, write), parts) in enumerate(zip(requests(keys, count), lines, strict=True)):
        _, lane, seq, kind, at, a, b = parts
        due, start, end = int(at), int(a), int(b)
        x = REQUEST.unpack_from(raw, offsets[slot])
        k = slot%20
        if routes[k] is None:
            routes[k] = x[3]
        check((int(lane), int(seq), kind, due) == (k+1, slot//20, b"SET" if write else b"GET", slot*PERIOD)
              and max(due, ends[slot-20] if slot >= 20 else 0) <= start < end
              and x[2] == 1+write and x[3] == routes[k] < 4 and x[4] == owners[key], "request mismatch")
        durations(x)
        if front is not None:
            marker, dispatch = CLIENT.unpack_from(front, slot*CLIENT.size)[:2]
            if origin is None:
                origin = dispatch-start
            check(marker == slot+1 and dispatch == origin+start and origin > 0 and
                  dispatch <= x[5] <= x[11] <= origin+end, "same-clock ordering")
        starts.append(start)
        ends.append(end)
        admits.append(x[5])
        ready.append(x[11])
        sends.append(x[12])
        if receive_times is not None:
            # Time at which the socket owner had the result. A local
            # operation needs no transfer after reply readiness.
            receive_times.append(x[18] or x[11])
    return (starts, ends, admits, ready, sends), client, origin, routes


def peers(samples, routes, selected):
    """Observe progress on the same client thread and server origin during a bounded wait."""
    starts, ends, admits, _, sends = samples
    client = [sorted(starts[i::2]) for i in range(2)]
    server = [[] for _ in range(4)]
    for slot, x in enumerate(admits):
        server[routes[slot%20]].append(x)
    for events in server:
        events.sort()

    def inside(times, a, b):
        return bisect_left(times, b)-bisect_right(times, a)

    rows = []
    for slot, before, after in selected:
        a, b = starts[slot], ends[slot]
        x, z = admits[slot], sends[slot]
        origin = routes[slot%20]
        length = max(before, after)
        issued = admitted = None
        if length*2 > b-a:
            # Convert client duration to a conservative server duration.
            span = length*100//105
            lo, hi = (a, a+length) if before > after else (b-length, b)
            left, right = (x-span, x) if before > after else (z, z+span)
            issued = inside(client[slot%2], lo, hi)
            admitted = inside(server[origin], left, right)
        rows.append([slot, a, b-a, z-x, before, after, origin, issued, admitted])
    return rows


def measure(samples, cohorts, rate, origin, routes):
    starts, ends, admits, ready, _ = samples
    selected = []
    if rate is None:
        # Independent check on the same-kernel trials, using the actual offset.
        def lower(t):
            return -100*origin

        def upper(t):
            return 100*origin

        rate = 0
    else:
        lower = Bound(admits, starts, rate, 1).at
        upper = Bound(ready, ends, rate, -1).at
    result = dict(large={op: blank() for op in OPS}, late=blank(),
                  behind={op: blank() for op in OPS}, cohorts={})
    for name, cohort in cohorts.items():
        result["cohorts"][name] = dict(count=len(cohort.slots), blocked=0,
            behind={op: blank() for op in OPS}, dispatch=0, rtt=blank())
    arrivals = [[] for _ in range(20)]
    for slot in range(len(starts)):
        if (slot%20 + slot//20) % 20 not in (0, 7, 14):
            arrivals[slot%20].append(slot*PERIOD)
    sums = [list(accumulate(lane, initial=0)) for lane in arrivals]
    for slot, (a, b, x, y, z) in enumerate(zip(*samples, strict=True)):
        # Testing the lower envelope at every upper constraint is sufficient.
        # It is itself a feasible clock iff it respects all these deadlines.
        check(lower(y) <= (b-y)*100, "no feasible clock at this rate")
        parts = partition(a, b, x, y, z, lower, upper, rate)
        if origin is not None:
            check(lower(x) <= -100*origin and upper(y) <= 100*origin and upper(z) <= 100*origin,
                  "bound excludes measured clock")
        lane, due = slot%20, slot*PERIOD
        op = OPS[(lane + slot//20) % 20 in (0, 7, 14)]
        if b-a >= 1_000_000:
            result["large"][op][majority(parts)] += 1
            if rate == 5 and origin is None:
                # The combined lower bound can be much stronger than the sum
                # of the individual bounds when the offset is uncertain.
                outside = max(parts[0]+parts[3], b-a-((z-x)*105+99)//100)
                if 2*outside > b-a:
                    selected.append((slot, parts[0], parts[3]))
        if op == "GET":
            if b-a >= TARGET:
                result["late"][majority(parts)] += 1
            for name, cohort in cohorts.items():
                if slot in cohort.slots:
                    t = result["cohorts"][name]
                    t["blocked"] += max(0, ends[slot-20]-due) if slot >= 20 else 0
                    t["dispatch"] += a-due
                    add(t["rtt"], parts)
        if b > due+20*PERIOD:
            add(result["behind"][op], charges(arrivals[lane], sums[lane], due, a, b, parts))
            for name, cohort in cohorts.items():
                if cohort.due[lane]:
                    add(result["cohorts"][name]["behind"][op],
                        charges(cohort.due[lane], cohort.sums[lane], due, a, b, parts))
    if rate == 5 and origin is None:
        result["outside"] = peers(samples, routes, selected)
    return result


def analyze(folder, item):
    samples, cohorts, origin, routes = load(folder, item)
    result = {k: item["trace"][k] for k in ("case", "trace_sha256", "client_sha256")}
    result["bounds"] = {str(r): measure(samples, cohorts, r, origin, routes) for r in (5, 1)}
    if origin is not None:
        result["actual"] = measure(samples, cohorts, None, origin, routes)
        result["client_io_sha256"] = item["endpoints"]["client_io_sha256"]
    return result


def verify_outside(rows, large):
    slots = set()
    routes = {}
    counts = {op: blank() for op in OPS}
    for slot, start, rtt, server, before, after, origin, issued, admitted in rows:
        lane = slot%20
        check(slot not in slots and 0 <= slot < LOAD and start >= slot*PERIOD and
              routes.setdefault(lane, origin) == origin and 0 <= origin < 4, "bad outside route")
        slots.add(slot)
        check(rtt >= 1_000_000 and min(before, after, server) >= 0 and before+after <= rtt
              and 2*max(before+after, rtt-(server*105+99)//100) > rtt, "bad outside interval")
        side = "unknown"
        if 2*max(before, after) > rtt:
            side = "before" if before > after else "after"
            check(0 <= issued < LOAD and 0 <= admitted < LOAD, "bad progress")
        else:
            check(issued is admitted is None, "no directional bound")
        counts[OPS[(lane + slot//20) % 20 in (0, 7, 14)]][side] += 1
    for op, c in counts.items():
        check(all(c[k] == large[op][k] for k in ("before", "after"))
              and c["unknown"] <= large[op]["unknown"], "wrong external count")


def verify(result, item):
    from endpoint_report import STAGES as phases, OWNER
    row, trace, tail = item["row"], item["trace"], item["tail"]
    local = "endpoints" in item
    plan = row["plan"]
    check((plan["rate"], plan["clients"], plan["poll_workers"], plan["keys"]) == (16000, 20, 2, 58000)
          and row["checked"] == 58000 and row["CAPACITY"]["refused"] == 0
          and row["LOAD"]["completed"] == LOAD and row["GET"]["samples"] == 816000
          and row["SET"]["samples"] == 144000, "wrong fixture")
    check(all(result[k] == trace[k] for k in ("case", "trace_sha256", "client_sha256"))
          and result["case"] == row["case"] and set(result["bounds"]) == {"5", "1"}
          and ("actual" in result) == local, "wrong recording")
    if local:
        check(result["client_io_sha256"] == item["endpoints"]["client_io_sha256"], "wrong clock source")

    def budget(parts, total, earlier, exact):
        check(set(parts) == set(STAGES) and all(type(v) is int and v >= 0 for v in parts.values())
              and sum(parts.values()) == total and (not exact or parts["unknown"] == 0)
              and (not earlier or all(parts[k] >= earlier[k] for k in STAGES[:-1])), "budget mismatch")

    previous = None
    for m in [*map(result["bounds"].get, ("5", "1")), *([result["actual"]] if local else [])]:
        exact = m is result.get("actual")
        check(("outside" in m) == (not local and previous is None), "outside coverage")
        if "outside" in m:
            verify_outside(m["outside"], m["large"])
        for op in OPS:
            budget(m["behind"][op], trace["behind"][op], previous and previous["behind"][op], exact)
            budget(m["large"][op], trace["large"][op]["samples"], previous and previous["large"][op], False)
        budget(m["late"], row["GET_LATE"]["rtt_only"]+row["GET_LATE"]["both"],
               previous and previous["late"], False)
        check(set(m["cohorts"]) == {"tail", "original"}, "wrong cohort")
        for name, t in m["cohorts"].items():
            old = previous and previous["cohorts"][name]
            if name == "tail":
                ref = tail
                wait = dict(GET=ref["reads"], SET=ref["writes"])
            elif local:
                ref = item["endpoints"][name]
                wait = {op: sum(ref[op].values()) for op in OPS}
            else:
                check(row["GET"]["max_ns"] < FLOOR, "unexpected long trial")
                ref = dict(count=0, elapsed=0, dispatch=0, blocked=0)
                wait = dict(GET=0, SET=0)
            check(all(t[k] == ref[k] for k in ("count", "dispatch", "blocked"))
                  and sum(wait.values()) <= t["blocked"] <= t["dispatch"], "wrong cohort totals")
            budget(t["rtt"], ref["elapsed"]-ref["dispatch"], old and old["rtt"], exact)
            for op in OPS:
                p = t["behind"][op]
                budget(p, wait[op], old and old["behind"][op], exact)
                if exact:
                    observed = item["endpoints"][name][op]
                    check(p["work"] == observed["owner"] and
                          p["before"] == sum(observed[k] for k in phases[:OWNER]) and
                          p["reply"]+p["after"] == sum(observed[k] for k in phases[OWNER+1:]),
                          "different same-clock measurement")
        previous = m


def clusters(rows):
    """Merge overlapping long RTTs on the client clock, counting a burst once."""
    events = []
    for _, start, rtt, *_ in sorted(rows, key=lambda x: x[1]):
        if not events or start >= events[-1][1]:
            events.append([start, start+rtt])
        else:
            events[-1][1] = max(events[-1][1], start+rtt)
    return events


def matches(events, spacing_ms):
    starts = [a for a, _ in events]
    total = 0
    for t in starts:
        at = t+spacing_ms*1_000_000
        i = bisect_left(starts, at-4_000_000)
        total += i < len(starts) and starts[i] < at+4_000_000
    return total


def separation():
    """Conservative interval between events within the first and sixth original bursts."""
    from pcie_tail import pause_limits
    bursts = pause_limits(json.loads((DIRECTORY/"gce-pcie-failure.json").read_text()))
    check(len(bursts) == 7, "unexpected original burst count")
    first, sixth = bursts[0], bursts[5]
    return ((sixth["seconds"][0]-1-first["seconds"][-1])*10**9-first["longest"],
            (sixth["seconds"][-1]+1-first["seconds"][0])*10**9+sixth["longest"])


def report(results):
    totals = defaultdict(Counter)
    spacing = defaultdict(Counter)
    progress = defaultdict(Counter)
    for result, item in zip(results, recordings(), strict=True):
        verify(result, item)
        info = item["row"]["info"]
        local = "actual" in result
        label = "Local" if local else f'{info.get("scratch_descriptor_pages", 2)} pages, {info["cache_mib"]} MiB'
        for rate in ("5", "1"):
            m = result["bounds"][rate]
            t = totals[label, rate]
            t.update(m["large"]["GET"])
            t.update(samples=sum(m["large"]["GET"].values()))
            top = m["cohorts"]["original" if local else "tail"]
            t.update(count=top["count"], elapsed=top["dispatch"]+sum(top["rtt"].values()),
                     blocked=top["blocked"], get=top["behind"]["GET"]["work"],
                     set=top["behind"]["SET"]["work"], own=top["rtt"]["work"], rtt=sum(top["rtt"].values()))
        if local:
            continue
        rows = result["bounds"]["5"]["outside"]
        group = "Cached" if info["cache_mib"] else "Uncached"
        p, s = progress[group], spacing[group]
        events = clusters(rows)
        s.update(groups=len(events), trials=1)
        s.update({k: matches(events, k) for k in (4908, 5000, 5008, 5108)})
        for slot, _, _, _, _, _, _, issued, admitted in rows:
            if (slot%20 + slot//20) % 20 not in (0, 7, 14):
                p.update(outside=1)
                if issued is not None:
                    p.update(directional=1, client=issued > 0, server=admitted > 0, both=bool(issued and admitted))

    print("| Layout and cache | Rate | GET RTT ≥1 ms | Before | Work | Reply | After | Unresolved |")
    print("|---|"+"---:|"*7)
    for (label, rate), t in totals.items():
        print(f'| {label} | {rate}% | {t["samples"]:,} | '+" | ".join(f"{t[k]:,}" for k in STAGES)+" |")
    print("\n| Layout and cache | Reads | Blocked | Earlier GET work | Earlier SET work | Own RTT | Own work |")
    print("|---|"+"---:|"*6)
    for (label, rate), t in totals.items():
        if rate == "5":
            fields = ("blocked", "get", "set", "rtt", "own")
            print(f'| {label} | {t["count"]:,} | '+" | ".join(f'{t[k]/t["elapsed"]:.2%}' for k in fields)+" |")
    print("\n| Cache | Majority outside | One side | Client thread | Server thread | Both |")
    print("|---|"+"---:|"*5)
    for label, p in progress.items():
        print(f"| {label} | "+" | ".join(f"{p[k]:,}" for k in ("outside", "directional", "client", "server", "both"))+" |")
    print("\n| Cache | Minutes | Groups | 4.908 s | 5.000 s | 5.008 s | 5.108 s |")
    print("|---|"+"---:|"*6)
    for label, s in spacing.items():
        print(f"| {label} | "+" | ".join(str(s[k]) for k in ("trials", "groups", 4908, 5000, 5008, 5108))+" |")
    a, b = separation()
    print(f"\nFirst to sixth original burst, {a/1e9:.9f}–{b/1e9:.9f} s.")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--results", type=Path)
    source.add_argument("--collect", choices=SOURCES)
    cli.add_argument("roots", nargs="*", type=Path)
    args = cli.parse_args()
    if args.results:
        report(list(map(json.loads, args.results.read_text().splitlines())))
    else:
        items = list(recordings([args.collect]))
        roots = args.roots*len(items) if len(args.roots) == 1 else args.roots
        for folder, item in zip(roots, items, strict=True):
            result = analyze(folder, item)
            verify(result, item)
            print(json.dumps(result, separators=(",", ":")))
