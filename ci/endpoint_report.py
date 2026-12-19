# SPDX-License-Identifier: BUSL-1.1
"""Join client and server socket activity on the isolated same-kernel fixture."""
import argparse
from array import array
from hashlib import sha256
from heapq import nsmallest
from itertools import accumulate
import json
from pathlib import Path
import struct

from admission_report import exact_deadlines
from cycle_ledger import stream
from dispatch_report import TARGET, percentile
from durable_report import check
import maintenance_report
from owner_watch import snapshot
from pcie_trace import REQUEST, STAGES as SERVER_STAGES, durations, later_wait
from pulse_report import THRESHOLD
from slow_chain import FLOOR, shared

CLIENT = struct.Struct("<19Q")
SERVER = struct.Struct("<18Q")
ORDER = ("tls", "poll", "trace", "plain", "plain", "trace", "poll", "tls")
# Consecutive intervals, starting at client dispatch. A receiver may see
# bytes before the sender returns. Split at the earlier observed endpoint.
STAGES = ("setup", "request_write", "before_poll", "poll", "to_read", "request_read", "parse",
          "owner", "to_write", "reply_write", "to_plaintext", "verify")
DETAIL = ("client_write", "server_read", "server_write", "client_read", "probe",
          "client_gap", "before_admission", "after_ready")
OWNER = STAGES.index("owner")
# Keep the optional probe in preparation. Its position within preparation
# varies, so treating it as the final part would mischarge late arrivals.
INNER = tuple(k for k in SERVER_STAGES[:-1] if k != "probe") + ("before_write",)
LOAD = 960_000


def transfer(t):
    begin, end, work, calls, retries, size, positive = t
    check(0 < begin <= positive <= end and work <= end-begin and calls > retries >= 0 and
          size > 0 and (calls != 1 or (positive == end and work == end-begin)), "invalid TLS calls")


def partition(slot, c, s, q, sent, finish, poll):
    """All arguments use a common monotonic clock. No wall clock or network payload."""
    marker, dispatch, readable, probe, gap = c[:5]
    seq, polled, ready, event = s[:4]
    cw, cr, sr, sw = c[5:12], c[12:], s[4:11], s[11:]
    check(marker == seq == slot+1 and (q[0], q[1]) == (slot%20+1, slot//20) and
          dispatch == sent and sent < finish, "wrong endpoint or dispatch")
    for t in (cw, cr, sr, sw):
        transfer(t)
    check(cw[5] == sr[5] and sw[5] == cr[5], "TLS byte counts")
    check(dispatch <= cw[0] and cw[1] <= cr[0] <= cr[1] <= finish and
          0 < gap <= finish-sent and probe + cw[2] + cr[2] <= finish-sent, "client clock order")
    check(0 < polled <= ready <= sr[0] and sr[1] <= q[5] <= q[11] <= sw[0] and
          sw[1] <= q[12] and event in (0, 1), "server clock order")
    check((poll and probe > 0 and (not readable or cw[1] <= readable <= cr[6])) or
          (not poll and not probe and not readable), "readiness probe")
    check(cw[0] <= ready and sw[0] <= cr[6], "unexpected earlier receive event")
    write_end = min(cw[1], ready)
    borders = (dispatch, cw[0], write_end, max(write_end, polled), ready, sr[0], sr[1], q[5], q[11], sw[0],
               min(sw[1], cr[6]), cr[6], finish)
    phases = tuple(b-a for a, b in zip(borders, borders[1:]))
    check(min(phases) >= 0 and sum(phases) == finish-dispatch, "round trip coverage")
    details = (cw[2], sr[2], sw[2], cr[2], probe, gap, q[5]-dispatch, finish-q[11])
    return phases, details


class Cohort:
    """One set of victim GETs, with exact same-lane charges to earlier operations."""
    def __init__(self, slots, common=()):
        self.common = common
        self.slots = slots
        self.due = [[] for _ in range(20)]
        for slot in sorted(slots):
            self.due[slot%20].append(slot*62500)
        self.sums = [list(accumulate(lane, initial=0)) for lane in self.due]
        self.result = dict(count=len(slots), elapsed=0, dispatch=0, blocked=0, dominated=0,
                           GET=dict.fromkeys(STAGES, 0), SET=dict.fromkeys(STAGES, 0),
                           inner={op: dict.fromkeys(INNER, 0) for op in ("GET", "SET")},
                           shared_ns=0, shared_reads=0)

    def observe(self, slot, op, phases, start, end, due, previous, request):
        lane = slot%20
        t = self.result
        if slot in self.slots:
            check(op == "GET", "wrong latency cohort")
            wait = max(0, previous-due)
            t["elapsed"] += end-due
            t["dispatch"] += start-due
            t["blocked"] += wait
            t["dominated"] += wait*5 >= 4*(end-due)
            if wait:
                overlap = sum(max(0, min(previous, b)-max(due, a)) for a, b in self.common)
                t["shared_ns"] += overlap
                t["shared_reads"] += overlap > 0
        if end > due+1_250_000 and self.due[lane]:
            pos = start
            for key, duration in zip(STAGES, phases, strict=True):
                t[op][key] += later_wait(self.due[lane], self.sums[lane], due, pos, pos+duration)
                pos += duration
            spans = durations(request)
            pre_write = phases[OWNER+1]-sum(spans[10:12])
            check(sum(spans[:10]) == phases[OWNER] and pre_write >= 0, "inner stage ordering")
            inner = (*spans[:3], spans[3]+spans[4], *spans[5:12], pre_write)
            pos = start+sum(phases[:OWNER])
            for key, duration in zip(INNER, inner, strict=True):
                t["inner"][op][key] += later_wait(self.due[lane], self.sums[lane], due, pos, pos+duration)
                pos += duration


def groups(client, common):
    def elapsed():
        for line in client.splitlines():
            if line.startswith(b"CLIENT "):
                _, lane, seq, kind, due, _, stop = line.split()
                if kind == b"GET":
                    yield int(due)-int(stop), int(seq)*20+int(lane)-1

    # Break ties by the earlier scheduled slot, exactly as blocked_queue.
    over = set()

    def candidates():
        for cost, slot in elapsed():
            if -cost >= FLOOR:
                over.add(slot)
            yield cost, slot
    slow = nsmallest(8160, candidates())
    return dict(tail=Cohort({slot for _, slot in slow}, common), original=Cohort(over, common))


class Timings:
    def __init__(self):
        self.times = {k: array("Q") for k in STAGES+DETAIL}
        self.behind = dict.fromkeys(STAGES, 0)
        self.large = dict.fromkeys((*STAGES, "mixed"), 0)
        self.seen = array("Q")
        self.counts = dict.fromkeys(("samples", "readable", "early_poll", "early_reply",
                                     "server_pollin", "request_bytes", "reply_bytes", "client_retries",
                                     "server_retries", "calls", "slow_gap", "tight", "late_rtt"), 0)
        self.peak = None

    def add(self, slot, c, s, phases, detail, start, end, due, arrivals, sums):
        stats = self.counts
        stats["samples"] += 1
        stats["server_pollin"] += s[3]
        stats["early_poll"] += c[6] > s[2]
        stats["early_reply"] += s[12] > c[18]
        stats["client_retries"] += c[16]
        stats["server_retries"] += s[8]
        stats["calls"] += c[15]
        stats["request_bytes"] += c[10]
        stats["reply_bytes"] += c[17]
        if c[2]:
            stats["readable"] += 1
            self.seen.append(c[18]-c[2])
        for a, duration in zip(self.times.values(), phases+detail, strict=True):
            a.append(duration)
        if end > due+1_250_000:
            # Intersect the earlier exchange with the future scheduled reads.
            # Count a single nanosecond once for each later GET held up.
            pos = start
            for key, duration in zip(STAGES, phases, strict=True):
                self.behind[key] += later_wait(arrivals, sums, due, pos, pos+duration)
                pos += duration
        rtt = end-start
        if rtt >= TARGET:
            stats["late_rtt"] += 1
            stats["slow_gap"] += c[4] >= TARGET
            stats["tight"] += c[4] < 50000
        if rtt >= 1_000_000:
            self.large[dominant(phases)] += 1
        if not self.peak or rtt > self.peak["rtt"]:
            self.peak = dict(slot=slot, rtt=rtt, phases=phases, detail=detail)

    def summary(self):
        return dict(counts=self.counts, behind=self.behind, large=self.large, peak=self.peak,
                    total={k: sum(v) for k, v in self.times.items()},
                    p99={k: percentile(sorted(v), 9900) for k, v in self.times.items()},
                    readable_p99=percentile(sorted(self.seen), 9900))


def dominant(phases):
    longest = max(phases)
    return STAGES[phases.index(longest)] if 2*longest > sum(phases) else "mixed"


def join(folder, item):
    row, trace = item["row"], item["trace"]
    check(row["fixture"] == "file-nvme-tcp" and row["socket_trace"] in ("tls", "poll")
          and row["plan"]["clients"] == 20 and row["LOAD"]["completed"] == LOAD, "local fixture required")
    root = folder/row["case"]
    client = (root/"client").read_bytes()
    raw = (root/"requests.bin").read_bytes()
    front = (root/"client-io.bin").read_bytes()
    back = (root/"server-io.bin").read_bytes()
    check(len(front) == LOAD*CLIENT.size and len(back) == LOAD*SERVER.size and
          len(raw) == LOAD*REQUEST.size and sha256(raw).hexdigest() == trace["trace_sha256"] and
          sha256(client).hexdigest() == trace["client_sha256"], "missing or changed recording")
    offsets = [-1]*LOAD
    for i, x in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*x[1]+x[0]-1
        check(1 <= x[0] <= 20 and slot < LOAD and offsets[slot] < 0, "server slot")
        offsets[slot] = i*REQUEST.size
    schedule = stream(58000, LOAD)
    gets = [[j*62500 for j in range(i, LOAD, 20) if not schedule[j][1]] for i in range(20)]
    sums = [list(accumulate(lane, initial=0)) for lane in gets]
    first = next(line for line in client.splitlines() if line.startswith(b"CLIENT "))
    origin = CLIENT.unpack_from(front)[1]-int(first.split()[5])
    start = min(r[5] for r in REQUEST.iter_unpack(raw))
    end = max(r[12] for r in REQUEST.iter_unpack(raw))
    with (root/"observers.bin").open("rb") as f:
        check(sha256(f.read()).hexdigest() == item["observer_sha256"], "changed owner recording")
        records = snapshot(f.fileno(), 4, start, end-start, timing=True)
    common = [(a+start-origin, b+start-origin) for a, b in shared(records, end-start)]
    cohorts = groups(client, common)
    previous = [0]*20
    stats = {op: Timings() for op in ("GET", "SET")}
    peaks = [[0, 0] for _ in range(60)]
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    for slot, parts in zip(range(LOAD), lines, strict=True):
        _, lane, seq, kind, at, sent, done = parts
        due, a, b = map(int, (at, sent, done))
        k = slot%20
        c = CLIENT.unpack_from(front, slot*CLIENT.size)
        s = SERVER.unpack_from(back, slot*SERVER.size)
        x = REQUEST.unpack_from(raw, offsets[slot])
        op = kind.decode()
        check((int(lane), int(seq), due, op) == (k+1, slot//20, slot*62500, "SET" if schedule[slot][1] else "GET")
              and x[2] == 1+schedule[slot][1] and origin > 0 and due <= a < b, "client sequence")
        phases, detail = partition(slot, c, s, x, origin+a, origin+b, row["socket_trace"] == "poll")
        stats[op].add(slot, c, s, phases, detail, a, b, due, gets[k], sums[k])
        for cohort in cohorts.values():
            cohort.observe(slot, op, phases, a, b, due, previous[k], x)
        previous[k] = b
        if op == "GET" and b-a > peaks[slot//16000][0]:
            peaks[slot//16000] = [b-a, c[4]]
    check(peaks == [[w["max_rtt_ns"], w["max_rtt_gap_ns"]] for w in row["windows"]], "window peaks")
    return dict(common=common, observer_sha256=item["observer_sha256"],
                client_io_sha256=sha256(front).hexdigest(), server_io_sha256=sha256(back).hexdigest(),
                trace_sha256=trace["trace_sha256"], client_sha256=trace["client_sha256"],
                **{k: g.result for k, g in cohorts.items()},
                **{op: t.summary() for op, t in stats.items()})


def verify(item):
    maintenance_report.verify(item)
    verify_endpoints(item)


def verify_endpoints(item):
    row = item["row"]
    deadlines = exact_deadlines(row)
    check(deadlines["late"] == sum(row["GET_LATE"][k] for k in
          ("dispatch_only", "rtt_only", "both", "combined")), "deadline mismatch")
    mode = row.get("socket_trace", "trace" if "trace" in item else "plain")
    check(row["fixture"] == "file-nvme-tcp" and row["cache_trial"] in (2, 5) and
          row["info"]["cache_mib"] == 512 and row["info"]["trial_pages_read"] == 0 and
          all(o["async_gets"] == 0 for o in row["info"]["owners"]) and
          ("trace" in item) == (mode != "plain") and ("endpoints" in item) == ("socket_trace" in row),
          "unexpected socket trial")
    if "endpoints" not in item:
        return
    trace, endpoints = item["trace"], item["endpoints"]
    check(endpoints["observer_sha256"] == item["observer_sha256"], "different owner recording")
    previous = 0
    for a, b in endpoints["common"]:
        check(previous <= a and a+THRESHOLD <= b <= 60*10**9+row["LOAD"]["drain_ns"]+row["SET"]["max_ns"],
              "shared phase order")
        previous = b
    check(all(endpoints[k] == trace[k] for k in ("trace_sha256", "client_sha256")) and
          all(len(bytes.fromhex(endpoints[k])) == 32 for k in ("client_io_sha256", "server_io_sha256")),
          "socket trace identity")
    for op in ("GET", "SET"):
        t = endpoints[op]
        peak, stats, large = t["peak"], t["counts"], t["large"]
        total, p99, behind = t["total"], t["p99"], t["behind"]
        n = stats["samples"]
        check(n == row[op]["samples"] and min(stats.values()) >= 0 and stats["request_bytes"] >= n
              and stats["reply_bytes"] >= n and stats["calls"] >= stats["client_retries"]+n
              and max(stats[k] for k in ("early_poll", "early_reply", "readable", "server_pollin")) <= n,
              "socket totals")
        check(set(total) == set(p99) == set(STAGES+DETAIL) and set(behind) == set(STAGES) and
              min(*total.values(), *p99.values(), *behind.values()) >= 0 and
              sum(behind.values()) == trace["behind"][op] and
              sum(total[k] for k in STAGES) == row[op+"_SUM"]["rtt_ns"] ==
              total["before_admission"] + total["owner"] + total["after_ready"] and
              total["before_admission"] == sum(total[k] for k in STAGES[:OWNER]) and
              total["after_ready"] == sum(total[k] for k in STAGES[OWNER+1:]), "socket stage totals")
        check(set(large) == set((*STAGES, "mixed")) and min(large.values()) >= 0 and
              sum(large.values()) == trace["large"][op]["samples"] <= stats["late_rtt"] <= n and
              stats["slow_gap"]+stats["tight"] <= stats["late_rtt"], "millisecond classification")
        if op == "GET":
            for k, field in (("slow_gap", "slow_gap"), ("tight", "slow_tight"), ("late_rtt", "slow_rtt")):
                check(stats[k] == sum(w[field] for w in row["windows"]), "socket polling totals")
            check(peak["rtt"] == max(w["max_rtt_ns"] for w in row["windows"]), "GET maximum")
        slot = peak["slot"]
        write = (slot%20 + slot//20) % 20 in (0, 7, 14)
        check(0 <= slot < LOAD and write == (op == "SET") and len(peak["phases"]) == len(STAGES) and
              len(peak["detail"]) == len(DETAIL) and min(*peak["phases"], *peak["detail"]) >= 0 and
              sum(peak["phases"]) == peak["rtt"] <= row[op]["max_ns"] and
              max(p99.values()) <= peak["rtt"] and peak["detail"][-2] == sum(peak["phases"][:OWNER]) and
              peak["detail"][-1] == sum(peak["phases"][OWNER+1:]), "peak timing")
        if mode == "poll":
            check(0 < stats["readable"] <= n and 0 <= t["readable_p99"] <= peak["rtt"]
                  and total["probe"] > 0, "missing readiness observations")
        else:
            check(stats["readable"] == t["readable_p99"] == total["probe"] == 0, "unexpected readiness probe")
    for name in ("tail", "original"):
        t = endpoints[name]
        charges = {}
        for op in ("GET", "SET"):
            check(set(t[op]) == set(STAGES) and all(0 <= v <= endpoints[op]["behind"][k]
                  for k, v in t[op].items()), "invalid cohort charges")
            charges[op] = sum(t[op].values())
            inner = t["inner"][op]
            check(set(inner) == set(INNER) and min(inner.values()) >= 0 and
                  sum(inner[k] for k in INNER[:9]) == t[op]["owner"] and
                  sum(inner[k] for k in INNER[9:]) == t[op]["to_write"], "inner stage totals")
            if op == "GET":
                check(not any(inner[k] for k in INNER[4:9]), "unexpected GET storage")
        check(set(t["inner"]) == {"GET", "SET"} and 0 <= t["shared_reads"] <= t["count"] and
              0 <= t["shared_ns"] <= min(t["blocked"], t["shared_reads"]*sum(b-a for a, b in endpoints["common"]))
              and bool(t["shared_ns"]) == bool(t["shared_reads"]), "shared phase totals")
        check(0 <= t["dominated"] <= t["count"] <= row["GET"]["samples"] and
              0 <= t["blocked"]-sum(charges.values()) <= trace["gaps"] and
              0 <= t["blocked"] <= t["dispatch"] <= t["elapsed"] <= row["GET"]["max_ns"]*t["count"],
              "cohort balance")
        if name == "tail":
            other = item["tail"]
            inside = t["inner"]["SET"]
            check(not other["uncertain"], "unmatched server work")
            for key in ("handoff", "prepare", "data", "flush", "descriptor", "final_flush", "outside"):
                low, high = other["stages"].get(key, (0, 0))
                value = (inside["post"]+inside["inbox"] if key == "handoff" else
                         charges["SET"]-t["SET"]["owner"] if key == "outside" else inside[key])
                check(low <= value <= high, "outside earlier SET bounds")
            check(all(t[k] == other[k] for k in ("count", "elapsed", "dispatch", "blocked")) and
                  charges == dict(GET=other["reads"], SET=other["writes"]), "different slowest reads")
        else:
            check(t["elapsed"] >= FLOOR*t["count"] and
                  bool(t["count"]) == (row["GET"]["max_ns"] >= FLOOR), "wrong original threshold")


def collect(folder):
    item = maintenance_report.collect(folder)
    if "socket_trace" in item["row"]:
        item["endpoints"] = join(folder, item)
    mode = item["row"].get("socket_trace", "trace" if "trace" in item else "plain")
    item["run"] = mode+str(item["row"]["cache_trial"])
    verify(item)
    return item


def report(items):
    check(len(items) == 8 and len({i["row"]["digest"] for i in items}) == 1 and
          all("worker_gaps" not in i["row"] for i in items), "incomplete socket comparison")
    traced = [i["trace"] for i in items if "trace" in i]
    check(all(len({t[k] for t in traced}) == 6 for k in ("trace_sha256", "client_sha256")),
          "missing or duplicated trace")
    trials = []
    print("| Run | GET p99 µs | RTT p99 µs | 8 KiB p99 µs | GET p99.9 ms | SET p99 µs | "
          "SIZ p99 µs | Missed seconds | GET blocked s |")
    print("|---|" + "---:|"*8)
    for i, (item, mode) in enumerate(zip(items, ORDER, strict=True)):
        verify(item)
        row = item["row"]
        actual = row.get("socket_trace", "trace" if "trace" in item else "plain")
        check(mode == actual and row["cache_trial"] == (2 if i < 4 else 5) and
              item["run"] == mode+str(row["cache_trial"]), "wrong trial order")
        if "endpoints" in item:
            trials.append(item)
        missed = exact_deadlines(row)["missed_seconds"]
        print(f'| {item["run"]} | {row["GET"]["p99_ns"]/1000:,.1f} | {row["GET"]["rtt_p99_ns"]/1000:,.1f} | '
              f'{row["GET_8192"]["p99_ns"]/1000:,.1f} | {row["GET"]["p999_ns"]/1e6:,.3f} | '
              f'{row["SET"]["p99_ns"]/1000:,.1f} | {row["SIZ"]["p99_ns"]/1000:,.1f} | '
              f'{missed} | {row["DISPATCH"]["blocked_ns"]/1e9:,.3f} |')
    print()
    print("| Run | Before admission | Client write | Server read | Owner | After ready | "
          "Server write | Client read | Client gap | Probe | Readable to plaintext |")
    print("|---|" + "---:|"*10)
    for item in trials:
        t = item["endpoints"]["GET"]
        keys = ("before_admission", "client_write", "server_read", "owner", "after_ready",
                "server_write", "client_read", "client_gap")
        values = [f'{t["p99"][k]/1000:.2f}' for k in keys]
        values += ([f'{t["p99"]["probe"]/1000:.2f}', f'{t["readable_p99"]/1000:.2f}']
                   if item["row"]["socket_trace"] == "poll" else ["—", "—"])
        print(f'| {item["run"]} | ' + " | ".join(values) + " |")
    print()
    print("| Run | Reads ≥47.186 ms | ≥80% blocked | Slowest 1% elapsed s | Prior gaps s | "
          "Before admission s | Owner s | After ready s | Other dispatch s | Own RTT s |")
    print("|---|" + "---:|"*9)
    for item in trials:
        t, long = (item["endpoints"][key] for key in ("tail", "original"))
        stages = [t["GET"][k]+t["SET"][k] for k in STAGES]
        values = (t["elapsed"], t["blocked"]-sum(stages), sum(stages[:OWNER]), stages[OWNER], sum(stages[OWNER+1:]),
                  t["dispatch"]-t["blocked"], t["elapsed"]-t["dispatch"])
        print(f'| {item["run"]} | {long["count"]:,} | {long["dominated"]:,} | ' +
              " | ".join(f"{n/1e9:,.3f}" for n in values) + " |")

    print()
    print("| Run | Handoff in s | Owner queue s | Prepare s | Durable SET s | Handoff back s | "
          "Until write s | Shared intervals | Reads affected | Overlap s |")
    print("|---|" + "---:|"*9)
    for item in trials:
        t = item["endpoints"]["tail"]
        inner = {k: sum(t["inner"][op][k] for op in ("GET", "SET")) for k in INNER}
        values = (inner["post"]+inner["inbox"], inner["queue"], inner["prepare"],
                  sum(inner[k] for k in ("data", "flush", "descriptor", "final_flush")),
                  inner["release"]+inner["return"], inner["before_write"])
        print(f'| {item["run"]} | ' + " | ".join(f"{n/1e9:,.3f}" for n in values) +
              f' | {len(item["endpoints"]["common"])} | {t["shared_reads"]:,} | {t["shared_ns"]/1e9:,.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs="+")
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.collect:
        for folder in args.collect:
            print(json.dumps(collect(folder), separators=(",", ":")), flush=True)
    else:
        report([json.loads(line) for line in args.results.read_text().splitlines()])
