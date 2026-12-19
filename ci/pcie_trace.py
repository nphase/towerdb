# SPDX-License-Identifier: BUSL-1.1
"""Match remote exchanges by lane and sequence. Never subtract clocks across hosts."""
from bisect import bisect_left
from collections import defaultdict
import hashlib
from itertools import accumulate
import struct

from cache_paths import ReadPaths, path, tagged, verify_paths
from cycle_ledger import layout, stream
from dispatch_report import percentile
from durable_report import check

REQUEST = struct.Struct("<19Q")
STAGES = ("post", "inbox", "queue", "prepare", "probe", "data", "flush", "descriptor",
          "final_flush", "decode", "release", "return", "send")


def durations(sample):
    """Server-local durations. Grouped writers can share the same publication."""
    _, _, op, origin, owner, admitted, issued, submitted, data, flush, descriptor, ready, sent, \
        begin, end, posted, dequeued, released, received = sample
    check(0 < admitted <= issued <= ready <= sent, "server request order")
    if origin == owner:
        check(not any((posted, dequeued, released, received)), "local handoff")
        posted = dequeued = admitted
        released = received = ready
    else:
        check(admitted <= posted <= dequeued <= issued and ready <= released <= received <= sent,
              "handoff order")
    check((not begin and not end) or (op == 2 and issued <= begin <= end <= submitted),
          "probe timing")
    if op == 2:
        check(issued <= submitted <= data <= flush <= descriptor <= ready, "write ordering")
    else:
        check(op == 1 and not (flush or descriptor) and ((not submitted and not data)
              or issued <= submitted <= data <= ready), "read ordering")
    spans = (posted-admitted, dequeued-posted, issued-dequeued,
             (submitted or ready)-issued-(end-begin), end-begin, data-submitted,
             flush-data if flush else 0, descriptor-flush, ready-descriptor if descriptor else 0,
             ready-data if data and not flush else 0, released-ready, received-released, sent-received)
    check(min(spans) >= 0 and sum(spans) == sent-admitted, "server duration balance")
    return spans


def later_wait(arrivals, sums, due, sent, finish):
    """Sum overlap of this exchange with later same-lane GETs awaiting prior replies."""
    first = bisect_left(arrivals, due + 1)
    middle = max(first, bisect_left(arrivals, sent))
    last = max(middle, bisect_left(arrivals, finish))
    return ((middle-first)*(finish-sent) + (last-middle)*finish - (sums[last]-sums[middle]))


def observe(raw, handle, *, slices=None, writes=None):
    from owner_watch import read_timing, snapshot
    # Crop in the server's own clock, without counting the serial preload
    # or the subsequent restart. Only include complete one-second bins.
    start = min(r[5] for r in REQUEST.iter_unpack(raw))
    end = max(r[12] for r in REQUEST.iter_unpack(raw))
    records = snapshot(handle, 4, start, end-start, timing=True, slices=slices, writes=writes)
    series = read_timing(handle, 4, start, end-start, records)
    return dict(seconds=len(series[0]), owners=series)


def analyze(row, raw, client):
    plan = row["plan"]
    n, count = plan["keys"], plan["rate"]*plan["seconds"]
    check(len(raw) == count*REQUEST.size and plan["clients"] == 20
          and row["CAPACITY"]["refused"] == 0, "incomplete trace")
    offsets = [-1] * count
    for i, (lane, seq, *_) in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*seq + lane-1
        check(1 <= lane <= 20 and slot < count and offsets[slot] < 0, "missing or repeated exchange")
        offsets[slot] = i * REQUEST.size
    schedule = stream(n, count)
    owners = layout(n)
    due = [i*10**9//plan["rate"] for i in range(count)]
    gets = [[due[j] for j in range(i, count, 20) if not schedule[j][1]] for i in range(20)]
    sums = [list(accumulate(lane, initial=0)) for lane in gets]
    origins, previous = [None]*20, [0]*20
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    samples = {op: defaultdict(list) for op in ("GET", "SET")}
    costs = {op: 0 for op in samples}
    blockers = dict(queue=0, descriptor=0, other=0)
    budget = dict(server=0, outside=0, both=0, combined=0)
    counts = ("samples", "server_majority", "queue_majority", "data_majority", "publish_majority")
    large = {op: dict.fromkeys(counts, 0) for op in samples}
    total_blocked = late = tail = tail_blocked = 0
    read_submissions = [0]*4
    paths = ReadPaths() if tagged(row) else None
    peaks = {}
    for slot, parts in zip(range(count), lines, strict=True):
        _, lane, seq, kind, scheduled, sent, finish = parts
        at, start, stop = map(int, (scheduled, sent, finish))
        index, write = schedule[slot]
        k = slot % 20
        op = kind.decode()
        check((int(lane), int(seq), op, at) == (k+1, slot//20, "SET" if write else "GET", due[slot])
              and max(at, previous[k]) <= start < stop, "client sequence")
        sample = REQUEST.unpack_from(raw, offsets[slot])
        origin, owner = sample[3:5]
        if origins[k] is None:
            origins[k] = origin
        if paths and not write:
            source = path(sample[2], sample[7])
            # Treat a tagged cache hit as a GET in the common timing checks.
            sample = (*sample[:2], 1, *sample[3:])
        check(origin == origins[k] < 4 and owner == owners[index] and sample[2] == 1+write,
              "incorrect owner or operation")
        spans = durations(sample)
        if not write and sample[7]:
            read_submissions[owner] += 1
        s = samples[op]
        for field, value in zip(STAGES, spans, strict=True):
            s[field].append(value)
        server = sum(spans)
        rtt = stop-start
        s["server"].append(server)
        s["rtt"].append(rtt)
        s["elapsed"].append(stop-at)
        # send() may return after the peer has received the last byte.
        # Keep signed residuals and count any negative observations.
        s["outside"].append(rtt-server)
        overlap = later_wait(gets[k], sums[k], at, start, stop)
        costs[op] += overlap
        if plan["seconds"] == 60 and overlap:
            second = slot // plan["rate"] + 1
            if second not in peaks or peaks[second]["wait"] < overlap:
                peaks[second] = dict(slot=slot, second=second, op=op, origin=origin, owner=owner, wait=overlap,
                                     dispatch=start-at, rtt=rtt, spans=spans)
        if write:
            # Classify the earlier exchange as a whole. We do not know
            # when a remote stage ran relative to a later client arrival.
            category = "other"
            if rtt >= server:
                if 2*spans[2] > rtt:
                    category = "queue"
                elif 2*spans[7] > rtt:
                    category = "descriptor"
            blockers[category] += overlap
        elif rtt >= 250000:
            inside = server >= 250000
            outside = rtt-server >= 250000
            category = ("both" if inside and outside else "server" if inside else
                        "outside" if outside else "combined")
            budget[category] += 1
        if rtt >= 1_000_000:
            large[op]["samples"] += 1
            large[op]["server_majority"] += 2*server >= rtt
            large[op]["queue_majority"] += 2*spans[2] >= rtt
            large[op]["data_majority"] += 2*spans[5] >= rtt
            large[op]["publish_majority"] += write and 2*sum(spans[5:9]) >= rtt
        if not write:
            blocked = max(0, previous[k]-at)
            if paths:
                paths.add(source, owner, stop-at, rtt, spans[2], spans[5], blocked, overlap)
            total_blocked += blocked
            late += stop-at >= 250000
            if stop-at >= 1_000_000:
                tail += 1
                tail_blocked += blocked*2 >= stop-at
        previous[k] = stop
    check(total_blocked == row["DISPATCH"]["blocked_ns"] and sum(costs.values()) <= total_blocked,
          "client waiting balance")
    check(late == sum(w["late"] for w in row["windows"]), "late reads")
    if "cache_trial" in row:
        check(read_submissions == [o["async_gets"] for o in row["info"]["owners"]],
              "GET submissions differ from owner counters")
    result = dict(case=row["case"], trace_sha256=hashlib.sha256(raw).hexdigest(),
                  client_sha256=hashlib.sha256(client).hexdigest(), blocked=total_blocked,
                  behind=costs, gaps=total_blocked-sum(costs.values()), tail=tail,
                  tail_blocked=tail_blocked, large=large, blockers=blockers, budget=budget)
    if paths:
        result["paths"] = paths.summary()
        verify_paths(row, result)
    if plan["seconds"] == 60:
        result["peaks"] = list(peaks.values())
    for op, times in samples.items():
        check(len(times["rtt"]) == row[op]["samples"], "trace counts")
        p99 = {field: percentile(sorted(values), 9900) for field, values in times.items()}
        check(p99["elapsed"] == row[op]["p99_ns"] and p99["rtt"] == row[op]["rtt_p99_ns"],
              "trace p99 differs from client")
        result[op] = dict(p99=p99, negative=sum(v < 0 for v in times["outside"]))
    return result


def verify(row, result):
    from cycle_report import space_arm
    check(row["case"] == result["case"] and space_arm(row["case"])["trace"], "unmatched recording")
    check(all(len(result[k]) == 64 and len(bytes.fromhex(result[k])) == 32
              for k in ("trace_sha256", "client_sha256")), "recording digest")
    check(result["blocked"] == row["DISPATCH"]["blocked_ns"] ==
          result["gaps"] + result["behind"]["GET"] + result["behind"]["SET"] and
          min(result["gaps"], *result["behind"].values()) >= 0, "missing wait time")
    verify_paths(row, result)
    check(0 <= result["tail_blocked"] <= result["tail"] <= row["GET"]["samples"], "tail counts")
    blockers, budget = result["blockers"], result["budget"]
    check(set(blockers) == {"queue", "descriptor", "other"} and min(blockers.values()) >= 0
          and sum(blockers.values()) == result["behind"]["SET"], "SET wait classification")
    check(set(budget) == {"server", "outside", "both", "combined"} and min(budget.values()) >= 0
          and sum(budget.values()) == row["GET_LATE"]["rtt_only"] + row["GET_LATE"]["both"],
          "round-trip budget classification")
    if row["plan"]["seconds"] == 60:
        verify_peaks(row, result)
    else:
        check("peaks" not in result, "unexpected minute detail")
    if "storage" in result:
        totals(result["storage"])
    for op in ("GET", "SET"):
        times, counts = result[op]["p99"], result["large"][op]
        check(times["elapsed"] == row[op]["p99_ns"] and times["rtt"] == row[op]["rtt_p99_ns"]
              and 0 <= result[op]["negative"] <= row[op]["samples"], "different client percentiles")
        if op == "GET" and row["info"]["cache_mib"] and not tagged(row):
            check(times["data"] == counts["data_majority"] == 0, "unexpected cached GET I/O")
        check(all(0 <= times[key] <= times["server"] for key in STAGES), "stage outside server time")
        check(0 <= counts["samples"] <= row[op]["samples"] and
              all(0 <= v <= counts["samples"] for v in counts.values()), "long round trips")


def verify_peaks(row, result):
    from cycle_ledger import key_id
    plan, peaks = row["plan"], result["peaks"]
    rate, count = plan["rate"], plan["keys"]
    check(rate == 16000 and plan["clients"] == 20 and plan["seconds"] == 60, "minute setup")
    owners = layout(count)
    previous = 0
    origins = {}
    totals = dict(GET=0, SET=0)
    for p in peaks:
        slot, second = p["slot"], p["second"]
        lane = slot % 20
        write = (lane + slot // 20) % 20 in (0, 7, 14)
        check(previous < second == slot // rate + 1 <= 60 and p["op"] == ("SET" if write else "GET")
              and p["owner"] == owners[key_id(slot, count)]
              and 0 <= p["origin"] == origins.setdefault(lane, p["origin"]) < 4, "peak identity")
        previous = second
        check(len(p["spans"]) == len(STAGES) and min(p["spans"]) >= 0 and
              0 < sum(p["spans"]) and p["rtt"] > 0 and p["dispatch"] >= 0
              and p["rtt"]+p["dispatch"] <= row[p["op"]]["max_ns"], "peak times")
        # Independent check against subsequent arrivals on this connection.
        finish = p["dispatch"] + p["rtt"]
        wait = 0
        for other in range(slot+20, rate*60, 20):
            due = (other-slot)*62500
            if due >= finish:
                break
            if (lane + other // 20) % 20 not in (0, 7, 14):
                wait += finish - max(due, p["dispatch"])
        check(wait == p["wait"] > 0, "peak waiting time")
        totals[p["op"]] += wait
    check(bool(peaks) == bool(sum(result["behind"].values())) and
          all(v <= result["behind"][k] for k, v in totals.items()), "peak coverage")


def totals(storage):
    seconds = storage["seconds"]
    owners = storage["owners"]
    check(0 < seconds < 512 and len(owners) == 4 and all(len(o) == seconds for o in owners),
          "incomplete owner timing")
    result = [0]*17
    for series in owners:
        for tick in series:
            check(len(tick) == 17 and min(tick) >= 0, "missing owner counters")
            for off in (0, 4, 8):
                count, late, gap, slow = tick[off:off+4]
                check(count >= late >= max(gap, slow), "storage counters")
            check(sum(tick[12:16]) >= tick[-1], "phase counters")
            result = [a+b for a, b in zip(result, tick)]
    return result


def report(rows, traces):
    from cycle_report import space_arm
    traced = [r for r in rows if space_arm(r["case"])["trace"]]
    from cycle_report import wire_order
    cases = [r["case"] for r in rows]
    expected = 1 if cases == wire_order("pcie-minute") else 4
    check((expected == 1 or cases == wire_order("pcie-space")) and len(traced) == len(traces) == expected,
          "incomplete traces")
    print("| Slot | GETs ≥1 ms | Majority blocked | Wait behind GET s | Wait behind SET s | Wait between requests s |")
    print("|---:|---:|---:|---:|---:|---:|")
    for r, t in zip(traced, traces):
        verify(r, t)
        print(f'| {r["info"]["scratch_slot"]} | {t["tail"]:,} | {t["tail_blocked"]:,} | '
              f'{t["behind"]["GET"]/1e9:,.3f} | {t["behind"]["SET"]/1e9:,.3f} | {t["gaps"]/1e9:,.3f} |')
    print()
    print("| Slot | Queue > half of SET RTT (s) | Descriptor > half of SET RTT (s) | Other SETs (s) |")
    print("|---:|---:|---:|---:|")
    for r, t in zip(traced, traces):
        print(f'| {r["info"]["scratch_slot"]} | ' +
              " | ".join(f'{t["blockers"][k]/1e9:,.3f}' for k in ("queue", "descriptor", "other")) + " |")
    print()
    print("| Slot | GET RTT ≥250 µs | Server alone | Outside alone | Both | Only combined |")
    print("|---:|---:|---:|---:|---:|---:|")
    for r, t in zip(traced, traces):
        b = t["budget"]
        print(f'| {r["info"]["scratch_slot"]} | {sum(b.values()):,} | {b["server"]:,} | '
              f'{b["outside"]:,} | {b["both"]:,} | {b["combined"]:,} |')
    print()
    print("| Slot | Op | RTT µs | Server µs | Owner queue µs | Probe µs | Data µs | Flush µs | Descriptor µs | Final flush µs | Outside µs |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, t in zip(traced, traces):
        for op in ("GET", "SET"):
            fields = ("rtt", "server", "queue", "probe", "data", "flush", "descriptor", "final_flush", "outside")
            print(f'| {r["info"]["scratch_slot"]} | {op} | ' +
                  " | ".join(f'{t[op]["p99"][k]/1000:,.1f}' for k in fields) + " |")

    print()
    print("| Slot | Seconds | Reads | Writes | Flushes | ≥250 µs | With poll gap ≥250 µs | ≥5 ms | Owner phases ≥5 ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, t in zip(traced, traces):
        s = t["storage"]
        v = totals(s)
        print(f'| {r["info"]["scratch_slot"]} | {s["seconds"]} | ' +
              " | ".join(f"{n:,}" for n in (v[0], v[4], v[8], sum(v[1:12:4]),
                                              sum(v[2:12:4]), sum(v[3:12:4]), v[16])) + " |")

    if expected == 1:
        print()
        print("| Second | Op | Origin → owner | Later GET wait ms | Dispatch ms | RTT ms | "
              "Owner queue ms | Data ms | Descriptor ms | Outside ms |")
        print("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|")
        for p in sorted(traces[0]["peaks"], key=lambda p: -p["wait"])[:8]:
            s = p["spans"]
            values = (p["wait"], p["dispatch"], p["rtt"], s[2], s[5], s[7], p["rtt"]-sum(s))
            print(f'| {p["second"]} | {p["op"]} | {p["origin"]} → {p["owner"]} | ' +
                  " | ".join(f"{n/1e6:.3f}" for n in values) + " |")


if __name__ == "__main__":
    import argparse
    from contextlib import redirect_stdout
    import io
    import json
    from pathlib import Path
    from cycle_report import space_arm
    from wire_report import report as verify_schedule
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("schedule", type=Path)
    cli.add_argument("--pcie-minute", action="store_true")
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    rows = list(map(json.loads, args.schedule.read_text().splitlines()))
    with redirect_stdout(io.StringIO()):
        verify_schedule(rows, "pcie-minute" if args.pcie_minute else "pcie-space", separate=True)
    if args.collect:
        for row in rows:
            if space_arm(row["case"])["trace"]:
                folder = args.collect / row["case"]
                raw = (folder/"requests.bin").read_bytes()
                entry = analyze(row, raw, (folder/"client").read_bytes())
                with (folder/"observers.bin").open("rb") as observers:
                    entry["storage"] = observe(raw, observers.fileno())
                verify(row, entry)
                print(json.dumps(entry, separators=(",", ":")))
    else:
        report(rows, list(map(json.loads, args.results.read_text().splitlines())))
