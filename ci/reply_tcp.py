# SPDX-License-Identifier: BUSL-1.1
"""Pair client and server TCP_INFO counters with TLS and storage timings."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import struct

from cycle_ledger import SIZES, key_id, width
from durable_report import check
import request_delivery as delivery
from endpoint_report import LOAD, SERVER
from exchange_bounds import read_samples
from owner_watch import sealed_recording
from pcie_trace import REQUEST, STAGES, durations
from queue_origins import is_write
from reply_gaps import Clocks, rate_ceil
from slow_chain import FLOOR, PERIOD as STEP
import request_gaps
import request_tcp

ROW = struct.Struct("<5Q2I")
MAGIC = b"TWRPTC01"
LANES = 20


@contextmanager
def capture(path, scratch, *, count=LOAD):
    """Use a separate sealed mapping so older server traces stay readable."""
    check("reply_tcp_fd" not in scratch, "duplicate reply probe")
    with sealed_recording(LOAD*ROW.size) as fd:
        with delivery.capture(path, scratch, count=count) as options:
            yield dict(options, reply_tcp_fd=fd)
        raw = os.pread(fd, count*ROW.size, 0)
        check(len(raw) == count*ROW.size, "short server TCP recording")
        with (path/"requests.reply-tcp").open("xb") as out:
            out.write(MAGIC)
            out.write(sha256((path/"requests.sockets").read_bytes()).digest())
            out.write(sha256(raw).digest())
            out.write(raw)


def read_recording(path, count):
    check(0 < count <= LOAD, "invalid server TCP sample count")
    with (path/"requests.reply-tcp").open("rb") as f:
        check(f.read(8) == MAGIC and f.read(32) == sha256((path/"requests.sockets").read_bytes()).digest(),
              "different server socket recording")
        digest = f.read(32)
        data = f.read(count*ROW.size+1)
    check(len(data) == count*ROW.size and sha256(data).digest() == digest, "damaged server TCP recording")
    return data


def op(j):
    return "SET" if is_write(j) else "GET"


def followers(j, finish, count):
    """Later GETs already past the historical bin floor when this exchange ended."""
    last = min(count, (finish-FLOOR)//STEP + 1)
    return sum(not is_write(i) for i in range(j+LANES, last, LANES))


def window(j, tcp, s, admit, ready, sent):
    """The end of a response bracket is the first positive read of the next request."""
    slot, a, b, c, d, before, send = ROW.unpack_from(tcp, j*ROW.size)
    check(slot == s[0] == j+1 and 0 < s[10] <= a <= b <= admit <= ready <= c <= d <= s[11]
          and s[12] <= sent and send >= before, "invalid server probe order or counter reset")
    following = (j+LANES)*ROW.size
    if following >= len(tcp):
        delta = None
    else:
        seq, read, _, _, _, next_count, _ = ROW.unpack_from(tcp, following)
        check(seq == slot+LANES and sent <= read and next_count >= send,
              "wrong successor, overlap or TCP reset")
        delta = next_count-send
    return dict(before_send=send-before, through_next_read=delta, read_probe_ns=b-a, send_probe_ns=d-c)


def peak_get(ends):
    """Identify the first exchange in the slowest GET's unbroken same-socket queue."""
    target = max((j for j in range(len(ends)) if op(j) == "GET"), key=lambda j: ends[j]-j*STEP)
    first = target
    while first >= LANES and ends[first-LANES] > first*STEP:
        first -= LANES
    return first, target


OUTSIDE = ("rtt", "service", "server", "poll", "unchanged", "tight", "minus_gap")


def outside_counts(counts, rtt, probe, service, server, poll, unchanged, gap):
    """Nest conservative GET miss counts. Round the excluded time UP."""
    check(0 <= service <= server <= poll and 0 <= probe < rtt and 0 < gap <= rtt, "bad GET intervals")
    counts["rtt"] += 1
    for key, ns in (("service", service), ("server", server), ("poll", poll)):
        remaining = rtt-probe-rate_ceil(ns, 100+delivery.RATE_ERROR)
        if remaining < request_tcp.BUDGET:
            return
        counts[key] += 1
    if unchanged:
        counts["unchanged"] += 1
        if gap < request_gaps.TIGHT:
            counts["tight"] += 1
            counts["minus_gap"] += remaining-gap >= request_tcp.BUDGET


def report(path, client_tcp, client_gaps, *, short=False, queue_phases=False):
    count, keys = (16000, 800) if short else (LOAD, 58000)
    client_hash, trace_hash, socket_hash, sockets = delivery.read_recording(path, count)
    tcp = read_recording(path, count)
    trace = dict(client_sha256=client_hash.hex(), trace_sha256=trace_hash.hex())
    samples, client, _, _ = read_samples(path.parent, dict(row=dict(case=path.name), trace=trace), count, keys)
    peer = request_tcp.read_recording(client_tcp, client)
    verified = request_tcp.verify(client, peer)
    gaps = request_gaps.read_recording(client_gaps, client)
    request_gaps.verify(client, gaps)
    plan = request_tcp.fields(client.split(b"\n", 1)[0])
    check(verified["requests"] == count and plan["keys"] == keys and plan["churn_ms"] == 100
          and plan["mixed_records"] == 1, "unexpected client workload")
    clock = Clocks(samples, delivery.RATE_ERROR)
    starts, ends, admits, ready, sends = samples
    head, target = peak_get(ends)
    selectors = dict(first=head, slowest_get=target,
                     slowest_set=max((j for j in range(count) if op(j) == "SET"), key=lambda j: ends[j]-j*STEP))
    for kind in ("GET", "SET"):
        selectors["longest_rtt_"+kind.lower()] = verified["longest"][kind]["slot"]-1
    result = dict(**trace, socket_sha256=socket_hash.hex(), reply_tcp_sha256=sha256(tcp).hexdigest(),
                  client_tcp_sha256=sha256(peer).hexdigest(), gaps_sha256=sha256(gaps).hexdigest(), requests=count,
                  client_during=verified["during"], client_between=verified["between"], change_slots=0,
                  before_send=0, through_next_read=0, open_ends=0,
                  read_probe_late=0, send_probe_late=0, rate_error_percent=delivery.RATE_ERROR)
    outside = result["outside"] = {str(v): dict.fromkeys(OUTSIDE, 0) for _, v in SIZES}
    tail = result["tail"] = dict(scheduled=0, prior=0, dominated=0, rtt=0, lanes=0)
    affected = set()
    changes = result["first_changes"] = []
    for j, (s, p) in enumerate(zip(SERVER.iter_unpack(sockets), request_tcp.ROW.iter_unpack(peer), strict=True)):
        reply = window(j, tcp, s, admits[j], ready[j], sends[j])
        send = reply["through_next_read"]
        result["before_send"] += reply["before_send"]
        result["through_next_read"] += send or 0
        result["open_ends"] += send is None
        for k in ("read_probe", "send_probe"):
            result[k+"_late"] += reply[k+"_ns"] >= request_tcp.BUDGET
        r = delivery.intervals(j, s, p, admits[j], ready[j], sends[j], clock.earliest)
        kind = op(j)
        if kind not in result:
            result[kind] = dict(total=0, late=0, late_rtt=0, no_change=0, changed=0, open_ends=0,
                                long=dict.fromkeys(delivery.STEPS, 0))
        totals = result[kind]
        totals["total"] += 1
        totals["late"] += ends[j]-j*STEP >= request_tcp.BUDGET
        if kind == "GET" and ends[j]-j*STEP >= FLOOR:
            prior = max(0, ends[j-LANES]-j*STEP) if j >= LANES else 0
            tail["scheduled"] += 1
            tail["prior"] += prior >= FLOOR
            tail["dominated"] += 5*prior >= 4*(ends[j]-j*STEP)
            tail["rtt"] += r["rtt_ns"] >= FLOOR
            affected.add(j%LANES)
        if r["rtt_ns"] >= request_tcp.BUDGET:
            totals["late_rtt"] += 1
            if kind == "GET":
                gap, _ = request_gaps.ROW.unpack_from(gaps, j*request_gaps.ROW.size)
                size = SIZES[width(key_id(j, keys))][1]
                unchanged = send == 0 and not (reply["before_send"] or r["during"])
                outside_counts(outside[str(size)], r["rtt_ns"], r["first_probe_ns"],
                               ready[j]-admits[j], sends[j]-admits[j], sends[j]-s[2], unchanged, gap)
            if send is None:
                totals["open_ends"] += 1
            elif send or r["during"]:
                totals["changed"] += 1
            else:
                totals["no_change"] += 1
        if r["rtt_ns"] >= 1_000_000:
            totals["long"][delivery.dominant(r, ends[j], clock.latest(ready[j]))] += 1
        if reply["before_send"] or send or r["during"]:
            result["change_slots"] += 1
            if len(changes) < LANES:
                changes.append(dict(slot=j+1, client=r["during"], rtt_ns=r["rtt_ns"], **reply))
        for name, index in selectors.items():
            if j == index:
                gap, stop = request_gaps.ROW.unpack_from(gaps, j*request_gaps.ROW.size)
                result[name] = dict(**r, **reply, kind=kind, elapsed_ns=ends[j]-j*STEP,
                                    gap_ns=gap, gap_end_ns=stop-starts[j],
                                    prior_ns=max(0, ends[j-LANES]-j*STEP) if j >= LANES else 0,
                                    start_ns=starts[j], followers_at_floor=followers(j, ends[j], count))
    tail["lanes"] = len(affected)
    # Rejoin selected rows by lane and sequence, never by completion order.
    digest = sha256()
    with (path/"requests.bin").open("rb") as f:
        while chunk := f.read(4096*REQUEST.size):
            digest.update(chunk)
            for q in REQUEST.iter_unpack(chunk):
                j = q[0]-1+LANES*q[1]
                for name, index in selectors.items():
                    if j == index:
                        result[name].update(origin=q[3], owner=q[4],
                                            server_ns=dict(zip(STAGES, durations(q), strict=True)))
    check(digest.digest() == trace_hash, "changed storage trace")
    if queue_phases:
        import queue_floor
        result["io"], slices, windows = queue_floor.observe(path, min(admits), max(sends))
        if tail["scheduled"]:
            result["backlog"] = queue_floor.analyze(path, samples, clock, tcp, peer, gaps, result,
                                                    slices, windows)
    return result


def verify_changes(result, n):
    changes = result["first_changes"]
    count = result["change_slots"]
    totals = (result["client_during"], result["before_send"], result["through_next_read"])
    check(type(count) is int and 0 <= count <= min(n, sum(totals)) and
          len(changes) == min(LANES, count), "invalid change count")
    observed = [0]*3
    previous = 0
    for x in changes:
        slot = x["slot"]
        inc = (x["client"], x["before_send"], x["through_next_read"])
        check(type(slot) is int and previous < slot <= n and
              (inc[2] is None) == (slot+LANES > n) and
              all(type(v) is int and v >= 0 for v in (*inc[:2], x["read_probe_ns"], x["send_probe_ns"])) and
              (inc[2] is None or type(inc[2]) is int and inc[2] >= 0) and any(inc) and
              x["rtt_ns"] > 0, "bad change sample")
        for i, delta in enumerate(inc):
            observed[i] += delta or 0
        previous = slot
    left = [a-b for a, b in zip(totals, observed, strict=True)]
    check(min(left) >= 0 and (sum(left) == 0 if count <= LANES else
          sum(left) >= count-LANES and previous+count-LANES <= n), "unaccounted changes")


def verify(row, result):
    """Reconcile compact evidence with the verified client summary."""
    p = row["plan"]
    n = p["seconds"]*p["rate"]
    check((p["keys"], p["seconds"]) in ((800, 1), (58000, 60)) and
          p["rate"] == 16000 and p["clients"] == LANES and p["poll_gaps"] == 1 and
          p["poll_workers"] == 2 and p["churn_ms"] == 100 and p["mixed_records"] == 1 and
          (p["max_key_bytes"], p["max_value_bytes"]) == (256, 8192) and
          result["requests"] == row["LOAD"]["completed"] == n and
          row["CAPACITY"]["refused"] == 0 and result["open_ends"] == LANES and
          result["rate_error_percent"] == delivery.RATE_ERROR, "wrong trial or missing final brackets")
    from pcie_wait import misses
    if "windows" in row:
        rtt, late = misses(row)
    else:
        m = row["GET_LATE"]
        rtt = m["rtt_only"] + m["both"]
        late = rtt + m["dispatch_only"] + m["combined"]
    check((result["GET"]["late_rtt"], result["GET"]["late"]) == (rtt, late),
          "different GET misses")
    for name in ("trace_sha256", "client_sha256", "socket_sha256", "reply_tcp_sha256", "client_tcp_sha256", "gaps_sha256"):
        check(len(result[name]) == 64 and bytes.fromhex(result[name]).hex() == result[name], "invalid digest")
    check(all(type(result[k]) is int and result[k] >= 0 for k in
              ("before_send", "through_next_read", "client_during", "client_between",
               "read_probe_late", "send_probe_late")) and
          max(result["read_probe_late"], result["send_probe_late"]) <= n, "invalid counter")
    verify_changes(result, n)
    outside = result["outside"]
    check(set(outside) == {str(v) for _, v in SIZES} and
          sum(x["rtt"] for x in outside.values()) == rtt and
          sum(x["unchanged"] for x in outside.values()) <= result["GET"]["no_change"],
          "wrong outside totals")
    for size, x in outside.items():
        values = [x[k] for k in OUTSIDE]
        check(set(x) == set(OUTSIDE) and all(type(v) is int and v >= 0 for v in values)
              and values == sorted(values, reverse=True), "invalid bounds")
        if "windows" in row:
            check(x["rtt"] <= row["GET_"+size]["samples"], "too many misses for GET width")
    if "windows" in row:
        check(sum(x["tight"] for x in outside.values()) <= sum(w["slow_tight"] for w in row["windows"])
              and result["longest_rtt_get"]["rtt_ns"] == max(w["max_rtt_ns"] for w in row["windows"]),
              "different poll windows")
    for kind in ("GET", "SET"):
        t = result[kind]
        check(t["total"] == row[kind]["samples"] == n*(17 if kind == "GET" else 3)//20 and
              set(t["long"]) == set(delivery.STEPS) and min(t["long"].values()) >= 0 and
              0 <= sum(t["long"].values()) <= t["late_rtt"] <= t["late"] <= t["total"] and
              min(t["no_change"], t["changed"], t["open_ends"]) >= 0 and
              t["late_rtt"] == t["no_change"] + t["changed"] + t["open_ends"], "bad late totals")
    check(sum(result[k]["open_ends"] for k in ("GET", "SET")) <= LANES and
          sum(result[k]["changed"] for k in ("GET", "SET")) <= result["through_next_read"] + result["client_during"],
          "missing changes")
    seen = {}
    for name in ("first", "slowest_get", "slowest_set", "longest_rtt_get", "longest_rtt_set"):
        x = result[name]
        j = x["slot"]-1
        stage = x["server_ns"]
        check(0 <= j < n and x["kind"] == op(j) and x["lane"] == j%LANES+1 and
              0 <= x["origin"] < 4 and 0 <= x["owner"] < 4 and
              0 < x["rtt_ns"] <= x["elapsed_ns"] == x["start_ns"] + x["rtt_ns"] - j*STEP and
              0 <= x["prior_ns"] <= x["start_ns"] - j*STEP and
              (j >= LANES or x["prior_ns"] == 0) and
              0 < x["gap_ns"] <= x["gap_end_ns"] <= x["rtt_ns"] and
              0 <= x["first_probe_ns"] <= x["write_done_ns"] < x["rtt_ns"] and
              0 <= x["write_to_poll_min_ns"] <= x["before_admission_min_ns"] <= x["rtt_ns"] and
              x["readable"] in (0, 1) and min(v for k, v in x.items() if k.endswith("_ns") and k != "server_ns") >= 0 and
              x["followers_at_floor"] == followers(j, x["start_ns"]+x["rtt_ns"], n) and
              (x["through_next_read"] is None) == (j+LANES >= n) and
              0 <= x["during"] <= result["client_during"] and
              0 <= (x["through_next_read"] or 0) <= result["through_next_read"] and
              0 <= x["before_send"] <= result["before_send"] and
              set(stage) == set(STAGES) and min(stage.values()) >= 0 and
              sum(stage[k] for k in STAGES[:10]) == x["admitted_to_ready_ns"], "bad example")
        check(seen.setdefault(j, x) == x and x["elapsed_ns"] <= row[x["kind"]]["max_ns"] and
              x["rtt_ns"] <= result["longest_rtt_"+x["kind"].lower()]["rtt_ns"], "inconsistent maximum")
        if name != "first":
            check(name.endswith("_"+x["kind"].lower()) and
                  (name.startswith("longest_rtt_") or x["elapsed_ns"] == row[x["kind"]]["max_ns"]),
                  "wrong scheduled maximum")
        if x["during"] or x["before_send"] or x["through_next_read"]:
            changes = result["first_changes"]
            match = dict(slot=j+1, client=x["during"], **{k: x[k] for k in
                         ("rtt_ns", "before_send", "through_next_read", "read_probe_ns", "send_probe_ns")})
            check(match in changes or len(changes) == LANES and j+1 > changes[-1]["slot"], "missing sample")
    tail = result["tail"]
    excess = tail["scheduled"]
    check(all(type(v) is int and 0 <= v <= excess for v in tail.values()) and
          excess <= late and tail["lanes"] <= LANES and
          bool(tail["lanes"]) == bool(excess) == (row["GET"]["max_ns"] >= FLOOR) and
          bool(tail["rtt"]) == (result["longest_rtt_get"]["rtt_ns"] >= FLOOR) and
          tail["prior"] >= max(x["followers_at_floor"] for x in seen.values()), "wrong tail counts")
    if "io" in result:
        import queue_floor
        queue_floor.verify_io(result["io"])
    if "backlog" in result:
        import queue_floor
        queue_floor.verify(result, result["backlog"])
    a, b = result["first"], result["slowest_get"]
    check(a["slot"] <= b["slot"] and a["lane"] == b["lane"] and a["origin"] == b["origin"] and
          a["prior_ns"] == 0 and (a["slot"] == b["slot"]) == (b["prior_ns"] == 0), "wrong queue head")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("tcp", type=Path)
    parser.add_argument("gaps", type=Path)
    parser.add_argument("--short", action="store_true", help="one-second 800-key Linux fixture")
    args = parser.parse_args()
    result = report(args.case, args.tcp, args.gaps, short=args.short)
    verify(json.loads((args.case/"verified").read_text()), result)
    print(json.dumps(result, sort_keys=True))
