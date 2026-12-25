# SPDX-License-Identifier: BUSL-1.1
"""Check a completed, refusal-free versioned workload, optionally against a reopened store."""
import argparse
from array import array
import hashlib
import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from cycle_ledger import expires, key, key_id, value
from durable_report import check
from fill_report import check_replies
from pulse_report import verify_watch
from live_schedule import POLL_POLICIES, SOCKET_COUNTS


TARGET_NS = 250_000


def meets_deadline(samples, late, p99_ns, maximum):
    """Check the nearest-rank p99 against exact counts before histogram rounding."""
    check(0 <= late <= samples and 0 < p99_ns <= maximum
          and bool(late) == (maximum >= TARGET_NS), "invalid deadline counters")
    # ceil(99 * n / 100) on time permits floor(n / 100) late.
    passed = late <= samples // 100
    # Histogram::percentile returns the upper edge clipped to the maximum.
    # A pass can appear to miss when the bin straddles the deadline.
    last = TARGET_NS - 1
    shift = max(0, last.bit_length() - 10)
    edge = (((last >> shift) + 1) << shift) - 1
    check((p99_ns < TARGET_NS) == passed or (passed and p99_ns == min(edge, maximum)),
          "GET p99 contradicts exact deadline count")
    return passed


class DeadlineCounts:
    """Track consecutive one-second misses with fixed memory over a long stream."""

    def __init__(self):
        self.seconds = self.gets = self.late = self.missed = self.streak = 0
        self.longest = self.start = self.worst_late = self.worst_second = 0

    def add(self, w):
        self.seconds += 1
        check(w["second"] == self.seconds, "nonconsecutive deadline windows")
        self.gets += w["gets"]
        self.late += w["late"]
        if not self.worst_second or w["late"] > self.worst_late:
            self.worst_late, self.worst_second = w["late"], self.seconds
        if meets_deadline(w["gets"], w["late"], w["p99_ns"], w["max_ns"]):
            self.streak = 0
        else:
            self.missed += 1
            self.streak += 1
            if self.streak > self.longest:
                self.longest, self.start = self.streak, self.seconds - self.streak + 1

    def summary(self, reads):
        check(self.gets == reads["samples"] > 0, "deadline sample count")
        met = meets_deadline(self.gets, self.late, reads["p99_ns"], reads["max_ns"])
        return dict(target_ns=TARGET_NS, meets_get_p99=met, gets=self.gets, late=self.late,
                    allowed_late=self.gets // 100, missed_seconds=self.missed,
                    longest_miss_seconds=self.longest, first_longest_start=self.start or None,
                    most_late_gets=self.worst_late, worst_second=self.worst_second)


def check_waits(rows, late_count):
    """Reconcile waits on prior replies with the late GET subset."""
    from reactor_report import LATE, validate_dispatch, validate_late
    wait, late = rows["DISPATCH"], rows["GET_LATE"]
    check(wait.keys() == {"after_get", "after_set", "blocked_ns", "other_ns"}
          and late.keys() == LATE | {"blocked", "blocked_ns"}, "wrong GET timing fields")
    gets = rows["GET"]["samples"]
    validate_dispatch(rows)
    validate_late(rows, gets)
    waited = wait["after_get"] + wait["after_set"]
    # Each counted wait consumes at least one nanosecond. On-time
    # replies have a strictly smaller total budget than the deadline.
    timely = waited - late["blocked"]
    timely_ns = wait["blocked_ns"] - late["blocked_ns"]
    check(late["blocked"] <= late_count and 0 <= timely <= gets - late_count
          and late["blocked"] <= late["blocked_ns"] <= late["dispatch_ns"]
          and bool(late["blocked_ns"]) == bool(late["blocked"])
          and timely <= timely_ns <= (TARGET_NS - 1)*timely
          and timely_ns <= rows["GET_SUM"]["dispatch_ns"] - late["dispatch_ns"],
          "invalid prior waits for late GETs")


def check_phase(row, index, begin, end, counts, maximum, rate):
    """Validate an aggregate histogram against all of its one-second windows."""
    check(set(row) == {"index", "gets", "sets", "late", "p99_ns", "set_p99_ns",
                       "rtt_p99_ns", "dispatch_p99_ns", "max_ns", "first_sent_ns",
                       "last_set_ns", "last_reply_ns"} and row["index"] == index
          and counts.seconds == end - begin and row["gets"] == counts.gets
          and row["late"] == counts.late and row["max_ns"] == maximum
          and row["sets"] == counts.seconds * rate - counts.gets
          and max(row["rtt_p99_ns"], row["dispatch_p99_ns"]) <= row["p99_ns"]
          and begin * 10**9 <= row["first_sent_ns"] < row["last_reply_ns"]
          and row["last_reply_ns"] >= end * 10**9 - (10**9 + rate - 1)//rate,
          "inconsistent phase totals")
    if index == 2:
        check(row["last_set_ns"] == row["sets"] == row["set_p99_ns"] == 0,
              "write in read-only interval")
    else:
        # The last block of twenty always contains three SETs.
        check(row["first_sent_ns"] < row["last_set_ns"] <= row["last_reply_ns"]
              and row["last_set_ns"] >= end*10**9 - (20*10**9 + rate - 1)//rate
              and row["set_p99_ns"] > 0, "missing mixed writes")
    return dict(row, deadlines=counts.summary(dict(row, samples=row["gets"])))


def latest(keys, operations):
    # For refusal-free logs, the last scheduled SET wins on each key's
    # one connection. Walk backwards only until every key has a winner.
    versions = array("Q", [0]) * keys
    missing = keys
    for block in range(operations // 20 - 1, -1, -1):
        for offset in (0, 7, 14):
            slot = block * 20 + (offset - block) % 20
            i = key_id(slot, keys)
            if not versions[i]:
                versions[i] = slot + 1
                missing -= 1
        if not missing:
            break
    return versions


def fields(parts):
    row = {}
    for part in parts:
        name, raw = part.split("=")
        check(name not in row and raw.isdecimal(), "duplicate or invalid counter")
        row[name] = int(raw)
    return row


def check_send_policy(p):
    # Preparation is a prerequisite for due sends. Report malformed
    # preparation even when both policies appear in the same header.
    if "prepare_depth" in p:
        check(p["prepare_depth"] == 16 and p.get("live_format", 0) >= 2, "invalid value preparation plan")
    check(("owner_lanes" in p) == (p.get("live_format") == 5), "missing or unexpected owner lanes")
    if "owner_lanes" in p:
        check(p["owner_lanes"] == 1 and "owner_window" in p and 2 <= p["preload_owners"] <= 25
              and p["clients"] % (20 * p["preload_owners"]) == 0, "invalid owner lane plan")
    if "owner_window" in p:
        check(p.get("live_format") in (2, 3, 5) and 1 <= p["owner_window"] <= min(p["clients"], 256)
              and "owner_sockets" not in p and "due_sends" not in p, "invalid owner window plan")
    if "due_sends" in p:
        check(p["due_sends"] == 2 and p["poll_workers"] == 2 and p["clients"] == 20
              and "prepare_depth" in p and p.get("live_format") in (2, 4)
              and "owner_sockets" not in p, "invalid send priority plan")
    if "poll_policy" in p:
        check(1 <= p["poll_policy"] <= len(POLL_POLICIES) and p["poll_workers"] == 2
              and p["clients"] == 20 and "prepare_depth" in p and p.get("live_format") in (2, 4)
              and not {"owner_sockets", "owner_window", "due_sends", "capture_first"}.intersection(p),
              "invalid poll policy plan")


def poll_summary(policy, counters, offered):
    mode = POLL_POLICIES[policy - 1]
    names = ("cpu_ns", "wall_ns", "attempts", "want_read", "want_write", "idle_waits", "reply_waits",
             "ready", "timeouts", "interrupts", "wait_ns", "max_wait_ns", "late_wakes", "max_late_ns")
    check(set(counters) == {f"{name}{i}" for name in names for i in range(2)}, "invalid poll policy fields")
    workers = []
    for i in range(2):
        w = {name: counters[f"{name}{i}"] for name in names}
        retries = w["want_read"] + w["want_write"]
        waits = w["idle_waits"] + w["reply_waits"]
        # Both workers own half the commands, with at least one transfer per direction.
        check(w["cpu_ns"] and w["wall_ns"] and w["attempts"] >= offered + retries
              and w["ready"] <= w["reply_waits"] <= retries
              and waits == w["ready"] + w["timeouts"] + w["interrupts"]
              and (not w["idle_waits"] or mode in ("idle", "both"))
              and (not w["reply_waits"] or mode in ("replies", "both"))
              and w["wall_ns"] >= w["wait_ns"] >= w["max_wait_ns"] >= w["max_late_ns"]
              and bool(waits) == bool(w["wait_ns"]) and w["wait_ns"] <= waits * w["max_wait_ns"]
              and w["late_wakes"] <= waits
              and bool(w["late_wakes"]) == bool(w["max_late_ns"]), "invalid poll policy counters")
        workers.append(w)
    return dict(mode=mode, workers=workers)


def owner_admission(plan, rows):
    counters = rows.pop("OWNER_WINDOW")
    limit = plan["owner_window"]
    owners = []
    fields = ("commands", "sets", "peak", "deferred", "wait_ns")
    check(set(counters) == {f"{k}{i}" for i in range(plan["preload_owners"]) for k in fields},
          "unexpected owner window counters")
    for i in range(plan["preload_owners"]):
        o = {k: counters[f"{k}{i}"] for k in fields}
        check(max(o["sets"], o["deferred"], o["peak"]) <= o["commands"]
              and bool(o["commands"]) == bool(o["peak"]) and o["peak"] <= limit
              and (not o["wait_ns"] or o["deferred"]), "invalid owner admission")
        if "owner_lanes" in plan:
            # One serial stream per socket. Even if the window is wider,
            # one owner cannot have more requests active than sockets.
            sockets = [j for j in range(plan["clients"]) if j // 20 % plan["preload_owners"] == i]
            gets, sets = (sum(rows["STREAM"][f"{op}{j}"] for j in sockets) for op in ("gets", "sets"))
            check(o["peak"] <= len(sockets) and o["commands"] == gets + sets and o["sets"] == sets,
                  "owner admissions disagree with partitioned sockets")
        owners.append(o)
    check(sum(o["commands"] for o in owners) == rows["LOAD"]["completed"] and
          sum(o["sets"] for o in owners) == rows["SET"]["samples"] and
          sum(o["wait_ns"] for o in owners) <= rows["GET_SUM"]["dispatch_ns"] + rows["SET_SUM"]["dispatch_ns"],
          "inconsistent owner admission totals")
    return dict(limit=limit, owners=owners)


def waiting_get_bound(window):
    """Minimum simultaneous unsent GETs implied by this arrival cohort."""
    delay = window["blocked_ns"] + window["other_ns"]
    longest = window["max_ns"]
    check(delay <= window["gets"] * longest, "impossible GET dispatch time")
    # For requests scheduled within one second, every wait before
    # dispatch ends by that second's end plus the maximum GET latency.
    # The integral of the number waiting equals their summed delays.
    span = 10**9 + longest
    return (delay + span - 1) // span


def split_live(plan, rows, ledger, schedule):
    """Reconcile worker ACK counts with the reporter's last completed original rounds."""
    from live_schedule import writes
    sockets = plan["clients"]
    groups = sockets // 20
    rounds = plan["rate"] * plan["seconds"] // 20
    totals = [0] * 20
    completed, acked, last = [], [], []
    expected = schedule.split_counts([writes(i % 20, ledger[f"r{i}"]) for i in range(sockets)])
    for i in range(sockets):
        group, lane = divmod(i, 20)
        # Worker totals c (completed), a (SETs by deadline) and w (all SETs)
        # must agree with the reporter's last original round r.
        c, a, w, r = (ledger.pop(f"{field}{i}") for field in ("c", "a", "w", "r"))
        gets, sets = (rows["STREAM"][f"{field}{i}"] for field in ("gets", "sets"))
        totals[lane] += gets + sets
        check(0 <= a <= c <= r <= rounds and bool(c) == bool(r) and c-a <= gets and
              gets + sets - c <= rounds - r and
              sets == w and (w, a) == expected[i], "invalid split live prefix")
        if r:
            slot = (r-1)*20 + lane
            writing = (r-1 + lane) % 20 in (0, 7, 14)
            ordinal = ((writes(lane, r)-1) % schedule.width if writing
                       else key_id(slot, plan["keys"]) // 20)
            check(schedule.group(lane, ordinal, groups) == group and (a if writing else c-a) > 0,
                  "wrong final socket in split live prefix")
        completed.append(c)
        acked.append(a)
        last.append(r)
    check(totals == [rounds] * 20 and sum(completed) == rows["LOAD"]["in_window"],
          "invalid split live completion totals")
    return dict(completed_per_socket=completed, sets_in_window_per_socket=acked,
                last_round_per_socket=last)


def version_width(k):
    """Value mix 1 assigns each aligned 128 IDs one large and 15 medium values."""
    group, slot = divmod(k, 128)
    bucket = slot ^ (group % 128)
    return 8192 if bucket == 0 else 512 if bucket < 16 else 128


def version_draw(rng,keys):
    draw = rng(32)
    if keys >= 1<<32:
        draw = (draw<<32) | rng(32)
    return draw


def verify_changes(f, versions, keys):
    """Require every changed key in ID order, without scanning the untouched space."""
    digest = hashlib.sha256(b"towerdb-sparse-acks-v1\0"+keys.to_bytes(8,"little"))
    ordered = sorted(versions)
    for base in range(0,len(ordered),128):
        line = f.readline(4096)
        group = ordered[base:base+128]
        parts = line.split()
        check(line.endswith("\n") and parts[:2] == ["CHANGES",str(base)] and
              len(parts) == 2+2*len(group),"invalid changed-key chunk")
        for i,k in enumerate(group):
            v = versions[k]
            check(parts[2*i+2]==str(k) and parts[2*i+3]==str(v),f"wrong changed entry at key {k}")
            digest.update(k.to_bytes(8,"little")+v.to_bytes(8,"little"))
    return digest


def check_version_window(w,second,gets,rate,backlog,rss,counts):
    check(w["second"] == second+1 and w["gets"] == gets and w["sets"] == rate-gets and
          not w["refused"] and w["backlog"] <= backlog+rate and w["peak_kib"] >= max(1,rss) and
          w["own_late"] <= w["late"] <= gets and w["late"]-w["own_late"] <= w["blocked_ns"] and
          bool(w["set_p99_ns"]) == (rate>gets) and bool(w["p99_ns"]) == bool(gets) and
          w["blocked_ns"]+w["other_ns"] <= gets*w["max_ns"] and
          max(w["dispatch_p99_ns"],w["rtt_p99_ns"]) <= w["p99_ns"] <= w["p999_ns"] <= w["max_ns"],
          "inconsistent versioned window")
    if gets:
        counts.add(w)
    else:
        check(not w["max_ns"], "latency without GETs")
        counts.seconds += 1
        counts.streak = 0


def verify_versions(f, p, client, deadlines, timing, wait_bounds, population_wait_ms, *, epoch=None, flow=None):
    """Replay dense histories or track only keys with acknowledged writes."""
    from cache_schedule import generator, payload
    from pcie_tail import bin_floor
    from reactor_report import validate_dispatch, validate_late

    keys, sockets, rate, duration = (p[k] for k in ("keys","clients","rate","seconds"))
    popular = p.get("hot_keys",0)
    pct = p.get("hot_percent",0)
    plan = dict(keys=keys,clients=sockets,rate=rate,seconds=duration,poll_workers=p["poll_workers"],
                value_bytes=8192,key_bytes=256,versioned=1,stream_slots=16384,capacity=1,windows=1)
    variable = "version_mix" in p
    sparse = "sparse_acks" in p
    index = 0
    if epoch is not None:
        index = epoch.index
        check(sparse and client is None and "watch_cpu" not in p and 0 <= index < 2**21
              and not epoch.changes, "invalid sparse epoch replay")
        plan.update(sparse_epoch=index)
    version_base = index * 4194304
    if flow is not None:
        check(sparse and client is None and epoch is None and p == flow.header(), "invalid continuous stream")
        plan.update(epoch_seconds=flow.plan.seconds)
        if flow.depth:
            plan.update(pipeline_depth=flow.depth)
    if sparse:
        check(variable and rate*plan.get("epoch_seconds",duration) <= 4194304, "invalid sparse schedule")
        plan.update(sparse_acks=1)
    if variable:
        owners = p.get("preload_owners",0)
        check(1 <= owners <= 64, "missing owner count for variable widths")
        plan.update(version_mix=1,max_value_bytes=plan.pop("value_bytes"),preload_owners=owners)
    if "watch_cpu" in p:
        check(sockets > 0 and rate%sockets == 0, "watch requires complete rounds")
        plan["watch_cpu"] = p["watch_cpu"]
    if popular:
        plan.update(hot_keys=popular,hot_percent=pct)
    check(p == plan and 1 <= p["poll_workers"] <= sockets <= min(64,keys) and
          keys <= (100_000_000_000 if sparse else 8388608 if variable else 4194304) and
          keys%sockets == popular%sockets == 0 and 0 <= popular < keys and
          (0 < pct < 100 if popular else not pct) and 1 <= rate <= 10**7 and
          1 <= duration <= 604800, "invalid version stream plan")
    offered = rate*duration
    if variable:
        widths = {n:dict(gets=0,sets=0) for n in (128,512,8192)}
    if index:
        check(f.readline()==f"RESUME base={version_base}\n", "wrong epoch base")
        preload = None
    elif variable:
        line = f.readline()
        check(line.startswith("PRELOAD ") and line.endswith("\n"), "missing conditional load")
        preload = fields(line.split()[1:])
        # Except for the final partial group per worker and owner, even
        # an all-8 KiB group holds at least seven pairs.
        check(set(preload) == {"groups","elapsed_ns"} and preload["elapsed_ns"] > 0 and
              (keys+31)//32 <= preload["groups"] <= min(keys,(keys+6*8*owners)//7), "invalid variable preload")
    versions = epoch.changes if epoch is not None else {} if sparse else array("Q",[0])*keys
    def version_at(k):
        if index and k not in versions:
            return epoch.before(k)
        return versions.get(k,0) if sparse else versions[k]
    seed = index*2048
    draws = [(generator(seed+42+i),generator(seed+1042+i)) for i in range(sockets)]
    counts = DeadlineCounts()
    hot = updated = maximum = blocked = other = own = peak = backlog = rss = over = 0
    for second in range(duration):
        name,*parts = f.readline().split() or [""]
        check(name == "WINDOW", "incomplete or refused version stream")
        w = fields(parts)
        if flow is not None and second % flow.plan.seconds == 0:
            interval = second // flow.plan.seconds
            flow.begin(interval)
            if interval:
                seed = interval*2048
                draws = [(generator(seed+42+i),generator(seed+1042+i)) for i in range(sockets)]
        start,end = second*rate,(second+1)*rate
        # Preserve the per-connection generators across non-divisible
        # second boundaries. A key can only be read or written by its lane.
        gets = 0
        for lane,(rng,cohort) in enumerate(draws):
            for j in range(start+(lane-start)%sockets,end,sockets):
                frequent = popular and cohort(32)%100 < pct
                base,width = (0,popular) if frequent else (popular,keys-popular)
                k = base+version_draw(rng,keys)%(width//sockets)*sockets+lane
                read = rng(32)%100 < 85
                if variable:
                    widths[version_width(k)]["gets" if read else "sets"] += 1
                if flow is not None:
                    flow.observe(lane,j%flow.plan.operations,k,read)
                if read:
                    gets += 1
                    hot += int(frequent)
                    if flow is None:
                        updated += version_at(k) != 0
                elif flow is None:
                    versions[k] = version_base+j+1
        check_version_window(w,second,gets,rate,backlog,rss,counts)
        rss,backlog = w["peak_kib"],w["backlog"]
        maximum,peak = max(maximum,w["max_ns"]),max(peak,backlog)
        blocked += w["blocked_ns"]
        other += w["other_ns"]
        own += w["own_late"]
        over += w["p99_ns"] >= TARGET_NS
        if flow is not None:
            flow.window(w)
            if (second+1)%flow.plan.seconds==0:
                flow.complete()

    # Consume the fixed summary format in order and check each bounded
    # ACK chunk as it arrives. Never keep one Python object per reply.
    rows = {"status":0}
    def take(name):
        tag,*parts = f.readline().split() or [""]
        check(tag == name, f"expected {name} in version stream")
        rows[tag] = fields(parts)
        return rows[tag]
    unblocked = take("UNBLOCKED")
    if "watch_cpu" in p:
        marker,_,raw = f.readline().partition(" ")
        check(marker == "WATCH","missing versioned progress log")
        watch = json.loads(raw)
    stream = take("STREAM")
    if flow is not None and flow.depth:
        pipeline = take("PIPELINE")
        outstanding,overlap = pipeline["peak"],pipeline["overlapped"]
        check(pipeline==dict(peak=outstanding,overlapped=overlap,refreshed=0) and
              1<=outstanding<=min(flow.depth,offered//sockets) and outstanding-1<=overlap<=offered-sockets and
              (outstanding==1)==(overlap==0), "invalid continuous pipeline")
    load = take("LOAD")
    dispatch = take("DISPATCH")
    reads = take("GET")
    take("GET_SUM")
    if flow is not None:
        history,digest = flow.finish(f)
    else:
        history = take("HISTORY")
        changed = len(versions) if sparse else keys-versions.count(0)
        check(history == dict(changed_keys=changed,updated_gets=updated),
              "wrong versioned read history")
    if flow is None and sparse:
        digest = verify_changes(f,versions,keys)
    elif flow is None:
        digest = hashlib.sha256()
        for base in range(0,keys,256):
            prefix,offset,*values = f.readline().split() or ["",""]
            check(prefix == "ACKS" and offset == str(base) and len(values) == min(256,keys-base),
                  "incorrect ACK chunk")
            for k,v in enumerate(values,base):
                check(v == str(versions[k]),f"wrong acknowledged version at key {k}")
                digest.update(versions[k].to_bytes(8,"little"))
    sets = take("SET")
    take("SET_SUM")
    take("CAPACITY")
    take("REFUSED")
    take("REFUSED_SUM")
    if popular:
        late = take("GET_LATE")
        validate_late(rows,counts.gets)
        check(late["rtt_only"]+late["both"] <= own, "prior wait cannot shorten reply time")
        for k,n in (("GET_HOT",hot),("GET_COLD",counts.gets-hot)):
            check(take(k)["samples"]==n, "incorrect hot set count")
            totals = take(k+"_SUM")
            check(totals["elapsed_ns"] == totals["dispatch_ns"]+totals["rtt_ns"],"hot set timing")
        check(all(rows["GET_HOT_SUM"][k]+rows["GET_COLD_SUM"][k]==v for k,v in rows["GET_SUM"].items())
              and sum(late[k] for k in ("dispatch_only","rtt_only","both","combined")) == counts.late,
              "inconsistent hot set or late totals")
    if variable:
        late_widths = take("WIDTH_LATE")
        check(set(late_widths)=={f"bytes_{n}" for n in widths} and
              sum(late_widths.values())==counts.late, "wrong per-size late counts")
        for n,hits in widths.items():
            h = take(f"GET_{n}")
            sums = take(f"GET_{n}_SUM")
            width_late = late_widths[f"bytes_{n}"]
            check(h.keys()==reads.keys() and h["samples"]==hits["gets"] and
                  h["p50_ns"]<=h["p99_ns"]<=h["p999_ns"]<=h["p9999_ns"]<=h["max_ns"] and
                  max(h["rtt_p99_ns"],h["dispatch_p99_ns"])<=h["p99_ns"] and
                  sums.keys()==rows["GET_SUM"].keys() and sums["elapsed_ns"]==sums["dispatch_ns"]+sums["rtt_ns"]
                  and width_late*TARGET_NS<=sums["elapsed_ns"]<=h["samples"]*h["max_ns"], "inconsistent width histogram")
            if h["samples"]:
                meets_deadline(h["samples"],width_late,h["p99_ns"],h["max_ns"])
            else:
                check(not width_late and not h["max_ns"], "latency without reads for width")
            hits.update(late=width_late,p99_ns=h["p99_ns"],p999_ns=h["p999_ns"],max_ns=h["max_ns"])
        check(all(sum(rows[f"GET_{n}_SUM"][k] for n in widths)==v for k,v in rows["GET_SUM"].items()) and
              max(h["max_ns"] for h in widths.values())==maximum, "wrong per-size GET totals")
    check(not f.readline(), "trailing version stream data")
    check_replies(rows,{},counts.gets,counts.gets,offered)
    validate_dispatch(rows)
    waited = dispatch["after_get"]+dispatch["after_set"]
    check(0 < stream["peak_per_lane"] <= p["stream_slots"] and
          load["in_window"]+backlog == offered and maximum == reads["max_ns"] and
          dispatch["blocked_ns"] == blocked and dispatch["other_ns"] == other and
          counts.late-own <= waited <= blocked and
          unblocked["samples"] == counts.gets and unblocked["late"] == own and
          unblocked["sum_ns"]+blocked == rows["GET_SUM"]["elapsed_ns"] and
          own*TARGET_NS <= unblocked["sum_ns"] <=
          own*unblocked["max_ns"]+(counts.gets-own)*(TARGET_NS-1) and
          reads["rtt_p99_ns"] <= unblocked["p99_ns"] <= reads["p99_ns"] and
          unblocked["p99_ns"] <= unblocked["max_ns"] <= maximum, "versioned stream totals")
    meets_deadline(counts.gets,own,unblocked["p99_ns"],unblocked["max_ns"])
    # Old records contain just the first five counters. Keep those
    # readable and require any new breakdown to be complete.
    base_fields = {"samples","late","p99_ns","max_ns","sum_ns"}
    categories = ("dispatch_only","rtt_only","both","combined")
    residual = {k:v for k,v in unblocked.items() if k not in base_fields}
    if residual:
        check(set(residual) == {*categories,"dispatch_ns","rtt_ns"} and
              sum(residual[k] for k in categories) == own, "invalid residual GET counts")
        validate_late(dict(GET_LATE=residual, GET_SUM=dict(dispatch_ns=other,
                           rtt_ns=rows["GET_SUM"]["rtt_ns"],elapsed_ns=unblocked["sum_ns"])),counts.gets)
        if popular:
            check(residual["rtt_only"]+residual["both"] == late["rtt_only"]+late["both"] and
                  residual["both"] <= late["both"] and residual["dispatch_only"] <= late["dispatch_only"] and
                  all(residual[k] <= late[k] for k in ("dispatch_ns","rtt_ns")),
                  "prior wait changed reply latency")
    exact = counts.summary(reads)
    result = dict(commands=offered,seconds=duration,late_gets=counts.late,over_budget_seconds=over,
                  peak_backlog=peak,client_peak_kib=rss,digest=digest.hexdigest(),checked=0,
                  get_p99_ns=reads["p99_ns"],get_p999_ns=reads["p999_ns"],history=history,
                  peak_per_lane=stream["peak_per_lane"])
    if variable:
        result.update(version_mix=1,preload=preload,widths=widths)
    if sparse:
        result["sparse_acks"] = 1
    if flow is not None and flow.depth:
        result["pipeline"] = pipeline
    if "watch_cpu" in p:
        from version_watch import verify_chains
        result["watch"] = verify_chains(p,watch,rows,counts.late)
    if deadlines:
        result["deadlines"] = dict(**exact,set_p99_ns=sets["p99_ns"],final_backlog=backlog,drain_ns=load["drain_ns"])
    if timing:
        result["timing"] = dict(**dispatch,dispatch_p99_ns=reads["dispatch_p99_ns"],
                                rtt_p99_ns=reads["rtt_p99_ns"],dispatch_ns=blocked+other)
    if wait_bounds:
        result["no_prior_wait"] = dict(p99_lower_ns=bin_floor(unblocked["p99_ns"]),
                                       p99_upper_ns=unblocked["p99_ns"],late_lower=own,late_upper=own)
        if residual:
            result["no_prior_wait"]["late_gets"] = residual
    if client is not None:
        from recovery_reads import check_population, scan
        check(client.info().get("durability") == "durable","expected durable acknowledgments")
        ids = (i.to_bytes(8,"little")+bytes(range(248)) for i in range(keys))
        for k,got in enumerate(scan(client,ids)):
            version = version_at(k)
            expected = payload(k,version)
            if variable:
                expected = expected[:version_width(k)]
            check(got == expected,f"recovery mismatch key={k} version={version}")
            result["checked"] += 1
        check(result["checked"] == keys,"short recovery scan")
        if population_wait_ms is not None:
            check_population(client,keys,keys,population_wait_ms)
            result.update(persistent=keys,expired=0)
    return result


def verify(path, client=None, *, deadlines=False, timing=False, wait_bounds=False, population_wait_ms=None):
    if population_wait_ms is not None:
        check(client is not None and population_wait_ms >= 0, "exact population needs an online check")
    # No refusal is acceptable in a qualification run. The operating
    # procedure separately requires checking the client's exit code.
    rows = {"status": 0}
    counts = DeadlineCounts()
    windows = []
    seconds = rss = backlog = peak_backlog = over = blocked = other = maximum = 0
    waiting = 0
    waiting_second = None
    with path.open(encoding="ascii") as f:
        p = fields(f.readline().split())
        if "versioned" in p:
            return verify_versions(f,p,client,deadlines,timing,wait_bounds,population_wait_ms)
        check_send_policy(p)
        rate, keys, duration = p["rate"], p["keys"], p["seconds"]
        live = "live_format" in p
        split = p["clients"] > 20 and p["clients"] in (SOCKET_COUNTS if live else (40, 60))
        read_seconds = p.get("read_seconds", 0)
        check(("read_seconds" in p) == (p.get("live_format") == 4) == bool(read_seconds),
              "missing or unexpected read interval")
        capture = "capture_first" in p
        check(capture == ("capture_last" in p), "incomplete capture plan")
        check("capture_cpu" not in p or (capture and p["capture_cpu"] in (1, 2)), "invalid CPU capture")
        check("capture_stages" not in p or (capture and p["capture_stages"] == 1),
              "invalid stage capture")
        if capture:
            from live_capture import LIMIT, replay
            check(read_seconds and 1 <= p["capture_first"] <= p["capture_last"] <= duration
                  and (p["capture_last"] - p["capture_first"] + 1) * rate <= LIMIT,
                  "invalid capture window")
        if read_seconds:
            check(not (split or wait_bounds or "owner_sockets" in p) and
                  read_seconds < duration and (duration - read_seconds) % 2 == 0,
                  "invalid read interval")
            half = (duration - read_seconds) // 2
            boundaries = (0, half, half + read_seconds, duration)
            phases = []
            part = DeadlineCounts()
            part_max = 0
        if live:
            check(client is None, "use live_churn.py verify with the capacity journal")
            check((p["live_format"] in (3, 5) if split else p["live_format"] in (1, 2, 4))
                  and "mixed_records" not in p and not (split and "owner_sockets" in p)
                  and "watch_cpu" not in p and p.get("verify_preload") == 1
                  and 0 <= p["live_first"] <= 100_000_000_000 - keys, "invalid live plan")
        else:
            check(p["mixed_records"] == 1 and "live_first" not in p, "invalid mixed plan")
        check((split and p.get("key_lanes") == 20 and keys >= p["clients"] and "watch_cpu" not in p)
              or (p["clients"] == 20 and "key_lanes" not in p), "invalid key routing")
        check(p["stream_slots"] == 16384 and 1 <= p["poll_workers"] <= 20
              and p["capacity"] == p["windows"] == 1
              and 20 <= keys == p["write_keys"] <= (100_000_000_000 if live else 4194304) and keys % 20 == 0
              and p["max_key_bytes"] == (8 if live else 256) and p["max_value_bytes"] == 8192
              and 1 <= duration <= 604800 and 20 <= rate <= 10000000 and rate % 20 == 0
              and 0 <= p["churn_ms"] <= 60000, "invalid streaming plan")
        offered = duration * rate
        mixed = offered - read_seconds * rate
        expected_gets = offered - mixed // 20 * 3
        check("paired_pttl" not in p or (live and p["paired_pttl"] == 1), "invalid paired preload")
        check("prepare_only" not in p and
              ("verify_preload" not in p or (p["verify_preload"] == 1 and "preload_owners" in p)),
              "invalid preload mode")
        if "preload_owners" in p:
            line = f.readline()
            check(line.startswith("PRELOAD ") and line.endswith("\n"), "missing grouped preload")
            preload = fields(line.split()[1:])
            owners = p["preload_owners"]
            check(1 <= owners <= 64 and set(preload) == {"groups", "elapsed_ns"}
                  and preload["elapsed_ns"] > 0 and
                  (keys + 6) // 7 <= preload["groups"] <= min(keys, (keys + 6 * 8 * owners) // 7),
                  "invalid preload totals")
        announced = False
        for line in f:
            check(line.endswith("\n"), "truncated record")
            name, *parts = line.split()
            if name == "SCHEDULE_NS":
                check((not live or read_seconds) and p.get("verify_preload") and not announced and not seconds and len(parts) == 1 and
                      parts[0].isdecimal() and int(parts[0]) > 0, "invalid origin")
                announced = True
                start_ns = int(parts[0])
                continue
            if name == "PHASE":
                check(read_seconds and len(phases) < 3 and seconds == boundaries[len(phases)+1],
                      "misplaced phase result")
                i = len(phases)
                phases.append(check_phase(fields(parts), i+1, boundaries[i], boundaries[i+1],
                                          part, part_max, rate))
                part = DeadlineCounts()
                part_max = 0
                continue
            check(name != "REFUSED_SLOT", "storage refusal in qualification run")
            if name == "WINDOW":
                w = fields(parts)
                seconds += 1
                reads_only = read_seconds and half < seconds <= half + read_seconds
                sets = 0 if reads_only else rate * 3 // 20
                check(seconds == w["second"] <= duration and
                      w["gets"] == rate - sets and w["sets"] == sets and
                      not w["refused"] and
                      w["peak_kib"] >= max(1, rss) and w["backlog"] <= backlog + rate and
                      max(w["dispatch_p99_ns"], w["rtt_p99_ns"]) <= w["p99_ns"] and
                      bool(w["set_p99_ns"]) == bool(sets) and
                      0 < w["p99_ns"] <= w["p999_ns"] <= w["max_ns"], "invalid window")
                backlog, rss = w["backlog"], w["peak_kib"]
                peak_backlog = max(peak_backlog, backlog)
                if timing:
                    bound = waiting_get_bound(w)
                    if bound > waiting:
                        waiting, waiting_second = bound, seconds
                maximum = max(maximum, w["max_ns"])
                counts.add(w)
                if read_seconds:
                    check(announced and len(phases) < 3 and seconds <= boundaries[len(phases)+1],
                          "missing start or phase result")
                    part.add(dict(w, second=seconds - boundaries[len(phases)]))
                    part_max = max(part_max, w["max_ns"])
                if wait_bounds or (capture and p["capture_first"] <= seconds <= p["capture_last"]):
                    windows.append(w)
                blocked += w["blocked_ns"]
                other += w["other_ns"]
                over += w["p99_ns"] >= TARGET_NS
                continue
            check(seconds == duration and name not in rows, "incomplete windows or duplicate summary")
            if name == "WATCH":
                rows[name] = json.loads(" ".join(parts))
            elif name == "VERSIONS":
                check(not live and len(parts) == keys, "wrong ledger size")
                versions = latest(keys, offered)
                digest = hashlib.sha256()
                for i, v in enumerate(versions):
                    check(parts[i] == f"k{i}={v}", f"wrong final version for key {i}")
                    digest.update(v.to_bytes(8, "little"))
                rows[name] = digest.hexdigest()
            else:
                rows[name] = fields(parts)

    check(seconds == duration, f"incomplete stream ({seconds} of {duration} windows)")
    if live:
        check("LIVE" in rows, "missing final live ledger")
        from live_schedule import Versions
        schedule = Versions.from_header(p, mixed)
        ledger = rows.pop("LIVE")
        seed = [ledger.pop(f"seed{i}") for i in range(4)]
        if split:
            socket_prefixes = split_live(p, rows, ledger, schedule)
        elif p["live_format"] in (2, 4):
            completed = [ledger.pop(f"c{i}") for i in range(20)]
            check(max(completed) <= offered // 20 and sum(completed) == rows["LOAD"]["in_window"],
                  "invalid live completion prefixes")
        check("VERSIONS" not in rows and all(0 <= v < 1 << 64 for v in seed)
              and ledger == ({} if split else {f"w{i}": n for i, n in enumerate(schedule.counts)})
              and rows["GET_8192"]["samples"] == expected_gets, "invalid live totals")
        live_plan = dict(first=p["live_first"], count=keys, owners=p["preload_owners"],
                         ttl_ms=p["churn_ms"], commands=mixed, format=p["live_format"],
                         seed_sha256=b"".join(v.to_bytes(8, "little") for v in seed).hex())
        if "paired_pttl" in p:
            live_plan["paired_pttl"] = True
        if read_seconds:
            check(announced and len(phases) == 3
                  and max(0, max(q["last_reply_ns"] for q in phases) - duration*10**9)
                  == rows["LOAD"]["drain_ns"], "incomplete phase results")
            live_plan.update(read_seconds=read_seconds, rate=rate)
        if split:
            live_plan["sockets"] = p["clients"]
        rows["VERSIONS"] = hashlib.sha256(json.dumps(live_plan, sort_keys=True).encode()).hexdigest()
    check("report_cpu" not in p or "watch_cpu" in p, "reporter without clock observer")
    if "watch_cpu" in p:
        check("WATCH" in rows, "missing watch data")
        verify_watch(p, rows.pop("WATCH"), rows)
    route = None
    if "owner_sockets" in p or "sockets" in p:
        from socket_routing import routing
        check("owner_sockets" in p and "ROUTES" in rows, "incomplete owner socket stream")
        route = routing(p, rows.pop("ROUTES"))
    # Preparation changes client execution only. Keep these counters out
    # of the logical mutation digest so matched controls can share a seed.
    preparation = None
    check(("prepare_depth" in p) == ("PREPARED" in rows), "missing value preparation evidence")
    if "prepare_depth" in p:
        stats = rows.pop("PREPARED")
        check(set(stats) == {"total", "deferred", "overdue"}
              and stats["total"] == offered and 0 <= stats["overdue"] <= stats["deferred"] <= offered,
              "invalid value preparation totals")
        preparation = dict(depth=p["prepare_depth"], **stats)
    check(capture == ("CAPTURE" in rows), "missing or unexpected capture")
    if capture:
        capture_result, capture_timing = replay(path, p, rows.pop("CAPTURE"), windows, preparation,
                                                TARGET_NS, rows["GET_LATE"])
    check(("owner_window" in p) == ("OWNER_WINDOW" in rows), "missing owner window evidence")
    if "owner_window" in p:
        admission = owner_admission(p, rows)
    check(("due_sends" in p) == ("DUE_SENDS" in rows), "missing or unexpected send priority")
    check(("poll_policy" in p) == ("POLL_POLICY" in rows), "missing or unexpected poll policy")
    if "poll_policy" in p:
        polling = poll_summary(p["poll_policy"], rows.pop("POLL_POLICY"), offered)
    if "due_sends" in p:
        from live_schedule import writes
        priority = rows.pop("DUE_SENDS")
        names = ("turns", "doubles", "gets", "sets")
        check(set(priority) == {f"{name}{i}" for name in names for i in range(2)},
              "invalid send priority fields")
        for i in range(2):
            turns, doubles, gets, sets = (priority[f"{name}{i}"] for name in names)
            possible = sum(writes(lane, mixed // 20) for lane in range(i, 20, 2))
            check(0 <= doubles <= turns and 0 <= sets <= possible and 0 <= gets <= offered // 2 - possible
                  and turns + doubles == gets + sets, "invalid send priority counts")
    pinned = None
    check(("pin_workers" in p) == ("PINNED" in rows), "missing worker CPU evidence")
    if "pin_workers" in p:
        assignment = rows.pop("PINNED")
        names = [f"poll{i}" for i in range(p["poll_workers"])] + ["reporter"]
        check(live and p["pin_workers"] == 1
              and assignment.keys() == set(names) | ({"producer"} if preparation else set()),
              "invalid worker CPU fields")
        pinned = [assignment[k] for k in names]
        check(pinned == sorted(set(pinned)) and (not preparation or assignment["producer"] == pinned[-1]),
              "wrong worker CPU assignment")
    groups = {"GET", "SET", "REFUSED", "GET_HIT", "GET_MISS", "GET_1024", "GET_4096", "GET_8192"}
    check(set(rows) == groups | {k + "_SUM" for k in groups} |
          {"STREAM", "LOAD", "DISPATCH", "CAPACITY", "GET_LATE", "REFUSED_SLOTS",
           "VERSIONS", "CHURN", "status"}, "missing or unexpected summaries")
    for label in groups:
        g, totals = rows[label], rows[label + "_SUM"]
        check(set(g) == {"samples", "dispatch_p99_ns", "rtt_p99_ns", "p50_ns", "p99_ns",
                         "p999_ns", "p9999_ns", "max_ns"} and
              set(totals) == {"elapsed_ns", "dispatch_ns", "rtt_ns"} and
              totals["dispatch_ns"] + totals["rtt_ns"] == totals["elapsed_ns"] and
              totals["elapsed_ns"] <= g["samples"] * g["max_ns"] and
              g["p50_ns"] <= g["p99_ns"] <= g["p999_ns"] <= g["p9999_ns"] <= g["max_ns"] and
              max(g["dispatch_p99_ns"], g["rtt_p99_ns"]) <= g["p99_ns"], "invalid latency summary")
    check_replies(rows, {}, rows["GET"]["samples"], expected_gets, offered)
    check(not rows["REFUSED_SLOTS"] and not rows["CAPACITY"]["refused"] and
          1 <= rows["STREAM"]["peak_per_lane"] <= p["stream_slots"] and
          backlog + rows["LOAD"]["in_window"] == offered and
          maximum == rows["GET"]["max_ns"] and
          (blocked, other) == (rows["DISPATCH"]["blocked_ns"], rows["DISPATCH"]["other_ns"]) and
          counts.late == sum(rows["GET_LATE"][k] for k in ("both", "dispatch_only", "rtt_only", "combined")),
          "window totals")
    counters = rows["STREAM"]
    expected = {"peak_per_lane"}
    if split:
        for label in ("gets", "sets"):
            fields_for_type = [f"{label}{i}" for i in range(p["clients"])]
            expected.update(fields_for_type)
            check(sum(counters[k] for k in fields_for_type) == rows[label[:-1].upper()]["samples"],
                  "socket totals")
    check(set(counters) == expected, "unexpected socket counters")
    churn = rows["CHURN"]
    check(churn["ttl_writes"] == (3 * ((mixed // 20 + 15) // 16) if p["churn_ms"] else 0) and
          rows["GET_MISS"]["samples"] <= churn["ttl_reads"] <= churn["updated_reads"] <= rows["GET"]["samples"]
          and churn["uncertain"] <= churn["ttl_reads"] and (p["churn_ms"] or not churn["ttl_reads"]),
          "timed write or read count")
    for parts in (("GET_HIT", "GET_MISS"), ("GET_1024", "GET_4096", "GET_8192")):
        check(sum(rows[k]["samples"] for k in parts) == rows["GET"]["samples"] and
              all(sum(rows[k + "_SUM"][field] for k in parts) == expected
                  for field, expected in rows["GET_SUM"].items()), "read totals")
    result = dict(commands=offered, seconds=duration, over_budget_seconds=over, late_gets=counts.late,
                  peak_backlog=peak_backlog, client_peak_kib=rss, digest=rows["VERSIONS"],
                  get_p99_ns=rows["GET"]["p99_ns"], get_p999_ns=rows["GET"]["p999_ns"],
                  checked=0)
    if capture:
        result["capture"] = capture_result
        if "capture_stages" in p:
            result["capture_stages"] = True
    if "owner_window" in p:
        result["owner_window"] = admission
    if pinned:
        result["pinned_cpus"] = pinned
    if "due_sends" in p:
        result["due_sends"] = priority
    if "poll_policy" in p:
        result["poll_policy"] = polling
        if not read_seconds:
            check_waits(rows, counts.late)
    if preparation:
        result["preparation"] = preparation
    if route:
        result["routing"] = route
    if live:
        result["live"] = live_plan
        if split:
            result.update(socket_prefixes)
        elif read_seconds:
            # A prefix can end before, during, or after the read-only
            # period. Only mixed rounds contribute to the version ledger.
            first, pause = half * rate // 20, read_seconds * rate // 20
            result["completed_per_lane"] = [n - min(pause, max(0, n-first)) for n in completed]
            check_waits(rows, counts.late)
            result.update(phases=phases, start_ns=start_ns)
        elif p["live_format"] == 2:
            # Timing varies between runs of the same schedule. Keep it
            # separate from the digest of the recovery plan.
            result["completed_per_lane"] = completed
    exact = counts.summary(rows["GET"])
    if deadlines:
        result["deadlines"] = dict(**exact, set_p99_ns=rows["SET"]["p99_ns"],
                                   final_backlog=backlog, drain_ns=rows["LOAD"]["drain_ns"])
    if wait_bounds:
        from pcie_wait import no_prior_wait
        result["no_prior_wait"] = no_prior_wait(dict(rows, plan=p, windows=windows))
    if timing:
        # Count scheduled requests until verified reply, including the
        # backlog that drains after the final scheduled arrival window.
        elapsed = rows["GET_SUM"]["elapsed_ns"] + rows["SET_SUM"]["elapsed_ns"]
        interval = duration * 10**9 + rows["LOAD"]["drain_ns"]
        check(elapsed <= interval * offered, "impossible total request time")
        result["timing"] = dict(mean_unfinished=elapsed / interval,
                                peak_unfinished_lower_bound=max(peak_backlog, waiting,
                                                                (elapsed + interval - 1) // interval),
                                peak_waiting_gets_lower_bound=waiting,
                                waiting_arrival_second=waiting_second,
                                dispatch_p99_ns=rows["GET"]["dispatch_p99_ns"],
                                rtt_p99_ns=rows["GET"]["rtt_p99_ns"],
                                dispatch_ns=rows["GET_SUM"]["dispatch_ns"],
                                **rows["DISPATCH"])
        if read_seconds:
            result["timing"]["late_gets"] = rows["GET_LATE"]
        if capture:
            result["timing"]["capture"] = capture_timing
    if client is not None:
        check(client.info().get("durability") == "durable", "expected durable acknowledgments")
        # No writes may race the check. Wait out even the last timed SET.
        if p["churn_ms"]:
            time.sleep(p["churn_ms"] / 1000 + .01)
        from recovery_reads import check_population, scan
        present = 0
        for i, got in enumerate(scan(client, (key(i) for i in range(keys)))):
            v = versions[i]
            expected = None if p["churn_ms"] and expires(v) else value(i, v)
            check(got == expected, f"recovery mismatch key={i} version={v}")
            result["checked"] += 1
            present += got is not None
        if population_wait_ms is not None:
            check_population(client, present, keys, population_wait_ms)
            result["persistent"] = present
            result["expired"] = keys-present
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("log", type=Path)
    cli.add_argument("--deadlines", action="store_true", help="report exact 250 us GET counts and consecutive misses")
    cli.add_argument("--timing", action="store_true", help="include GET dispatch, prior reply and round-trip timing")
    cli.add_argument("--wait-bounds", action="store_true",
                     help="bound GET p99 and misses after subtracting previous reply waits")
    args = cli.parse_args()
    try:
        print(json.dumps(verify(args.log, deadlines=args.deadlines, timing=args.timing,
                                wait_bounds=args.wait_bounds), sort_keys=True))
    except (OSError, KeyError, ValueError) as error:
        sys.exit(f"stream verification failed: {error}")
