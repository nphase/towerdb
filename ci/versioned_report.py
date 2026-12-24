# SPDX-License-Identifier: BUSL-1.1
"""Join full-width traffic by socket and sequence, never by wall time."""
import argparse
from array import array
from collections import Counter
from hashlib import sha256
import json
import mmap
from pathlib import Path
import struct
import sys

from compact_report import check, table
from onset_report import FLOOR, LANES, RATE, SECOND, SECONDS, STEP, STRIDE, TARGET, THRESHOLD, schedule
from pcie_trace import durations
from protect_report import read, validate
from read_timing import Coverage
from versioned_pair import order

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/versioned-pair"
ROW = struct.Struct("<25Q")
EXPERIMENTS = ("no_read", "no_publish", "no_server", "no_gap", "short_cap", "long_cap", "floor_only",
               "no_inbox", "no_queue", "no_commit_wait")
PATHS = ("cached", "issued", "inline", "set")


def index(raw, count):
    check(len(raw) == count*ROW.size, "wrong binary size")
    offsets = array("i", [-1])*count
    intervals = [[] for _ in range(4)]
    for i, row in enumerate(ROW.iter_unpack(raw)):
        lane, seq = row[:2]
        j = LANES*seq + lane-1
        check(1 <= lane <= LANES and j < count and offsets[j] == -1 and row[-1] == 1 and row[4] < 4,
              "missing, duplicate or incomplete server exchange")
        offsets[j] = i*ROW.size
        if row[2] == 2:
            intervals[row[4]].append((row[7],row[11]))
    # Grouped writers can mark the same publication. Count its union once.
    return offsets, [Coverage(items) for items in intervals]


def wait_parts(row, coverage):
    start = row[16] or row[5]
    inbox, queue = start-row[5], row[6]-start
    active = sum(b-a for a,b in coverage.within(start,row[6]))
    check(0 <= active <= queue and inbox >= 0, "queue coverage")
    return inbox, queue, active


def path(row, j, get, owner):
    check(row[:3] == (1+j%LANES, j//LANES, 1 if get else 2) and row[3] < 4 and
          row[4] == owner and row[-1] == 1, "bad route or incomplete exchange")
    durations(row[:19])  # Includes both write barriers, probes and forwarding.
    code = row[23]
    if not get:
        check(code == row[22] == 0, "unexpected expiration on SET")
        return "set"
    check(row[6] <= row[19] <= row[20] <= (row[7] or row[11]) and row[21] and
          row[22] == 0 and code in (2,4) and not (code == 4 and row[7]), "unexpected GET decision")
    return "issued" if row[7] else "cached" if code == 2 else "inline"


def split(slot, previous, stamps, row, step=STEP):
    due, sent, finish, gap_end, gap, written, first, checks = stamps
    ready = max(due, previous)
    check(due == slot*step and ready <= sent <= written <= first <= finish and
          sent <= gap_end-gap <= gap_end <= finish and checks > 0, "bad client stamps")
    # The socket owner has a result before the first reply byte. The final
    # write return marker can occur after that byte is visible to the client.
    body = (row[18] or row[11])-row[5]
    server = row[12]-row[5]
    reply = finish-sent
    # Conservative residual on the observed durations. Remove the *whole*
    # server, write, last part of verification and one longest gap. Double
    # subtraction of overlaps can only shrink this floor.
    remaining = max(0, first-written-server-gap)
    return ready-due, sent-ready, reply, body, server, remaining


def costs(other, reply, read_ns, publish, server, gap, remaining, inbox=0, queue=0, active=0):
    cost = other+reply
    return (cost-min(reply, read_ns), cost-min(reply, publish), cost-min(reply, server),
            cost-gap, other+min(reply, STRIDE) if reply < THRESHOLD else cost,
            other+min(reply, STRIDE) if reply >= THRESHOLD else cost, remaining,
            cost-min(reply,inbox), cost-min(reply,queue), cost-min(reply,active))


def record(c, path_id, row, stamps, parts, waiting):
    wait, other, reply, body, server, remaining = parts
    inbox, queue, active = waiting
    _, sent, finish, _, gap, written, first, checks = stamps
    c["count"] += 1
    c["wait"] += wait
    c["other"] += other
    c["reply"] += reply
    c["write"] += written-sent
    c["first"] += first-written
    c["tail"] += finish-first
    c["single"] += first == finish
    c["queue"] += row[6]-row[5]
    c["inbox"] += inbox
    c["queued"] += queue
    c["active"] += active
    c["owner"] += row[11]-row[6]
    c["back"] += (row[18] or row[11])-row[11]
    c["send"] += server-body
    c["ahead"] += server > reply
    c["clock"] += body > first-sent
    c["gap"] += gap
    c["floor"] += remaining
    c["checks"] += checks
    c["late"] += wait+other+reply >= TARGET
    c["long"] += wait+other+reply >= FLOOR
    c["prior"] += wait >= FLOOR
    c["free"] += not wait
    c["rtt_late"] += reply >= TARGET
    c["rtt_tight"] += reply >= TARGET and gap < 50000
    c["rtt_gap"] += reply >= TARGET and gap >= TARGET
    if TARGET <= reply < THRESHOLD:
        c["short"] += 1
        c["short_free"] += not wait
        c["short_body"] += body >= TARGET
        c["short_read"] += path_id == "issued" and row[8]-row[7] >= TARGET
        c["short_pub"] += path_id == "set" and row[11]-row[7] >= TARGET
        c["short_queue"] += row[6]-row[5] >= TARGET
        c["short_inbox"] += inbox >= TARGET
        c["short_queued"] += queue >= TARGET
        c["short_active"] += active >= TARGET
        c["short_other"] += queue-active >= TARGET
        c["short_local"] += queue >= TARGET and row[3] == row[4]
        c["short_commit_ns"] += active
        c["short_queue_ns"] += queue
        c["short_send"] += server-body >= TARGET
        c["short_gap"] += gap >= TARGET
        c["short_floor"] += remaining >= TARGET
        c["short_floor_free"] += remaining >= TARGET and not wait
        c["short_floor_tight"] += remaining >= TARGET and gap < 50000
        c["short_floor_checks"] += remaining >= TARGET and checks >= 10


def aggregate(raw, lines, log, rate, *, observer=None):
    count = rate*SECONDS
    offsets, publications = index(raw,count)
    if observer is not None:
        observer.begin(raw, publications)
    ops, owners = schedule()
    assigned = [-1]*LANES
    previous, last_ready = [0]*LANES, [0]*LANES
    prior_get = [False]*LANES
    clocks = [[0]*len(EXPERIMENTS) for _ in range(LANES)]
    counts = [Counter() for _ in range(4)]
    windows = [dict(paths={k: Counter() for k in PATHS}, replay=Counter()) for _ in range(SECONDS)]
    examples = {}
    j = 0
    for line in lines:
        if not line.startswith(b"CLIENT "):
            log.write(line)
            continue
        _, lane, seq, verb, *raw_times = line.split()
        i = j%LANES
        check(j < count and (int(lane), int(seq)) == (i+1, j//LANES) and
              verb == (b"GET" if ops[j] else b"SET"), "client order or operation")
        row = ROW.unpack_from(raw, offsets[j])
        owner, get = owners[j], ops[j]
        kind = path(row,j,get,owner)
        check(assigned[i] in (-1,row[3]) and row[5] >= last_ready[i], "socket moved or overlapped")
        assigned[i], last_ready[i] = row[3], row[11]
        counts[owner][kind] += 1
        counts[owner]["probes"] += bool(row[13])
        stamps = tuple(map(int,raw_times))
        parts = split(j, previous[i], stamps, row, SECOND//rate)
        wait, other, reply, _, server, floor = parts
        second = windows[j//rate]
        c = second["paths"][kind]
        waiting = wait_parts(row,publications[owner])
        if observer is not None:
            observer.observe(row, stamps, parts, waiting)
        record(c,kind,row,stamps,parts,waiting)
        if get and wait:
            c["after_get" if prior_get[i] else "after_set"] += 1
        previous[i], prior_get[i] = stamps[2], get
        c["met_end"] += stamps[2] <= SECONDS*SECOND
        read_ns = row[8]-row[7] if get else 0
        publish = row[11]-row[7] if not get else 0
        for k,cost in enumerate(costs(other,reply,read_ns,publish,server,stamps[4],floor,*waiting)):
            clock = max(stamps[0],clocks[i][k])+cost
            check(clock <= stamps[2], "replay made a command slower")
            clocks[i][k] = clock
            if get and clock-stamps[0] >= TARGET:
                second["replay"][EXPERIMENTS[k]] += 1
                if clock-stamps[0] >= FLOOR:
                    second["replay"][EXPERIMENTS[k]+"_long"] += 1
        # Keep the strongest sub-5 ms example of each path and second.
        if TARGET <= reply < THRESHOLD:
            key = (j//rate, kind)
            if key not in examples or examples[key][0] < floor:
                examples[key] = [floor,j,stamps,row]
        j += 1
    check(j == count, "incomplete client trace")
    return dict(windows=windows, counts=counts, assigned=assigned,
                examples=list(examples.values()), last=max(previous))


def summary(row, data, place, rate=RATE):
    p = row["plan"].copy()
    check(p.pop("poll_gaps") == p.pop("transfers") == 1 and row["place"] == place, "wrong client")
    info = validate(dict(row, plan=p), True, 1, 512, rate=rate)
    check(len(data["windows"]) == SECONDS and len(data["counts"]) == 4 and
          len(data["assigned"]) == LANES and all(0 <= n < 4 for n in data["assigned"]),
          "wrong capture shape")
    groups = {k:Counter() for k in PATHS}
    replay = Counter()
    required = set()
    for idx, (sample,w) in enumerate(zip(data["windows"],row["windows"],strict=True)):
        paths = sample["paths"]
        check(set(paths) == set(PATHS), "unknown response path")
        gets = Counter()
        for kind, fields in paths.items():
            c = Counter(fields)
            check(all(type(v) is int and v >= 0 for v in c.values()) and
                  c["write"]+c["first"]+c["tail"] == c["reply"] and
                  c["queue"] == c["inbox"]+c["queued"] and c["active"] <= c["queued"] and
                  c["short_commit_ns"] <= min(c["active"], c["short_queue_ns"]) and
                  c["short_queue_ns"] <= c["queued"] and
                  max(c["short_local"],c["short_active"],c["short_other"]) <= c["short_queued"] and
                  max(c["short_queued"],c["short_inbox"]) <= c["short_queue"] <= c["short_body"] and
                  c["short_active"]*TARGET <= c["short_commit_ns"] and
                  c["short_other"]*TARGET <= c["short_queue_ns"]-c["short_commit_ns"] and
                  c["short_queued"]*TARGET <= c["short_queue_ns"] and
                  c["single"] <= c["count"] and c["short_read"] <= c["short_body"] and
                  (not c["short_read"] or kind == "issued") and
                  (not c["short_pub"] or kind == "set") and
                  c["clock"] <= c["count"] and c["ahead"] <= c["count"] and
                  c["prior"] <= c["long"] <= c["late"] <= c["count"] and
                  c["short"] <= c["rtt_late"] <= c["late"] and c["checks"] >= c["count"] and
                  c["rtt_tight"]+c["rtt_gap"] <= c["rtt_late"] and c["met_end"] <= c["count"] and
                  c["short_gap"] <= c["rtt_gap"] and c["short_floor_tight"] <= c["rtt_tight"] and
                  c["gap"] <= c["reply"] and c["floor"] <= c["first"] and
                  c["short_floor"]*TARGET <= c["floor"] and
                  c["short_floor_free"] <= min(c["short_free"], c["short_floor"]) and
                  max(c["short_floor_checks"],c["short_floor_tight"]) <= c["short_floor"] and
                  all(v <= c["short"] for k,v in c.items()
                      if k.startswith("short_") and not k.endswith("_ns")),
                  "unbalanced timing counters")
            if c["short"]:
                required.add((idx,kind))
            if kind != "set":
                gets.update(c)
            groups[kind].update(c)
        check(gets["count"] == w["gets"] and paths["set"]["count"] == w["sets"] and
              gets["late"] == w["late"] and gets["rtt_late"] == w["slow_rtt"] and
              gets["rtt_tight"] == w["slow_tight"] and gets["rtt_gap"] == w["slow_gap"],
              "wrong window totals")
        changes = Counter(sample["replay"])
        for name in EXPERIMENTS:
            check(0 <= changes[name+"_long"] <= min(changes[name],gets["long"]) and
                  changes[name] <= gets["late"], "impossible replay")
            if name not in ("short_cap", "long_cap"):
                check(changes["floor_only"] <= changes[name] and
                      changes["floor_only_long"] <= changes[name+"_long"], "inconsistent floor")
        check(changes["floor_only"] >= gets["short_floor"], "missing floor misses")
        for suffix in ("","_long"):
            check(changes["no_server"+suffix] <= changes["no_queue"+suffix] <=
                  changes["no_commit_wait"+suffix], "incorrect nested replay")
        replay.update(changes)
        allowance = gets["count"]//100
        replay["missed"] += gets["late"] > allowance
        replay["reply_missed"] += gets["rtt_late"] > allowance
        for name in EXPERIMENTS:
            replay[name+"_missed"] += changes[name] > allowance
    g = sum((groups[k] for k in PATHS if k != "set"), Counter())
    s = groups["set"]
    for kind,c in (("GET",g),("SET",s)):
        check(c["reply"] == row[kind+"_SUM"]["rtt_ns"] and
              c["wait"]+c["other"] == row[kind+"_SUM"]["dispatch_ns"], "time sum mismatch")
    check(row["DISPATCH"] == dict(after_get=g["after_get"], after_set=g["after_set"],
                                  blocked_ns=g["wait"], other_ns=g["other"]) and
          g["prior"] >= info["prior"] and g["met_end"]+s["met_end"] == row["LOAD"]["in_window"] and
          max(0,data["last"]-SECONDS*SECOND) == row["LOAD"]["drain_ns"], "client history mismatch")
    ops, owners = schedule()
    for i, (count, owner) in enumerate(zip(data["counts"],row["owners"],strict=True)):
        c = Counter(count)
        check(c["issued"] == owner["async_gets"] and c["cached"] == owner["cached_gets"] and
              c["inline"] == owner["unplanned_gets"] and c["probes"] == owner["probe_reads"] and
              c["set"]+owner["keys"] == owner["async_commits"]+owner["joined_sets"],
              f"owner {i} does not account for every request")
    for kind in PATHS:
        check(sum(c.get(kind,0) for c in data["counts"]) == groups[kind]["count"], "path mismatch")
    for floor, j, stamps, raw in data["examples"]:
        check(0 <= j < SECONDS*rate and raw[3] == data["assigned"][j%LANES], "bad sample ID")
        key = j//rate, path(tuple(raw),j,ops[j],owners[j])
        parts = split(j,0,stamps,raw,SECOND//rate)
        check(key in required and floor == parts[-1] and TARGET <= parts[2] < THRESHOLD,
              "wrong sub-5 ms example")
        required.remove(key)
    check(not required, "missing sub-5 ms examples")
    return g, s, groups, replay


def pack(src, dest, rate, *, observer=None):
    check(rate in (4000,RATE), "unsupported arrival rate")
    dest.mkdir()
    (dest/"result").write_bytes((src/"result").read_bytes())
    with (src/"server").open("rb") as file, mmap.mmap(file.fileno(),0,access=mmap.ACCESS_READ) as raw:
        with (src/"raw").open("rb") as lines, (dest/"client").open("xb") as log:
            data = aggregate(raw,lines,log,rate,observer=observer)
        data["server_sha256"] = sha256(raw).hexdigest()
    digest = sha256()
    with (src/"raw").open("rb") as f:
        for chunk in iter(lambda: f.read(1<<20), b""):
            digest.update(chunk)
    data["client_sha256"] = digest.hexdigest()
    row = read(dest)
    summary(row,data,row["place"],rate)
    if observer is not None:
        data["queue"] = observer.finish(row)
    with (dest/"timing").open("x") as out:
        # Keep each second on its own line for inspection and diffs.
        windows = data.pop("windows")
        out.write(json.dumps(data,sort_keys=True,separators=(",",":"))[:-1]+',"windows":[\n')
        out.write(",\n".join(json.dumps(w,sort_keys=True,separators=(",",":")) for w in windows))
        out.write("\n]}\n")


def report(root=ARCHIVE):
    runs = []
    binaries, captures = {}, set()
    for i, place in enumerate(order(False)+order(False,True),1):
        folder = root/f"protect-pair-{i}"
        r = read(folder)
        data = json.loads((folder/"timing").read_text())
        for key, field in (("server","server_binary"), (place,"client_binary")):
            check(len(r[field]) == 64 and binaries.setdefault(key,r[field]) == r[field], "build changed")
        for key in ("server_sha256","client_sha256"):
            digest = data[key]
            check(len(digest) == 64 and digest not in captures, "duplicate trace")
            captures.add(digest)
        runs.append((i,r,*summary(r,data,place,RATE if i <= 4 else 4000)))
    table(["Run", "Client", "Rate", "GET p99 ms", "Reply p99 µs", "GETs ≥250 µs", "GETs ≥47.186 ms",
           "Prior wait ≥47.186 ms", "Unfinished at cutoff", "Drain s"],
          [(i,r["place"],r["plan"]["rate"],f'{r["GET"]["p99_ns"]/1e6:.3f}',f'{r["GET"]["rtt_p99_ns"]/1e3:.1f}',
            g["late"],g["long"],g["prior"],r["LOAD"]["completed"]-r["LOAD"]["in_window"],
            f'{r["LOAD"]["drain_ns"]/SECOND:.6f}')
           for i,r,g,_,_,_ in runs])
    table(["Run", "GET replies", "Free socket", "Before issue", "Storage read", "Through handoff",
           "Write return", "Client gap", "Residual", "Residual with tight polling"],
          [(i,*(g[k] for k in ("short","short_free","short_queue","short_read","short_body",
                               "short_send","short_gap","short_floor","short_floor_tight")))
           for i,_,g,_,_,_ in runs])
    table(["Run", "Before issue", "To dequeue", "Owner queue", "Local queue", "During SET", "Outside SET",
           "Queue time during SET"],
          [(i,*(g[k] for k in ("short_queue","short_inbox","short_queued","short_local","short_active",
                               "short_other")),f'{g["short_commit_ns"]/max(1,g["short_queue_ns"]):.2%}')
           for i,_,g,_,_,_ in runs])
    table(["Run", "Path", "GETs", "Replies in band", "Through handoff", "Residual",
           "Residual with free socket", "Residual with ≥10 checks"],
          [(i,kind,*(c[k] for k in ("count","short","short_body","short_floor","short_floor_free",
                                     "short_floor_checks")))
           for i,_,_,_,groups,_ in runs for kind in ("cached","issued") for c in [groups[kind]]])
    table(["Run", "SET replies", "Before issue", "Publication", "Through handoff", "Residual",
           "GET first and final stamps equal", "Send marker longer than GET reply", "Clock reversals"],
          [(i,*(s[k] for k in ("short","short_queue","short_pub","short_body","short_floor")),
            g["single"],g["ahead"],g["clock"]+s["clock"]) for i,_,g,s,_,_ in runs])
    for suffix, label in (("","Observed ≥250 µs"), ("_long","Observed ≥47.186 ms")):
        table(["Run",label,"No GET read","No publication","No server","No longest gap",
               "Cap short","Cap long","Residual alone","No inbox","No queue","No SET overlap"],
              [(i,g["long" if suffix else "late"],*(replay[k+suffix] for k in EXPERIMENTS))
               for i,_,g,_,_,replay in runs])
    table(["Run","Observed","Reply only","No GET read","No queue","No server","Residual alone"],
          [(i,*(replay[k] for k in ("missed","reply_missed","no_read_missed","no_queue_missed",
                                     "no_server_missed","floor_only_missed"))) for i,_,_,_,_,replay in runs])


if __name__ == "__main__":
    if sys.argv[1:2] == ["pack"]:
        cli = argparse.ArgumentParser(description="Validate all arrivals and pack two rate sweeps.")
        cli.add_argument("fast",type=Path)
        cli.add_argument("slow",type=Path)
        cli.add_argument("dest",type=Path)
        args = cli.parse_args(sys.argv[2:])
        args.dest.mkdir(parents=True)
        for i in range(1,9):
            name = f"protect-pair-{i}"
            pack((args.fast if i <= 4 else args.slow)/name,args.dest/name,RATE if i <= 4 else 4000)
            print(f"Verified {name}",file=sys.stderr,flush=True)
        report(args.dest)
    else:
        cli = argparse.ArgumentParser(description=__doc__)
        cli.add_argument("archive",nargs="?",type=Path,default=ARCHIVE)
        report(cli.parse_args().archive)
