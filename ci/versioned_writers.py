# SPDX-License-Identifier: BUSL-1.1
"""Follow slow SETs in the earlier *paired* traces using socket and sequence."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import shutil
import tempfile

from compact_report import check, table
from versioned_priority import ARCHIVE as PRIORITY
from versioned_queue_report import Observer, STAGES as OWNER, portion
from versioned_report import FLOOR, LANES, RATE, ROW, SECONDS, STEP, TARGET, THRESHOLD, index, path, schedule, split

ARCHIVE = PRIORITY.parent/"versioned-writers"
TRIALS = (3,4,5,6)


def source(folder,name):
    p = folder/name
    if p.is_file():
        return p.open("rb")
    return gzip.open(folder/(name+".gz"),"rb")


def collect(folder, timing):
    # The archived identity binds every input byte to the previously
    # validated schedule. Retain the endpoints only for slow SETs.
    previous = [0]*LANES
    head = [None]*LANES
    reads,_ = schedule()
    slow = {}
    client = sha256()
    j = 0
    with source(folder,"raw") as f:
        for line in f:
            client.update(line)
            if not line.startswith(b"CLIENT "):
                continue
            _,lane,seq,verb,*rest = line.split()
            i = j%LANES
            check(j < RATE*SECONDS and int(lane)==i+1 and int(seq)==j//LANES and
                  verb==(b"GET" if reads[j] else b"SET"),"incorrect client schedule")
            due,end = int(rest[0]),int(rest[2])
            prior = previous[i]
            wait = max(0,prior-due)
            if not wait:
                head[i] = None
            # Charge the wait to the earlier head even when this GET
            # takes five milliseconds and starts a new chain of its own.
            if head[i] is not None and reads[j] and end-due >= TARGET:
                counts = head[i]["following"]
                counts[0] += 1
                counts[1] += wait
                counts[2] += wait >= FLOOR
            if end-max(prior,due) >= THRESHOLD:
                head[i] = None
                if not reads[j]:
                    head[i] = slow[j] = dict(slot=j,previous=prior,times=list(map(int,rest)),following=[0,0,0])
            previous[i] = end
            j += 1
    check(j==RATE*SECONDS and client.hexdigest()==timing["client_sha256"],"different client recording")
    with source(folder,"server") as f:
        raw = f.read(ROW.size*RATE*SECONDS+1)
    server = sha256(raw).hexdigest()
    check(server==timing["server_sha256"],"different server recording")
    offsets,publications = index(raw,RATE*SECONDS)
    with tempfile.TemporaryDirectory() as d:
        watch = Path(d)/"watch"
        with source(folder,"watch") as src, watch.open("xb") as out:
            shutil.copyfileobj(src,out)
        observer = Observer(watch)
        observer.begin(raw,publications)
        check(observer.digest==timing["queue"]["watch_sha256"],"different owner recording")
    for slot,item in slow.items():
        row = ROW.unpack_from(raw,offsets[slot])
        item["server"] = row
        item["queue"] = portion(observer.spans[row[4]],row[16] or row[5],row[6])
    return dict(server=server,client=client.hexdigest(),watch=observer.digest,writes=list(slow.values()))


def pack(src,dest,priority=PRIORITY):
    dest.mkdir()
    for trial in TRIALS:
        name = f"protect-priority-{trial}"
        timing = json.loads((priority/name/"timing").read_text())
        data = collect(src/name,timing)
        with (dest/f"{trial}.jsonl").open("x") as f:
            records = data.pop("writes")
            for row in (data,*records):
                print(json.dumps(row,sort_keys=True,separators=(",",":")),file=f)
        print(name,len(records),flush=True)


STAGES = ("Before dequeue","Owner queue","Issue to submit","Data","First flush",
          "Descriptor","Second flush to ready","Return to socket","Output drain")


def details(item,ops,owners):
    slot = item["slot"]
    check(0 <= slot < len(ops) and not ops[slot],"not a SET")
    row = tuple(item["server"])
    path(row,slot,False,owners[slot])
    t = item["times"]
    prior = item["previous"]
    check(prior >= 0 and (prior == 0 if slot < LANES else prior >= (slot-LANES)*STEP),
          "invalid preceding reply")
    wait,other,reply,_,server,residual = split(slot,prior,t,row)
    check(other+reply >= THRESHOLD,"not a slow SET")
    late,total,long_wait = item["following"]
    check(0 <= long_wait <= late < len(ops)//LANES and slot+late*LANES < len(ops) and
          long_wait*FLOOR+late-long_wait <= total and bool(late)==bool(total),
          "invalid following GET counts")
    marks = (row[5],row[16] or row[5],*row[6:12],row[18] or row[11],row[12])
    parts = [b-a for a,b in zip(marks,marks[1:])]
    check(len(parts)==len(STAGES) and min(parts)>=0 and sum(parts)==server,"server durations")
    q = item["queue"]
    check(len(q)==len(OWNER) and min(q)>=0 and sum(q)==parts[1],"inconsistent owner wait")
    return other,reply,server,residual,parts


def report(root=ARCHIVE,priority=PRIORITY):
    ops,owners = schedule()
    runs = []
    sums = [Counter() for _ in (*STAGES,*OWNER)]
    for trial in TRIALS:
        timing = json.loads((priority/f"protect-priority-{trial}"/"timing").read_text())
        with (root/f"{trial}.jsonl").open() as f:
            check(json.loads(next(f))==dict(client=timing["client_sha256"],server=timing["server_sha256"],
                                            watch=timing["queue"]["watch_sha256"]),
                  "endpoint identity mismatch")
            rows = [json.loads(line) for line in f]
        c = Counter()
        previous = -1
        for item in rows:
            other,reply,server,residual,parts = details(item,ops,owners)
            check(item["slot"] > previous,"duplicate or unordered SET")
            previous = item["slot"]
            # The recorded client gap starts no earlier than the
            # first send attempt. Also charge *all* pre-send delay.
            if other+item["times"][4] >= THRESHOLD:
                continue
            late,total,long_wait = item["following"]
            c.update(kept=1,late=late,total=total,long=long_wait,reply=reply>=THRESHOLD,
                     server=server>=THRESHOLD,residual=residual>=THRESHOLD,
                     tail=item["times"][2]-item["times"][6]>=THRESHOLD)
            for duration,stage in zip((*parts,*item["queue"]),sums,strict=True):
                stage["ns"] += duration
                if duration >= THRESHOLD:
                    stage.update(n=1,late=late,long=long_wait)
        gets = sum(w["paths"][kind].get("late",0) for w in timing["windows"]
                   for kind in w["paths"] if kind!="set")
        check(c["late"] <= gets,"excess late followers")
        runs.append((trial,len(rows),*(c[k] for k in ("kept","reply","server","residual","tail","late","long")),
                     f'{c["total"]/10**9:.3f}'))
    table(["Run","Slow SETs","Kept","Reply ≥5 ms","Server ≥5 ms","Residual ≥5 ms",
           "After first bytes ≥5 ms","Following late GETs","Wait ≥47.186 ms","Prior wait s"],runs)
    for label,names,values in (("Server stage",STAGES,sums[:len(STAGES)]),
                               ("During owner wait",OWNER,sums[len(STAGES):])):
        table([label,"Total ms","SETs ≥5 ms","Following late GETs","Wait ≥47.186 ms"],
              [(k,f'{c["ns"]/1e6:.3f}',c["n"],c["late"],c["long"]) for k,c in zip(names,values,strict=True)])


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--pack",nargs=3,type=Path,metavar=("RAW","PRIORITY","DEST"))
    args = cli.parse_args()
    if args.pack:
        src,priority,dest = args.pack
        pack(src,dest,priority)
        report(dest,priority)
    else:
        report()
