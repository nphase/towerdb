# SPDX-License-Identifier: BUSL-1.1
"""Carry one clock through multiple sparse schedules. Only verified prefixes survive."""
from array import array
from dataclasses import asdict
import gzip
import hashlib
import json
import struct
import tempfile
from time import monotonic_ns

from sparse_epochs import (Epoch, Plan, STRIDE, fields, preflight, receipt, record, require,
                           seal, state, verify_population, verify_versions)
from stream_check import DeadlineCounts, check_version_window

BLOCK = 512


def validate(plan):
    require(plan.epochs*plan.seconds<=604800 and plan.operations%plan.clients==0,
            "continuous runs require complete rounds and at most seven days")


def arguments(plan,connection):
    validate(plan)
    return plan.args(0,connection,continuous=True)


def commit(epoch):
    with epoch.db:
        epoch.db.executemany("INSERT OR REPLACE INTO versions VALUES (?,?)",epoch.changes.items())


def prepare(plan,out,journal,*,scratch=None):
    """Predict successful exchanges before opening the timed connections."""
    validate(plan)
    p = plan
    out.write(struct.pack("<10Q",2,p.seconds*p.epochs,p.seconds,p.owners,p.keys,p.clients,
                          p.rate,p.hot,p.percent,BLOCK))
    with state(scratch) as db:
        for index in range(p.epochs):
            begin = monotonic_ns()
            e = Epoch(p,index,db)
            queries = query_ns = 0
            db.execute("BEGIN")
            for lane in range(p.clients):
                for slot,k,read in p.lane(index,lane):
                    if not read:
                        v = e.changes[k] = index*STRIDE+slot+1
                    elif k in e.changes:
                        v = e.changes[k]
                    elif index:
                        before = monotonic_ns()
                        v = e.before(k)
                        query_ns += monotonic_ns()-before
                        queries += 1
                    else:
                        v = 0
                    out.write(struct.pack("<Q",v))
            commit(e)
            out.flush()
            elapsed = monotonic_ns()-begin
            size = db.execute("PRAGMA page_count").fetchone()[0]*db.execute("PRAGMA page_size").fetchone()[0]
            record(journal,dict(epoch=index,queries=queries,hits=e.inherited,lookup_ns=query_ns,
                                prepare_ns=elapsed,index_bytes=size,changed=len(e.changes)))
    require(out.tell()==80+8*p.operations*p.epochs,"incomplete continuous input")
    out.seek(0)


def blocks(rounds,count):
    complete,tail = divmod(count,rounds)
    return complete*((rounds+BLOCK-1)//BLOCK)+(tail+BLOCK-1)//BLOCK


class Replay:
    """Rebuild actual state from an empty index, never from the projected file."""
    def __init__(self,plan,db):
        validate(plan)
        self.plan,self.db = plan,db
        self.pending = {}
        self.lanes = [dict(lane=i,replies=0,sets=0,updated=0,pending=0,attempted=0,checksum=0)
                      for i in range(plan.clients)]
        self.inherited = self.windows = self.queries = 0
        self.boundaries = []
        self.epoch = None

    def header(self):
        p = self.plan.header(0)
        del p["sparse_epoch"]
        return dict(p,epoch_seconds=self.plan.seconds,seconds=self.plan.seconds*self.plan.epochs)

    def begin(self,index):
        self.epoch = Epoch(self.plan,index,self.db)
        self.queries = 0
        self.db.execute("BEGIN")

    def observe(self,lane,slot,k,read):
        e,row = self.epoch,self.lanes[lane]
        if read:
            if k in e.changes:
                v = e.changes[k]
            elif e.index:
                self.queries += 1
                v = e.before(k)
            else:
                v = 0
            row["updated"] += bool(v)
        else:
            row["sets"] += 1
            v = e.changes[k] = e.index*STRIDE+slot+1
        row["replies"] += 1
        prime = 1099511628211
        row["checksum"] = (((row["checksum"] ^ (2*k+read))*prime ^ v)*prime) % (1<<64)

    def end(self):
        e = self.epoch
        commit(e)
        self.inherited += e.inherited
        self.epoch = None

    def window(self,w):
        self.windows += 1
        if self.windows%self.plan.seconds==0:
            self.boundaries.append(w["backlog"])

    def complete(self):
        e = self.epoch
        row = self.preparation[e.index]
        require((row["queries"],row["hits"],row["changed"])==
                (self.queries,e.inherited,len(e.changes)),"projection disagrees with verified stream")
        self.end()

    def prefixes(self,stream):
        rows = []
        self.digest = hashlib.sha256()
        for i in range(self.plan.clients):
            line = stream.readline()
            require(line.startswith("PREFIX ") and line.endswith("\n"),"missing continuous prefix")
            self.digest.update(line.encode("ascii"))
            row = fields(line.split()[1:])
            require(row["lane"]==i and row["pending"] in (0,1),"invalid prefix lane")
            rows.append(row)
        return rows

    def compare(self,rows):
        p = self.plan
        rounds = p.operations//p.clients
        self.io = dict(blocks=0,read_ns=0,max_ns=0)
        for expected,row in zip(self.lanes,rows,strict=True):
            n = expected["replies"]
            # After each reply the worker prepares at most one more slot,
            # even if it never manages to send that request.
            prepared = min(n+1,rounds*p.epochs)
            require(row==dict(expected,blocks=blocks(rounds,prepared),read_ns=row["read_ns"],max_ns=row["max_ns"])
                    and row["max_ns"]<=row["read_ns"]<=row["max_ns"]*row["blocks"],
                    "incorrect verified prefix or block counts")
            self.io["blocks"] += row["blocks"]
            self.io["read_ns"] += row["read_ns"]
            self.io["max_ns"] = max(self.io["max_ns"],row["max_ns"])
        self.changed = self.db.execute("SELECT COUNT(*) FROM versions").fetchone()[0]

    def finish(self,stream):
        self.compare(self.prefixes(stream))
        return dict(changed_keys=self.changed,updated_gets=sum(r["updated"] for r in self.lanes)),self.digest

    def interrupted(self,stream):
        p = self.plan
        line = stream.readline()
        require(line.startswith("PRELOAD ") and line.endswith("\n"),"missing preload")
        load = fields(line.split()[1:])
        require(set(load)=={"groups","elapsed_ns"} and load["elapsed_ns"]>0 and
                (p.keys+31)//32<=load["groups"]<=min(p.keys,(p.keys+48*p.owners)//7),"invalid preload")
        remaining = array("i")
        counts = DeadlineCounts()
        backlog = rss = 0
        while True:
            pos = stream.tell()
            line = stream.readline()
            if not line.startswith("WINDOW "):
                stream.seek(pos)
                break
            w = fields(line.split()[1:])
            require(len(remaining)<p.seconds*p.epochs,"extra interrupted window")
            check_version_window(w,len(remaining),w["gets"],p.rate,backlog,rss,counts)
            rss,backlog = w["peak_kib"],w["backlog"]
            self.window(w)
            remaining.append(w["sets"])
        rows = self.prefixes(stream)
        require(not stream.readline() and any(row["pending"] for row in rows),"incomplete interruption")
        rounds = p.operations//p.clients
        for lane,row in enumerate(rows):
            require(lane+row["replies"]*p.clients>=self.windows*p.rate and
                    row["replies"]+row["pending"]<=rounds*p.epochs,"invalid continuous prefix length")
        for index in range(p.epochs):
            self.begin(index)
            last = True
            for lane,row in enumerate(rows):
                n = row["replies"]-index*rounds
                if n<0:
                    continue
                if n>=rounds:
                    last = False
                for j,(slot,k,read) in enumerate(p.lane(index,lane)):
                    if j==n:
                        if row["pending"]:
                            self.lanes[lane]["pending"] = 1
                            if not read:
                                v = self.pending[k] = index*STRIDE+slot+1
                                self.lanes[lane]["attempted"] = v
                        break
                    self.observe(lane,slot,k,read)
                    second = index*p.seconds+slot//p.rate
                    if not read and second<len(remaining):
                        remaining[second] -= 1
            if (index+1)*p.seconds<=self.windows:
                self.complete()
            else:
                self.end()
            if last:
                break
        require(not any(remaining),"interrupted window has wrong SET count")
        self.compare(rows)

    def apply(self,stream,status,preparation):
        self.preparation = preparation
        header = fields(stream.readline().split())
        require(header==self.header() and status in (0,4),"unexpected continuous schedule")
        summary = {}
        if status==4:
            self.interrupted(stream)
        else:
            v = verify_versions(stream,header,None,True,True,True,None,flow=self)
            summary.update(deadlines=v["deadlines"],timing=v["timing"],no_prior_wait=v["no_prior_wait"],
                           peak_kib=v["client_peak_kib"],peak_backlog=v["peak_backlog"],
                           p99_ns=v["get_p99_ns"],p999_ns=v["get_p999_ns"],
                           widths={str(k):counts for k,counts in v["widths"].items()})
        def total(k):
            return sum(r[k] for r in self.lanes)
        return dict(summary,replies=total("replies"),acknowledged_sets=total("sets"),
                    updated_gets=total("updated"),inherited_gets=self.inherited,changed=self.changed,
                    interrupted=status==4,unresolved=total("pending"),pending_sets=len(self.pending),
                    windows=self.windows,boundaries=self.boundaries,io=self.io)


def write(root,plan,client,run,*,scratch=None,report=print):
    validate(plan)
    preflight(plan,client)
    root.mkdir(mode=0o700)
    with (root/"ledger.jsonl").open("x",encoding="ascii") as journal:
        record(journal,dict(format=2,plan=asdict(plan)))
        path = root/"stream.txt.gz"
        with tempfile.TemporaryFile(dir=scratch) as prior,(root/"stream.txt").open("x+b") as log:
            prepare(plan,prior,journal,scratch=scratch)
            status = run(0,prior,log)
            seal(path,log,status)
        record(journal,receipt(path,0,status))
    report(audit(root,scratch=scratch,report=lambda _:None))
    (root/"stream.txt").unlink()
    return status


def audit(root,client=None,*,scratch=None,report=print):
    with (root/"ledger.jsonl").open(encoding="ascii") as journal,state(scratch) as db:
        header = json.loads(journal.readline())
        plan = Plan(**header["plan"])
        validate(plan)
        require(header==dict(format=2,plan=asdict(plan)),"unknown continuous history")
        preparation = []
        for i in range(plan.epochs):
            r = json.loads(journal.readline())
            require(set(r)=={"epoch","queries","hits","lookup_ns","prepare_ns","index_bytes","changed"}
                    and all(type(v) is int and v>=0 for v in r.values()) and r["epoch"]==i and
                    0<r["index_bytes"] and r["changed"]<=plan.operations and
                    r["hits"]<=r["queries"]<=(plan.operations if i else 0) and
                    (r["queries"] or not r["lookup_ns"]) and r["lookup_ns"]<=r["prepare_ns"]>0,
                    "inconsistent preparation")
            preparation.append(r)
            report(r)
        item = json.loads(journal.readline())
        path,status = root/"stream.txt.gz",item["status"]
        require(type(status) is int and item==receipt(path,0,status) and not journal.readline(),
                "changed continuous evidence")
        history = Replay(plan,db)
        with gzip.open(path,"rt",encoding="ascii") as stream:
            result = history.apply(stream,status,preparation)
        if client is not None:
            result.update(verify_population(client,db,plan.keys,history.pending))
        return result
