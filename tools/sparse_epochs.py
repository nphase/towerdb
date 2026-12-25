# SPDX-License-Identifier: BUSL-1.1
"""Run or independently replay consecutive sparse mixed-width schedules."""
import argparse
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import struct
import subprocess
import tempfile
import time
import scan_journal

from powercheck import connect, require
from recovery_reads import check_population, read_only_id, scan
from stream_check import fields, verify_changes, verify_versions, version_draw, version_width
from cache_schedule import generator, payload

STRIDE = 1 << 22
LIMIT = 1 << 21


@dataclass(frozen=True)
class Plan:
    keys: int
    epochs: int
    seconds: int
    rate: int = 16000
    clients: int = 16
    workers: int = 2
    owners: int = 4
    hot: int = 0
    percent: int = 0

    def __post_init__(self):
        require(all(type(x) is int for x in asdict(self).values()) and
                1 <= self.workers <= self.clients <= min(self.keys,64) and 1 <= self.owners <= 64 and
                self.keys <= 100_000_000_000 and self.keys%self.clients == self.hot%self.clients == 0 and
                0 <= self.hot < self.keys and (0 < self.percent < 100 if self.hot else not self.percent) and
                1 <= self.epochs <= LIMIT and 1 <= self.seconds <= 604800 and
                1 <= self.rate and self.clients <= self.operations <= STRIDE,"invalid epoch plan")

    @property
    def operations(self):
        return self.seconds*self.rate

    def args(self,index,connection,*,continuous=False):
        mode = ["--sparse-continuous",str(self.seconds)] if continuous else ["--sparse-epoch",str(index)]
        duration = self.epochs*self.seconds if continuous else self.seconds
        args = ["--versioned-mix","--sparse-acks",*mode,str(self.owners),
                "--windows-stream","--poll-workers",str(self.workers),*connection,str(self.clients),
                str(self.rate),str(duration),str(self.keys),"8192"]
        return args + ([str(self.hot),str(self.percent)] if self.hot else [])

    def header(self,index):
        p = dict(keys=self.keys,clients=self.clients,rate=self.rate,seconds=self.seconds,
                 max_value_bytes=8192,key_bytes=256,capacity=1,versioned=1,version_mix=1,sparse_acks=1,
                 sparse_epoch=index,windows=1,preload_owners=self.owners,poll_workers=self.workers,
                 stream_slots=16384)
        if self.hot:
            p.update(hot_keys=self.hot,hot_percent=self.percent)
        return p

    def lane(self,index,lane):
        seed = 2048*index+lane
        rng,cohort = generator(42+seed),generator(1042+seed)
        for slot in range(lane,self.operations,self.clients):
            hot = self.hot and cohort(32)%100 < self.percent
            base,width = (0,self.hot) if hot else (self.hot,self.keys-self.hot)
            key = base+version_draw(rng,self.keys)%(width//self.clients)*self.clients+lane
            yield slot,key,rng(32)%100 < 85


@contextmanager
def state(scratch=None):
    # Reconstruct from sealed client streams on every audit. The scratch
    # index can be discarded at any time without losing a receipt.
    with tempfile.TemporaryDirectory(dir=scratch) as temp, closing(sqlite3.connect(Path(temp)/"index")) as db:
        db.execute("PRAGMA cache_size=-8192")
        db.execute("CREATE TABLE versions (id INTEGER PRIMARY KEY, version INTEGER NOT NULL)")
        yield db


class Epoch:
    def __init__(self,plan,index,db):
        require(0 <= index < plan.epochs,"epoch outside plan")
        self.plan,self.index,self.db = plan,index,db
        self.changes = {}
        self.pending = {}
        self.inherited = 0

    def lookup(self,k):
        row = self.db.execute("SELECT version FROM versions WHERE id=?",(k,)).fetchone()
        return row[0] if row else 0

    def before(self,k):
        v = self.lookup(k)
        self.inherited += bool(v)
        return v

    def prepare(self,out):
        """Prepare only this epoch's slots. Never consult SQLite during timing."""
        if not self.index:
            return
        p = self.plan
        out.write(struct.pack("<9Q",1,self.index,p.owners,p.keys,p.clients,p.rate,p.seconds,p.hot,p.percent))
        lanes = [p.lane(self.index,i) for i in range(p.clients)]
        for i in range(p.operations):
            slot,k,read = next(lanes[i%p.clients])
            require(slot==i,"wrong sparse lane")
            out.write(struct.pack("<Q",self.lookup(k) if read else 0))

    def interrupted(self,stream):
        p,index = self.plan,self.index
        line = stream.readline()
        if index:
            require(line==f"RESUME base={index*STRIDE}\n","wrong interrupted epoch")
        else:
            require(line.startswith("PRELOAD ") and line.endswith("\n"),"incomplete preload")
            load = fields(line.split()[1:])
            require(set(load)=={"groups","elapsed_ns"} and load["elapsed_ns"]>0 and
                    (p.keys+31)//32<=load["groups"]<=min(p.keys,(p.keys+48*p.owners)//7),"invalid preload")
        # Reported windows must be complete and covered by the per-lane
        # prefixes. An interrupted stream never qualifies for latency.
        windows = []
        line = stream.readline()
        while line.startswith("WINDOW "):
            w = fields(line.split()[1:])
            require(w["second"]==len(windows)+1<=p.seconds and w["refused"]==0 and
                    w["gets"]+w["sets"]==p.rate,"invalid interrupted window")
            windows.append(w["sets"])
            line = stream.readline()
        remaining = windows.copy()
        sets = replies = updated_gets = unresolved = 0
        for lane in range(p.clients):
            require(line.startswith("SPARSE_CUT ") and line.endswith("\n"),"missing interrupted lane")
            row = fields(line.split()[1:])
            count,pending = row["replies"],row["pending"]
            require(pending in (0,1) and lane+count*p.clients>=len(windows)*p.rate and
                    lane+(count+pending-1)*p.clients<p.operations,"invalid reply prefix")
            writes = updated = attempted = 0
            for n,(slot,k,read) in enumerate(p.lane(index,lane)):
                v = index*STRIDE+slot+1
                if n==count:
                    if pending and not read:
                        attempted = v
                        self.pending[k] = v
                    break
                if read:
                    updated += k in self.changes or bool(self.before(k))
                else:
                    if slot//p.rate<len(windows):
                        remaining[slot//p.rate] -= 1
                    writes += 1
                    self.changes[k] = v
            require(row==dict(lane=lane,replies=count,sets=writes,updated=updated,pending=pending,
                              attempted=attempted),"incorrect interrupted history")
            sets += writes
            replies += count
            updated_gets += updated
            unresolved += pending
            line = stream.readline()
        require(unresolved and not any(remaining) and
                line==f"SPARSE_END changed={len(self.changes)}\n","incomplete cut")
        digest = verify_changes(stream,self.changes,p.keys)
        require(not stream.readline(),"trailing cut data")
        return dict(replies=replies,sets=sets,updated_gets=updated_gets,unresolved=unresolved,
                    pending_sets=len(self.pending),digest=digest.hexdigest())

    def apply(self,stream,status):
        header = fields(stream.readline().split())
        require(header==self.plan.header(self.index) and status in (0,4),"unexpected epoch or client failure")
        if status==4:
            result = self.interrupted(stream)
        else:
            v = verify_versions(stream,header,None,True,True,True,None,epoch=self)
            result = dict(replies=v["commands"],sets=v["commands"]-v["deadlines"]["gets"],
                          updated_gets=v["history"]["updated_gets"],digest=v["digest"],
                          late_gets=v["late_gets"],p99_ns=v["get_p99_ns"],
                          client_peak_kib=v["client_peak_kib"],rtt_p99_ns=v["timing"]["rtt_p99_ns"])
        with self.db:
            self.db.executemany("INSERT OR REPLACE INTO versions VALUES (?,?)",self.changes.items())
        result.update(epoch=self.index,changed=len(self.changes),inherited_gets=self.inherited)
        return result


def record(journal,row):
    journal.write(json.dumps(row,sort_keys=True,separators=(",",":"))+"\n")
    journal.flush()
    os.fsync(journal.fileno())


def receipt(path,index,status):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while block := f.read(1<<20):
            digest.update(block)
    return dict(epoch=index,status=status,sha256=digest.hexdigest())


def preflight(plan,client):
    info = client.info()
    require(not int(info.get("read_only",0)),"cannot load a read-only database")
    require(info.get("durability")=="durable" and client.dbsize()==0,"need an empty durable database")
    require(int(info["shards"])==plan.owners,"different owner count")


def seal(path,log,status):
    log.flush()
    os.fsync(log.fileno())
    require(status in (0,4),f"unverified client failure for {path.name}, status {status}")
    log.seek(0)
    with path.open("xb") as raw:
        with gzip.GzipFile(filename="",mode="wb",fileobj=raw,mtime=0) as dst:
            shutil.copyfileobj(log,dst)
        raw.flush()
        os.fsync(raw.fileno())


def write(root,plan,client,run,*,scratch=None,report=print):
    """Use one surviving client and exclusive ownership of an empty test population."""
    preflight(plan,client)
    root.mkdir(mode=0o700)
    with (root/"ledger.jsonl").open("x",encoding="ascii") as journal,state(scratch) as db:
        record(journal,dict(format=1,plan=asdict(plan)))
        for index in range(plan.epochs):
            epoch = Epoch(plan,index,db)
            path = root/f"{index}.txt.gz"
            with tempfile.TemporaryFile(dir=scratch) as prior,(root/f"{index}.txt").open("x+b") as log:
                epoch.prepare(prior)
                prior.seek(0)
                status = run(index,prior,log)
                seal(path,log,status)
            with gzip.open(path,"rt",encoding="ascii") as stream:
                result = epoch.apply(stream,status)
            record(journal,receipt(path,index,status))
            (root/f"{index}.txt").unlink()
            report(result)
            if status==4:
                return 4
    return 0


def published_prefix(writes,observed):
    """One socket executes in order. Zero denotes the last confirmed value."""
    latest = dict.fromkeys((k for k,_ in writes),0)
    wanted = {k:observed[k] for k in latest}
    if latest==wanted:
        return 0
    for count,(k,v) in enumerate(writes,1):
        latest[k] = v
        if latest==wanted:
            return count
    raise ValueError("recovery cannot follow the socket's write order")


def pending_outcome(attempts,observed):
    require(observed.keys()=={k for writes in attempts for k,_ in writes},"incomplete pending evidence")
    count = sum(published_prefix(w,observed) for w in attempts)
    result = dict(pending_published=count)
    if observed:
        # A zero records equality to the last confirmed version, including
        # the case where that version is itself nonzero.
        result["pending_observed"] = [[k,observed[k]] for k in sorted(observed)]
    return result


def verify_population(client,db,keys,pending,*,attempts=None,native=None,owners=None,stats=None,
                      require_read_only=False):
    start = time.monotonic_ns()
    info = client.info()
    require(info.get("durability")=="durable","need durable recovery")
    marker = read_only_id(info) if require_read_only else None
    # Older ledgers have a single uncertain version per key.
    if attempts is None:
        pending = {k:(v,) for k,v in pending.items()}
    if native is None:
        selected = range(keys)
        versions = iter(db.execute("SELECT id,version FROM versions ORDER BY id"))
        checked = 0
    else:
        counts = native(db,keys,pending,owners,**({"recovery_id":marker} if marker else {}))
        checked = sum(counts["checked"])
        require(checked+len(pending)==keys,"incomplete native coverage")
        # Only pending keys can have more than one legal version. Bound
        # these point queries by the number of occupied client slots.
        selected = sorted(pending)
        versions = ((k,v) for k in selected for (v,) in
                    db.execute("SELECT version FROM versions WHERE id=?",(k,)))
    current = next(versions,None)
    ids = (k.to_bytes(8,"little")+bytes(range(248)) for k in selected)
    attempted = previous = 0
    observed = {}
    for k,got in zip(selected,scan(client,ids,recovery_id=marker),strict=True):
        v = 0
        if current and current[0]==k:
            v = current[1]
            current = next(versions,None)
        width = version_width(k)
        if got==payload(k,v)[:width]:
            if k in pending:
                observed[k] = 0
                previous += 1
        else:
            for candidate in pending.get(k,()):
                if got==payload(k,candidate)[:width]:
                    observed[k] = candidate
                    attempted += 1
                    break
            else:
                raise ValueError(f"recovery mismatch key={k} last acknowledged={v}")
        checked += 1
    require(checked==keys and current is None and attempted+previous==len(pending),"incomplete recovery")
    check_population(client,keys,keys,0)
    result = dict(checked=checked,pending_previous=previous,pending_attempted=attempted)
    if native is not None and "scan_resume" in counts:
        result["scan_resume"] = counts.pop("scan_resume")
    if marker:
        result["recovery_id"] = read_only_id(client.info(),marker)
    if attempts is not None:
        result.update(pending_outcome(attempts,observed))
    if stats is not None:
        stats["elapsed_ns"] = time.monotonic_ns()-start
        if native is not None:
            stats["owners"] = counts
    return result


def audit(root,client=None,*,scratch=None,report=print,native=None,stats=None,require_read_only=False):
    """Rebuild on disk from the plan, every verified prefix and each sorted change map."""
    with (root/"ledger.jsonl").open(encoding="ascii") as journal,state(scratch) as db:
        header = json.loads(journal.readline())
        plan = Plan(**header["plan"])
        require(header==dict(format=1,plan=asdict(plan)),"unknown epoch history")
        sets = replies = inherited = 0
        for index in range(plan.epochs):
            line = journal.readline()
            require(line.endswith("\n"),"incomplete epoch history")
            row = json.loads(line)
            path = root/f"{index}.txt.gz"
            status = row["status"]
            require(type(status) is int and row==receipt(path,index,status),"changed epoch evidence")
            epoch = Epoch(plan,index,db)
            with gzip.open(path,"rt",encoding="ascii") as stream:
                result = epoch.apply(stream,status)
            report(result)
            sets += result["sets"]
            replies += result["replies"]
            inherited += result["inherited_gets"]
            if status==4:
                break
        require(not journal.readline(),"extra epoch receipt")
        summary = dict(epochs=index+1,interrupted=status==4,replies=replies,acknowledged_sets=sets,
                       inherited_gets=inherited,pending_sets=len(epoch.pending),
                       changed=db.execute("SELECT COUNT(*) FROM versions").fetchone()[0])
        if client is not None:
            summary.update(verify_population(client,db,plan.keys,epoch.pending,native=native,owners=plan.owners,
                                             stats=stats,require_read_only=require_read_only))
        return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action",required=True)
    for name in ("write","verify","audit"):
        cmd = commands.add_parser(name)
        cmd.add_argument("directory",type=Path)
        cmd.add_argument("--continuous",action="store_true",help="one arrival clock across all intervals")
        cmd.add_argument("--scratch",type=Path,help="disk space for a disposable index of changed IDs")
        if name!="audit":
            cmd.add_argument("host")
            cmd.add_argument("port",type=int)
            cmd.add_argument("certs",type=Path)
        if name=="verify":
            cmd.add_argument("--native-verifier",type=Path,help="path to live_verify for paired value and TTL reads")
            cmd.add_argument("--verify-workers",type=int,help="native scanning connections, 1 to 64 (default 4)")
            cmd.add_argument("--verify-stats",action="store_true",help="report scan time and native owner totals")
            cmd.add_argument("--require-read-only",action="store_true",help="require one read-only server start")
            scan_journal.arguments(cmd)
        if name=="write":
            cmd.add_argument("--pipeline-depth",type=int,choices=range(1,17))
            cmd.add_argument("--latency",type=Path,required=True)
            for k in ("epochs","seconds","keys"):
                cmd.add_argument("--"+k,type=int,required=True)
            for k in ("rate","clients","workers","owners","hot","percent"):
                cmd.add_argument("--"+k,type=int,default=getattr(Plan,k))
    args = parser.parse_args()
    options = {}
    if args.action=="verify":
        scan_journal.configure(parser,args)
        options["require_read_only"] = args.require_read_only
        if args.verify_stats:
            options["stats"] = {}
        if args.verify_workers is not None and (not args.native_verifier or not 1<=args.verify_workers<=64):
            parser.error("--verify-workers requires --native-verifier and a count from 1 to 64")
        if args.native_verifier:
            from functools import partial
            from native_scan import sparse
            args.verify_workers = args.verify_workers or 4
            options["native"] = partial(sparse,args)
    if getattr(args,"pipeline_depth",None):
        if not args.continuous:
            parser.error("--pipeline-depth requires --continuous")
        options["depth"] = args.pipeline_depth
    if args.continuous:
        from continuous import arguments, audit as replay, write as launch
    else:
        launch,replay = write,audit
    def emit(row):
        print(json.dumps(row,sort_keys=True),flush=True)
    if args.action=="audit":
        emit(replay(args.directory,scratch=args.scratch,report=emit))
        return 0
    with connect(args) as client:
        if args.action=="verify":
            result = replay(args.directory,client,scratch=args.scratch,report=emit,**options)
            if args.verify_stats:
                result["scan"] = dict(options["stats"],workers=args.verify_workers or 0)
            emit(result)
            return 0
        plan = Plan(**{k:vars(args)[k] for k in Plan.__annotations__})
        connection = ["--tls",args.host,args.certs/"server-ca.crt",args.certs/"client.crt",
                      args.certs/"client.key",str(args.port)]
        def run(index,prior,log):
            argv = arguments(plan,connection,**options) if args.continuous else plan.args(index,connection)
            return subprocess.run([args.latency.resolve(),*argv],
                                  stdin=prior,stdout=log).returncode
        return launch(args.directory,plan,client,run,scratch=args.scratch,report=emit,**options)


if __name__=="__main__":
    raise SystemExit(main())
