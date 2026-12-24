# SPDX-License-Identifier: BUSL-1.1
"""Independent clocks, lane order, overlap and restart evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import os
from hashlib import sha256
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import pipe_report as report
import pipe_pair as pair
import pipe_timing as timing
import pipe_controls as controls
import pipe_overlap as overlap
import probe_hosts as probes
import qpair_clock as clock
import qpair_report as polls
import isolated_hosts as isolated
import isolated_report as separated
import segment_report as segments
import reply_progress as progress
from pipe_stall import analyze


def example():
    # A SET on lane one finishes after the next GET has been sent.
    # The server's entire clock domain is offset by several seconds.
    plan = dict(keys=100,rate=40,seconds=1,pipeline_depth=4)
    ops = {"GET":[],"SET":[]}
    client,server = [],[]
    owners = timing.layout(plan["keys"])
    for j,(key,put) in enumerate(timing.requests(plan["keys"],40)):
        seq,i = divmod(j,20)
        due = 25_000_000*j
        duration = 300_000 if j else 500_200_000
        op = "SET" if put else "GET"
        ops[op].append(duration)
        client.append(f"CLIENT {i+1} {seq} {op} {due} {due} {due+duration}\n")
        a = 9_000_000_000+due
        owner = owners[key]
        cross = i%4 != owner
        server.append(timing.REQUEST.pack(i+1,seq,put+1,i%4,owner,a,a+10000,a+20000,a+120000,
                      a+125000 if put else 0,a+130000 if put else 0,a+140000,a+160000,0,0,
                      a+1000 if cross else 0,a+5000 if cross else 0,
                      a+145000 if cross else 0,a+150000 if cross else 0))
    data = "".join(client).encode()
    row = dict(plan=plan,LOAD=dict(completed=40,drain_ns=0),log=sha256(data).hexdigest(),
               windows=[dict(late=34,blocked_ns=0,other_ns=0,backlog=0)],
               DISPATCH=dict(after_get=0,after_set=0),PIPELINE=dict(peak=2,overlapped=1),
               GET_LATE=dict(rtt_only=34,dispatch_only=0,both=0,combined=0,dispatch_ns=0,
                             rtt_ns=10_200_000,blocked=0,blocked_ns=0),
               GET_AHEAD=dict(samples=34,free=33,max=1,p99=1,p999=1,p9999=1,
                              free_rtt_only=33,free_both=0,free_dispatch_only=0,free_combined=0))
    for name,values in ops.items():
        row[name] = {k:timing.percentile(sorted(values),bp) for k,bp in
                     (("p50_ns",5000),("p99_ns",9900),("p999_ns",9990),("p9999_ns",9999))}
        row[name+"_SUM"] = dict(elapsed_ns=sum(values))
    row["GET"]["rtt_p99_ns"] = row["GET"]["p99_ns"]
    return row,data,b"".join(reversed(server))


class Replay(unittest.TestCase):
    @patch.dict(os.environ,{"TOWER_SCRATCH_SERIAL":"test"})
    def test_probe_schedule(self):
        cases = list(pair.cases(probe_policies=True))
        self.assertEqual(len(cases),20)
        self.assertEqual(len({c[0] for c in cases}),20)
        self.assertTrue(set(cases).isdisjoint(pair.cases()))
        args = SimpleNamespace(scratch_pci=None,scratch_rebind=None)
        for i,case in enumerate(cases):
            name,rate,record,cache,depth = case
            self.assertEqual((rate,cache,depth),(16000,0,0))
            self.assertEqual(record,i < 5 or i >= 15)
            self.assertEqual(name[:-1],cases[19-i][0][:-1])
            config = pair.fixture(case,args)
            self.assertEqual(config["slot"],122+i)
            self.assertEqual(config["region"],f"pipe-{i+1:02}")
            self.assertEqual(config["probe_policy"],name.split("-")[3])
            self.assertEqual(config["trace"],record)
            self.assertNotIn("cache",config)
            cmd = pair.command("10.0.0.2",Path("/test"),case)
            self.assertEqual("--trace-requests" in cmd,record)
            self.assertNotIn("--pipeline-depth",cmd)
            self.assertEqual(cmd[-4:],["20","16000","60","58000"])
        with self.assertRaises(ValueError):
            list(pair.cases(True,True))
        args.read_polls = True
        polls = list(pair.schedule(args))
        self.assertEqual([cases.index(c)+1 for c in polls],[1,5,6,10,11,15,16,20])
        for case in polls:
            config = pair.fixture(case,args)
            self.assertTrue(config["read_polls"])
            self.assertEqual(config["slot"],122+cases.index(case))
            self.assertEqual(config["probe_policy"],case[0].split("-")[3])

    def test_poll_clock(self):
        read = timing.REQUEST.pack(1,0,1,0,0,1,2,5,40,0,0,40,45,0,0,0,0,0,0)
        no_read = timing.REQUEST.pack(2,0,1,0,0,1,2,0,0,0,0,40,45,0,0,0,0,0,0)
        measured = clock.POLL.pack(3,18,21,30,34,3,1,15)
        none = bytes(clock.POLL.size)
        raw = read+measured+no_read+none
        self.assertEqual(clock.split(raw),(read+no_read,measured+none))
        with self.assertRaises(ValueError):
            clock.split(raw[:-1])
        s,p = timing.REQUEST.unpack(read),clock.POLL.unpack(measured)
        self.assertEqual(clock.timing(s,p),(13,3,9,4,6))
        self.assertEqual(clock.timing(s,(3,0,0,30,34,1,0,27)),(0,0,25,4,6))
        self.assertIsNone(clock.timing(timing.REQUEST.unpack(no_read),clock.POLL.unpack(none)))
        with self.assertRaises(ValueError):
            clock.timing(timing.REQUEST.unpack(no_read),p)
        for i,value in enumerate([6,4,31,35,41,1,0,8]):
            with self.assertRaises(ValueError):
                clock.timing(s,(*p[:i],value,*p[i+1:]))

    def test_poll_calibration(self):
        rows = list(map(json.loads,polls.LOCAL.read_text().splitlines()))
        polls.verify(rows,local=True)
        with redirect_stdout(StringIO()) as out:
            polls.calibration(rows)
        self.assertIn(out.getvalue().strip(),(ROOT/"docs/qpair-clock.md").read_text())
        self.assertEqual(sum(r["checked"] for r in rows),232000)
        self.assertTrue(all(sum(r["clock"]["reads"]) == 10195 for r in rows))
        self.assertTrue(all(r["clock"]["times"]["read"][0] >= r["read_delay_us"]*1000 for r in rows))
        self.assertEqual(sum(r["clock"]["groups"]["long"]["past"] for r in rows if r["read_delay_us"]),
                         20368)
        for path in (
            ("clock","reads",1),
            ("clock","cleaning",1),
            ("clock","times","before_empty",4),
            ("clock","groups","long","past"),
            ("clock","groups","free_late","n"),
            ("clock","examples","empty",4,1),
            ("read_delay_us",),
        ):
            r = deepcopy(rows[1])
            parent = r
            for field in path[:-1]:
                parent = parent[field]
            parent[path[-1]] = 0
            with self.assertRaises(ValueError):
                polls.verify_row(r,True)
        with self.assertRaises(ValueError):
            polls.verify(rows,False)

    def test_isolated_plan(self):
        arms = isolated.ARMS
        self.assertEqual(len({c[0] for c,_ in arms}),8)
        self.assertEqual([d for _,d in arms],[0,250,250,0,0,250,250,0])
        for i,(case,delay) in enumerate(arms):
            command = pair.command(isolated.DB,ROOT,case)
            self.assertEqual(command[-4:],["20","8000","60","58000"])
            self.assertEqual("--trace-requests" in command,i in (0,1,6,7))
            captured = pair.command(isolated.DB,ROOT,case,control_arrivals=True)
            self.assertEqual("--trace-arrivals" in captured,not case[2])
            self.assertEqual("--trace-requests" in captured,case[2])
            self.assertNotIn("--trace-arrivals",command)
        route = isolated.target_route("TWR0123456789abcdef")
        self.assertIn("traddr:10.77.0.4 trsvcid:4420",route)
        for invalid in ("","TOWER0001","TWR0123456789abcdef traddr:127.0.0.1"):
            with self.assertRaises(ValueError):
                isolated.target_route(invalid)
        self.assertEqual(isolated.scheduler({"1":[1,2,1],"3":[100,0,0]},
                                            {"1":[8,6,4],"4":[5,0,0]}),[7,4,3])

    def test_segment_plan(self):
        self.assertEqual(isolated.MSS,(1420,8856,8856,1420,1420,8856,8856,1420))
        all_names = set()
        for i,((arm,wait),mss) in enumerate(zip(isolated.SEGMENTS,isolated.MSS,strict=True)):
            self.assertIs(isolated.schedule(arm[0]),isolated.SEGMENTS)
            self.assertEqual(arm[1:],(8000,i in (0,1,6,7),0,0))
            self.assertEqual(wait,0)
            self.assertEqual(pair.limit(arm[0]),144 << 20)
            self.assertEqual(pair.limit(isolated.ARMS[i][0][0]),pair.LIMIT)
            all_names.add(arm[0])
        self.assertEqual(len(all_names),8)
        self.assertFalse(all_names.intersection(arm[0] for arm,_ in isolated.ARMS))

    def test_progress_crossings(self):
        # Worker 1 serves 2,4,6,... . Around lane 4 the order is 6..20,2.
        # The repeated positions at 10..20 and 30..40 require visits.
        events = [[1,10,20],[2,25,27],[5,30,40]]
        self.assertEqual(progress.sweeps(4,0,50,events),
                         dict(peers=3,same=2,visits=3,blind_ns=20))
        self.assertEqual(progress.sweeps(4,0,50,[[5,10,10],[7,20,20]])["visits"],0)
        self.assertEqual(progress.sweeps(4,0,50,[[5,10,10],[25,20,20]])["visits"],1)
        self.assertEqual(progress.sweeps(4,0,50,[[1,10,10],[5,10,10]])["visits"],0)
        self.assertEqual(progress.sweeps(4,0,50,[])["blind_ns"],50)
        for bad in ([[3,10,40]],[[7,0,40]],[[7,10,50]],[[7,10,30],[27,29,32]]):
            with self.assertRaises(ValueError):
                progress.sweeps(4,0,50,bad)

    def test_progress_examples(self):
        self.assertEqual(progress.lower(121,100,1000),1019)
        self.assertEqual(progress.lower(99,100,1000),998)
        self.assertEqual(progress.lower(100,100,1000),1000)
        rows = segments.previous()
        with redirect_stdout(StringIO()) as out:
            segments.movement(rows)
        self.assertIn(out.getvalue().strip(),(ROOT/"docs/isolated-hosts.md").read_text())
        self.assertEqual([r["segments"]["progress"]["count"] for r in rows],[4,3,0,2])
        for field in ("blind_ns","visits","after_ns","same","finish"):
            bad = deepcopy(rows[1]["segments"]["progress"])
            bad["samples"][0][field] += 1
            with self.assertRaises(ValueError):
                progress.verify(bad,rows[1])

    def test_receive_observation(self):
        # Bracket a wall sample at 1 ms by monotonic samples at 310..312 us.
        trace = [3,280000,290000,300000,301000,310000,1000000,312000,990000,27,27]
        self.assertEqual(segments.classify(trace,20000,400000),("matched",300000,302000))
        first = [1,280000,0,*trace[3:]]
        self.assertEqual(segments.classify(first,20000,400000)[0],"matched")
        for j,value,kind in ((8,0,"missing"),(9,10,"partial"),(8,1,"invalid"),(8,1000001,"invalid")):
            bad = trace.copy()
            bad[j] = value
            self.assertEqual(segments.classify(bad,20000,400000),(kind,0,0))
        for source,j,value in ((trace,2,0),(trace,1,40000),(trace,7,410000),
                               (first,2,101),(first,7,299000),(first,10,0)):
            bad = source.copy()
            bad[j] = value
            with self.assertRaises(ValueError):
                segments.classify(bad,20000,400000)

    def test_reservation_clock(self):
        # The first slice took a free slot and has no reservation trace.
        spans = [([(1,9),(12,18),(250050,250080),(250090,250095)],[])]
        decisions = [("L",9,11,1,2,1),("T",20,250020,3000,2,249990),
                     ("U",250090,250090,0,0,0)]
        grants, = separated.reservations(spans,[decisions])
        self.assertEqual([e[6] for e in grants],[12,250050,250090])
        owner = dict(ring_async_commits=4,cleaner_deferred=2,cleaner_elapsed=1,cleaner_urgent=1)
        separated.verify_grants(owner,grants,250)
        for i,j,value in [(0,0,"F"),(0,4,1),(1,1,17),(1,2,250019),(1,6,250019),
                          (1,5,1000),(2,0,"L"),(2,3,1)]:
            bad = deepcopy(grants)
            bad[i][j] = value
            with self.assertRaises(ValueError):
                separated.verify_grants(owner,bad,250)
        for bad in (decisions[:1]*2, [("L",7,11,2,1,4)], [("U",250100,250100,0,0,0)]):
            with self.assertRaises(ValueError):
                separated.reservations(spans,[bad])
        with self.assertRaises(ValueError):
            separated.verify_grants(owner,grants[:-1],250)

    def test_cleaner_bypass_coverage(self):
        spans = [([(1,6)],[]), ([(1,5)],[]), ([(4,8),(9,12)],[]), ([(4,5)],[])]
        grants = [[],[],[["T",1,4,3,1,3,4,8]],[["U",4,4,0,0,0,4,5]]]
        separated.verify_limit(spans,grants)
        # Two bypass decisions in the correct minute are insufficient
        # if they do not cover the actual over-limit intervals.
        grants[2][0][-2:] = [9,12]
        with self.assertRaises(ValueError):
            separated.verify_limit(spans,grants)
        grants[2][0][-2:] = [4,9]
        with self.assertRaises(ValueError):
            separated.verify_limit(spans,grants)

    def test_prior_wait_bounds(self):
        # Two of 100 GETs establish the rank. Exempting one from a 13 ms
        # minimum wait costs one ns more than the difference to the bin floor.
        floor = 13_008_896
        w = dict(gets=100,dispatch_p99_ns=floor+123,p99_ns=14_000_000,
                 max_ns=16_000_000,rtt_p99_ns=200_000,blocked_ns=2*floor,
                 other_ns=floor-13_000_000+1)
        self.assertEqual(separated.wait_bounds(w),(12_999_999,1,200_000+w["other_ns"]))
        w["other_ns"] -= 1
        self.assertEqual(separated.wait_bounds(w)[1],2)
        w["blocked_ns"] = 0
        with self.assertRaises(ValueError):
            separated.wait_bounds(w)

    def test_control_across_seconds(self):
        # Slot 380 ties the next arrival. SET 381 holds its connection past
        # two GET arrivals in second 2. The largest wait must retain its SET.
        ends = [0]*20
        lines = []
        for j in range(800):
            seq,i = divmod(j,20)
            op = "SET" if (seq+i)%20 in (0,7,14) else "GET"
            due = j*2500000
            start = max(ends[i],due)
            ends[i] = {380:10**9,381:1090000000}.get(j,start+1000)
            lines.append(f"CLIENT {i+1} {seq} {op} {due} {start} {ends[i]}\n".encode())
        common = dict(gets=340,sets=60,refused=0,p99_ns=1000,rtt_p99_ns=1000,
                      dispatch_p99_ns=0,other_ns=0)
        windows = [dict(common,second=1,blocked_ns=0,late=1,max_ns=50000000),
                   dict(common,second=2,blocked_ns=125001000,late=2,max_ns=87501000)]
        client = b"".join(lines)
        row = dict(plan=dict(rate=400,seconds=2,clients=20,mixed_records=1),
                   LOAD=dict(completed=800),windows=windows,log=sha256(client).hexdigest())
        record = separated.arrivals.analyze(row,client)
        separated.arrivals.verify(row,record)
        self.assertIsNone(record[0]["peak"])
        self.assertEqual(record[1]["waits_13ms"],2)
        self.assertEqual(record[1]["peak"]["first"][:2],[381,"SET"])
        self.assertEqual(record[1]["peak"]["prior_ns"],87500000)
        for bad in (b"".join(lines[:-1]),client+lines[-1],client.replace(b"2 20 GET",b"2 20 SET")):
            with self.assertRaises(ValueError):
                separated.arrivals.analyze(dict(row,log=sha256(bad).hexdigest()),bad)

    def test_segment_results(self):
        rows = list(map(json.loads,segments.ARCHIVE.read_bytes().splitlines()))
        segments.verify(rows)
        doc = (ROOT/"docs/segments.md").read_text()
        for table in segments.TABLES:
            with redirect_stdout(StringIO()) as out:
                table(rows)
            self.assertIn(out.getvalue().strip(),doc)
        self.assertEqual(sum(r["checked"] for r in rows),464000)
        self.assertEqual(sum(r["SET"]["samples"] for r in rows),576000)
        self.assertEqual(sum(r["CHURN"]["ttl_writes"] for r in rows),36000)
        self.assertEqual(sum(r["GET"]["samples"] for r in rows),3264000)
        for r in rows:
            self.assertEqual((r["info"]["pages_written"]-4)*4096,r["target"]["io"]["bytes_written"])
        late = [separated.probes.misses(r) for r in rows]
        by_size = {mss:sum(n for n,m in zip(late,isolated.MSS,strict=True) if m == mss)
                   for mss in set(isolated.MSS)}
        self.assertEqual(by_size,{1420:38263,8856:26849})
        self.assertEqual(sum(w["late"] <= 68 for r in rows for w in r["windows"]),1)
        self.assertEqual([r["segments"]["progress"]["count"] for r in rows if "joined" in r],
                         [3,2,3,2])
        received = [x["receive"][8] for x in rows[0]["segments"]["progress"]["samples"]]
        self.assertEqual(max(received)-min(received),72)
        self.assertEqual(rows[6]["segments"]["progress"]["origin"]["before_ns"],11024125)
        counts = [r["segments"]["groups"]["get"] for r in rows if "joined" in r]
        self.assertEqual([sum(g[k] for g in counts) for k in ("n","matched","before","after")],
                         [27697,21780,18902,3])
        with self.assertRaises(ValueError):
            separated.verify(rows)
        for bad in (rows[1:],rows[::-1],rows[:4]+rows[:4]):
            with self.assertRaises(ValueError):
                segments.verify(bad)
        for path,value in (
            (("tcp",1,0),1),
            (("tcp",1,1),8856),
            (("tcp",1,2),8844),
            (("tcp",1,5),-1),
            (("tcp",1,7),0),
            (("classes",0,1),0),
            (("classes",2,2),1),
            (("groups","get","attempts"),0),
            (("groups","get","before"),408000),
            (("groups","get","matched"),0),
            (("groups","set","partial"),72000),
            (("progress","count"),0),
            (("progress","origin","before_ns"),-1),
            (("progress","origin","slot"),0),
            (("progress","origin","witness",0),480000),
            (("progress","samples",0,"receive"),[]),
            (("progress","samples",0,"receive",1),0),
        ):
            bad = deepcopy(rows[0])
            dest = bad["segments"]
            for key in path[:-1]:
                dest = dest[key]
            dest[path[-1]] = value
            with self.subTest(path=path),self.assertRaises(ValueError):
                segments.verify_row(bad)
        for i,key in ((0,"groups"),(0,"progress"),(2,"arrivals")):
            bad = deepcopy(rows[i])
            del (bad if i == 2 else bad["segments"])[key]
            with self.assertRaises(ValueError):
                segments.verify_row(bad)
        bad = deepcopy(rows[2])
        bad["segments"] = deepcopy(rows[1]["segments"])
        with self.assertRaises(ValueError):
            segments.verify_row(bad)

    def test_isolated_results(self):
        rows = list(map(json.loads,separated.ARCHIVE.read_text().splitlines()))
        separated.verify(rows)
        doc = (ROOT/"docs/isolated-hosts.md").read_text()
        for table in separated.TABLES:
            with redirect_stdout(StringIO()) as out:
                table(rows)
            self.assertIn(out.getvalue().strip(),doc)
        self.assertEqual(sum(r["checked"] for r in rows),464000)
        self.assertEqual(sum(r["SET"]["samples"] for r in rows),576000)
        self.assertEqual(sum(r["CHURN"]["ttl_writes"] for r in rows),36000)
        for bad in (rows[:-1],rows[::-1],rows[:4]+rows[:4]):
            with self.assertRaises(ValueError):
                separated.verify(bad)
        for name in ("client","server"):
            bad = deepcopy(rows[0])
            bad["target"]["kernel"] = bad["kernels"][name]
            with self.assertRaises(ValueError):
                separated.verify_row(bad,1)
        for path in (("target","kernel"),("log",),("clock","observers"),("clock","polls"),
                     ("joined","trace")):
            bad = deepcopy(rows)
            dest,source = bad[0],bad[1]
            for key in path[:-1]:
                dest,source = dest[key],source[key]
            dest[path[-1]] = source[path[-1]] if path[0] != "target" else "0"*64
            with self.assertRaises(ValueError):
                separated.verify(bad)
        for i,path,value in (
            (0,("info","scratch_cleaner_delay_us"),250),
            (0,("grants",),[]),
            (1,("effect","late",0),-1),
            (1,("effect","saved",3),999999),
            (1,("effect","fixed",2),-1),
            (1,("arrivals",28,"peak","server","after_ns"),0),
            (1,("arrivals",28,"peak","server","witness"),None),
            (1,("arrivals",28,"peak","previous_finish_ns"),0),
            (1,("arrivals",28,"peak","first",1),"GET"),
            (1,("control_arrivals",),1),
            (1,("target","io","num_read_ops"),10),
            (1,("target","io","bytes_written"),4097),
            (1,("target","io","bytes_written"),rows[1]["target"]["io"]["bytes_written"]+4096),
            (1,("info","logical_bytes"),0),
            (1,("target","ns"),1),
            (1,("owner_scheduler",1),-1),
            (1,("info","owners",0,"cleaner_deferred"),100000),
            (2,("GET_8192","samples"),1),
            (2,("effect",),{}),
            (2,("control_arrivals",),1),
            (3,("info","scratch_pcie"),1),
            (7,("checked",),57999),
        ):
            bad = deepcopy(rows[i])
            dest = bad
            for key in path[:-1]:
                dest = dest[key]
            dest[path[-1]] = value
            with self.assertRaises(ValueError):
                separated.verify_row(bad,i+1)

    def test_cleaner_comparison(self):
        rows = list(map(json.loads,polls.CLEANERS.read_text().splitlines()))
        polls.verify(rows,local=True,cleaners=True)
        with redirect_stdout(StringIO()) as out:
            polls.cleaner_table(rows)
        self.assertIn(out.getvalue().strip(),(ROOT/"docs/cleaner-slots.md").read_text())
        self.assertEqual(sum(r["checked"] for r in rows),464000)
        self.assertEqual(sum(r["SET"]["samples"] for r in rows),115200)
        for bad in (rows[:4], rows[::-1], rows[:4]+rows[:4]):
            with self.assertRaises(ValueError):
                polls.verify(bad,local=True,cleaners=True)
        with self.assertRaises(ValueError):
            polls.verify(rows,local=True)
        for i,path in (
            (0,("info","owners",0,"cleaner_deferred")),
            (1,("info","owners",0,"cleaner_elapsed")),
            (2,("info","scratch_cleaner_delay_us")),
            (3,("read_delay_us",)),
            (5,("info","owners",0,"ring_min_free_pages")),
            (6,("windows",0,"gets")),
            (7,("checked",)),
        ):
            bad = deepcopy(rows[i])
            parent = bad
            for k in path[:-1]:
                parent = parent[k]
            parent[path[-1]] += 1000000
            with self.assertRaises(ValueError):
                polls.verify_row(bad,True)

    def test_cleaning_occupancy(self):
        # Clip outer edges. Owner 1 ends at the same time that owner 2 starts.
        cleaning = [([(2,12),(18,24)], [12,24]), ([(11,15)],[15]),
                    ([(15,19)],[19]), ([(22,26)],[26])]
        intervals = [[] for _ in range(5)]
        self.assertEqual(polls.occupancy(cleaning,10,20,intervals=intervals),
                         dict(elapsed=[0,8,2,0,0],occupied=[4,4,4,0],duration=10))
        self.assertEqual(intervals,[[],[(10,11),(12,15),(15,18),(19,20)],[(11,12),(18,19)],[],[]])
        self.assertEqual(polls.matched(dict(strata=[[0,1,1,10,3,5,2],[0,1,2,5,0,20,2],
                                                    [0,2,2,10,10,0,0]])),(10,15.0,25.0))
        cleaning[1] = ([(11,15),(14,16)],[15,16])
        with self.assertRaises(ValueError):
            polls.occupancy(cleaning,10,20)

    def test_direct_overlap(self):
        intervals = [[],[(10,20)],[(20,30)],[(30,40)],[(40,50)]]
        # A late GET that finishes exactly at 250 us after shortening still
        # misses. Never count a cleaner starting at the end of the read.
        requests = [(11,30,0),(24,41,17),(36,40,1),(50,10050,5000),(0,0,10),(40,50,-1)]
        raw,client = [],[]
        for i,(a,b,excess) in enumerate(requests,1):
            raw.append(timing.REQUEST.pack(i,0,1,0,0,1,2,a,b,0,0,b+2,b+3,0,0,0,0,0,0))
            client.append(f"CLIENT {i} 0 GET 0 0 {250000+excess}\n".encode())
        row = dict(LOAD=dict(completed=len(raw)))
        self.assertEqual(separated.direct_effect(row,b"".join(client),b"".join(raw[::-1]),intervals),
                         dict(late=[2,0,1,1,1],saved=[1,0,1,1,0],fixed=[2,3,3,3]))

    def test_probe_intervals(self):
        # SET on owner 0. Its check ends at 10, data starts at 20.
        # Two overlapping local GETs cover [11,18). A second owner
        # cannot extend the overlap even with a longer request.
        raw = timing.REQUEST.pack(1,0,2,0,0,1,2,20,21,22,23,24,25,3,10,0,0,0,0)
        for i,(owner,a,b) in enumerate(((0,11,15),(0,13,18),(1,9,21),(0,20,25)),2):
            raw += timing.REQUEST.pack(i,0,1,owner,owner,1,2,a,b,0,0,b,b+1,0,0,0,0,0,0)
        row = dict(LOAD=dict(completed=5),joined=dict(trace=sha256(raw).hexdigest(),reads=[3,1,0,0]))
        x = probes.intervals(row,raw)
        self.assertEqual(x["checks"],[1,0,0,0])
        self.assertEqual(x["after_check"],[1,10,10,10,1])
        self.assertEqual(x["read_overlap"],[1,7,7,7,1])
        with self.assertRaises(ValueError):
            probes.intervals(row,raw[::-1])
        activity = overlap.activity(raw,6,11)
        self.assertFalse(probes.intersects(activity[0],1,2))
        self.assertTrue(probes.intersects(activity[0],1,3))
        self.assertTrue(probes.intersects(activity[0],23,25))
        self.assertFalse(probes.intersects(activity[0],24,25))
        self.assertFalse(probes.intersects(activity[1],5,23))

    def test_read_deadline_and_owner(self):
        # One SET covers the entire first round. Every GET takes exactly
        # the deadline on the server, one reply measures just under it
        # on the independent client clock.
        owners = timing.layout(100)
        origins,client,server = [],[],[]
        expected = 0
        for i,(key,put) in enumerate(timing.requests(100,20)):
            owner = owners[key]
            origins.append(owner)
            due = 25_000_000*i
            a = 9_000_000_000+due
            end = a+(490_000_000 if not i else timing.TARGET)
            elapsed = end-a-int(i == 1)
            if not put and elapsed >= timing.TARGET and owner != origins[0]:
                expected += 1
            op = "SET" if put else "GET"
            client.append(f"CLIENT {i+1} 0 {op} {due} {due} {due+elapsed}\n")
            server.append(timing.REQUEST.pack(i+1,0,1+put,owner,owner,a,a,a,end,end if put else 0,
                          end if put else 0,end,end,0,0,0,0,0,0))
        data,raw = "".join(client).encode(),b"".join(reversed(server))
        row = dict(plan=dict(keys=100,rate=40),LOAD=dict(completed=20),log=sha256(data).hexdigest(),
                   joined=dict(trace=sha256(raw).hexdigest(),origins=origins))
        with TemporaryDirectory() as folder:
            path = Path(folder)
            (path/"client").write_bytes(data)
            (path/"requests.bin").write_bytes(raw)
            row.update(probes.delayed(row,path))
            (path/"client").write_bytes(data[:-1])
            with self.assertRaises(ValueError):
                probes.delayed(row,path)
        self.assertTrue(0 < expected < 16)
        self.assertEqual(len(probes.first_reads(row)),16)
        self.assertEqual([sum(t[k] for t in row["slow"])
                          for k in ("long","late","local_clear","all_clear")],[17,16,expected,0])

    def test_join(self):
        row,data,raw = example()
        t = timing.join(row,data,raw)
        self.assertEqual(t["busy"]["times"]["outside"],[140000,140000,0])
        self.assertEqual(t["busy"]["combined"],1)
        self.assertEqual(sum(g["n"] for g in t["free"]),33)
        self.assertEqual(sum(g["times"]["io"][0] for g in t["free"]),3_300_000)
        for g in t["free"]+[t["busy"]]:
            report.verify_group(g)
        # This send requires a second credit on its connection.
        row["plan"]["pipeline_depth"] = 1
        with self.assertRaisesRegex(ValueError,"credit"):
            timing.join(row,data,raw)

    def test_corrupt(self):
        row,data,raw = example()
        size = timing.REQUEST.size
        for blob in (raw[:-1],raw[:size]+raw[:-size]):
            with self.assertRaises(ValueError):
                timing.join(row,data,blob)
        for different in (data+b" ",data.replace(b"CLIENT 1 ",b"CLIENT 2 ",1)):
            with self.assertRaises(ValueError):
                timing.join(row,different,raw)
        for index in (2,3,4,5):
            changed = list(timing.REQUEST.unpack_from(raw))
            changed[index] += 1 if index != 5 else 100000
            with self.assertRaises(ValueError):
                timing.join(row,data,timing.REQUEST.pack(*changed)+raw[size:])
        for label,key in (("GET_AHEAD","free"),("PIPELINE","peak"),("GET","p99_ns"),("GET_LATE","blocked")):
            altered = deepcopy(row)
            altered[label][key] += 1
            with self.assertRaises(ValueError):
                timing.join(altered,data,raw)

    def test_partitions(self):
        g = timing.Group()
        report.verify_group(g.summary())
        for service,remaining in ((250000,0),(1,250000),(250000,250000),(120000,130000),
                                  (250000,-1),(1,1)):
            g.add(0,service+remaining,(service,)+(0,)*11,False)
        result = g.summary()
        report.verify_group(result)
        self.assertEqual([result[k] for k in timing.SPLITS],[1,1,1,1])
        self.assertEqual(result["negative"],1)
        result["both"] += 1
        with self.assertRaises(ValueError):
            report.verify_group(result)

    def test_probe(self):
        row = dict(trial=1,rate=4000,width=0,remote=0,binary="0"*64,server_binary="1"*64,
                   output="ping_only=1 keys=0 value_bytes=0 clients=20 rate=4000 seconds=5 poll_workers=2\n"
                   "LOAD completed=20000 in_window=20000 drain_ns=0\n"
                   "DISPATCH after_get=0 after_set=0 blocked_ns=0 other_ns=20000\n"
                   "PING samples=20000 dispatch_p99_ns=1 rtt_p99_ns=9 p50_ns=10 p99_ns=10 "
                   "p999_ns=10 p9999_ns=10 max_ns=10\n"
                   "PING_SUM dispatch_ns=20000 rtt_ns=180000 elapsed_ns=200000\n")
        self.assertEqual(controls.parse(row,1)["p99_ns"],10)
        for old,new in (("PING ","GET "),("clients=20","clients=19"),("samples=20000","samples=0"),
                        ("other_ns=20000","other_ns=0"),("drain_ns=0","drain_ns=1")):
            with self.assertRaises(ValueError):
                controls.parse(dict(row,output=row["output"].replace(old,new)),1)

    def test_read_caps(self):
        # 100 commands allow one late reply. Equal threshold values
        # must cross together, including equality at the deadline.
        self.assertIsNone(timing.read_caps(100,[0])["max_ns"])
        self.assertEqual(timing.read_caps(100,[-1,0])["max_ns"],-1)
        self.assertEqual(timing.read_caps(100,[0,1])["max_ns"],0)
        for reads in ([50_000,50_000,100_000],[1,2,3],[200_000,200_001,249_999]):
            times = [(250_000,io) for io in reads]+[(249_999,0)]*97
            result = timing.read_caps(100,[timing.TARGET-e+io for e,io in times if e >= timing.TARGET])
            def misses(c):
                return sum(e-io+min(c,io) >= timing.TARGET for e,io in times)
            self.assertEqual(result["late"],list(map(misses,timing.CAPS)))
            self.assertLessEqual(misses(result["max_ns"]),1)
            self.assertGreater(misses(result["max_ns"]+1),1)


    def test_host_results(self):
        prior = set()
        for label in ("hosts","compact"):
            root = report.ARCHIVE.parent
            rows = list(map(json.loads,(root/(label+".jsonl")).read_text().splitlines()))
            probes = list(map(json.loads,(root/(label+"-controls.jsonl")).read_text().splitlines()))
            report.verify(rows)
            exchange = controls.verify(probes)
            doc = (ROOT/"docs/pipeline-hosts.md").read_text()
            for function,data in ((report.table,rows),(report.widths,rows),(controls.table,probes)):
                with redirect_stdout(StringIO()) as out:
                    function(data)
                self.assertIn(out.getvalue().strip(),doc)
            if label == "hosts":
                reference = rows[0]
                self.assertTrue(all(r["joined"]["caps"]["max_ns"] == -1 for r in rows if "joined" in r))
            else:
                for k in ("server_binary","client_binary"):
                    self.assertEqual(rows[0][k],reference[k])
                values = list(map(json.loads,(root/"compact-overlap.jsonl").read_text().splitlines()))
                self.assertEqual(len(values),8)
                with redirect_stdout(StringIO()) as out:
                    report.sensitivity(rows)
                self.assertIn(out.getvalue().strip(),doc)
                with redirect_stdout(StringIO()) as out:
                    overlap.table(rows,values)
                self.assertIn(out.getvalue().strip(),doc)
                for k in ("queue_ns","without_read_write","probe_ns","write_ns"):
                    with self.assertRaises(ValueError):
                        overlap.verify(rows[4],dict(values[0],**{k:-1}))
                bad = deepcopy(rows[0])
                bad["joined"]["caps"]["max_ns"] = 0
                with self.assertRaises(ValueError):
                    report.verify_trace(bad)
            self.assertEqual(sum(r["LOAD"]["completed"] for r in rows),14_400_000)
            self.assertEqual(sum(r["SET"]["samples"] for r in rows),2_160_000)
            self.assertEqual(sum(r["checked"] for r in rows),1_160_000)
            self.assertEqual(sum(r["samples"] for r in exchange),560_000)
            self.assertEqual({r["binary"] for r in probes if r["remote"]},{rows[0]["client_binary"]})
            self.assertTrue(all(not any(r["joined"]["reads"]) for r in rows if r["info"]["cache_mib"]))
            self.assertTrue(prior.isdisjoint(r["log"] for r in rows))
            prior.update(r["log"] for r in rows)
            for key in ("checked","reopened","rebind_ns"):
                with self.assertRaises(ValueError):
                    report.verify_row(dict(rows[0],**{key:0}),1)
            for field,key in (("GET_AHEAD","free"),("CAPACITY","offered"),("GET_SUM","dispatch_ns"),
                              ("GET_LATE","blocked"),("PIPELINE","overlapped")):
                row = deepcopy(rows[1])
                row[field][key] += 1
                with self.assertRaises(ValueError):
                    report.verify_row(row,2)
            for field in ("digest","case","kernels","log"):
                with self.assertRaises(ValueError):
                    report.verify([dict(rows[0],**{field:rows[2][field] if field != "kernels"
                                                  else rows[0]["kernels"] | {"client":"c"*64}}),*rows[1:]])
            changed = deepcopy(probes)
            changed[1]["remote"] = 1-changed[1]["remote"]
            with self.assertRaises(ValueError):
                controls.verify(changed)

    def test_poll_results(self):
        rows = list(map(json.loads,polls.ARCHIVE.read_text().splitlines()))
        pings = list(map(json.loads,polls.ARCHIVE.with_name("polls-controls.jsonl").read_text().splitlines()))
        polls.verify(rows)
        probes.verify_controls(rows,pings)
        doc = (ROOT/"docs/qpair-clock.md").read_text()
        for function in (*polls.TABLES,controls.table):
            with redirect_stdout(StringIO()) as out:
                function(pings if function == controls.table else rows)
            self.assertIn(out.getvalue().strip(),doc)
        self.assertEqual(sum(r["checked"] for r in rows),464000)
        self.assertEqual(sum(r["SET"]["samples"] for r in rows),1152000)
        self.assertEqual([i for i,r in enumerate(rows) if "clock" in r],[0,1,6,7])
        for path in (("wall","occupied",1),("wall","elapsed",0),("strata",0,3),
                     ("load",1,1,0,1),("groups","long","past")):
            r = deepcopy(rows[0])
            parent = r["clock"]
            for field in path[:-1]:
                parent = parent[field]
            parent[path[-1]] += 1
            with self.assertRaises(ValueError):
                polls.verify_clock(r)
        for field,value in (("no_queue",[-1]*len(polls.CAPS)),("queue_only",0)):
            r = deepcopy(rows[0])
            r["clock"]["residual"][field] = value
            with self.assertRaises(ValueError):
                polls.verify_clock(r)
        bad = deepcopy(rows[2])
        bad["clock"] = rows[0]["clock"]
        with self.assertRaises(ValueError):
            polls.verify_row(bad,False)
        for invalid in (rows[:-1], rows[:7]+rows[:1], rows[::-1]):
            with self.assertRaises(ValueError):
                polls.verify(invalid)

    def test_probe_results(self):
        rows = list(map(json.loads,probes.ARCHIVE.read_text().splitlines()))
        pings = list(map(json.loads,probes.ARCHIVE.with_name("probes-controls.jsonl").read_text().splitlines()))
        probes.verify(rows)
        probes.verify_controls(rows,pings)
        doc = (ROOT/"docs/probe-hosts.md").read_text()
        for function in (*probes.TABLES,controls.table):
            with redirect_stdout(StringIO()) as out:
                function(pings if function == controls.table else rows)
            self.assertIn(out.getvalue().strip(),doc)
        traced = [r for r in rows if "prefixes" in r]
        self.assertEqual(sum(len(probes.first_reads(r)) for r in traced),200)
        for i,key in enumerate(("ring_queued_probe_gets","ring_probe_scan_gets",
                                "overlap_publications","early_probe_reads"),1):
            for r in rows:
                if probes.policy(r) == list(pair.POLICIES)[i]:
                    self.assertGreater(probes.total(r,key),0)
        for i,key,val in ((0,"ring_queued_probe_reads",0),(1,"ring_queued_probe_gets",-1),
                          (2,"ring_probe_scan_gets",99999),(3,"overlap_readers",0),
                          (4,"early_probe_reads",99999)):
            bad = deepcopy(rows[i])
            bad["info"]["owners"][0][key] = val
            with self.assertRaises(ValueError):
                probes.check_extra(bad)
        for stage in ("checks","read_overlap","get_queue","set_server"):
            bad = deepcopy(rows[0])
            bad["intervals"][stage][0] += 1
            with self.assertRaises(ValueError):
                probes.check_extra(bad)
        for field in ("all_clear","local_clear","long","reads"):
            bad = deepcopy(rows[0])
            bad["slow"][0][field] = bad["GET"]["samples"]
            with self.assertRaises(ValueError):
                probes.check_extra(bad)
        for i in (0,1,2,3,4,5):
            bad = deepcopy(rows[0])
            bad["prefixes"][0][0][i] = 10**16
            with self.assertRaises(ValueError):
                probes.check_extra(bad)
        bad = deepcopy(rows[0])
        bad["prefixes"][0].pop()
        with self.assertRaises(ValueError):
            probes.check_extra(bad)
        with self.assertRaises(ValueError):
            probes.check_extra(dict(rows[5],prefixes=rows[0]["prefixes"]))
        with self.assertRaises(ValueError):
            probes.verify_controls(rows,[dict(r,binary="0"*64) for r in pings])
        bad = deepcopy(pings)
        bad[0]["kernels"]["client"] = bad[0]["kernels"]["server"]
        with self.assertRaises(ValueError):
            probes.verify_controls(rows,bad)

    def test_four_minute_runs(self):
        root = report.ARCHIVE.parent
        rows = list(map(json.loads,(root/"sustain.jsonl").read_text().splitlines()))
        reference = json.loads((root/"compact.jsonl").read_text().splitlines()[0])
        report.verify(rows,True)
        for name in ("client_binary","server_binary"):
            self.assertEqual({row[name] for row in rows},{reference[name]})
        self.assertEqual(sum(row["SET"]["samples"] for row in rows),2_304_000)
        self.assertEqual(sum(row["checked"] for row in rows),232_000)
        self.assertEqual(sum(row["LOAD"]["completed"] for row in rows),15_360_000)
        with redirect_stdout(StringIO()) as out:
            report.sustained_table(rows)
        self.assertIn(out.getvalue().strip(),(ROOT/"docs/pipeline-hosts.md").read_text())
        with self.assertRaises(ValueError):
            report.verify_row(rows[0],1)
        with self.assertRaises(ValueError):
            report.verify_row(dict(rows[0],info=rows[0]["info"] | {"scratch_slot":122}),1,True)
        with self.assertRaises(ValueError):
            report.verify_row(dict(rows[0],windows=rows[0]["windows"][:60]),1,True)
        with self.assertRaises(ValueError):
            report.verify_row(dict(rows[0],joined={}),1,True)

    def test_long_exchange(self):
        row = json.loads(report.ARCHIVE.read_text().splitlines()[-1])
        excerpt = json.loads(report.ARCHIVE.with_name("hosts-stall.json").read_text())
        r = analyze(row,excerpt)
        self.assertEqual((r["slot"],r["lane"],r["seq"]),(148925,6,7446))
        self.assertEqual((r["reads"],r["writes"],r["blocked"],r["max_ahead"]),(34,6,39,41))
        self.assertEqual((r["server_ns"],r["read_ns"],r["after_send_lower_ns"]),(146346,127227,206804945))
        self.assertEqual((r["other_connections"],r["concurrent"],r["same_worker"]),(19,786,372))
        for key in ("events","concurrent"):
            other = deepcopy(excerpt)
            other[key][1] = other[key][0]
            with self.assertRaises(ValueError):
                analyze(row,other)


if __name__ == "__main__":
    unittest.main()
