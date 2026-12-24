# SPDX-License-Identifier: BUSL-1.1
"""Independent clocks, lane order, overlap and restart evidence."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import pipe_report as report
import pipe_timing as timing
import pipe_controls as controls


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
               GET_AHEAD=dict(samples=34,free=33,max=1,p99=1,p999=1,p9999=1,
                              free_rtt_only=33,free_both=0,free_dispatch_only=0,free_combined=0))
    for name,values in ops.items():
        row[name] = {k:timing.percentile(sorted(values),bp) for k,bp in
                     (("p50_ns",5000),("p99_ns",9900),("p999_ns",9990),("p9999_ns",9999))}
        row[name+"_SUM"] = dict(elapsed_ns=sum(values))
    row["GET"]["rtt_p99_ns"] = row["GET"]["p99_ns"]
    return row,data,b"".join(reversed(server))


class Replay(unittest.TestCase):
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
        for label,key in (("GET_AHEAD","free"),("PIPELINE","peak"),("GET","p99_ns")):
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


if __name__ == "__main__":
    unittest.main()
