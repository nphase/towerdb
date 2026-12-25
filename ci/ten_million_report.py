# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the ten-million-key high-fill cut with client, memory and device records."""
import argparse
import json
from pathlib import Path

from array_sector_report import ROOT, audit, check, inventory, measure, table, validate as sector_checks
from continuous_report import Plan, windows
from sparse_scan_report import retired
from stream_check import meets_deadline, TARGET_NS
from poll_report import SSD_FLOOR

ARCHIVE = ROOT/"docs/results/ten-million"
PRIOR = 9437184
PLAN = Plan(10_000_000,4,20)
PAGES = 405504
CUT = 63


def waiting(w,threshold):
    """Fewest GETs that must have waited at least threshold for a pipeline slot."""
    n = w["gets"]
    check(0<threshold and 0<=w["late"]<=n and 0<=w["blocked_ns"] and
          0<=w["dispatch_p99_ns"]<=w["p99_ns"]<=w["p999_ns"]<=w["max_ns"],
          "invalid wait inputs")
    # Sort by slot wait, descending. Each rank is bounded by the
    # corresponding dispatch and elapsed ranks, since both include wait.
    limits = sorted({0,w["late"],n//1000,n//100,n})
    extra = w["blocked_ns"]
    bands = []
    for lo,hi in zip(limits,limits[1:]):
        ceiling = (w["max_ns"] if lo<n//1000 else
                   w["p999_ns"] if lo<n//100 else w["dispatch_p99_ns"])
        if lo>=w["late"]:
            ceiling = min(ceiling,TARGET_NS-1)
        extra -= (hi-lo)*min(ceiling,threshold-1)
        if ceiling>=threshold:
            bands.append((hi-lo,ceiling-threshold+1))
    # Give the largest available ceilings to the fewest exceptions.
    count = 0
    for slots,increment in bands:
        if extra<=0:
            break
        take = min(slots,(extra+increment-1)//increment)
        count += take
        extra -= take*increment
    check(extra<=0,"wait sum exceeds per-rank limits")
    return count


def floor_p99(seconds):
    """Largest duration with a guaranteed count above the nearest-rank tail allowance."""
    allowance = sum(w["gets"] for w in seconds)//100
    lo,hi = 0,max(w["max_ns"] for w in seconds)+1
    while lo+1<hi:
        mid = (lo+hi)//2
        if sum(waiting(w,mid) for w in seconds)>allowance:
            lo = mid
        else:
            hi = mid
    return lo


def memory(samples,stages):
    check(set(samples)==set(stages),"incorrect process memory stages")
    last = 0
    for stage in stages:
        sample = samples[stage]
        check(set(sample)=={"VmRSS","VmHWM"} and
              all(type(v) is int and v>0 and v%1024==0 for v in sample.values()) and
              sample["VmHWM"]>=max(sample["VmRSS"],last),"invalid memory observation")
        last = sample["VmHWM"]


def validate(row,shape,prep,ledger,expected,seconds):
    sector_checks("ten",row,shape,prep,ledger,expected,plan=(PLAN,PAGES,CUT),counts=(32,))
    check(0<expected["high"]<=min(ledger["changed"],PLAN.keys-PRIOR) and
          PRIOR<=expected["highest"]<PLAN.keys,"missing changes beyond previous population")
    check(len(seconds)==ledger["windows"] and sum(w["gets"]+w["sets"] for w in seconds)<=ledger["replies"]
          and sum(w["sets"] for w in seconds)<=ledger["acknowledged_sets"],"wrong completed windows")
    missed = 0
    for i,w in enumerate(seconds,1):
        check(w["second"]==i and w["gets"]+w["sets"]==PLAN.rate and not w["refused"],
              "incomplete scheduled second")
        missed += not meets_deadline(w["gets"],w["late"],w["p99_ns"],w["max_ns"])
    memory(row["memory"],("loaded","stopped"))
    for run in row["passes"]:
        memory(run["memory"],("opened","verified"))
    for o,n in zip(shape["owners"],retired(row),strict=True):
        pages = o["packed"]["pages"]
        check(89*(PAGES-514)<100*pages<90*(PAGES-514) and n>0,"unexpected load or no cleanup")
    return missed


def report(counter,path=ARCHIVE):
    row = json.loads((path/"result.json").read_text())
    prep = []
    ledger = audit(path/"epochs",report=prep.append)
    shape = measure(counter,0,PLAN.keys,PLAN.owners,2)
    expected = inventory(path,PLAN,ledger,prior_keys=PRIOR)
    seconds = list(windows(path))
    inputs = row,shape,prep,ledger,expected,seconds
    missed = validate(*inputs)
    v = row["verification"]
    table(["Replies","Acknowledged SETs","Changed keys","Changed above prior range","In flight",
           "Pending SETs","Previous values","New values","Checked per open"],
          [[v["replies"],v["acknowledged_sets"],v["changed"],expected["high"],v["unresolved"],
            v["pending_sets"],v["pending_previous"],v["pending_attempted"],v["checked"]]])
    table(["Seconds","GETs","SETs","Refused","Late GETs","Missed seconds","Worst second",
           "Worst GET p99 ms"],
          [[len(seconds),*(sum(w[k] for w in seconds) for k in ("gets","sets","refused","late")),missed,
            max(seconds,key=lambda w:w["p99_ns"])["second"],f'{max(w["p99_ns"] for w in seconds)/1e6:.3f}']])
    timing = []
    for data in (seconds[:60],seconds):
        timing.append([len(data),sum(w["gets"] for w in data),max(w["backlog"] for w in data),
                       sum(waiting(w,SSD_FLOOR) for w in data),sum(w["own_late"] for w in data),
                       f"{floor_p99(data)/1e6:.6f}"])
    table(["Seconds","GETs","Peak boundary backlog","Wait ≥47.185920 ms, minimum",
           "Still late after slot release","Slot wait p99 ≥ ms"],timing)
    devices = []
    for i,(o,r,n) in enumerate(zip(shape["owners"],row["recovered"],retired(row),strict=True)):
        pages = o["packed"]["pages"]
        devices.append([i,o["keys"],pages,f"{100*pages/(PAGES-514):.3f}%",n,r["ring_data_pages"],
                        r["commit_generations"]])
    table(["Owner","Keys","Initial pages","Initial fill","Retired ≥","Recovered pages",
           "Generation"],devices)
    traffic = []
    ram = []
    def record(label,values):
        for stage,sample in values:
            ram.append([label,stage,*(f'{sample[k]/2**20:.2f}' for k in ("VmRSS","VmHWM"))])
    record("Writer",[(k,row["memory"][k]) for k in ("loaded","stopped")])
    for i,run in enumerate(row["passes"],1):
        s, = run["scans"]
        c = run["counters"]
        traffic.append([i,"Sectors" if run["sector_gets"] else "Pages",f'{run["ready_ns"]/1e9:.3f}',
                        f'{s["elapsed_ns"]/1e9:.3f}',round(PLAN.keys*1e9/s["elapsed_ns"]),
                        sum(run["startup_io"]["bytes_read"]),sum(s["num_read_ops"]),
                        sum(s["bytes_read"]),sum(c["mget_bytes_saved"])])
        record(f"Open {i}",[(k,run["memory"][k]) for k in ("opened","verified")])
    table(["Pass","Reads","Open s","Scan s","Keys/s","Startup bytes","Scan reads","Scan bytes",
           "Array bytes saved"],traffic)
    table(["Process","Stage","Resident MiB","Peak MiB"],ram)
    return inputs


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",type=Path)
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
