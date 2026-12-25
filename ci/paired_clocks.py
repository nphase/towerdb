# SPDX-License-Identifier: BUSL-1.1
"""Compare host and guest progress in the same two wall-clock minutes, without a database."""
import argparse
from concurrent.futures import ProcessPoolExecutor
import json
import os
from pathlib import Path
import time

from clock_control import CPUS, THRESHOLD
from durable_report import check

SECOND = 10**9
ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/continuous/clocks"


def bracket():
    begin = time.monotonic_ns()
    utc = time.time_ns()
    end = time.monotonic_ns()
    return utc-(begin+end)//2,end-begin


def measure(start,cpu):
    if cpu is not None:
        os.sched_setaffinity(0,{cpu})
    clock = time.monotonic_ns
    offset,width = bracket()
    zero = start*SECOND-offset
    check(clock()<zero,"missed shared start")
    while clock()<zero:
        time.sleep(.0005)
    previous = clock()
    initial = previous-zero
    samples = []
    for i in range(120):
        deadline = zero+(i+1)*SECOND
        maximum = at = count = slow = 0
        while previous<deadline:
            if cpu in (0,9,None):
                time.sleep(.002)
            now = clock()
            delta = now-previous
            if delta>maximum:
                maximum,at = delta,previous-zero
            count += 1
            slow += delta>=THRESHOLD
            previous = now
        samples.append([count,slow,at,maximum,previous-zero])
    final,last_width = bracket()
    return dict(cpu=cpu,initial_ns=initial,drift_ns=final-offset,bracket_ns=max(width,last_width),samples=samples)


def run(mode,start,path):
    check(0<start-time.time()<60,"choose a shared UTC start within the next minute")
    if mode=="guest":
        cpus = (*CPUS,9)
        check(set(cpus)<=os.sched_getaffinity(0),"missing guest CPU")
    else:
        cpus = (None,)
    with path.open("x") as dest,ProcessPoolExecutor(max_workers=len(cpus)) as pool:
        jobs = [pool.submit(measure,start,cpu) for cpu in cpus]
        data = [j.result(timeout=190) for j in jobs]
        json.dump(dict(start=start,mode=mode,data=data),dest,separators=(",",":"))
        dest.write("\n")


def compare(host,guest):
    """Use the same UTC second labels. Do not subtract times from different machines."""
    check(type(host["start"]) is int and host["start"]==guest["start"],"different clock origins")
    rows = []
    for result,mode,cpus in [(host,"host",(None,)),(guest,"guest",(*CPUS,9))]:
        check(result["mode"]==mode and tuple(r["cpu"] for r in result["data"])==cpus,"wrong control")
        for r in result["data"]:
            cpu = r["cpu"]
            label = "host" if cpu is None else f"guest {cpu}"
            sleep = cpu in (None,0,9)
            samples = r["samples"]
            previous = r["initial_ns"]
            check(len(samples)==120 and 0<=previous<SECOND and type(r["drift_ns"]) is int and
                  0<=r["bracket_ns"]<SECOND,"invalid clock samples")
            for i,(n,slow,at,peak,end) in enumerate(samples):
                check(0<=slow<=n and n>0 and bool(slow)==(peak>=THRESHOLD) and
                      previous<=at<(i+1)*SECOND<=end and 0<peak<=end-at and
                      end-previous<=n*peak and slow*THRESHOLD<=end-previous and
                      (not sleep or end-previous>=n*2_000_000),"inconsistent clock gap")
                previous = end
            for minute in range(2):
                part = samples[60*minute:60*(minute+1)]
                top = max(part,key=lambda x:x[3])
                # The observer in the interrupted run placed the largest
                # gaps around second 10. Include both adjacent seconds.
                def phase(sample):
                    return (result["start"]*SECOND+sample[2])%(60*SECOND)
                band = [w[3] for w in part if 9*SECOND<=phase(w)<12*SECOND]
                other = [w[3] for w in part if not 9*SECOND<=phase(w)<12*SECOND]
                check(band and other,"missing clock region")
                rows.append([label,"sleep" if sleep else "poll",minute+1,sum(w[1] for w in part),
                             f"{phase(top)/SECOND:.3f}",f"{max(band)/1e6:.3f}",f"{max(other)/1e6:.3f}"])
    return rows


def report(path=ARCHIVE):
    from compact_report import table
    inputs = [json.loads((path/f"{mode}.json").read_text()) for mode in ("host","guest")]
    table(["Process","Mode","Minute","Gaps ≥10 ms","Peak second","9–12 s peak ms","Other peak ms"],
          compare(*inputs))
    return inputs


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="mode",required=True)
    for name in ("host","guest"):
        child = commands.add_parser(name)
        child.add_argument("start",type=int)
        child.add_argument("output",type=Path)
    commands.add_parser("report").add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    if args.mode=="report":
        report(args.folder)
    else:
        run(args.mode,args.start,args.output)
