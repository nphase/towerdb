# SPDX-License-Identifier: BUSL-1.1
"""Measure common clock gaps during a shifted full-width run."""
from pathlib import Path
import json
import sys

from compact_report import check, table
from pulse_report import MINUTE, SECOND, THRESHOLD, classify, intersect, overlaps
from versioned_soak_report import ARCHIVE as BASE, FLOOR, fields, validate
from version_watch import read_schedule


# Chosen from the five-second pilot before the 270-second follow-up.
# Keep every arrival in the service result, including those in these bands.
LOW = 9_500_000_000
HIGH = 10_500_000_000
ARCHIVE = BASE.parents[1]/"versioned-pulse"


def predictions(phase, duration):
    """Fully observed one-second bands on the client steady clock."""
    return [(a,a+HIGH-LOW) for a in range(LOW-phase,duration,MINUTE)
            if 0 <= a and a+HIGH-LOW <= duration]


def load(folder, seconds):
    row = json.loads((folder/"result").read_text())
    data = validate(row,folder/"client",watched=True,seconds=seconds)
    with (folder/"client").open() as f:
        plan = fields(next(f).split())
        rows = [fields(next(f).split()[1:]) for _ in range(seconds)]
        trace = json.loads(next(line[6:] for line in f if line.startswith("WATCH ")))
    return row,data,plan,rows,trace


def measure(gaps, start, end):
    clipped = intersect(gaps,[(start,end)])
    return sum(stop-begin for begin,stop in clipped)


def coverage(plan, trace, periods, observer, both, joint):
    # Split qualified gaps at the prediction boundaries. Unlike the
    # per-band hit test, retain both pieces even if a piece is <5 ms.
    groups = []
    for gaps in (observer,both,joint):
        inside = sum(max(0,min(stop,b)-max(start,a))
                     for start,stop in gaps for a,b in periods)
        groups.append((inside,sum(stop-start for start,stop in gaps)-inside))
    heads = trace["exchanges"]
    inside = sum(any(a <= head[1] < b for a,b in periods) for head in heads)
    table(["Clock region","Duration s","Observer gaps ms","Both workers ms","All three ms","Slow starts"],
          [(label,n,*(f"{pair[i]/1e6:.3f}" for pair in groups),count)
           for i,(label,n,count) in enumerate((("Predicted",len(periods),inside),
                        ("Outside",plan["seconds"]-len(periods),len(heads)-inside)))])


def unobserved(plan,trace,workers,expected):
    read = read_schedule(plan["clients"])
    starts = [[a for a,_ in gaps] for gaps in workers]
    counts = {op:[0]*7 for op in ("GET","SET")}
    for slot,ready,sent,end,_,late,wait in trace["exchanges"]:
        i = slot%plan["clients"]%len(workers)
        if overlaps(starts[i],workers[i],ready,end):
            continue
        c = counts["GET" if read(slot) else "SET"]
        before,reply = sent-ready >= THRESHOLD,end-sent >= THRESHOLD
        c[0] += 1
        c[1] += before and not reply
        c[2] += reply and not before
        c[3] += before and reply
        c[4] += not before and not reply
        c[5] += late
        c[6] += wait
    check(all(sum(c[i] for c in counts.values())==expected[k] for i,k in
              ((0,"heads"),(5,"reads"),(6,"wait"))),"inconsistent unobserved exchanges")
    table(["Head","Exchanges","Before send only","Reply only","Both","Combined",
           "Subsequent late GETs","Their prior wait, s"],
          [(op,*c[:6],f'{c[6]/SECOND:.3f}') for op,c in counts.items()])


def compare(plan, trace, windows):
    observer,workers,joint,classes = classify(plan,trace)
    check(len(workers)==2,"expected two polling workers")
    both = intersect(*workers)
    periods = predictions(trace["phase_ns"],plan["seconds"]*SECOND)
    aligned = set()
    bands = []
    for a,b in periods:
        # Count arrivals from *whole* one-second rows. They have
        # different boundaries from the independent clock predictions.
        start,end = a//SECOND,(b-1)//SECOND
        aligned.update(range(start,end+1))
        rows = windows[start:end+1]
        spans = [measure(gaps,a,b) for gaps in (observer,both,joint)]
        heads = sum(a <= event[1] < b for event in trace["exchanges"])
        bands.append((f"{a/SECOND:.3f}–{b/SECOND:.3f}",f"{start+1}–{end+1}",
                      *(f"{ns/1e6:.3f}" for ns in spans),heads,
                      sum(w["late"] for w in rows),f'{max(w["max_ns"] for w in rows)/1e6:.3f}'))
    table(["Prediction, elapsed s","Arrival seconds","Observer gaps ms","Both workers ms",
           "All three ms","Slow starts","Late in arrival seconds","Max GET ms"],bands)
    coverage(plan,trace,periods,observer,both,joint)

    prior = set(range(4,len(windows),60))
    groups = (("Predicted only",aligned-prior),("Original only",prior-aligned),
              ("Both",prior&aligned),("Elsewhere",set(range(len(windows)))-aligned-prior))
    counts = []
    for label,indices in groups:
        rows = [windows[i] for i in indices]
        counts.append((label,len(rows),sum(w["gets"] for w in rows),sum(w["late"] for w in rows),
                       sum(w["own_late"] for w in rows),sum(w["max_ns"]>=FLOOR for w in rows)))
    table(["Arrival seconds","Count","GETs","Late","Late after subtraction",
           "Seconds reaching 47.186 ms"],counts)
    table(["Slow exchange overlap","Exchanges","Subsequent late GETs","Their prior wait, s"],
          [(label,c["heads"],c["reads"],f'{c["wait"]/SECOND:.3f}') for label,c in zip(
              ("All three","Assigned worker without all three","No matching worker gap"),classes,strict=True)])
    check(sum(c["heads"] for c in classes)==len(trace["exchanges"]),"lost slow exchange")
    unobserved(plan,trace,workers,classes[2])
    return aligned


def report(root=ARCHIVE):
    pilot,initial,_,_,trial = load(root/"pilot",5)
    row,data,plan,windows,trace = load(root/"shifted",270)
    check(all(len(row[k])==64 and row[k]==pilot[k] for k in ("client_binary","server_binary")),
          "pilot and repeat used different binaries")
    check(pilot["client_sha256"]!=row["client_sha256"],"repeated trace")
    runs = []
    for label,d,r,w in (("Pilot",initial,pilot,trial),("Shifted",data,row,trace)):
        deadline = d["deadlines"]
        runs.append((label,f'{w["phase_ns"]/SECOND:.3f}',d["commands"],deadline["gets"],
                     f'{d["get_p99_ns"]/1000:.1f}',f'{d["get_p999_ns"]/1e6:.3f}',
                     deadline["late"],deadline["missed_seconds"],d["peak_backlog"],
                     f'{deadline["drain_ns"]/1e6:.3f}',r["checked"]))
    table(["Trial","Start within minute, s","Commands","GETs","GET p99 µs","GET p99.9 ms","Late",
           "Missed seconds","Peak backlog","Drain ms","Recovered"],runs)
    return compare(plan,trace,windows)


if __name__=="__main__":
    report(Path(sys.argv[1]) if len(sys.argv)>1 else ARCHIVE)
