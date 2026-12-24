# SPDX-License-Identifier: BUSL-1.1
"""Reconcile prefix retirement with the settled log and independent controller totals."""
from pathlib import Path
import sys

from headroom_report import ARCHIVE as HEADROOM, PAYLOAD, check, read, rows, runs, table
from dense_report import activity, dispatch_share

ARCHIVE = HEADROOM.parent/"trim-prefix"
ORDER = "HTTH"


def ordered(samples):
    check([(r["seastar"], r["trim"]) for r in samples] ==
          [(False, False), (False, True), (True, True), (True, False)], "missing runtime comparison")
    for r in samples:
        # Twenty six-key batches per lap. A successful prefix retirement
        # replaces the oldest six records, never the new publication.
        c = r["cleanings"]
        check(r["checked"] == 120 and r["wraps"] == 7 and r["commits"] == 200+c and
              r["written"] == (3600+r["commits"])*4096 and r["reads"] >= 1200,
              "missing ordered updates or commands")
        if r["trim"]:
            check(r["trimmed"] == [200,1200,3600] and c == 0 and r["pages"] == 360
                  and r["written"] == 3800*4096, "prefix coverage")
        else:
            retired = (3960 - r["pages"])//3
            check(r["trimmed"] == [0,0,0] and c > 0 and 360 <= r["pages"] < 379
                  and r["pages"] % 3 == 0 and c <= retired <= 4*c,
                  "incorrect control")
        yield ("Seastar" if r["seastar"] else "Native", "on" if r["trim"] else "off",
               r["commits"], c, r["reads"], r["written"], r["wraps"], r["checked"])


def mixed(folder):
    data = runs(folder, ORDER)
    for a in data:
        arm = folder/a["name"]
        row = read(arm/"verified.json")
        counts = row.get("trim", {}).get("owners", [])
        trimmed = [sum(o[k] for o in counts) for k in ("commits", "extents", "pages")]
        check(not counts or min(trimmed) > 0, "no measured prefix retirement")
        reads, slow, regular, *_ = activity(row)
        a.update(trimmed=trimmed, reads=reads, slow=slow, regular=regular,
                 share=dispatch_share(arm/"stream.txt"))
    return data


def report(folder=ARCHIVE):
    table(("Runtime", "Trim", "Publications", "Cleanups", "Reads", "Bytes written", "Wraps", "Recovered"),
          ordered(rows(folder/"runtime.jsonl")))
    data = mixed(folder/"minute")
    table(("Run", "Trimming commits", "Extents", "Pages", "Reads", "Cleanups", "Flushes", "Moved pages",
           "Write ratio", "After full pass"),
          [(r["name"], *r["trimmed"], r["reads"], r["commits"], r["flushes"], r["moved"],
            f'{r["controller"]/PAYLOAD:.3f}', f'{r["total"]/PAYLOAD:.3f}') for r in data])
    table(("Run", "GET p99 ms", "Dispatch p99 ms", "Reply p99 ms", "Dispatch / GET time",
           "Backlog peak", "SETs by cutoff", "Missed seconds", "Reads ≥5 ms", "Slow with poll gaps <250 µs"),
          [(r["name"], *r["latency"][:3], r["share"], r["waiting"][-3], r["waiting"][-2],
            r["latency"][-1], r["slow"], r["regular"]) for r in data])
    table(("Run", "Late GETs", "Late after send alone", "Waited ≥47.186 ms",
           "Seconds missing on dispatch", "On reply", "Still missed without prior waits"),
          [(r["name"], r["waiting"][0], r["late"]["rtt_only"]+r["late"]["both"], r["prior"],
            r["bounds"]["dispatch"], r["bounds"]["rtt"], r["bounds"]["still_missed"]) for r in data])
    table(("Pair", "Reads", "Cleanups", "Relocation", "Bytes through full pass"),
          [(a["name"]+" vs "+b["name"], *(f'{a[k]/b[k]-1:+.2%}' for k in ("reads", "commits", "moved", "total")))
           for a, b in ((data[1], data[0]), (data[2], data[3]))])


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else ARCHIVE)
