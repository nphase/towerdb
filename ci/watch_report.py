# SPDX-License-Identifier: BUSL-1.1
"""Match a verified TCP exchange to surrounding guest CPU observations."""
from bisect import bisect_left, bisect_right

from durable_report import check

SECOND = 10**9
MINUTE = 60 * SECOND
PROCESSES = ("target", "server", "client")


def match(lines, row, *, keep_gap_end=False):
    stamps = [tuple(map(int, line.split())) for line in lines]
    check(len(stamps) > 1 and all(len(s) == 6 and 0 <= s[0] <= s[5] for s in stamps)
          and all(a[5] < b[0] for a, b in zip(stamps, stamps[1:])), "clock sample order")
    first = [s[0] for s in stamps]
    last = [s[5] for s in stamps]
    origin = row.pop("start_ns")
    m = [i for i in range(len(first)-1) if origin <= first[i] < origin + MINUTE]
    check(m and first[0] <= origin and first[-1] >= origin + MINUTE, "missing sampler coverage")
    gaps = [first[i+1]-first[i] for i in m]
    index = m[gaps.index(max(gaps))]
    row["sampler"] = dict(samples=len(m), gap_ns=max(gaps), phase_ns=stamps[index][1] % MINUTE,
                          offset_ns=first[index]-origin, stalls=sum(g >= 10_000_000 for g in gaps))
    for w in row["windows"]:
        # Bound the entire RTT. A process could have been descheduled
        # halfway through reading the three clocks.
        start = origin + w["peak_sent_ns"]
        end = origin + w["peak_end_ns"]
        i = bisect_right(last, start) - 1
        j = bisect_left(first, end)
        check(0 <= i < j < len(stamps), "incomplete clock coverage")
        a, b = stamps[i], stamps[j]
        longest = max(range(i, j), key=lambda k: first[k+1]-first[k])
        w["clock"] = dict(begin_ns=a[0] - origin, end_ns=b[5] - origin,
                          phase_ns=a[1] % MINUTE, steps=j-i,
                          gap_ns=first[longest+1]-first[longest],
                          **{k: b[n]-a[n] for n, k in enumerate(PROCESSES, 2)})
        if keep_gap_end:
            w["clock"]["gap_end_ns"] = first[longest+1] - origin


def validate_clocks(row):
    watch = row["case"].startswith("watch-")
    check("start_ns" not in row, "unexpected clock origin")
    check(("sampler" in row) == watch, "missing or unexpected CPU samples")
    if watch:
        s = row["sampler"]
        check(0 <= s["stalls"] <= s["samples"] and 0 <= s["offset_ns"] < MINUTE and
              0 <= s["phase_ns"] < MINUTE and 0 < s["gap_ns"] <= row["elapsed_ns"] and
              bool(s["stalls"]) == (s["gap_ns"] >= 10_000_000) and
              s["samples"] * s["gap_ns"] >= MINUTE - s["gap_ns"], "wrong sampler summary")
    for w in row.get("windows", ()):
        fields = {"peak_due_ns", "peak_sent_ns", "peak_end_ns", "peak_get", "clock"}
        check(fields.intersection(w) == (fields if watch else set()), "wrong clock fields")
        if not watch:
            continue
        due, sent, end, get = (w[k] for k in ("peak_due_ns", "peak_sent_ns", "peak_end_ns", "peak_get"))
        check((w["second"]-1)*SECOND <= due < w["second"]*SECOND and
              due % (SECOND // row["plan"]["rate"]) == 0 and
              get in (0, 1) and due <= sent < end and end - sent >= w["rtt_p99_ns"] and
              end - due <= (w["max_ns"] if get else max(row[k]["max_ns"] for k in ("SET", "REFUSED"))),
              "wrong peak exchange")
        c = w["clock"]
        duration = c["end_ns"] - c["begin_ns"]
        check(c["begin_ns"] <= sent < end <= c["end_ns"] and
              0 < duration <= row["elapsed_ns"] and
              0 <= c["phase_ns"] < MINUTE and c["steps"] >= 1 and
              0 < c["gap_ns"] <= duration and
              0 <= c["target"] <= row["elapsed_ns"] and
              0 <= c["server"] <= (row["ticks"] + 2) * SECOND // row["hz"] and
              0 <= c["client"] <= row["client_cpu_ns"], "invalid time bracket")


def report_clocks(rows):
    print()
    print("| Case | Samples | Gaps ≥10 ms | Largest gap ms | Clock second | Scheduled second | Worst GET second |")
    print("|---|" + "---:|" * 6)
    for row in rows:
        s = row["sampler"]
        worst = max(row["windows"], key=lambda w: w["p99_ns"])
        print(f"| {row['case'].split('-4-')[1]} | {s['samples']:,} | {s['stalls']} | {s['gap_ns']/1e6:.2f} | "
              f"{s['phase_ns']/1e9:.3f} | {s['offset_ns']//SECOND+1} | {worst['second']} |")
    print()
    print("| Case | Second | GET P99 ms | Op | Peak RTT ms | Clock second | Span ms | "
          "Longest gap ms | Target CPU ms | Server CPU ms | Client CPU ms |")
    print("|---|" + "---:|" * 10)
    for row in rows:
        def elapsed(w):
            return w["peak_end_ns"] - w["peak_sent_ns"]
        worst = max(row["windows"], key=elapsed)
        for w in row["windows"]:
            if elapsed(w) < 10_000_000 and w is not worst:
                continue
            c = w["clock"]
            op = "GET" if w["peak_get"] else "SET"
            cpu = " | ".join(f"{c[k]/1e6:.2f}" for k in PROCESSES)
            print(f"| {row['case'].split('-4-')[1]} | {w['second']} | {w['p99_ns']/1e6:.2f} | {op} | "
                  f"{elapsed(w)/1e6:.2f} | {c['phase_ns']/1e9:.3f} | "
                  f"{(c['end_ns'] - c['begin_ns'])/1e6:.2f} | {c['gap_ns']/1e6:.2f} | {cpu} |")
