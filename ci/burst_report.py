# SPDX-License-Identifier: BUSL-1.1
"""Match client-side pressure intervals to owner counters and scheduled seconds."""
from statistics import median

from durable_report import check

CAP = 32
SECOND = 10**9
ROUNDS = 12


def schedule(case):
    offset = int(case[-1]) - 1
    return [((2 + 5*i)*SECOND, ("partial", "auth")[(i + offset) % 2]) for i in range(ROUNDS)]


def connections():
    # One observer, one full group plus one reuse check per round.
    return 1 + (CAP + 1) * ROUNDS


def windows(row, mode):
    indexes = set()
    for burst in row["ADMISSION"]["bursts"]:
        if mode and mode != burst["mode"]:
            continue
        start, _, _, end = burst["times"]
        indexes.update(range(start//SECOND, (end-1)//SECOND + 1))
    return [w for i, w in enumerate(row["windows"]) if (i in indexes) == bool(mode)]


def verify(row):
    session, stats = row["ADMISSION"], row["info"]
    check(set(session) == {"cpu", "cpu_ns", "bursts"} and session["cpu"] == 3
          and 0 < session["cpu_ns"] <= row["elapsed_ns"] and len(session["bursts"]) == ROUNDS,
          "invalid burst run")
    check(stats["native_mtls"] == 1 and stats["mtls_pending_limit"] == CAP
          and stats["mtls_pending"] == 0 and not any(k in stats for k in (
              "mtls_handshake_calls", "mtls_handshake_cpu_ns", "mtls_auth_ns")), "unexpected TLS settings")
    sums = {"handshakes": 22, "authenticated": 22, "abandoned": 0, "limit_refused": 0}
    last = 0
    observed = set()
    for b, (due, mode) in zip(session["bursts"], schedule(row["case"])):
        start, full, release, end = b["times"]
        check(b["mode"] == mode and last <= due <= start < full <= release - SECOND//5
              and release < end <= 60*SECOND and b["slots"] == [CAP, CAP, 0],
              "burst schedule or slot counts")
        overlap = set(range(start//SECOND, (end-1)//SECOND + 1))
        check(observed.isdisjoint(overlap), "overlapping burst windows")
        observed.update(overlap)
        last = end
        authenticated = 1 + (CAP if mode == "auth" else 0)
        check(b["counters"] == dict(handshakes=authenticated, authenticated=authenticated,
                                    abandoned=CAP if mode == "partial" else 0, limit_refused=CAP),
              "wrong burst outcomes")
        for key, n in b["counters"].items():
            sums[key] += n
        for field in ("commits", "reads", "cleaned"):
            check(len(b[field]) == 4 and all(type(n) is int and n >= 0 for n in b[field]), "owner progress")
    check(all(stats["mtls_" + field] == total for field, total in sums.items())
          and sum(o["accepted"] for o in stats["owners"]) == 21 + connections(), "burst totals")
    for field, key in (("commits", "async_commits"), ("reads", "async_gets"), ("cleaned", "ring_async_commits")):
        for i, owner in enumerate(stats["owners"]):
            check(sum(b[field][i] for b in session["bursts"]) <= owner[key], "excess owner progress")


def report(rows):
    print("| Pass | GET p99 µs | SET p99 µs | Seconds over | Dropped at limit | Abandoned | Authenticated | Refused writes | Checked |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        s = r["info"]
        print(f'| {r["case"][-1]} | {r["GET"]["p99_ns"]/1000:,.1f} | {r["SET"]["p99_ns"]/1000:,.1f} | '
              f'{sum(w["p99_ns"] >= 250000 for w in r["windows"])} | {s["mtls_limit_refused"]} | '
              f'{s["mtls_abandoned"]} | {s["mtls_authenticated"]} | {r["CAPACITY"]["refused"]} | {r["checked"]:,} |')
    print()
    print("| Pass | Pressure | Seconds | Median second GET p99 µs | Late GETs | Min reads | Min commits | Min cleaner commits |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        for mode in ("partial", "auth", None):
            group = windows(r, mode)
            def low(key):
                return min((min(b[key]) for b in r["ADMISSION"]["bursts"] if b["mode"] == mode), default="—")
            print(f'| {r["case"][-1]} | {mode or "Outside"} | {len(group)} | '
                  f'{median(w["p99_ns"] for w in group)/1000:,.1f} | {sum(w["late"] for w in group):,} | '
                  f'{low("reads")} | {low("commits")} | {low("cleaned")} |')
