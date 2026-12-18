# SPDX-License-Identifier: BUSL-1.1
"""Verify fresh mTLS sessions independently of the GET/SET ledger."""
from statistics import median

from durable_report import check

HZ = 100
SECOND = 10**9
COUNTERS = ("mtls_limit_refused", "mtls_abandoned", "mtls_handshakes", "mtls_authenticated",
            "mtls_handshake_calls", "mtls_handshake_cpu_ns", "mtls_auth_ns")


def connections(case):
    return HZ * 60 if case.startswith("cycle-nativejoin-") else 0


def verify(row):
    session = row["ADMISSION"]
    count = connections(row["case"])
    stamps = session["times"]
    check(set(session) == {"cpu", "cpu_ns", "hz", "times"} and len(stamps) == count
          and session["cpu"] == 3 and 0 <= session["cpu_ns"] <= row["elapsed_ns"]
          and session["hz"] == (HZ if count else 0), "invalid connection schedule")
    previous = 0
    for i, times in enumerate(stamps):
        due = i * SECOND // HZ
        check(len(times) == 5 and 0 <= times[0] < times[1] < times[2] < times[3] < times[4]
              and previous <= due+times[0] and due+times[-1] <= row["elapsed_ns"],
              "invalid admission timing")
        previous = due+times[-1]
    stats = row["info"]
    expected = 21 + count  # one preload and 20 persistent connections
    check(stats["native_mtls"] == 1 and stats["mtls_pending_limit"] == 32
          and stats["mtls_pending"] == stats["mtls_limit_refused"] == stats["mtls_abandoned"] == 0
          and stats["mtls_handshakes"] == stats["mtls_authenticated"] == expected
          and stats["mtls_handshake_calls"] >= expected and stats["mtls_auth_ns"] > 0
          and 0 < stats["mtls_handshake_cpu_ns"] <= (row["ticks"]+1)*SECOND//row["hz"]
          and sum(o["accepted"] for o in stats["owners"]) == expected
          and all(o["ring_async_commits"] > 0 for o in stats["owners"]),
          "handshake, owner or cleaner counters")


def percentile(values):
    return sorted(values)[(len(values)*99-1)//100]


def report(rows):
    print("| New sessions/s | Pass | GET p99 µs | GET p99.9 ms | Median second GET p99 µs | SET p99 µs | Late GETs | Seconds over budget | Refused writes | Recovered |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        hz = row["ADMISSION"]["hz"]
        print(f'| {hz} | {row["case"][-1]} | {row["GET"]["p99_ns"]/1e3:,.1f} | '
              f'{row["GET"]["p999_ns"]/1e6:,.2f} | '
              f'{median(w["p99_ns"] for w in row["windows"])/1e3:,.1f} | {row["SET"]["p99_ns"]/1e3:,.1f} | '
              f'{sum(w["late"] for w in row["windows"]):,} | '
              f'{sum(w["p99_ns"] >= 250000 for w in row["windows"])} | '
              f'{row["CAPACITY"]["refused"]:,} | {row["checked"]:,} |')
    print()
    print("| New sessions/s | Pass | TLS completions | Calls | Server TLS CPU µs/session | Server accept to AUTH mean ms | Server cores |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        m = row["info"]
        n = m["mtls_handshakes"]
        print(f'| {row["ADMISSION"]["hz"]} | {row["case"][-1]} | {n:,} | {m["mtls_handshake_calls"]:,} | '
              f'{m["mtls_handshake_cpu_ns"]/n/1e3:,.1f} | {m["mtls_auth_ns"]/n/1e6:,.3f} | '
              f'{row["ticks"]*SECOND/row["hz"]/row["server_elapsed_ns"]:.2f} |')
    print()
    print("| Pass | Sessions | Dispatch p99 ms | TCP p99 ms | TLS p99 ms | AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        times = row["ADMISSION"]["times"]
        if not times:
            continue
        def p(j):
            return percentile([t[j] - (t[j-1] if j else 0) for t in times])/1e6
        auth = [t[3] for t in times]
        print(f'| {row["case"][-1]} | {len(times):,} | {p(0):,.3f} | {p(1):,.3f} | {p(2):,.3f} | '
              f'{p(3):,.3f} | {percentile(auth)/1e6:,.3f} | {max(auth)/1e6:,.3f} | '
              f'{sum(v > SECOND//HZ for v in auth):,} | '
              f'{sum(i*SECOND//HZ + v <= 60*SECOND for i, v in enumerate(auth)):,} |')
