# SPDX-License-Identifier: BUSL-1.1
"""Verify fresh mTLS sessions independently of the GET/SET ledger."""
from statistics import median

import burst_report
from durable_report import check

HZ = 100
SECOND = 10**9
COUNTERS = ("mtls_limit_refused", "mtls_abandoned", "mtls_handshakes", "mtls_authenticated")
PROFILE = ("mtls_handshake_calls", "mtls_handshake_cpu_ns", "mtls_auth_ns")


def connections(case):
    if case.startswith("cycle-nativeburst-"):
        return burst_report.connections()
    return HZ * 60 if case.startswith(("cycle-nativejoin-", "cycle-turnjoin-")) else 0


def verify(row):
    if row["case"].startswith("cycle-nativeburst-"):
        return burst_report.verify(row)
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
    check(sum(o["accepted"] for o in stats["owners"]) == expected
          and all(o["ring_async_commits"] > 0 for o in stats["owners"]),
          "owner or cleaner counters")
    if row["route"] == "peer":
        check(stats["native_mtls"] == 0 and not any(k.startswith("mtls_") for k in stats),
              "unexpected native TLS on proxy link")
        return
    check(stats["native_mtls"] == 1 and stats["mtls_pending_limit"] == 32
          and stats["mtls_pending"] == stats["mtls_limit_refused"] == stats["mtls_abandoned"] == 0
          and stats["mtls_handshakes"] == stats["mtls_authenticated"] == expected,
          "handshake counters")
    if row["case"].startswith("cycle-turn"):
        check(set(PROFILE).isdisjoint(stats), "unexpected handshake timing")
    else:
        check(stats["mtls_handshake_calls"] >= expected and stats["mtls_auth_ns"] > 0
              and 0 < stats["mtls_handshake_cpu_ns"] <= (row["ticks"]+1)*SECOND//row["hz"],
              "handshake timing")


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


def turnover(rows):
    def path(row):
        return "Native" if row["route"] == "mtls" else "Proxy"

    print("| TLS | New/s | Pass | GET p99 µs | GET p99.9 ms | Median second p99 µs | SET p99 µs | Late GETs | Seconds over | Refused | Checked |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        windows = row["windows"]
        print(f'| {path(row)} | {row["ADMISSION"]["hz"]} | {row["case"][-1]} | '
              f'{row["GET"]["p99_ns"]/1e3:,.1f} | {row["GET"]["p999_ns"]/1e6:,.2f} | '
              f'{median(w["p99_ns"] for w in windows)/1e3:,.1f} | {row["SET"]["p99_ns"]/1e3:,.1f} | '
              f'{sum(w["late"] for w in windows):,} | {sum(w["p99_ns"] >= 250000 for w in windows)} | '
              f'{row["CAPACITY"]["refused"]:,} | {row["checked"]:,} |')
    print()
    print("| TLS | New/s | Pass | DB cores | Proxy cores | Polling client cores | Probe CPU s | Accepted | Peak proxy queue |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        cores = SECOND / (row["hz"] * row["server_elapsed_ns"])
        peak = row.get("backend", {}).get("qmax", "—")
        print(f'| {path(row)} | {row["ADMISSION"]["hz"]} | {row["case"][-1]} | '
              f'{row["ticks"]*cores:.2f} | {row["proxy_ticks"]*cores:.2f} | '
              f'{row["client_cpu_ns"]/row["elapsed_ns"]:.2f} | {row["ADMISSION"]["cpu_ns"]/SECOND:.2f} | '
              f'{sum(o["accepted"] for o in row["info"]["owners"]):,} | {peak} |')
    print()
    print("| TLS | Pass | New sessions | Dispatch p99 ms | Start to AUTH p99 ms | Scheduled to AUTH p99 ms | Worst ms | Over 10 ms | AUTH in window |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        times = row["ADMISSION"]["times"]
        if not times:
            continue
        auth = [t[3] for t in times]
        print(f'| {path(row)} | {row["case"][-1]} | {len(times):,} | '
              f'{percentile([t[0] for t in times])/1e6:,.3f} | '
              f'{percentile([t[3]-t[0] for t in times])/1e6:,.3f} | '
              f'{percentile(auth)/1e6:,.3f} | {max(auth)/1e6:,.3f} | '
              f'{sum(v > SECOND//HZ for v in auth):,} | '
              f'{sum(i*SECOND//HZ + v <= 60*SECOND for i, v in enumerate(auth)):,} |')
