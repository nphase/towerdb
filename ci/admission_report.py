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
    return HZ * 60 if case.startswith(("cycle-nativejoin-", "cycle-turnjoin-",
                                     "cycle-nativeinlinejoin-", "cycle-nativeworkerjoin-")) else 0


def verify(row):
    if row["case"].startswith("cycle-nativeburst-"):
        return burst_report.verify(row)
    session = row["ADMISSION"]
    count = connections(row["case"])
    stamps = session["times"]
    fields = {"cpu", "cpu_ns", "hz", "times"}
    if "clock" in session:
        fields.add("clock")
        check(row["case"].startswith(("cycle-nativeinline", "cycle-nativeworker")) and
              len(session["clock"]) == 2 and
              all(type(offset) is int and 0 <= offset < 60*SECOND and
                  type(width) is int and 0 <= width <= row["elapsed_ns"]
                  for offset, width in session["clock"]), "bad clock samples")
    check(set(session) == fields and len(stamps) == count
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
    from cycle_report import SPACE, WIRE_SUITES, space_arm
    control = space_arm(row["case"]) if WIRE_SUITES.get(row["case"]) in SPACE else None
    expected = 1 + (control["clients"] if control else 20) + count
    idle = control and control["pages"] == 524288
    check(sum(o["accepted"] for o in stats["owners"]) == expected
          and all((o["ring_async_commits"] == 0 if idle else o["ring_async_commits"] > 0) for o in stats["owners"]),
          "owner or cleaner counters")
    if row["route"] == "peer":
        check(stats["native_mtls"] == 0 and not any(k.startswith("mtls_") for k in stats),
              "unexpected native TLS on proxy link")
        return
    check(stats["native_mtls"] == 1 and stats["mtls_pending_limit"] == 32
          and stats["mtls_pending"] == stats["mtls_limit_refused"] == stats["mtls_abandoned"] == 0
          and stats["mtls_handshakes"] == stats["mtls_authenticated"] == expected,
          "handshake counters")
    worker_fields = {"mtls_handshake_cpu", "mtls_submitted", "mtls_handoffs"}
    if row["case"].startswith("cycle-nativeworker"):
        check(worker_fields <= stats.keys() and stats["mtls_handshake_cpu"] == 5 and
              stats["mtls_submitted"] == stats["mtls_handoffs"] == expected, "handshake handoffs")
    else:
        check(worker_fields.isdisjoint(stats), "unexpected handshake worker")
    if row["case"].startswith(("cycle-turn", "cycle-nativeinline", "cycle-nativeworker")):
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


def phase_stats(row):
    # Fixed before the repeat, based on the independent client pause runs.
    # Treat a whole scheduled window as exposed if it touches [13 s, 14 s).
    (phase, a), (end, b) = row["ADMISSION"]["clock"]
    drift = abs((end - phase + 30*SECOND) % (60*SECOND) - 30*SECOND)
    windows = row["windows"]
    exposed = [w for w in windows if
               12*SECOND < (phase + (w["second"]-1)*SECOND) % (60*SECOND) < 14*SECOND]
    inside = sum(w["late"] for w in exposed)
    outside = sum(w["late"] for w in windows) - inside
    peak = max(windows, key=lambda w: w["late"])
    return dict(phase=phase, drift=drift, bracket=max(a, b), overlap=peak in exposed,
                inside=inside, outside=outside, percent=100*outside/row["GET"]["samples"])


def path(row):
    if row["case"].startswith(("cycle-nativeinline", "cycle-nativeworker")):
        return "Worker" if "mtls_handoffs" in row["info"] else "Inline"
    return "Native" if row["route"] == "mtls" else "Proxy"


def turnover(rows):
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
    handoff = any("mtls_handoffs" in row["info"] for row in rows)
    if handoff:
        print("| TLS | New/s | Pass | DB cores | Accepted | Handed back | Most late GETs in one second | Second | GET p99 then (ms) |")
    else:
        print("| TLS | New/s | Pass | DB cores | Proxy cores | Polling client cores | Probe CPU s | Accepted | Peak proxy queue |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        cores = SECOND / (row["hz"] * row["server_elapsed_ns"])
        accepted = sum(o["accepted"] for o in row["info"]["owners"])
        prefix = (f'| {path(row)} | {row["ADMISSION"]["hz"]} | {row["case"][-1]} | '
                  f'{row["ticks"]*cores:.2f} | ')
        if handoff:
            worst = max(row["windows"], key=lambda w: w["late"])
            print(prefix + f'{accepted:,} | {row["info"].get("mtls_handoffs", 0):,} | '
                  f'{worst["late"]:,} | {worst["second"]} | {worst["p99_ns"]/1e6:,.2f} |')
        else:
            peak = row.get("backend", {}).get("qmax", "—")
            print(prefix + f'{row["proxy_ticks"]*cores:.2f} | {row["client_cpu_ns"]/row["elapsed_ns"]:.2f} | '
                  f'{row["ADMISSION"]["cpu_ns"]/SECOND:.2f} | {accepted:,} | {peak} |')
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
    if any("clock" in r["ADMISSION"] for r in rows):
        check(all("clock" in r["ADMISSION"] for r in rows), "incomplete clock coverage")
        print()
        print("| TLS | New/s | Pass | Start s | Widest sample µs | Clock change µs | Worst window overlaps | Late inside | Late outside | Outside as % of all GETs |")
        print("|---|---:|---:|---:|---:|---:|---|---:|---:|---:|")
        for r in rows:
            x = phase_stats(r)
            print(f'| {path(r)} | {r["ADMISSION"]["hz"]} | {r["case"][-1]} | {x["phase"]/SECOND:.3f} | '
                  f'{x["bracket"]/1000:.2f} | {x["drift"]/1000:.2f} | {"Yes" if x["overlap"] else "No"} | '
                  f'{x["inside"]:,} | {x["outside"]:,} | {x["percent"]:.2f}% |')


def exact_deadlines(row):
    from deadline_report import DeadlineCounts
    counts = DeadlineCounts()
    for window in row["windows"]:
        counts.add(window)
    return counts.summary(row["GET"])


def remote(rows):
    """Report each width separately. Aggregate counts only within matched pairs."""
    sizes = ("GET_1024", "GET_4096", "GET_8192")
    check(len(rows) == 8 and len({r["digest"] for r in rows}) == 1, "different final versions")
    check(len({tuple(r[k]["samples"] for k in sizes) for r in rows}) == 1, "different GET widths")
    print()
    print("| TLS | New/s | Pass | 1 KiB p99 µs | 4 KiB p99 µs | 8 KiB p99 µs | Hit p99 µs | Miss p99 µs | Worst second p99 µs |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    groups = {}
    for row in rows:
        mode = path(row)
        hz = row["ADMISSION"]["hz"]
        groups.setdefault((mode, hz), []).append(row)
        times = [row[k]["p99_ns"] for k in (*sizes, "GET_HIT", "GET_MISS")]
        times.append(max(w["p99_ns"] for w in row["windows"]))
        print(f'| {mode} | {hz} | {row["case"][-1]} | ' + " | ".join(f"{n/1000:,.1f}" for n in times) + " |")
    print()
    print("| TLS | New/s | Pass | Exact GET p99 met | Missed seconds | Longest streak (s) | Most late GETs in a second |")
    print("|---|---:|---:|---|---:|---:|---:|")
    exact = {}
    for row in rows:
        counts = exact_deadlines(row)
        met = "Yes" if counts["meets_get_p99"] else "No"
        exact[row["case"]] = counts["missed_seconds"]
        print(f'| {path(row)} | {row["ADMISSION"]["hz"]} | {row["case"][-1]} | {met} | '
              f'{counts["missed_seconds"]} | {counts["longest_miss_seconds"]} | {counts["most_late_gets"]:,} |')
    print()
    print("| TLS | New/s | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply | Exact missed seconds |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    check(len(groups) == 4, "incomplete path comparison")
    for (mode, hz), pair in groups.items():
        check(len(pair) == 2 and [r["case"][-1] for r in pair] == ["1", "2"], "unmatched trials")
        values = deadline_counts(pair)
        over = sum(exact[r["case"]] for r in pair)
        print(f'| {mode} | {hz} | ' + " | ".join(f"{n:,}" for n in (*values, over)) + " |")


def deadline_counts(rows):
    count = sum(r["GET"]["samples"] for r in rows)
    categories = ("dispatch_only", "rtt_only", "both", "combined")
    values = [sum(r["GET_LATE"][key] for r in rows) for key in categories]
    blocked = sum(r["GET_LATE"]["blocked"] for r in rows)
    check(sum(values) == sum(w["late"] for r in rows for w in r["windows"]), "late total")
    return count, *values, sum(values), blocked


def deadline_sources(first, repeat):
    """Compare counts from the two schedules. Percentiles stay per run."""
    check(len(first) == len(repeat) == 8 and
          all(a["case"] == b["case"] and "clock" not in a["ADMISSION"] and "clock" in b["ADMISSION"]
              for a, b in zip(first, repeat)), "expected matched original and clock runs")
    print("| Series | TLS | GETs | Dispatch only | RTT only | Both | Combined | Total late | Waited for prior reply |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for title, trials in (("Original", first), ("Repeat", repeat)):
        for path, worker in (("Inline", False), ("Worker", True)):
            rows = [r for r in trials if r["ADMISSION"]["hz"] == HZ and
                    ("mtls_handoffs" in r["info"]) == worker]
            check(len(rows) == 2, "expected two trials with connection turnover")
            values = deadline_counts(rows)
            print(f'| {title} | {path} | ' + " | ".join(f"{n:,}" for n in values) + " |")
