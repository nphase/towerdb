# SPDX-License-Identifier: BUSL-1.1
"""Check a completed, refusal-free versioned workload, optionally against a reopened store."""
import argparse
from array import array
import hashlib
import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from cycle_ledger import expires, key, key_id, value
from durable_report import check
from fill_report import check_replies
from pulse_report import verify_watch


def latest(keys, operations):
    # For refusal-free logs, the last scheduled SET wins on each key's
    # one connection. Walk backwards only until every key has a winner.
    versions = array("Q", [0]) * keys
    missing = keys
    for block in range(operations // 20 - 1, -1, -1):
        for offset in (0, 7, 14):
            slot = block * 20 + (offset - block) % 20
            i = key_id(slot, keys)
            if not versions[i]:
                versions[i] = slot + 1
                missing -= 1
        if not missing:
            break
    return versions


def fields(parts):
    row = {}
    for part in parts:
        name, raw = part.split("=")
        check(name not in row and raw.isdecimal(), "duplicate or invalid counter")
        row[name] = int(raw)
    return row


def verify(path, client=None):
    # No refusal is acceptable in a qualification run. The operating
    # procedure separately requires checking the client's exit code.
    rows = {"status": 0}
    seconds = rss = backlog = peak_backlog = late = over = blocked = other = maximum = 0
    with path.open(encoding="ascii") as f:
        p = fields(f.readline().split())
        rate, keys, duration = p["rate"], p["keys"], p["seconds"]
        split = p["clients"] in (40, 60)
        check((split and p.get("key_lanes") == 20 and keys >= p["clients"] and "watch_cpu" not in p)
              or (p["clients"] == 20 and "key_lanes" not in p), "invalid key routing")
        check(p["stream_slots"] == 16384 and 1 <= p["poll_workers"] <= 20
              and p["capacity"] == p["windows"] == p["mixed_records"] == 1
              and 20 <= keys == p["write_keys"] <= 4194304 and keys % 20 == 0
              and p["max_key_bytes"] == 256 and p["max_value_bytes"] == 8192
              and 1 <= duration <= 604800 and 20 <= rate <= 10000000 and rate % 20 == 0
              and 0 <= p["churn_ms"] <= 60000, "invalid streaming plan")
        offered = duration * rate
        check("prepare_only" not in p and
              ("verify_preload" not in p or (p["verify_preload"] == 1 and "preload_owners" in p)),
              "invalid preload mode")
        if "preload_owners" in p:
            line = f.readline()
            check(line.startswith("PRELOAD ") and line.endswith("\n"), "missing grouped preload")
            preload = fields(line.split()[1:])
            owners = p["preload_owners"]
            check(1 <= owners <= 64 and set(preload) == {"groups", "elapsed_ns"}
                  and preload["elapsed_ns"] > 0 and
                  (keys + 6) // 7 <= preload["groups"] <= min(keys, (keys + 6 * 8 * owners) // 7),
                  "invalid preload totals")
        announced = False
        for line in f:
            check(line.endswith("\n"), "truncated record")
            name, *parts = line.split()
            if name == "SCHEDULE_NS":
                check(p.get("verify_preload") and not announced and not seconds and len(parts) == 1 and
                      parts[0].isdecimal() and int(parts[0]) > 0, "invalid origin")
                announced = True
                continue
            check(name != "REFUSED_SLOT", "storage refusal in qualification run")
            if name == "WINDOW":
                w = fields(parts)
                seconds += 1
                check(seconds == w["second"] <= duration and
                      w["gets"] == rate * 17 // 20 and w["sets"] == rate * 3 // 20 and
                      not w["refused"] and w["late"] <= w["gets"] and
                      w["peak_kib"] >= max(1, rss) and w["backlog"] <= backlog + rate and
                      max(w["dispatch_p99_ns"], w["rtt_p99_ns"]) <= w["p99_ns"] and
                      w["set_p99_ns"] > 0 and
                      0 < w["p99_ns"] <= w["p999_ns"] <= w["max_ns"] and
                      bool(w["late"]) == (w["max_ns"] >= 250000), "invalid window")
                backlog, rss = w["backlog"], w["peak_kib"]
                peak_backlog = max(peak_backlog, backlog)
                maximum = max(maximum, w["max_ns"])
                late += w["late"]
                blocked += w["blocked_ns"]
                other += w["other_ns"]
                over += w["p99_ns"] >= 250000
                continue
            check(seconds == duration and name not in rows, "incomplete windows or duplicate summary")
            if name == "WATCH":
                rows[name] = json.loads(" ".join(parts))
            elif name == "VERSIONS":
                check(len(parts) == keys, "wrong ledger size")
                versions = latest(keys, offered)
                digest = hashlib.sha256()
                for i, v in enumerate(versions):
                    check(parts[i] == f"k{i}={v}", f"wrong final version for key {i}")
                    digest.update(v.to_bytes(8, "little"))
                rows[name] = digest.hexdigest()
            else:
                rows[name] = fields(parts)

    check("report_cpu" not in p or "watch_cpu" in p, "reporter without clock observer")
    if "watch_cpu" in p:
        check("WATCH" in rows, "missing watch data")
        verify_watch(p, rows.pop("WATCH"), rows)
    groups = {"GET", "SET", "REFUSED", "GET_HIT", "GET_MISS", "GET_1024", "GET_4096", "GET_8192"}
    check(set(rows) == groups | {k + "_SUM" for k in groups} |
          {"STREAM", "LOAD", "DISPATCH", "CAPACITY", "GET_LATE", "REFUSED_SLOTS",
           "VERSIONS", "CHURN", "status"}, "missing or unexpected summaries")
    for label in groups:
        g, totals = rows[label], rows[label + "_SUM"]
        check(set(g) == {"samples", "dispatch_p99_ns", "rtt_p99_ns", "p50_ns", "p99_ns",
                         "p999_ns", "p9999_ns", "max_ns"} and
              set(totals) == {"elapsed_ns", "dispatch_ns", "rtt_ns"} and
              totals["dispatch_ns"] + totals["rtt_ns"] == totals["elapsed_ns"] and
              totals["elapsed_ns"] <= g["samples"] * g["max_ns"] and
              g["p50_ns"] <= g["p99_ns"] <= g["p999_ns"] <= g["p9999_ns"] <= g["max_ns"] and
              max(g["dispatch_p99_ns"], g["rtt_p99_ns"]) <= g["p99_ns"], "invalid latency summary")
    check_replies(rows, {}, rows["GET"]["samples"], offered * 17 // 20, offered)
    check(not rows["REFUSED_SLOTS"] and not rows["CAPACITY"]["refused"] and
          1 <= rows["STREAM"]["peak_per_lane"] <= p["stream_slots"] and
          backlog + rows["LOAD"]["in_window"] == offered and
          maximum == rows["GET"]["max_ns"] and
          (blocked, other) == (rows["DISPATCH"]["blocked_ns"], rows["DISPATCH"]["other_ns"]) and
          late == sum(rows["GET_LATE"][k] for k in ("both", "dispatch_only", "rtt_only", "combined")),
          "window totals")
    counters = rows["STREAM"]
    expected = {"peak_per_lane"}
    if split:
        for label in ("gets", "sets"):
            fields_for_type = [f"{label}{i}" for i in range(p["clients"])]
            expected.update(fields_for_type)
            check(sum(counters[k] for k in fields_for_type) == rows[label[:-1].upper()]["samples"],
                  "socket totals")
    check(set(counters) == expected, "unexpected socket counters")
    churn = rows["CHURN"]
    check(churn["ttl_writes"] == (3 * ((offered // 20 + 15) // 16) if p["churn_ms"] else 0) and
          rows["GET_MISS"]["samples"] <= churn["ttl_reads"] <= churn["updated_reads"] <= rows["GET"]["samples"]
          and churn["uncertain"] <= churn["ttl_reads"] and (p["churn_ms"] or not churn["ttl_reads"]),
          "timed write or read count")
    for parts in (("GET_HIT", "GET_MISS"), ("GET_1024", "GET_4096", "GET_8192")):
        check(sum(rows[k]["samples"] for k in parts) == rows["GET"]["samples"] and
              all(sum(rows[k + "_SUM"][field] for k in parts) == expected
                  for field, expected in rows["GET_SUM"].items()), "read totals")
    result = dict(commands=offered, seconds=duration, over_budget_seconds=over, late_gets=late,
                  peak_backlog=peak_backlog, client_peak_kib=rss, digest=rows["VERSIONS"],
                  get_p99_ns=rows["GET"]["p99_ns"], get_p999_ns=rows["GET"]["p999_ns"],
                  checked=0)
    if client is not None:
        check(client.info().get("durability") == "durable", "expected durable acknowledgments")
        # No writes may race the check. Wait out even the last timed SET.
        if p["churn_ms"]:
            time.sleep(p["churn_ms"] / 1000 + .01)
        for i, v in enumerate(versions):
            expected = None if p["churn_ms"] and expires(v) else value(i, v)
            check(client.get(key(i)) == expected, f"recovery mismatch key={i} version={v}")
            result["checked"] += 1
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("log", type=Path)
    try:
        print(json.dumps(verify(cli.parse_args().log), sort_keys=True))
    except (OSError, KeyError, ValueError) as error:
        sys.exit(f"stream verification failed: {error}")
