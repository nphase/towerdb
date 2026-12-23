# SPDX-License-Identifier: BUSL-1.1
"""Rebuild the 500-connection tables from sealed client logs, cold scans and timing summaries."""
import json
from pathlib import Path

from durable_report import check
from inbox_report import receipt

RUNS = ("1T-0", "2T-128", "3T-16", "4RT-0", "5RU-0", "6U-0", "7U-0", "8RU-0",
        "9RT-0", "10T-0", "11T-16", "12T-128", "13AT-16", "14BT-16", "15BU-16", "16AU-16",
        "17AU-16", "18BU-16", "19BT-16", "20AT-16")
ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/inbox"


def read(root, name):
    folder = root/name
    plan, row, stop = receipt(folder)
    arm, cap = name.split("-")
    grouped = "A" in arm or "B" in arm
    seconds = 5 if grouped else 10
    roomy = "R" in arm
    check((plan["clients"], plan["preload_owners"], plan["keys"], plan["live_first"]) ==
          (500, 4, 16000, 99999984000) and plan["rate"] == 16000 and plan["seconds"] == seconds
          and plan.get("owner_window", 0) == int(cap) and plan["churn_ms"] == 100 and plan["poll_workers"] == 2,
          "wrong fixture")
    counts = row["owner_counts"]
    check(counts["keys"] == [3997, 3911, 4029, 4063] and counts["observed_keys"] == counts["persistent"] and
          sum(counts["persistent"]) == row["persistent"] == 16000-row["expired"], "wrong recovered population")
    result = dict(name=name, roomy=roomy, window=int(cap), seconds=seconds, cold=row)
    if stop:
        cut = row["interrupted"]
        info = json.loads((folder/"failure.jsonl").read_text().splitlines()[1])
        check(len(cut["refusals"]) == 1 and cut["refusals"][0]["reason"] == "inbox_full"
              and info["rejected_commands"] >= 1 and info["storage_refusals"] == 0 and not int(cap)
              and cut["acknowledged_sets"] == sum(counts["sets"]), "different interruption")
        cleaning = sum(info[f"reactor_{i}_ring_async_commits"] for i in range(4))
        owner, = [i for i, o in enumerate(cut["by_owner"]) if o["refusals"]]
        check(bool(cleaning) != roomy, "unexpected cleaning activity")
        result.update(owner=owner, rejected=cut["refusals"][0], cleaning=cleaning, replies=cut["replies"],
                      sets=cut["acknowledged_sets"], pending=cut["unresolved_commands"])
    else:
        verified = json.loads((folder/"verified.json").read_text())
        before = verified["before"]
        check(verified["pages_per_owner"] == (49154 if roomy else 16516) and verified["reopen_pct"] == 95
              and verified["load"]["written"] == 16000 and before["cache_mib"] == before["storage_refusals"] == 0
              and bool(before["checkpoints"]) != roomy and sum(counts["sets"]) == 2400*seconds,
              "wrong successful fixture")
        result.update(sets=2400*seconds, replies=16000*seconds, pending=0)
        if grouped:
            check(verified["coalesce_sets"] == ("B" in arm), "different coalescing policy")
            members, commands = (sum(o[k] for o in verified["owners"]) for k in ("group_extents", "group_commands"))
            check(0 < commands <= members <= result["sets"] and ("B" in arm or members == commands),
                  "wrong group counters")
            result.update(members=members, commands=commands)
    check((folder/"trace.json").exists() == arm.endswith("T"), "missing or extra trace")
    if arm.endswith("T"):
        trace = json.loads((folder/"trace.json").read_text())
        check(trace["digest"] == (row.get("digest") or row["witness_sha256"]) and
              len(trace["owners"]) == 4 and sum(o["offered"] for o in trace["owners"]) == seconds*16000 and
              sum(o["offered_sets"] for o in trace["owners"]) == seconds*2400 and
              sum(o["replies"] for o in trace["owners"]) == result["replies"] and
              bool(trace["refusals"]) == bool(stop), "inconsistent trace")
        for i, o in enumerate(trace["owners"]):
            pub = o["publication"]
            totals = sum(sum(d.values()) for d in o["stages"])
            queue = sum(d.get("queue", 0) for d in o["stages"])
            check(0 <= pub["queued_ns"] <= queue <= totals and
                  0 < pub["ns"] == sum(pub["phases"].values()) and
                  len(pub["sizes"]) == 8 and pub["groups"] == sum(pub["sizes"]) and
                  o["sets"] == counts["sets"][i] == sum(k*n for k, n in enumerate(pub["sizes"], 1)),
                  "inconsistent queue or publication totals")
            if stop:
                at_stop = cut["by_owner"][i]
                check(o["issued"] == o["replies"] + sum(at_stop.values()) and
                      o["issued_sets"] == o["sets"] + at_stop["pending_sets"] +
                      at_stop["refusals"] * int(result["rejected"]["operation"] == "SET"),
                      "dispatched and recovered prefixes differ")
            elif int(cap):
                window = row["owner_window"]["owners"][i]
                check((o["deferred"], o["wait_ns"], o["issued"], o["sets"]) ==
                      (window["deferred"], window["wait_ns"], window["commands"], window["sets"]),
                      "window differs from timing")
            if grouped:
                info = verified["owners"][i]
                check(o["sets"]-pub["groups"] == info["joined_sets"] and
                      o["sets"]-pub["sizes"][0] == info["group_extents"], "group membership differs from INFO")
        if stop:
            refusal, = trace["refusals"]
            check(refusal["owner"] == owner != refusal["origin"] and
                  all(refusal[k] == result["rejected"][k] for k in ("slot", "socket")) and
                  refusal["admitted"] == trace["through_ns"], "different refused exchange")
        result["trace"] = trace
    return result


def report(root=ARCHIVE):
    trials = [read(root, name) for name in RUNS]
    print("| Run | Log | Limit | Verified replies | Verified SETs | Client refusal | Pending |")
    print("|---|---|---:|---:|---:|---|---:|")
    for r in trials[:12]:
        path = f"results/inbox/{r['name']}"
        failure = "rejected" in r
        outcome = f"{r['rejected']['operation']} on {r['owner']}" if failure else "None"
        receipt_path = "interrupted" if failure else "verified"
        print(f"| [{r['name']}]({path}/stream.txt) | {'Large' if r['roomy'] else 'Standard'} "
              f"| {r['window'] or 'Off'} | {r['replies']:,} | [{r['sets']:,}]({path}/{receipt_path}.json) "
              f"| {outcome} | {r['pending']} |")
    print()
    print("| Run | Owner | Issued to owner | Awaiting reply | Forwarded | Queue share | Queue time during publication |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in trials[:12]:
        if "trace" not in r or "owner" not in r:
            continue
        o = r["trace"]["owners"][r["owner"]]
        p = o["pressure"]
        check(not p["end_unknown"], "unplaced connection")
        total = sum(sum(d.values()) for d in o["stages"])
        queue = sum(d["queue"] for d in o["stages"])
        print(f"| [{r['name']}](results/inbox/{r['name']}/trace.json) | {r['owner']} | {p['issued']:,} "
              f"| {p['end']} | {p['end_forwarded']} | {queue/total:.2%} | {o['publication']['queued_ns']/queue:.2%} |")
    print()
    print("| Run | Limit | SETs by 10 s | GET p99 s | Busiest owner | Publication s | Data s | Both flushes and descriptor s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in trials[:12]:
        if not r["window"]:
            continue
        index, o = max(enumerate(r["trace"]["owners"]), key=lambda pair: pair[1]["publication"]["ns"])
        pub = o["publication"]
        data = pub["phases"]["data"]
        print(f"| [{r['name']}](results/inbox/{r['name']}/trace.json) | {r['window']} "
              f"| {sum(r['cold']['sets_in_window_per_socket']):,} | {r['cold']['get_p99_ns']/1e9:.2f} "
              f"| {index} | {pub['ns']/1e9:.2f} | {data/1e9:.2f} | {(pub['ns']-data)/1e9:.2f} |")
    print()
    print("| Run | Data writes | Group members | Group data commands | SETs by 5 s | GET p99 s |")
    print("|---|---|---:|---:|---:|---:|")
    for r in trials[12:]:
        path = f"results/inbox/{r['name']}"
        print(f"| [{r['name']}]({path}/stream.txt) | {'Combined' if 'B' in r['name'] else 'Separate'} "
              f"| {r['members']:,} | [{r['commands']:,}]({path}/verified.json) "
              f"| {sum(r['cold']['sets_in_window_per_socket']):,} | {r['cold']['get_p99_ns']/1e9:.2f} |")
    return trials


if __name__ == "__main__":
    report()
