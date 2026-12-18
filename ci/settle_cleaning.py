# SPDX-License-Identifier: BUSL-1.1
"""Measure outstanding cleanup after the load driver exits, before killing the server."""
import time

from durable_report import check
from live_schedule import Versions
from capacity_plan import trigger

HOLD_NS = 250_000_000
FIELDS = ("keys", "pages_written", "commit_generations", "ring_data_pages", "ring_retired_pages",
          "ring_relocated_pages", "ring_wraps", "ring_async_commits", "ring_cleanup_pending",
          "publishing", "inflight")


def sample(info):
    return [{k: info[f"reactor_{i}_{k}"] for k in FIELDS} for i in range(4)]


def idle(owners, persistent):
    return (sum(o["keys"] for o in owners) == persistent and
            not any(o[k] for o in owners for k in ("ring_cleanup_pending", "publishing", "inflight")))


def settle(client, counters, result, initial, stop_info, start_ns):
    # The first INFO is the closest published-page sample to driver exit.
    # An RPC to the target is slower. Bracket it separately and retain both.
    report = dict(initial=initial, stop=sample(stop_info))
    report["stop_ns"] = time.monotonic_ns() - start_ns
    report["stop_bytes"] = counters()["bytes_written"]
    report["sample_ns"] = time.monotonic_ns() - start_ns
    plan = result["live"]
    persistent = Versions(plan["count"], plan["commands"]).coverage(plan["ttl_ms"])["persistent"]
    # Wait longer than the last possible TTL, then check twice. A quiet
    # timer interval between two automatic slices is not a completed pass.
    time.sleep((plan["ttl_ms"] + 10) / 1000)
    while True:
        check(time.monotonic_ns() - start_ns < 600 * 10**9, "cleanup failed to settle within ten minutes")
        info = client.info()
        owners = sample(info)
        if idle(owners, persistent):
            report["quiet_ns"] = time.monotonic_ns() - start_ns
            report["quiet"] = owners
            time.sleep(HOLD_NS / 10**9)
            info = client.info()
            report["verified"] = sample(info)
            report["verified_ns"] = time.monotonic_ns() - start_ns
            if report["verified"] == owners:
                return info, report
        time.sleep(.05)


def verify_settlement(row, coverage, bounds):
    """Reconcile the client's load, the ring and the independent controller at rest."""
    q = row["settlement"]
    stamps = [q[k] for k in ("stop_ns", "sample_ns", "quiet_ns", "verified_ns")]
    check(all(type(n) is int for n in stamps) and 0 < stamps[0] < stamps[1] < stamps[2]
          and stamps[2] - stamps[1] >= 100_000_000 and stamps[3] - stamps[2] >= HOLD_NS,
          "incomplete post-traffic observation")
    initial, stop, end = q["initial"], q["stop"], q["quiet"]
    for phase in (initial, stop, end, q["verified"]):
        check(len(phase) == 4 and all(o.keys() == set(FIELDS) and
              all(type(n) is int and n >= 0 for n in o.values()) and
              o["ring_cleanup_pending"] <= 1 and o["publishing"] <= 1 for o in phase),
              "bad owner sample")
    check(end == q["verified"] and idle(initial, coverage["keys"]) and idle(end, coverage["persistent"])
          and row["before"]["keys"] == coverage["persistent"], "cleanup did not settle")
    check(len(q["stop_bytes"]) == 4 and all(type(n) is int and n % 4096 == 0 for n in q["stop_bytes"]),
          "invalid stop byte sample")
    check(sum(o["pages_written"] for o in end) == row["before"]["pages_written"]
          and sum(o["commit_generations"] for o in end) == row["before"]["commit_generations"],
          "wrong idle totals")

    check(row["recovery_bytes"] == [0] * 4, "unexpected writes on settled recovery")
    span = row["pages_per_owner"] - 2
    threshold = trigger(row["pages_per_owner"], row["trial_pct"])
    cumulative = ("pages_written", "commit_generations", "ring_async_commits", "ring_retired_pages",
                  "ring_relocated_pages", "ring_wraps")
    new_pages = relocated = retired = descriptors = stale = 0
    for i, (start, mid, last) in enumerate(zip(initial, stop, end)):
        limit = bounds["owners"][i]
        n = row["load"]["routing"]["observed_keys"][i]
        check(start["keys"] == n and start["ring_data_pages"] == 3 * n
              and start["commit_generations"] == 1 + row["load"]["msetnx_by_owner"][i]
              and not any(start[k] for k in cumulative if k != "commit_generations"),
              "wrong starting image")
        check(all(start[k] <= mid[k] <= last[k] for k in cumulative)
              and 3 * limit["sets"] <= mid["pages_written"] <= q["stop_bytes"][i] // 4096
              and q["stop_bytes"][i] <= last["pages_written"] * 4096 == row["controller_bytes"][i],
              "unbalanced post-traffic counters")
        generations = last["commit_generations"] - start["commit_generations"]
        commits = last["ring_async_commits"]
        check(commits == row["cleaner"][i]["commits"] and commits <= generations
              and commits <= last["ring_retired_pages"] <= 12 * commits
              # Every relocated value occupies exactly three pages.
              and last["ring_relocated_pages"] % 3 == 0
              and last["ring_relocated_pages"] <= last["ring_retired_pages"],
              "impossible retirement counts")
        # Each committed generation writes one descriptor. Each other
        # written page advances the data cursor. Padding is never written.
        data = last["pages_written"] - generations
        walked = start["ring_data_pages"] + data
        check(walked - last["ring_retired_pages"] == last["ring_data_pages"]
              and walked // span <= last["ring_wraps"] <= walked // (span - 2),
              "lost pages or invalid wrap count")
        added = data - last["ring_relocated_pages"]
        check(3 * limit["sets"] <= added <= 3 * limit["sets"] + limit["ttls"]
              and n - limit["ttls"] <= last["keys"] <= n
              and 3 * last["keys"] <= last["ring_data_pages"] < threshold,
              "invalid append or occupancy count")
        new_pages += added
        relocated += last["ring_relocated_pages"]
        retired += last["ring_retired_pages"]
        descriptors += generations
        stale += last["ring_data_pages"] - 3 * last["keys"]

    payload = coverage["sets"] * (8 + 8192)
    full = sum(row["controller_bytes"])
    published = sum(o["pages_written"] for o in stop) * 4096
    return dict(observed_ms=q["quiet_ns"] / 1e6, confirmed_ms=q["verified_ns"] / 1e6,
                published_bytes=published, stop_ratio=published / payload,
                later_bytes=full - published, later_fraction=(full - published) / full,
                after_rpc_bytes=full - sum(q["stop_bytes"]),
                later_commits=row["before"]["checkpoints"] - sum(o["ring_async_commits"] for o in stop),
                new_pages=new_pages, retired=retired, relocated=relocated, descriptors=descriptors,
                stale_pages=stale, wraps=[o["ring_wraps"] for o in end],
                changed=coverage["changed"], repeated=coverage["repeated_sets"],
                min_foreground_turns=min(3 * o["sets"] / span for o in bounds["owners"]))
