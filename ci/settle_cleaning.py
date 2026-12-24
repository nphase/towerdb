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
    # A quarter-million three-page values per owner can need over
    # 62,500 slices per lap. At 10 ms per slice even one can take more
    # than ten minutes. Budget two laps plus I/O for the million-key run.
    timeout = 1800 if plan["count"] == 1000000 else 600
    report["timeout_s"] = timeout
    time.sleep((plan["ttl_ms"] + 10) / 1000)
    next_log = 30
    while True:
        elapsed = (time.monotonic_ns() - start_ns) / 10**9
        check(elapsed < timeout, f"cleanup failed to settle within {timeout} seconds")
        info = client.info()
        owners = sample(info)
        if elapsed >= next_log:
            print("settling", int(elapsed), "s, pending", sum(o["ring_cleanup_pending"] for o in owners),
                  "data", [o["ring_data_pages"] for o in owners],
                  "commits", [o["ring_async_commits"] for o in owners], flush=True)
            next_log += 30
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


def check_sample(owners):
    check(len(owners) == 4 and all(o.keys() == set(FIELDS) and
          all(type(n) is int and n >= 0 for n in o.values()) and
          o["ring_cleanup_pending"] <= 1 and o["publishing"] <= 1 for o in owners),
          "bad owner sample")


def verify_stop(row, bounds):
    """Bound outstanding work without treating concurrent INFO fields as a checkpoint."""
    owners = row["at_stop"]
    check_sample(owners)
    for k in ("keys", "commit_generations"):
        check(sum(o[k] for o in owners) == row["before"][k], "inconsistent owner snapshot")
    # Unlike keys, epochs and cleanup commits, individual write counters
    # are re-read after the aggregate, possibly across a publication.
    check(sum(o["pages_written"] for o in owners) >= row["before"]["pages_written"],
          "regressing write counter")
    limit = trigger(row["pages_per_owner"], row["trial_pct"])
    excess = 0
    for i, o in enumerate(owners):
        planned = bounds["owners"][i]
        initial = row["load"]["routing"]["observed_keys"][i]
        relocated = o["ring_relocated_pages"]
        retired = o["ring_retired_pages"]
        data = o["ring_data_pages"]
        # Occupancy excludes padding. A live value needs three pages.
        # Expiring SETs can each remove at most one live value.
        check(initial - planned["ttls"] <= o["keys"] <= initial
              and 3 * (initial - planned["ttls"]) <= data <= planned["max_pages"],
              "impossible ring occupancy")
        check(o["ring_async_commits"] == row["cleaner"][i]["commits"]
              and relocated % 3 == 0 and relocated <= o["pages_written"]
              and 3 * planned["sets"] <= o["pages_written"] <= row["controller_bytes"][i] // 4096
              and retired <= o["pages_written"] + 3 * initial,
              "impossible cleanup snapshot")
        # Space is private to each owner. Surplus on one cannot help another.
        excess += max(0, data - limit + 1)
    return dict(pending=sum(o["ring_cleanup_pending"] for o in owners),
                excess_pages=excess, data_pages=sum(o["ring_data_pages"] for o in owners),
                retired=sum(o["ring_retired_pages"] for o in owners),
                relocated=sum(o["ring_relocated_pages"] for o in owners))


def verify_settlement(row, coverage, bounds, *, thresholds=None):
    """Reconcile the client's load, the ring and the independent controller at rest."""
    q = row["settlement"]
    stamps = [q[k] for k in ("stop_ns", "sample_ns", "quiet_ns", "verified_ns")]
    check(all(type(n) is int for n in stamps) and 0 < stamps[0] < stamps[1] < stamps[2]
          and stamps[2] - stamps[1] >= 100_000_000 and stamps[3] - stamps[2] >= HOLD_NS,
          "incomplete post-traffic observation")
    if "timeout_s" in q:
        check(q["timeout_s"] == (1800 if coverage["keys"] == 1000000 else 600)
              and q["quiet_ns"] < q["timeout_s"] * 10**9, "invalid settlement deadline")
    initial, stop, end = q["initial"], q["stop"], q["quiet"]
    for phase in (initial, stop, end, q["verified"]):
        check_sample(phase)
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
    if thresholds is None:
        thresholds = [threshold]*4
    else:
        check(len(thresholds) == 4 and all(threshold <= t <= trigger(span+2, 90) for t in thresholds),
              "invalid adaptive trigger")
    cumulative = ("pages_written", "commit_generations", "ring_async_commits", "ring_retired_pages",
                  "ring_relocated_pages", "ring_wraps")
    new_pages = relocated = retired = descriptors = stale = 0
    trim = row.get("trim")
    if "trim" in row:
        check(isinstance(trim, dict) and trim["bytes"] == (span+3)//4 and len(trim["owners"]) == 4,
              "invalid prefix map")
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
        wide = row.get("width", {}).get("commits", [0]*4)[i]
        check(commits == row["cleaner"][i]["commits"] and commits <= generations
              and commits + 4*wide <= last["ring_retired_pages"] <= 12 * commits + 9*wide
              # Every relocated value occupies exactly three pages.
              and last["ring_relocated_pages"] % 3 == 0
              and last["ring_relocated_pages"] <= last["ring_retired_pages"],
              "impossible retirement counts")
        # Each committed generation writes one descriptor. Each other
        # written page advances the data cursor. Padding is never written.
        data = last["pages_written"] - generations
        walked = start["ring_data_pages"] + data
        trimmed = 0
        if trim:
            prefix = trim["owners"][i]
            trimmed = prefix["pages"]
            count = prefix["commits"]
            check(set(prefix) == {"pages", "commits", "extents"} and
                  all(type(v) is int and v >= 0 for v in prefix.values()) and
                  count <= generations - commits and count <= prefix["extents"] <= count * 8
                  and prefix["extents"] <= trimmed <= 3*prefix["extents"], "invalid prefix accounting")
        check(walked - last["ring_retired_pages"] - trimmed == last["ring_data_pages"]
              and walked // span <= last["ring_wraps"] <= walked // (span - 2),
              "lost pages or invalid wrap count")
        added = data - last["ring_relocated_pages"]
        check(3 * limit["sets"] <= added <= 3 * limit["sets"] + limit["ttls"]
              and n - limit["ttls"] <= last["keys"] <= n
              and 3 * last["keys"] <= last["ring_data_pages"] < thresholds[i],
              "invalid append or occupancy count")
        new_pages += added
        relocated += last["ring_relocated_pages"]
        retired += last["ring_retired_pages"] + trimmed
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

def explicit_pass(client, initial, mode):
    """Run after cold verification with no mutations, no cache and no expiries due."""
    from cycle_ledger import shard

    info = client.info()
    owners = sample(info)
    check(mode in ("full", "cut") and info["allow_shard_checkpoints"] == 1
          and info["async_reclaim"] == 1 and not info["cache_mib"]
          and info["ring_start_pct"] == 95 and not any(initial["bytes_written"])
          and idle(owners, info["keys"]) and all(o["ring_data_pages"] for o in owners),
          "need a quiet multi-owner ring")
    # These are routing hints only. Include a NUL in every selector.
    selectors = [next(i.to_bytes(8, "little") for i in range(1024)
                      if shard(i.to_bytes(8, "little"), 4) == s) for s in range(4)]
    pipe = client.pipeline(transaction=False)
    for key in selectors:
        pipe.execute_command("TOWER.CHECKPOINT", key)
    started = time.monotonic_ns()
    check(pipe.execute() == [b"QUEUED"]*4, "checkpoint request failed")
    result = dict(mode=mode, start=owners, initial=initial, queued_ns=time.monotonic_ns()-started)
    expected = [o["ring_data_pages"] for o in owners]
    while True:
        check(time.monotonic_ns()-started < 900*10**9, "explicit checkpoint timed out")
        observed = sample(client.info())
        retired = [o["ring_retired_pages"] for o in observed]
        check(all(a <= b for a, b in zip(retired, expected)), "retired beyond original head")
        if mode == "cut":
            check(retired != expected, "missed interruption point")
            if all(retired):
                result.update(stop=observed, stop_ns=time.monotonic_ns()-started)
                return result
        elif retired == expected and idle(observed, info["keys"]):
            result.update(stop=observed, stop_ns=time.monotonic_ns()-started)
            time.sleep(HOLD_NS/10**9)
            result.update(verified=sample(client.info()), verified_ns=time.monotonic_ns()-started)
            check(observed == result["verified"], "unexpected work after full traversal")
            return result
        time.sleep(.002 if mode == "cut" else .05)


def verify_pass(row, mode, settled):
    """Compare two cold scans against writes from the explicit pass only."""
    lap = row["pass"]
    complete = mode == "full"
    check(mode in ("full", "cut") and lap["mode"] == mode, "wrong pass mode")
    check(all(type(lap[k]) is int and lap[k] > 0 for k in ("queued_ns", "stop_ns", "reopen_ns"))
          and lap["queued_ns"] <= lap["stop_ns"], "wrong pass timing")
    check(("verified_ns" in lap) == ("verified" in lap) == complete, "missing or unexpected idle check")
    if complete:
        check(lap["verified"] == lap["stop"] and lap["verified_ns"]-lap["stop_ns"] >= HOLD_NS,
              "pass did not stay idle")
    original, recovered = row["recovered"], lap["recovered"]
    check(recovered["recovery_scan_ns"] > 0 and
          dict(recovered, recovery_scan_ns=original["recovery_scan_ns"]) == original,
          "second recovery differs")
    for counters in (lap["initial"], lap["final"], lap["recovery"]):
        for k in ("bytes_read", "bytes_written", "num_read_ops"):
            values = counters[k]
            check(len(values) == 4 and all(type(n) is int and n >= 0 and
                  (k == "num_read_ops" or n % 4096 == 0) for n in values), "bad pass I/O sample")
    check(lap["initial"]["bytes_written"] == row["recovery_bytes"] == [0]*4
          and lap["recovery"]["bytes_written"] == [0]*4, "writes in a recovery scan")
    for sample_name in ("start", "stop", "reopened"):
        phase = lap[sample_name]
        check(len(phase) == 4 and all(o.keys() == set(FIELDS) and
              all(type(n) is int and n >= 0 for n in o.values()) and
              max(o["publishing"], o["ring_cleanup_pending"]) <= 1 for o in phase), "bad pass sample")
        if complete or sample_name != "stop":
            check(idle(phase, original["persistent"]), "unexpected activity")
    source = freed = commits = 0
    for i, (settled_owner, before, last, cold) in enumerate(zip(
            row["settlement"]["quiet"], lap["start"], lap["stop"], lap["reopened"], strict=True)):
        for phase in (before, cold):
            check(not any(phase[k] for k in ("ring_retired_pages", "ring_relocated_pages",
                  "ring_async_commits", "ring_wraps", "pages_written")), "owner was not cold")
        check(settled_owner["keys"] == before["keys"] == last["keys"] == cold["keys"]
              and settled_owner["commit_generations"] == before["commit_generations"]
              and settled_owner["ring_data_pages"] == before["ring_data_pages"],
              "changed settled image")
        start = before["ring_data_pages"]
        live = 3*before["keys"]
        finish = cold["ring_data_pages"]
        advanced = cold["commit_generations"]-before["commit_generations"]
        check(live <= finish <= start and advanced > 0 and
              before["commit_generations"] <= last["commit_generations"] <= cold["commit_generations"]
              and finish <= last["ring_data_pages"] <= start
              and 0 < last["ring_retired_pages"] <= start
              and last["ring_relocated_pages"] <= last["ring_retired_pages"]
              and last["ring_relocated_pages"] % 3 == 0 and last["ring_wraps"] <= 1
              and last["ring_async_commits"] <= advanced, "invalid pass recovery")
        for counters, pages in ((lap["initial"], start), (lap["recovery"], finish)):
            # Every reopen reads the published arc and both value and
            # TTL during verification. A surviving value is three pages.
            read = counters["bytes_read"][i]//4096
            check(read >= pages+2*live and 0 < counters["num_read_ops"][i] <= read,
                  "missing verification reads")
        written = lap["final"]["bytes_written"][i]//4096
        reads = (lap["final"]["bytes_read"][i]-lap["initial"]["bytes_read"][i])//4096
        ops = lap["final"]["num_read_ops"][i]-lap["initial"]["num_read_ops"][i]
        check(0 < ops <= reads and advanced <= written
              and last["ring_relocated_pages"] <= last["pages_written"] <= written,
              "invalid pass traffic")
        if complete:
            # One lap, with foreground and expiration writes excluded.
            # Pre-reading up to twelve pages can fetch past the fourth extent.
            check(last["ring_retired_pages"] == start and last["ring_relocated_pages"] == live
                  and last["ring_data_pages"] == finish == live
                  and last["commit_generations"] == cold["commit_generations"]
                  and last["ring_async_commits"] == advanced
                  and written == last["pages_written"] == live+advanced
                  and advanced <= start <= reads <= 12*advanced, "unbalanced explicit pass")
        else:
            # INFO can span a publication and the server can advance
            # between the sample and SIGKILL. Use the reopened generation.
            # One uncommitted slice can have issued reads and writes.
            # Each committed slice retired up to 12 pages and wrote
            # one descriptor plus all the retired pages it kept. The
            # sampled retirement and relocation counts may lag recovery.
            released = start-finish
            moved = max(last["ring_relocated_pages"], last["ring_retired_pages"]-released)
            check(last["ring_retired_pages"] <= 12*advanced < start
                  and live < finish and released <= 12*advanced
                  and max(advanced, last["ring_retired_pages"]) <= reads <= 12*(advanced+1)
                  and advanced+moved <= written <= 13*(advanced+1)-released,
                  "no evidence of an interrupted pass")
        source += start
        freed += start-finish
        commits += advanced
    check((0 < freed == settled["stale_pages"]) if complete else
          (0 <= freed < settled["stale_pages"]), "wrong residual stale space")
    added = sum(lap["final"]["bytes_written"])
    total = sum(row["controller_bytes"])+added
    payload = (original["commands"]*3//20)*(8192+8)
    return dict(pages=source, released=freed, generations=commits, written=added,
                extra_ratio=added/payload, total_ratio=total/payload,
                bytes_per_reclaimed_byte=added/(freed*4096) if freed else None,
                observed_ms=lap["stop_ns"]/1e6, reopen_ms=lap["reopen_ns"]/1e6,
                checked=recovered["checked"])
