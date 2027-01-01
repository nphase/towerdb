# SPDX-License-Identifier: BUSL-1.1
"""Keep refusal counts separate from successful writes and balance both banks."""
from collections import Counter
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from fill_report import DEST, RINGS, SCANS, STEPS, report, validate
from refusal_report import tables, verify


def reject(fn, data):
    with redirect_stdout(StringIO()):
        try:
            fn(data)
        except ValueError:
            return
    raise AssertionError("incorrect capacity record accepted")


rows = list(map(json.loads, (repo / "docs/results/docker-fill.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/fill.md").read_text()
reject(report, rows[1:])
r = next(row for row in rows if row["CAPACITY"]["refused"])
s = r["info"]
s["storage_refusals"] = r["CAPACITY"]["refused"]
validate(r)
for item, key, wrong in (
    (s, "storage_refusals", 0), (r, "status", 0), (r["LOAD"], "completed", 192000),
    (r["SET"], "samples", 28878), (r["CAPACITY"], "refused", 0), (r["plan"], "key_bytes", 255),
    (r["DISPATCH"], "blocked_ns", r["DISPATCH"]["blocked_ns"]+1),
    (r["REFUSED"], "samples", 0), (s, "rejected_commands", 1), (s, "checkpoint_bank_pages", 8192),
    (s, "pages_written", s["pages_written"]-1), (s, "logical_bytes", s["logical_bytes"]-1),
    (s, "checkpoint_shadow_pages", s["checkpoint_shadow_pages"]-3),
    (s, "checkpoint_retired_pages", s["checkpoint_retired_pages"]+3),
    (s, "checkpoint_min_free_pages", 8191), (r, "checked", 0), (r, "reopened", r["last_epoch"]-1),
):
    original, item[key] = item[key], wrong
    reject(validate, r)
    item[key] = original

steps = repo / "docs/results/docker-step.jsonl"
if steps.exists():
    trials = list(map(json.loads, steps.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(trials, STEPS)
    assert table.getvalue().strip() in (repo / "docs/step.md").read_text()
    first = trials[0]
    for k in ("checkpoint_step_pct", "defer_mirrors", "storage_refusals"):
        before = first["info"][k]
        first["info"][k] = before + 1
        reject(validate, first)
        first["info"][k] = before
    del first["info"]["storage_refusals"]
    reject(validate, first)

scan = repo / "docs/results/docker-scan.jsonl"
if scan.exists():
    trials = list(map(json.loads, scan.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(trials, SCANS)
    assert table.getvalue().strip() in (repo / "docs/scan.md").read_text()
    for i, key, wrong in ((0, "skip_empty", 1), (1, "checkpoint_skipped_slots", 0),
                          (1, "checkpoint_skipped_slots", 10**8), (1, "checkpoint_step_pct", 10),
                          (0, "checkpoint_skipped_slots", 1), (1, "storage_refusals", -1)):
        meta = trials[i]["info"]
        original, meta[key] = meta[key], wrong
        reject(validate, trials[i])
        meta[key] = original

refusals = repo / "docs/results/docker-refusals.jsonl"
if refusals.exists():
    trials = list(map(json.loads, refusals.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        tables(trials)
    assert table.getvalue().strip() in (repo / "docs/refusals.md").read_text()
    traces = [r["trace"] for r in trials]
    assert all(t["states"] == [[1, 1, r["CAPACITY"]["refused"]]] for t, r in zip(traces, trials))
    assert [sum(t[k] for t in traces) for k in ("periods", "open_end", "stuck_ns", "late",
            "full_gets", "full_late")] == [428, 3, 28478287476, 68433, 387287, 24582]
    first = [event for t in traces for event in t["first"]]
    assert Counter(x["op"] for x in first) == {"GET": 95, "SET": 30, "REFUSED": 3}
    assert Counter(max(("dispatch", "before", "server", "after"), key=x.get)
                   for x in first) == {"dispatch": 69, "server": 58, "after": 1}
    trace = traces[0]
    for obj, key, wrong in (
        (trace, "paired", 191999), (trace, "states", [[2, 1, 0]]), (trace, "periods", 999),
        (trace, "stuck_ns", 1), (trace, "copy_ns", -1), (trace, "full_late", 10**6),
        (trace, "full_gets", 0), (trace, "open_end", -1), (trace, "peak_ns", 0),
        (trace, "late", 0), (trace["first"][0], "lane", 17), (trace["onset"], "op", "BAD"),
        (trace["onset"], "server", -1), (trace["onset"], "copy_ns", 10**12),
    ):
        before, obj[key] = obj[key], wrong
        reject(verify, trials[0])
        obj[key] = before

for suite in ("dest", "dest-repeat"):
    path = repo / f"docs/results/docker-{suite}.jsonl"
    if not path.exists():
        continue
    trials = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(trials, DEST)
    assert table.getvalue().strip() in (repo / "docs/appends.md").read_text()
    for i, key, wrong in ((0, "async_appends", 1), (0, "append_extents", 1),
                          (1, "append_peak", 5), (1, "append_extents", 0), (1, "append_peak", 1),
                          (1, "gets_during_append", 163123), (1, "append_batches", 0),
                          (1, "append_extents", 999999), (1, "checkpoint_step_pct", 10)):
        target = trials[i]["info"]
        before, target[key] = target[key], wrong
        reject(validate, trials[i])
        target[key] = before

repeats = ("flow-repeat", "flow-early", "flow-lead")
for suite, order in {**RINGS, **dict.fromkeys(repeats, RINGS["flow"])}.items():
    path = repo / f"docs/results/docker-{suite}.jsonl"
    if not path.exists():
        continue
    trials = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(trials, order)
    doc = "ring-density.md" if suite in ("size", "gate") else "ring.md"
    if suite in ("fuse", "pair"):
        doc = "coalesce.md"
        for t in trials:
            meta = t["info"]
            for key, wrong in (("coalesce_reclaim", 1-meta["coalesce_reclaim"]),
                               ("ring_async_writes", 0), ("ring_async_writes", meta["ring_async_extents"]+1),
                               ("ring_async_writes", meta["ring_async_extents"] if meta["coalesce_reclaim"] else 1),
                               ("trace_reclaim_cpu", 1)):
                before, meta[key] = meta[key], wrong
                reject(validate, t)
                meta[key] = before
    if suite == "flow-lead":
        assert all(t["info"]["ring_early_limit"] == 4 for t in trials)
        meta = trials[1]["info"]
        meta["ring_early_limit"] = 17
        reject(validate, trials[1])
        meta["ring_early_limit"] = 4
    if suite in ("flow-early", "flow-lead"):
        for t in trials:
            meta = t["info"]
            for key in ("ring_early_slices", "ring_limit_hits"):
                before, meta[key] = meta[key], meta["ring_extra_slices"] + 1
                reject(validate, t)
                meta[key] = before
    if suite in repeats:
        assert all("ring_extra_slices" in t["info"] for t in trials)
        for t in trials:
            meta = t["info"]
            before, meta["ring_extra_slices"] = meta["ring_extra_slices"], meta["checkpoints"]
            reject(validate, t)
            meta["ring_extra_slices"] = before
    if suite in ("flow", *repeats):
        doc = "async-reclaim.md"
        for key in ("async_reclaim", "ring_async_commits", "ring_async_extents",
                    "ring_inline_gets", "checkpoint_reads", "checkpoint_read_peak", "pages_read"):
            meta = trials[1]["info"]
            meta[key] += 1
            reject(validate, trials[1])
            meta[key] -= 1
        for key in ("ring_gets_during_reclaim", "ring_gets_completed"):
            prev, meta[key] = meta[key], 163123
            reject(validate, trials[1])
            meta[key] = prev
        trials[0]["info"]["checkpoint_reads"] = 1
        reject(validate, trials[0])
        trials[0]["info"]["checkpoint_reads"] = 0
    assert table.getvalue().strip() in (repo / "docs" / doc).read_text()
    if suite == "gate":
        meta = trials[1]["info"]
        meta["ring_start_pct"] = 75
        reject(validate, trials[1])
        meta["ring_start_pct"] = 94
    for trial in trials:
        if suite in ("ring", "peak") and trial["info"]["ring"]:
            assert not trial["CAPACITY"]["refused"]
    for key in ("ring", "ring_scanned_extents", "ring_relocated_pages", "ring_wraps",
                "ring_skipped_pages", "ring_released_padding", "ring_gap_pages", "checkpoints",
                "checkpoint_retired_pages", "checkpoint_published_pages", "pages_written",
                "checkpoint_active_pages", "checkpoint_shadow_pages", "async_checkpoint"):
        target = trials[1]["info"]
        target[key] += 1
        reject(validate, trials[1])
        target[key] -= 1

# Compare the joint acceptance condition per run. A fast run with failed
# writes cannot qualify by borrowing a success count from a slower trial.
suites = ("work", "probes", "fill", "step", "scan", "refusals", "dest", "dest-repeat", *RINGS, *repeats, "span", "tick", "contention", "wide", "wake", "density", "headroom", "pace",
          "path", "front", "resume", "pending", "pending-repeat",
          "spread", "spread-repeat", "hold", "admit", "admit-repeat", "issued", "margin", "margin-repeat",
          "drivers", "drivers-repeat", "dispatch", "steady", "ramp", "watch", "progress", "allocator", "allocator-repeat", "allocator-poll", "prefix", "independent", "independent-middle", "packed", "cycle", "cycle-ttl", "cycle-pair",
          "cycle-trace", "cycle-compare", "cycle-live", "cycle-wire", "cycle-minute", "cycle-gaps", "cycle-proxy", "cycle-clock", "cycle-clock-repeat", "cycle-stream", "cycle-pulse", "cycle-nativecheck", "cycle-native", "cycle-multidrive", "cycle-ownerwatch", "cycle-targetwatch", "cycle-reportcpu", "cycle-admission", "cycle-turnover", "cycle-burst", "cycle-handoff", "cycle-handoff-repeat", "file-cycle", "cleaning", "cleaning-pause", "command-timing", "target-cores", "target-plain", "socket-count", "group-probes", "independent-gets", "owner-sockets-pilot", "owner-sockets-minute", "nvme-set")
sources = [repo / f"docs/results/docker-{suite}.jsonl" for suite in suites]
if all(path.exists() for path in sources):
    register = (repo / "docs/validation.md").read_text()
    groups = [list(map(json.loads, path.read_text().splitlines())) for path in sources]
    from nvme_set_report import table as set_table, validate as set_validate
    raw_sets = groups[-1]
    assert [r["case"] for r in raw_sets] == ["set-banks-0", "set-banks-1", "set-ring-1",
                                            "set-banks-2", "set-ring-2"]
    with redirect_stdout(StringIO()) as table:
        set_table(raw_sets)
    assert table.getvalue().strip() in (repo / "docs/nvme-set.md").read_text()
    groups[-1] = [set_validate(r) for r in raw_sets]
    for r in raw_sets[1:]:
        data = r["result"]
        for target, name in [(data, "restored"), (data, "reopen_pages"),
                             (data["writes"], "disk2"), (data["installed"], "disk7")]:
            target[name] += 1
            reject(set_validate, r)
            target[name] -= 1
    # Exclude idle controls and the instrumented build from timing totals.
    for i, suite in enumerate(suites):
        if suite in ("file-cycle", "cleaning", "cleaning-pause", "command-timing", "target-cores", "target-plain", "socket-count", "owner-sockets-pilot", "owner-sockets-minute"):
            groups[i] = [dict(r, checked=sum(r["checked"])) for r in groups[i]]
        if suite.startswith("allocator"):
            groups[i] = [r for r in groups[i] if r["case"].startswith("alloc-") and "meter" not in r]
            assert len(groups[i]) == (8 if suite == "allocator-poll" else 16)
    # The full-value benchmarks keep a stream and a separate restart
    # receipt. Only refusal-free, complete streams can enter these totals.
    sys.path.insert(0, str(repo / "tools"))
    from stream_check import verify as verify_stream

    def live_trial(stream, receipt):
        run = verify_stream(stream, deadlines=True)
        row = json.loads(receipt.read_text())
        recovered = row["recovered"]
        assert run.pop("checked") == 0 and all(recovered[k] == v for k, v in run.items())
        assert recovered["checked"] == run["live"]["count"]
        assert run["commands"] == 3000 * run["seconds"]
        checked = recovered["checked"]
        if "pass" in row:
            second = row["pass"]["recovered"]
            assert dict(second, recovery_scan_ns=recovered["recovery_scan_ns"]) == recovered
            assert second["recovery_scan_ns"] > 0
            checked += second["checked"]
        return dict(case="live-" + str(stream), plan=dict(rate=3000, seconds=run["seconds"]),
                    LOAD=dict(completed=run["commands"]), GET=dict(p99_ns=run["get_p99_ns"]),
                    CAPACITY=dict(refused=0), checked=checked)

    results = repo / "docs/results"
    # The published comparison combines both RAM runs and the delay control.
    groups.append([json.loads(line) for suffix in ("probes", "delay", "repeat")
                   for line in (results / f"docker-early-{suffix}.jsonl").read_text().splitlines()])
    assert len(groups[-1]) == 12
    groups.append(list(map(json.loads, (results/"docker-queue-origins.jsonl").read_text().splitlines())))
    assert len(groups[-1]) == 4
    groups.append(list(map(json.loads, (results/"docker-overwrite-cache.jsonl").read_text().splitlines())))
    assert len(groups[-1]) == 8
    groups.append([json.loads(line) for suffix in ("", "-repeat")
                   for line in (results / f"docker-probe-queue{suffix}.jsonl").read_text().splitlines()])
    assert len(groups[-1]) == 12
    groups.append([json.loads(line) for suffix in ("decisions", "groups", "origins")
                   for line in (results / f"docker-expiry-{suffix}.jsonl").read_text().splitlines()])
    assert len(groups[-1]) == 12
    groups.append(list(map(json.loads, (results/"docker-publish-gets.jsonl").read_text().splitlines())))
    assert len(groups[-1]) == 8
    groups.append([live_trial(results / f"{stem}.txt", results / f"{stem}.json")
                   for stem in ("docker-live-churn", "docker-live-million")])
    for scale, order in (("pilot", "BA"), ("million", "BA"), ("control", "ABCCBA"),
                         ("minute", "CBAABC"), ("page-pilot", "APPA"), ("page-minute", "PAAP"),
                         ("quiet-pilot", "PA"), ("quiet-turnover", "APPA"), ("quiet-minute", "PA"),
                         ("drain/turnover", "APDDPA"),
                         ("stall-pilot", "PA"), ("stall-minute", "PA"),
                         ("stage-pilot", "PA"), ("stage-minute", "PA"), ("maint-pilot", "MI"),
                         ("maint-minute", "IMMI"), ("lap-cut", "PA"), ("lap-turnover", "APPA"),
                         ("lap-minute", "PA"), ("socket-turnover", "ULLU"),
                         ("set-pilot", "RO"), ("set-partial", "orRO"),
                         ("set-minute", "orROORro"), ("set-joined", "OR"),
                         ("width-pilot", "NW"), ("width-joined", "WNNW"),
                         ("width-minute", "NWWN"), ("yield-pilot", "NY"),
                         ("yield-joined", "YNNY"), ("yield-minute", "NYYN")):
        folder = results / "reclaim-reads" / scale
        arms = [folder / f"{i}-{mode}" for i, mode in enumerate(order, 1)]
        groups.append([live_trial(arm / "stream.txt", arm / "verified.json") for arm in arms])
    shared = list(map(json.loads, (results / "docker-shared-gets.jsonl").read_text().splitlines()))
    groups.extend((shared[:20], shared[20:]))
    for suite in ("gets", "cycle"):
        path = results / f"docker-sector-{suite}.jsonl"
        groups.append(list(map(json.loads, path.read_text().splitlines())))
    for suite in ("pilot", "pulses", "pairs", "repeat", "width", "reuse", "classes", "timeline"):
        path = results / f"docker-descriptor-{suite}.jsonl"
        groups.append(list(map(json.loads, path.read_text().splitlines())))
    trials = [r for group in groups for r in group]
    for group in [*groups, trials]:
        offered = sum(t["plan"]["rate"] * t["plan"]["seconds"] for t in group)
        good = sum(t["LOAD"]["completed"] for t in group)
        refused = sum(t.get("CAPACITY", {}).get("refused", 0) for t in group)
        checked = sum(t["recovered"] if t["case"].startswith("progress-") else t["checked"] for t in group)
        assert offered == good + refused
        counts = f"| {len(group)} | {offered:,} | {good:,} | {refused:,} | {checked:,} |"
        assert counts in register, (group[0]["case"] if group is not trials else "Total", counts)
    fast = [r for r in trials if r["GET"]["p99_ns"] < 250000]
    qualified = [r for r in fast if r["LOAD"]["completed"] == r["plan"]["rate"] * r["plan"]["seconds"]]
    assert len(trials) == 1003 and len(fast) == 140 and len(qualified) == 129
    assert {r["case"].split("-")[0] for r in qualified} == {
        "wide", "wake", "spread", "hold", "issued", "admit", "margin", "drivers", "dispatch", "ramp", "progress", "alloc", "prefix", "cycle", "set"}
    assert all(r["CAPACITY"]["refused"] == 0 for r in qualified)
    assert f"{len(qualified)} of {len(trials)} runs" in register
    for page in ("docs/benchmarks.md", "docs/status.md"):
        summary = (repo / page).read_text()
        assert f"[{len(trials)} local SPDK trials]" in summary
        assert f"validation.md#recent-latency-and-capacity-checks), {len(qualified)} met" in summary
