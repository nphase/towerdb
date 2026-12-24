# SPDX-License-Identifier: BUSL-1.1
"""Check partition arithmetic against an independent hash and live file reactors."""
from contextlib import redirect_stdout, closing
from copy import deepcopy
from io import StringIO
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from network import Client, serve
from reactor_group import info, key_hash, shard

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
import insert_report
import capacity_plan
import replay_report
import resume_report
from route_capacity import LIMIT, MASK, OWNERS, expiry_report, parent_bytes, parse, plan, report, set_report, slice_pages, trigger


def count(first, n, workers):
    result = subprocess.check_output([sys.argv[2], str(first), str(n), str(workers)], text=True)
    row = parse(result)
    assert (row["first"], row["count"], row["workers"]) == (first, n, workers)
    hashes = [key_hash(i.to_bytes(8, "little")) for i in range(first, first + n)]
    expected = [0] * 65536
    for h in hashes:
        expected[h >> 48] += 1
    assert row["bins"] == expected and row["hash_sum"] == sum(hashes) & MASK
    return row


def rejects(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except ValueError:
        return
    raise AssertionError("invalid capacity input accepted")


def check_counts():
    assert [parent_bytes(n) for n in (1, 2, 64, 65, 4096, 4097)] == [0, 8, 8, 24, 520, 544]
    row = count(0, 257, 3)
    assert count(0, 257, 1)["bins"] == row["bins"]
    last = count(LIMIT - 4099, 4099, 7)
    for key, bad in (("count", 1), ("bins", last["bins"][1:]), ("id_sum", 0),
                     ("hash_sum", -1), ("first", LIMIT), ("workers", 0)):
        rejects(parse, json.dumps({**last, key: bad}))
    for args in [(0, 0, 1), (LIMIT, 1, 1), (0, 1, 2), (0, 1, 0), (-1, 1, 1), (0, 200, 129)]:
        assert subprocess.run([sys.argv[2], *map(str, args)], capture_output=True).returncode == 2
    for n in (0, 65):
        rejects(plan, row["bins"], n)
    for pct in (74, 96):
        rejects(slice_pages, 10, pct)
    for pct in (75, 94, 95):
        for keys in (1, 6, 8, 63, 225, 1337, LIMIT):
            pages = slice_pages(keys, pct)
            assert 32 <= pages <= (1 << 39) + 1 and trigger(pages, pct) > 3 * keys
            assert pages == 32 or trigger(pages - 1, pct) <= 3 * keys
    return plan(row["bins"], 2)


def exercise(path, r, limit, pages, dense=False, reopen_dense=False, headroom=False,
             word=False, reopen_word=False, trim=False):
    accepted = [0, 0]
    values = {}
    params = dict(shards=2, reactor=True, ring=True, pages=pages, keys=limit, headroom=headroom, trim_prefix=trim)
    with serve(path, **params, dense=dense, word=word) as (port, p), closing(Client(port)) as c:
        meta = info(c)
        if headroom or trim:
            sizing = capacity_plan.layout(count(0, 257, 2), 0, 257, {k.decode(): v for k, v in meta.items()})
        if trim:
            assert sizing["prefix_bytes"] == 2*((pages+1)//4) and meta[b"trim_prefix"] == 1
        assert meta[b"dense_index"] == int(dense) and not meta[b"compact_index"]
        assert meta.get(b"word_index", 0) == int(word)
        assert meta[b"index_tag_bits"] == (16 if dense or word else 32)
        assert meta[b"index_bytes_per_shard"] == capacity_plan.slot_bytes(limit, dense=dense, word=word)
        for i in range(257):
            key = i.to_bytes(8, "little")
            value = key * 1024
            owner = shard(key)
            status = c("SET", key, value)
            if accepted[owner] >= limit:
                assert status == b"-OOM storage capacity reached", status
                values[key] = None
            else:
                assert status == b"+OK", status
                accepted[owner] += 1
                values[key] = value
        assert accepted == [min(n, limit) for n in r["counts"]]
        deadline = time.monotonic() + 5
        while True:
            meta = info(c)
            if ([meta[f"reactor_{i}_keys".encode()] for i in range(2)] == accepted and
                    meta[b"storage_refusals"] == 257 - sum(accepted) and
                    bool(meta[b"checkpoints"]) == (pages < r["pages"])):
                break
            assert time.monotonic() < deadline, meta
            time.sleep(0.01)
        if headroom:
            assert capacity_plan.match(sizing, {k.decode(): v for k, v in meta.items()})["observed_keys"] == accepted
        p.kill()
        p.wait()
    with serve(path, **params, dense=reopen_dense, word=reopen_word) as (port, _), closing(Client(port)) as c:
        restored = info(c)
        assert restored[b"dense_index"] == int(reopen_dense)
        assert restored.get(b"word_index", 0) == int(reopen_word)
        if headroom:
            assert capacity_plan.match(sizing, {k.decode(): v for k, v in restored.items()})["observed_keys"] == accepted
        for key, value in values.items():
            assert c("GET", key) == value


def replacement_at_limit(path):
    for args in (["--protect-cache"], ["--ring", "--cache-mib", "1", "--ring-cache", "--protect-cache"],
                 ["--trim-prefix"], ["--ring", "--trim-prefix", "--durability", "buffered"],
                 ["--ring", "--trim-prefix", "--durability", "periodic"],
                 ["--reclaim-headroom"], ["--reuse-replies"], ["--shards", "2", "--reuse-replies"], ["--trace-progress"],
                 ["--ring", "--async-expiry", "--expiry-budget", "8"],
                 ["--ring", "--async-expiry", "--async-reclaim"],
                 ["--ring", "--async-expiry", "--async-reclaim", "--expiry-budget", "9"],
                 ["--expiry-budget", "8"], ["--ring", "--expiry-budget", "0"],
                 ["--ring", "--expiry-budget", "33"]):
        p = subprocess.run([sys.argv[1], "--file", path, "--reactor", *args],
                           capture_output=True, timeout=5)
        assert p.returncode and not Path(path + ".0").exists()
    opts = dict(reactor=True, ring=True, keys=128, pages=256)
    with serve(path, **opts, expiry_budget=1) as (port, p), closing(Client(port)) as c:
        assert info(c)[b"expiry_budget"] == 1
        # Leave one persistent key among the TTLs. Fill the index completely,
        # then release and reuse all the other positions with fresh IDs.
        for i in range(128):
            assert c("SET", i, b"old") == b"+OK"
        assert c("SET", 128, b"new") == b"-OOM storage capacity reached"
        for i in range(127):
            assert c("PEXPIRE", i, 5) == b":1"
        deadline = time.monotonic() + 5
        while info(c)[b"keys"] != 1:
            assert time.monotonic() < deadline
            time.sleep(.005)
        for i in range(127):
            assert c("SET", i + 128, b"new") == b"+OK"
        assert info(c)[b"key_limit_refusals"] == 1
        p.kill()
        p.wait()
    with serve(path, **opts) as (port, _), closing(Client(port)) as c:
        assert info(c)[b"expiry_budget"] == 0
        assert c("GET", 127) == b"old"
        for i in range(127):
            assert c("GET", i) is None and c("GET", i + 128) == b"new"


def check_full(path):
    row = parse(path.read_text())
    assert row["first"] == 0 and row["count"] == LIMIT and row["hash_sum"] == 5798071926356802359
    bins = row["bins"]
    assert min(bins) == 1520491 and max(bins) == 1531180
    assert plan(bins, 4)["counts"] == [25000083032, 24999972807, 24999971417, 24999972744]
    server = dict(shards=4, reactor=1, ring=1, ring_start_pct=75,
                  key_limit_per_shard=25_000_083_032, pages_per_shard=100_000_332_136)
    bound = capacity_plan.layout(row, 0, LIMIT, server)
    assert bound["expected_keys"] == plan(bins, 4)["counts"]
    for mode in (0, 1):
        sizing = plan(bins, 4, compact=mode)
        assert sizing["slot_bytes"] == (10 if mode else 12)*31_250_103_790*4
        assert sizing == dict(plan(bins, 4), slot_bytes=sizing["slot_bytes"])
        current = dict(server, compact_index=mode, index_bytes_per_shard=sizing["slot_bytes"]//4)
        assert capacity_plan.layout(row, 0, LIMIT, current) == bound
        rejects(capacity_plan.layout, row, 0, LIMIT, dict(current, compact_index=1-mode))
        rejects(capacity_plan.layout, row, 0, LIMIT, dict(current, index_bytes_per_shard=None))
    sizing = plan(bins, 4, dense=True)
    rejects(plan, bins, 32, word=True)
    word = plan(bins, 64, word=True)
    assert sum(word[k] for k in ("slot_bytes","expiry_bytes","parent_bytes")) == 903_634_629_632
    info = dict(server, shards=64, compact_index=0, dense_index=0, word_index=1,
                index_aligned_tag_bits=16, index_tag_bits=8, key_limit_per_shard=word["peak"],
                pages_per_shard=word["pages"], index_bytes_per_shard=word["slot_bytes"]//64)
    assert capacity_plan.layout(row, 0, LIMIT, info)["expected_keys"] == word["counts"]
    trim = dict(info, trim_prefix=1, prefix_bytes_per_shard=1_562_609_290)
    assert capacity_plan.layout(row, 0, LIMIT, trim)["prefix_bytes"] == 100_006_994_560
    rejects(capacity_plan.layout, row, 0, LIMIT, dict(trim, prefix_bytes_per_shard=1_562_609_289))
    rejects(capacity_plan.layout, row, 0, LIMIT, dict(trim, trim_prefix=0))
    for key, bad in (("word_index",0),("dense_index",1),("index_aligned_tag_bits",8),
                     ("index_tag_bits",16),("pages_per_shard",(1<<33)+2)):
        rejects(capacity_plan.layout, row, 0, LIMIT, dict(info, **{key:bad}))
    assert sum(sizing[k] for k in ("slot_bytes", "expiry_bytes", "parent_bytes")) == 1_053_707_203_464
    current = dict(server, compact_index=0, dense_index=1, index_tag_bits=10,
                   index_bytes_per_shard=sizing["slot_bytes"]//4)
    assert capacity_plan.layout(row, 0, LIMIT, current) == bound
    for field, value in (("dense_index", 0), ("compact_index", 1), ("index_tag_bits", 11),
                         ("index_bytes_per_shard", current["index_bytes_per_shard"]-9)):
        rejects(capacity_plan.layout, row, 0, LIMIT, {**current, field: value})
    for field, value in [("key_limit_per_shard", 25_000_000_000),
                         ("pages_per_shard", 100_000_332_135),
                         ("pages_per_shard", None), ("reactor", 0), ("ring", 0), ("shards", 65)]:
        rejects(capacity_plan.layout, row, 0, LIMIT, {**server, field: value})
    rejects(capacity_plan.layout, row, 1, LIMIT-1, server)
    actual = {f"reactor_{i}_keys": c for i, c in enumerate(bound["expected_keys"])}
    actual.update(shards=4, keys=LIMIT)
    assert capacity_plan.match(bound, actual)["observed_keys"] == bound["expected_keys"]
    adaptive = capacity_plan.layout(row, 0, LIMIT, dict(server, reclaim_headroom=1))
    assert adaptive["expected_trigger_pages"][0] == 87_500_290_612
    assert adaptive["required_pages"] == bound["required_pages"]
    observations = dict(actual, reclaim_headroom=1)
    for i, n in enumerate(bound["expected_keys"]):
        observations[f"reactor_{i}_ring_indexed_pages"] = 3*n
        observations[f"reactor_{i}_ring_trigger_pages"] = (server["pages_per_shard"]-7+3*n)//2
    assert capacity_plan.match(adaptive, observations)["observed_keys"] == bound["expected_keys"]
    rejects(capacity_plan.match, adaptive, actual)
    rejects(capacity_plan.match, bound, observations)
    for name in ("indexed_pages", "trigger_pages"):
        rejects(capacity_plan.match, adaptive, {**observations, "reactor_3_ring_"+name: 42})
    assert capacity_plan.headroom_trigger(107, 75, 40) == 75
    assert capacity_plan.headroom_trigger(107, 75, 99) == 90
    assert capacity_plan.headroom_trigger(107, 95, 99) == 95
    rejects(capacity_plan.headroom_trigger, 107, 75, 101)
    for members in (2, 4):
        for reserved in (0, 512):
            pages = server["pages_per_shard"]
            physical = (pages + reserved) * (4//members)
            full = dict(server, **{k: v for k, v in actual.items() if k != "shards"},
                        nvme_set_members=members, nvme_set_pages=physical*members,
                        nvme_namespace_pages=physical, nvme_shard_pages=pages)
            if reserved:
                full["nvme_rotated_pages_per_owner"] = reserved
            sized = capacity_plan.layout(row, 0, LIMIT, full)
            assert capacity_plan.match(sized, full)["nvme_set"]["reserved"] == reserved
            for field in ("nvme_set_pages", "nvme_namespace_pages", "nvme_shard_pages", "nvme_set_members"):
                bad = dict(full, **{field: full[field]-1})
                rejects(capacity_plan.layout, row, 0, LIMIT, bad)
                rejects(capacity_plan.match, sized, bad)
            rejects(capacity_plan.match, sized, actual)
            rejects(capacity_plan.layout, row, 0, LIMIT, dict(full, nvme_rotated_pages_per_owner=2))
    for members in (1, 3, 5, 65):
        rejects(capacity_plan.set_geometry, 4, members, 8192)
    with redirect_stdout(StringIO()) as table:
        set_report(row, (64,), (4, 8, 16, 32, 64), 75)
    assert table.getvalue().strip() in (root / "docs/route-capacity.md").read_text()
    actual["reactor_0_keys"] -= 1
    actual["reactor_1_keys"] += 1
    rejects(capacity_plan.match, bound, actual)
    for n in range(1, 65):
        r = plan(bins, n)
        assert sum(r["counts"]) == LIMIT and (r["overflow"] > 0) == (n > 1)
        assert sum(min(k, r["mean_limit"]) for k in r["counts"]) + r["overflow"] == LIMIT
        assert r["pages"] == 4 * r["peak"] + 8
    with redirect_stdout(StringIO()) as table:
        report(row, OWNERS, 75)
    assert table.getvalue().strip() in (root / "docs/route-capacity.md").read_text()
    with redirect_stdout(StringIO()) as table:
        expiry_report(row, (1, 4, 16, 64))
    assert table.getvalue().strip() in (root / "docs/expiry.md").read_text()


def check_live(path, keys=8190, pages=32768, total=65133):
    rows = list(map(json.loads, path.read_text().splitlines()))
    assert len(rows) == 2
    for high, row in enumerate(rows):
        load, verify = row["load"], row["verify"]
        first, n = load["first"], load["count"]
        assert first == (LIMIT - n if high else 0)
        assert row["refused_id"] == (first - 1 if high else n)
        assert 0 < n <= 4 * keys
        for action, data in [("load", load), ("verify", verify)]:
            assert data["action"] == action and data["first"] == first and data["count"] == n
            assert data["workers"] == 4 and data["payload_bytes"] == n * 8192 and data["elapsed_ns"] > 0
        assert row["reopen_ns"] > 0
        # Independently re-hash every ID and the refused neighbor.
        layout = plan(count(first, n, 4)["bins"], 4)
        assert row["keys_per_owner"] == layout["peak"] == keys
        assert row["pages_per_owner"] == layout["pages"] == pages
        owner = shard(row["refused_id"].to_bytes(8, "little"), 4)
        assert row["full_owner"] == owner and layout["counts"][owner] == keys
        if keys != 8190:
            assert row["controller_bytes"] == [4096 * (4 * n + 1) for n in layout["counts"]]
        for key, failures, writes in [("before", 1, 4 * (n + 1)), ("after", 0, 0)]:
            assert row[key] == dict(keys=layout["counts"], refusals=failures, pages_written=writes,
                                    checkpoints=0, generations=n + 4)
    assert sum(r["verify"]["count"] for r in rows) == total


def check_resumed(path, population):
    row = json.loads(path.read_text())
    with redirect_stdout(StringIO()) as table:
        resume_report.report(row)
    assert table.getvalue().strip() in (root / "docs/live-capacity.md").read_text()
    assert row["count"] == population and row["first"] == LIMIT - population
    if population == 1000000:
        assert row["socket_timeout"] == 60
    routed = count(row["first"], row["count"], 4)
    assert (row["hash_sum"], row["id_sum"]) == (routed["hash_sum"], routed["id_sum"])
    assert plan(routed["bins"], 4)["counts"] == row["counts"]
    first, resume, verify = row["stages"]
    continued = dict(row, starting=dict(done=first["done"], snapshot=dict(first["snapshot"], pages_written=0)),
                     stages=[resume, verify])
    resume_report.validate(continued)
    rejects(resume_report.validate, dict(continued, incomplete=True))
    rejects(resume_report.validate, dict(continued, stages=[verify]))
    resume_report.validate(dict(row, starting=dict(done=population, snapshot=verify["snapshot"]),
                                stages=[verify]))
    # Bound each partial population by both ends of the journal's active chunk.
    chunk = row["step"]
    low, high = (plan(count(row["first"], size, 4)["bins"], 4)["counts"]
                 for size in (chunk, 2 * chunk))
    assert all(lo <= n <= hi for lo, n, hi in zip(low, first["snapshot"]["keys"], high))
    for obj, key in [(first, "done"), (first, "final"), (first["controller_bytes"], 1),
                     (resume["report"], "reused"), (resume["report"], "written"),
                     (resume["snapshot"], "generations"), (verify, "initial"),
                     (verify["controller_bytes"], 0), (verify["report"], "payload_bytes")]:
        obj[key] += 1
        rejects(resume_report.validate, row)
        obj[key] -= 1


def check_replay(folder, size):
    baseline = json.loads((folder / f"docker-resume-{size}.json").read_text())
    rows = [json.loads(line) for line in (folder / f"docker-replay-{size}.jsonl").read_text().splitlines()]
    with redirect_stdout(StringIO()) as table:
        replay_report.report(rows)
    assert table.getvalue().strip() in (root / "docs/live-capacity.md").read_text()
    # check_resumed independently routes all IDs for this range.
    for field in ("count", "first", "id_sum", "hash_sum", "counts"):
        assert rows[0][field] == baseline[field]
    if size == "million":
        # The second full population used the earlier executable for its
        # interrupted load. Check the underlying state before the timed opens.
        seed = json.loads((folder / "docker-replay-load.json").read_text())
        with redirect_stdout(StringIO()) as table:
            resume_report.report(seed)
        assert table.getvalue().strip() in (root / "docs/live-capacity.md").read_text()
        assert {k: v for k, v in seed.items() if k != "stages"} == {
            k: v for k, v in baseline.items() if k != "stages"}
        assert seed["stages"][-1]["snapshot"] == rows[0]["starting"]["snapshot"]
        pilot = (folder / "docker-replay-small.jsonl").read_text().splitlines()
        assert [r["binary_sha256"] for r in rows] == [json.loads(r)["binary_sha256"] for r in pilot]
    rejects(replay_report.validate, rows[:-1])
    rejects(replay_report.validate, [rows[0], rows[1], rows[1], rows[3]])
    rejects(replay_report.validate, rows[1:] + rows[:1])
    for key in ("binary_sha256", "population_sha256"):
        edited = deepcopy(rows)
        edited[1][key] = "f" * 64
        rejects(replay_report.validate, edited)
    for when in ("before_open_media", "open_media"):
        for key in ("bytes_written", "bytes_read", "num_read_ops"):
            edited = deepcopy(rows)
            edited[2]["stages"][0][when][key][0] += 1
            rejects(replay_report.validate, edited)
    edited = deepcopy(rows)
    edited[3]["stages"][0]["report"]["payload_bytes"] -= 1
    rejects(replay_report.validate, edited)


def check_inserts(folder):
    path = folder / "docker-conditional-inserts.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    with redirect_stdout(StringIO()) as table:
        insert_report.report(rows)
    assert table.getvalue().strip() in (root / "docs/live-capacity.md").read_text()
    with redirect_stdout(StringIO()) as table:
        insert_report.sizing()
    assert table.getvalue().strip() in (root / "docs/route-capacity.md").read_text()
    assert insert_report.load_bounds(7, 1, 1, 7)[:2] == (1, 1)
    assert insert_report.load_bounds(4, 4, 8, 1)[:2] == (1, 4)
    for args in ((0, 4, 8, 64), (LIMIT + 1, 4, 8, 64), (100, 4, 8, 0), (100, 65, 8, 1)):
        rejects(insert_report.load_bounds, *args)
    # Independently assign each group by checkpoint, worker and owner.
    # A worker takes every eighth batch of 16 IDs and drains at the checkpoint.
    counts, commands = [0]*4, [0]*4
    for start in range(LIMIT - 16384, LIMIT, 4096):
        workers = [[0]*4 for _ in range(8)]
        for i in range(4096):
            owner = shard((start + i).to_bytes(8, "little"), 4)
            workers[(i // 16) % 8][owner] += 1
            counts[owner] += 1
        for worker in workers:
            for owner, n in enumerate(worker):
                commands[owner] += (n + 6) // 7
    for row in rows:
        assert row["load"]["snapshot"]["keys"] == counts
        if row["mode"] == "MSETNX":
            assert row["load"]["client"]["msetnx_by_owner"] == commands
    rejects(insert_report.validate, rows[:-1])
    rejects(insert_report.validate, rows[:2] + [rows[1], rows[3]])
    for field in ("population", "binary"):
        bad = deepcopy(rows)
        bad[1][field] = "0"*64
        rejects(insert_report.validate, bad)
    for stage in ("load", "verify"):
        for field in ("pages_written", "generations", "refusals"):
            bad = deepcopy(rows)
            bad[2][stage]["snapshot"][field] += 1
            rejects(insert_report.validate, bad)
        bad = deepcopy(rows)
        bad[2][stage]["controller_bytes"][1] += 4096
        rejects(insert_report.validate, bad)
    bad = deepcopy(rows)
    bad[1]["load"]["client"]["msetnx_by_owner"][0] += 1
    rejects(insert_report.validate, bad)


def check_split(directory):
    cut, continued, verified = [
        json.loads((directory / f"docker-resume-{name}.json").read_text())
        for name in ("stop", "continued", "verified")]
    assert cut["incomplete"] is True and cut["count"] == 16384
    rejects(resume_report.validate, cut)
    # Every invocation starts with fresh counters but the original persistent state.
    geometry = {k: v for k, v in cut.items() if k not in ("stages", "incomplete")}
    for prev, current in [(cut, continued), (continued, verified)]:
        assert {k: current[k] for k in geometry} == geometry
        end = prev["stages"][-1]
        assert current["starting"] == dict(done=end["done"], snapshot=dict(end["snapshot"], pages_written=0))
        resume_report.validate(current)
    # Account for the initial publication and writes in the interrupted process as well.
    combined = dict(geometry, stages=cut["stages"] + continued["stages"])
    with redirect_stdout(StringIO()) as table:
        resume_report.report(combined)
    assert table.getvalue().strip() in (root / "docs/live-capacity.md").read_text()
    assert verified["stages"][0]["snapshot"] == continued["stages"][-1]["snapshot"]


def check_replacements(path, series):
    lines = path.read_text().splitlines()
    limits = (1212, 1276, 1276, 1212) * (3 if series == "counts" else 1)
    assert len(lines) == 2 * len(limits)
    for i, limit in enumerate(limits):
        match = re.fullmatch(r"CHURN limit=(\d+) retained=(\[.*\]) refused=(\[.*\])", lines[2*i])
        assert match and int(match[1]) == limit
        lag, failed = json.loads(match[2]), json.loads(match[3])
        assert len(lag) == len(failed) == 4 and all(0 <= n <= 64 for n in lag)
        assert failed == [0, 0, sum(failed), 0] and 0 <= sum(failed) <= max(0, 1212 + lag[2] - limit)
        name, *fields = lines[2*i+1].split()
        values = {k: int(v) for k, v in (s.split("=") for s in fields)}
        cleaned = values.pop("cleanings")
        assert name == "ROUTING" and cleaned > 0
        if series != "pilot":
            assert values.pop("page_refusals") == 0
        if series == "async":
            assert values.pop("async_expiry") == 1
            reads, commits = values.pop("expiry_reads"), values.pop("expiry_commits")
            assert 0 < commits <= min(256, reads)
        if series == "limits":
            assert (f"| {limit:,} | {lag[2]} | {sum(failed)} | 0 | {cleaned:,} | 5,120 |"
                    in (root / "docs/route-capacity.md").read_text())
        assert values == dict(keys=4608, mean_limit=1152, refused=60, limit=limit,
                              replacement_refusals=sum(failed), replaced=512, checked=5120,
                              restored=5120, export_writes=0, export_unmaps=0)


data = root / "docs/results/routes-100b.json"
if data.exists():
    check_full(data)
    check_live(data.with_name("docker-live-capacity.jsonl"))
    check_resumed(data.with_name("docker-resume-small.json"), 16384)
    check_resumed(data.with_name("docker-resume-million.json"), 1000000)
    check_replay(data.parent, "small")
    check_replay(data.parent, "million")
    check_inserts(data.parent)
    check_split(data.parent)
    failed = json.loads(data.with_name("docker-resume-timeout.json").read_text())
    assert failed["incomplete"] is True and failed["socket_timeout"] == 5
    assert failed["checkpoints"] == list(range(65536, 786433, 65536))
    assert failed["error"] == "capacity check stopped: Timeout reading from socket"
    assert failed["stages"][0]["done"] == 65536 and failed["stages"][0]["final"] == 98316
    rejects(resume_report.validate, failed)
    check_live(data.with_name("docker-live-set.jsonl"), keys=65534, pages=262144, total=522404)
    for series in ("pilot", "limits", "counts", "async"):
        check_replacements(data.with_name(f"docker-routing-{series}.txt"), series)
r = check_counts()
assert sorted(r["counts"]) == [124, 133] and r["mean_limit"] == 129 and r["overflow"] == 4
assert r["pages"] == 540 and r["spare"] == 9 and r["slot_bytes"] + r["expiry_bytes"] == 4024
if hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
    sys.exit(77)
with tempfile.TemporaryDirectory() as d:
    replacement_at_limit(d + "/reuse")
    exercise(d + "/mean", r, r["mean_limit"], r["pages"])
    exercise(d + "/peak", r, r["peak"], r["pages"])
    exercise(d + "/headroom", r, r["peak"], r["pages"], dense=True, headroom=True)
    exercise(d + "/less", r, r["peak"], r["pages"] - 1)
    exercise(d + "/dense-reopen", r, r["peak"], r["pages"], reopen_dense=True)
    exercise(d + "/dense-mean", r, r["mean_limit"], r["pages"], dense=True)
    exercise(d + "/dense-less", r, r["peak"], r["pages"] - 1, dense=True)
    exercise(d + "/word", r, r["peak"], r["pages"], word=True, reopen_dense=True, headroom=True, trim=True)
    exercise(d + "/word-reopen", r, r["peak"], r["pages"], dense=True, reopen_word=True)
    exercise(d + "/word-mean", r, r["mean_limit"], r["pages"], word=True)
