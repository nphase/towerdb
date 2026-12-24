# SPDX-License-Identifier: BUSL-1.1
"""Use the real socket service, admission guards, trace join and loss controls."""
import os
import json
from io import StringIO
from contextlib import redirect_stdout
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from network import Client, free_port
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from refusal_report import inspect_trace, spans
from stall_report import client_records, loopback_intervals, parse, summarize, report, Request
from yield_report import report as yield_report
from pressure_report import (COPY, COST, LOAD, MIRRORS, SPARSE, burst, maintenance, overlap,
                             report as pressure_report)


def pressure_checks(docs):
    rows = [json.loads(row) for row in (docs / "results/docker-pressure.jsonl").read_text().splitlines()]
    out = StringIO()
    with redirect_stdout(out):
        pressure_report(rows)
    assert out.getvalue().strip() in (docs / "pressure.md").read_text()
    for i, section, metric, value in [
        (0, "info", "checkpoints", 1), (2, "LOAD", "completed", 63999),
        (4, "plan", "hot_keys", 100), (7, "info", "async_commits", 13677),
        (8, "trace", "copy_gets", 1), (9, "trace", "paired", 63999),
        (10, "trace", "gap_copy_ns", 10**10), (11, "trace", "switches", 1),
        (13, "trace", "onset_copy_ns", 10**10), (14, "trace", "copy_ns", 0)
    ]:
        target = rows[i][section]
        before, target[metric] = target[metric], value
        try:
            with redirect_stdout(StringIO()):
                pressure_report(rows)
        except ValueError:
            target[metric] = before
            continue
        raise AssertionError(f"accepted invalid {metric}")
    for data in ("MAINT 2 5 1 1\nMAINT_END 0", "MAINT 3 2 1 1\nMAINT_END 1",
                 "MAINT 3 4 0 1\nMAINT_END 1", "MAINT_END 0\nMAINT_END 0",
                 "MAINT 2 5 1 0\nMAINT 3 4 1 1\nMAINT_END 2"):
        try:
            maintenance(data)
        except ValueError:
            continue
        raise AssertionError("accepted invalid maintenance record")
    assert overlap([])(1, 100) == 0
    intervals = [(2, 5), (5, 6), (7, 7), (9, 12)]
    cover = overlap(intervals)
    for a in range(15):
        for b in range(a, 15):
            assert cover(a, b) == sum(max(0, min(b, y) - max(a, x)) for x, y in intervals)


def checkpoint_checks(docs):
    rows = list(map(json.loads, (docs / "results/docker-burst.jsonl").read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        burst(rows)
    assert table.getvalue().strip() in (docs / "sparse.md").read_text()
    for i, key, wrong in [(0, "retries", -1), (1, "checkpoint_skipped_slots", 0),
                          (2, "pages_written", 1), (3, "checkpoint_deferred_records", 1)]:
        old, rows[i][key] = rows[i][key], wrong
        try:
            with redirect_stdout(StringIO()):
                burst(rows)
        except ValueError:
            rows[i][key] = old
            continue
        raise AssertionError(f"accepted invalid {key}")

    for suite, order in [("copy", COPY), ("repeat", COPY), ("load", LOAD), ("cost", COST),
                         ("mirrors", MIRRORS), ("sparse", SPARSE), ("sparse-repeat", SPARSE)]:
        path = docs / f"results/docker-checkpoint-{suite}.jsonl"
        rows = [json.loads(row) for row in path.read_text().splitlines()]
        out = StringIO()
        with redirect_stdout(out):
            pressure_report(rows, order)
        document = "mirrors.md" if order == MIRRORS else "async-checkpoint.md"
        if order == SPARSE:
            document = "sparse.md"
        assert out.getvalue().strip() in (docs / document).read_text()
        for i, part, metric, value in [
            (0, "info", "async_checkpoint", int(order not in (MIRRORS, SPARSE))), (0, "info", "checkpoint_reads", -1),
            (1, "info", "checkpoint_read_peak", 9), (1, "info", "checkpoint_reads", 0),
            (2, "info", "checkpoint_read_pending", 9), (2, "info", "checkpoint_changed_slots", -1),
            (3, "info", "checkpoint_read_yields", -1), (4, "plan", "seconds", 3),
            (5, "info", "async_commits", 0), (6, "LOAD", "completed", 42),
            (6, "info", "checkpoints", int(order == COPY)), (7, "info", "rejected_commands", 1)
        ] + ([
            (0, "info", "checkpoint_shadow_pages", 1), (1, "info", "checkpoint_aborts", 1),
            (2, "info", "checkpoint_min_free_pages", 0), (3, "info", "checkpoint_retired_pages", 0),
            (4, "info", "checkpoint_published_pages", 0), (5, "info", "checkpoint_active_pages", 0),
            (6, "info", "checkpoint_copied_records", 1), (7, "info", "pages_written", 999999)
        ] if order in (COST, MIRRORS, SPARSE) else []) + ([
            (0, "info", "defer_mirrors", 1), (1, "info", "checkpoint_deferred_records", 0),
            (2, "info", "checkpoint_deferred_records", 999999), (3, "info", "checkpoint_deferred_records", 1),
            (4, "info", "async_checkpoint", 0), (5, "info", "defer_mirrors", 0)
        ] if order == MIRRORS else []) + ([
            (0, "info", "skip_empty", 1), (1, "info", "checkpoint_skipped_slots", 0),
            (2, "info", "defer_mirrors", 0), (3, "info", "checkpoint_skipped_slots", 1),
            (4, "info", "checkpoint_skipped_slots", -1), (5, "info", "async_checkpoint", 0)
        ] if order == SPARSE else []):
            target = rows[i][part]
            before, target[metric] = target[metric], value
            try:
                with redirect_stdout(StringIO()):
                    pressure_report(rows, order)
            except ValueError:
                target[metric] = before
                continue
            raise AssertionError(f"accepted invalid {suite} field {metric}")


def traced_churn(root, tower, latency, *, relative=False):
    port = str(free_port())
    env = dict(os.environ, TOWER_PASSWORD="churn-trace")
    mode = "--trace-requests" if relative else "--trace-capacity"
    window = "--windows" if relative else "--windows-local"
    cmd = [tower, "--file", root + "/churn" + mode, "--pages", "4096", "--keys", "1024",
           "--reactor", "--port", port, "--trace-capacity", "--durability", "durable"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, env=env) as server:
        try:
            assert any("TowerDB ready " in line for line in server.stdout)
            client = subprocess.check_output(
                [latency, mode, "--churn-ms", "100", window,
                 "--poll-workers", "2", "--auth", port, "20", "400", "1", "40"],
                env=env, text=True, timeout=12)
        finally:
            server.terminate()
            log, _ = server.communicate(timeout=10)
        assert not server.returncode
    assert ("LOOPBACK_START " in client) == (not relative)
    # File-backed synchronous SETs have no SPDK submission timestamps.
    records, stats = client_records(client, capacity=True)
    seen = [line.split()[1:4] for line in log.splitlines() if line.startswith("SERVER ")]
    assert sorted(seen) == sorted([str(r.lane), str(r.seq), r.op] for r in records)
    assert "TRACE_END 400 " in log
    assert len(records) == 400 and stats["GET"]["samples"] == 340
    assert stats["plan"]["churn_ms"] == 100 and stats["CAPACITY"]["refused"] == 0


def traced_versions(root, tower, latency):
    port = str(free_port())
    env = dict(os.environ, TOWER_PASSWORD="versions-trace")
    cmd = [tower, "--file", root+"/versioned", "--pages", "4096", "--keys", "1024",
           "--reactor", "--port", port, "--trace-capacity", "--durability", "durable"]
    prefix = [latency, "--trace-requests", "--versioned-capacity"]
    flags = ["--windows-gaps", "--poll-workers", "2"]
    args = ["--auth", port, "16", "400", "1", "64", "8192", "16", "90"]
    for bad in (["--windows"], ["--windows-gaps"], ["--windows-stream", "--poll-workers", "2"]):
        assert subprocess.run(prefix+bad+args, env=env, capture_output=True, timeout=5).returncode == 2
    limit = subprocess.run(prefix+flags+args[:3]+["960001"]+args[4:], env=env, capture_output=True, timeout=5)
    assert limit.returncode and b"960000" in limit.stderr
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, env=env) as server:
        try:
            assert any("TowerDB ready " in line for line in server.stdout)
            text = subprocess.check_output(prefix+flags+args, env=env, text=True, timeout=15)
        finally:
            server.terminate()
            log, _ = server.communicate(timeout=10)
        assert not server.returncode
    assert "LOOPBACK_START" not in text and " transfers=1" in text and "TRACE_END 400 " in log
    assert env["TOWER_PASSWORD"] not in text+log
    clients = [line.split() for line in text.splitlines() if line.startswith("CLIENT ")]
    seen = [line.split()[1:4] for line in log.splitlines() if line.startswith("SERVER ")]
    assert len(clients) == 400 and sorted(seen) == sorted(x[1:4] for x in clients)
    previous = [0]*16
    for j, fields in enumerate(clients):
        due, sent, finish, stop, gap, written, first, count = map(int,fields[4:])
        assert (int(fields[1]), int(fields[2])) == (j%16+1, j//16)
        assert due == j*10**9//400 and max(previous[j%16],due) <= sent <= written <= first <= finish
        assert sent <= stop-gap <= stop <= finish and count > 0
        previous[j%16] = finish


def traced_full(root, tower, latency):
    # Four three-page records leave three free pages. We must preserve
    # one tombstone page, so even a complete copy cannot fit an overwrite.
    port = str(free_port())
    env = dict(os.environ, TOWER_PASSWORD="fill-test")
    cmd = [tower, "--file", root + "/tiny", "--pages", "32", "--keys", "10",
           "--reactor", "--port", port, "--trace-capacity"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, env=env) as server:
        try:
            for line in server.stdout:
                if "TowerDB ready " in line:
                    break
            else:
                raise RuntimeError("trace service did not start")
            client = [latency, "--trace-capacity", "--auth", port, "1"]
            bad = subprocess.run([*client, "262145", "1", "4", "8192"], env=env, capture_output=True)
            assert bad.returncode and b"262144" in bad.stderr
            result = subprocess.run([*client, "100", "1", "4", "8192"], env=env,
                                    capture_output=True, timeout=10, text=True)
            assert result.returncode == 3, result.stderr
        finally:
            server.terminate()
            log, _ = server.communicate(timeout=10)
        assert not server.returncode
    trace = inspect_trace(result.stdout, log)
    assert trace["paired"] == 100 and trace["periods"] and trace["open_end"]
    assert trace["states"] and all(f == 3 for f, _, _ in trace["states"])
    marker = next(line for line in log.splitlines() if line.startswith("FULL "))
    for client, server in [
        (result.stdout, log.replace(marker, "")),
        (result.stdout, log + marker + "\n"),
        (result.stdout, log.replace(marker, marker.rsplit(" ", 2)[0] + " 4 1")),
        (result.stdout.replace(" REFUSED ", " SET ", 1), log),
        (result.stdout.replace("refused=", "refused=1"), log),
        (result.stdout, log.replace("TRACE_END ", "LOST ")),
    ]:
        try:
            inspect_trace(client, server)
        except ValueError:
            continue
        raise AssertionError("invalid capacity trace accepted")
    assert spans([3, 5, 15], [2, 12], [10], 20) == dict(
        periods=2, open_end=1, stuck_ns=12, longest_ns=7, full_gets=0, full_late=0)
    try:
        spans([3, 5], [6], [10], 20)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted publication after refusal before bank switch")


def main():
    server, latency = sys.argv[1:]
    docs = Path(__file__).resolve().parents[1] / "docs"
    pressure_checks(docs)
    checkpoint_checks(docs)
    for name in ("sweep", "pacing"):
        trials = json.loads((docs / f"results/docker-stall-{name}.json").read_text())
        output = StringIO()
        with redirect_stdout(output):
            report(trials)
        assert output.getvalue().strip() in (docs / "stalls.md").read_text()
        for trial in trials:
            assert trial["load"]["completed"] == trial["plan"]["rate"] * 8
            for event in ("first", "onset", "longest", "first_set"):
                row = trial[event]
                if row:
                    assert sum(row[k] for k in ("queue", "prepare", "data", "first_flush",
                                                 "descriptor", "final_flush", "decode", "send")) == row["server"]
    results = [json.loads(line) for line in (docs / "results/docker-yield.jsonl").read_text().splitlines()]
    output = StringIO()
    with redirect_stdout(output):
        yield_report(results)
    assert output.getvalue().strip() in (docs / "stalls.md").read_text()
    for i, key, wrong in [(1, "async_read_full", 1), (2, "yield_reads", 0), (0, "rejected_commands", 1),
                          (16, "checkpoints", 0), (3, "async_commits", 9456)]:
        corrupted = results.copy()
        corrupted[i] = dict(results[i], **{key: wrong})
        try:
            with redirect_stdout(StringIO()):
                yield_report(corrupted)
        except ValueError:
            continue
        raise AssertionError(f"accepted invalid {key}")
    env = dict(os.environ, TOWER_PASSWORD="test-trace-secret")
    with tempfile.TemporaryDirectory() as d:
        traced_full(d, server, latency)
        traced_versions(d, server, latency)
        traced_churn(d, server, latency)
        traced_churn(d, server, latency, relative=True)
        port = free_port()
        base = [server, "--file", d + "/data", "--port", str(port),
                "--keys", "1024", "--pages", "4096", "--trace-requests"]
        assert subprocess.run(base, capture_output=True).returncode != 0
        with open(d + "/trace", "w") as out:
            proc = subprocess.Popen([*base, "--reactor"], env=env, stdout=out)
            try:
                for _ in range(500):
                    assert proc.poll() is None
                    try:
                        c = Client(port)
                        break
                    except ConnectionRefusedError:
                        time.sleep(.01)
                else:
                    raise RuntimeError("trace service did not start")
                assert c("TOWER.TRACE", 1).startswith(b"-NOAUTH")
                assert c("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
                for bad in ["", "0", "1a", "65", "-1", "99999999999999999999999999"]:
                    assert c("TOWER.TRACE", bad).startswith(b"-ERR")
                assert c("TOWER.TRACE", 64) == b"+OK"
                assert c("TOWER.TRACE", 63).startswith(b"-ERR")
                c.close()
                for bad in [["--spin-us", "10001"], ["--spin-us", "-1"], ["--spin-us", "6x"]]:
                    assert subprocess.run([latency, *bad, str(port), "1", "1", "1"],
                                          capture_output=True).returncode == 2
                command = [latency, "--trace-requests", "--spin-us", "300", "--auth", str(port)]
                failed = subprocess.run([*command, "2", "65537", "1"], env=env, capture_output=True)
                assert failed.returncode and b"65536" in failed.stderr
                command[1] = "--trace-loopback"
                client = subprocess.check_output([*command, "2", "500", "1", "32", "8192"],
                                                 env=env, text=True, timeout=15)
            finally:
                proc.terminate()
                proc.wait(timeout=10)
        assert not proc.returncode
        logs = Path(d + "/trace").read_text()
        assert all(x not in logs + client for x in ["bench:", env["TOWER_PASSWORD"], "xxxx"])
        assert maintenance(logs)
        rows, gaps, stats = parse(client, logs)
        assert len(rows) == 500 and stats["plan"]["spin_us"] == 300
        summary = summarize(rows, gaps, stats)
        assert summary["get"]["samples"] == 429
        local = loopback_intervals(client, rows)
        assert sum(local["counts"].values()) == summary["late_gets"]
        assert sum(local["sum_ns"].values()) == stats["GET_SUM"]["elapsed_ns"]
        clock = next(x for x in client.splitlines() if x.startswith("LOOPBACK_START "))
        for replacement in ["", clock + "\n" + clock, "LOOPBACK_START 1", "LOOPBACK_START 99999999999999999999"]:
            try:
                loopback_intervals(client.replace(clock, replacement), rows)
            except ValueError:
                continue
            raise AssertionError("invalid loopback origin accepted")
        sample = next(line for line in logs.splitlines() if line.startswith("SERVER "))
        for old, new in [(sample, ""), (sample, sample + "\n" + sample),
                         ("TRACE_END ", "LOST "), ("SERVER ", "SERVER 7"),
                         ("TRACE_END 500", "TRACE_END 499")]:
            try:
                parse(client, logs.replace(old, new, 1))
            except ValueError:
                continue
            raise AssertionError("invalid server trace accepted")
    # One request per attribution class plus one fast reply. The third
    # client's verified response precedes the server send return timestamp.
    def local_sample(seq, dispatch, before, server_ns, after, overlap=0):
        due = seq * 1000000
        start = due + dispatch
        admitted = 100 + start + before
        finish = admitted - 100 + server_ns + after
        return Request(1, seq, "GET", due, start, finish, admitted, admitted, 0, 0, 0, 0,
                       admitted + 1, admitted + server_ns + overlap)
    cutoff = 250000
    samples = [local_sample(0, cutoff, 5, 6, 7), local_sample(1, 0, cutoff, 6, 7),
               local_sample(2, 0, 3, cutoff, 0, 100000), local_sample(3, 0, 3, 6, cutoff),
               local_sample(4, cutoff, cutoff, 3, 4), local_sample(5, 0, 200000, 50000, 0),
               local_sample(6, 0, 10, 10, 10)]
    local = loopback_intervals("LOOPBACK_START 100", samples)
    assert local["overlaps"] == 1 and list(local["counts"].values()) == [1] * 6
    assert set(local["p99_ns"].values()) == {cutoff}
    assert sum(local["sum_ns"].values()) == sum(r.finish - r.scheduled for r in samples)
    # Two overlapping delays then a later independent stall. Origin must
    # walk backward along the same connection, never migrate to another.
    def sample(lane, n, due, sent, finish):
        return Request(lane, n, "GET", due, sent, finish, 1, 2, 0, 0, 0, 0, 3, 4)
    rows = [sample(1, 0, 0, 0, 11), sample(2, 0, 5, 5, 6),
            sample(1, 1, 10, 11, 34), sample(2, 1, 15, 15, 30),
            sample(1, 2, 20, 34, 35), sample(2, 2, 25, 30, 31)]
    result = summarize(rows, [], {"plan": {"clients": 2}, "GET": {}, "SET": {}, "LOAD": {}})
    assert result["blocked"] == 3 and result["max_block_ns"] == 14
    assert result["onset"]["lane"] == 1 and result["onset"]["seq"] == 0


if __name__ == "__main__":
    main()
