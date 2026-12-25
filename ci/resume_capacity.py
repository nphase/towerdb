# SPDX-License-Identifier: BUSL-1.1
"""Interrupt an encrypted load twice on four temporary file-backed SPDK controllers."""
import argparse
import fcntl
import hashlib
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid

from durable_report import check
from live_trial import Geometry, OWNERS, snapshot
from resume_report import validate
from route_capacity import LIMIT, parse, plan
from spdk_group import TRANSPORT, env, four_controllers, serve
from tls import certificates
import capacity_journal

LOADER = Path(__file__).resolve().parents[1] / "tools/live_capacity.py"
HOST = "127.0.0.1"
NQN = TRANSPORT.split("subnqn:")[1]
WORKERS = 8


def kill(proc):
    proc.kill()
    check(proc.wait(15) == -signal.SIGKILL, "expected SIGKILL")


def stop_after_failure(proc, error):
    """Keep a failed workload eligible for recovery only after a confirmed exit."""
    if proc.poll() is not None:
        return
    try:
        kill(proc)
    except subprocess.TimeoutExpired:
        # SIGKILL was already sent. A late wait must not overwrite the
        # client failure that carries the sealed prefix into verify-cut.
        # Never reopen after another timeout or an unexpected exit code.
        print("late shutdown confirmation, waiting for process exit", file=sys.stderr, flush=True)
        check(proc.wait(120) == -signal.SIGKILL, "unexpected exit during recovery")
        error.add_note("Confirmed SIGKILL after the first 15-second wait expired")


@contextmanager
def target(root, images, epoch, *, pollers=None, watch_fd=None, read_fd=None, delay=False, sync_fd=None,
           flush=None, read_delay_us=0, write_clock=None, capsule=None, receive_fd=None, poll_group_fd=None,
           work_fd=None, aio_calls=False, sector=4096):
    """The socket and image paths always belong to this isolated process."""
    check(pollers in (None, 1, 4), "target CPU count")
    check(sector in (512,4096), "target sector size")
    check(read_delay_us in (0,100,400) and
          (not read_delay_us or not any((pollers,watch_fd,read_fd,delay,sync_fd,flush))),
          "read calibration requires an isolated target")
    mask = "0xaa" if pollers == 4 else "0x2"  # CPUs 1, 3, 5 and 7 sit between owners.
    socket = str(root / f"rpc-{epoch}.sock")

    def rpc(*args):
        return subprocess.check_output(["rpc.py", "-s", socket, *args])

    def counters():
        data = json.loads(rpc("bdev_get_iostat"))
        stats = {s["name"]: s for s in data["bdevs"]}
        result = {key: [stats[f"disk{i}"][key] for i in range(1, OWNERS + 1)]
                  for key in ("bytes_written", "bytes_read", "num_read_ops")}
        if pollers and measuring:
            # Management RPCs only before the preflight or after towerd exits.
            groups = json.loads(rpc("nvmf_get_stats"))
            reactors = json.loads(rpc("framework_get_reactors"))
            check(groups["tick_rate"] == reactors["tick_rate"] == data["tick_rate"] and
                  all(not b["io_error"] for b in stats.values()), "target clock or I/O error")
            placement = {t["name"]: r["lcore"] for r in reactors["reactors"] for t in r["lw_threads"]}
            fields = ("name", "admin_qpairs", "io_qpairs", "current_admin_qpairs",
                      "current_io_qpairs", "pending_bdev_io", "completed_nvme_io")
            result["groups"] = [dict(cpu=placement[g["name"]], **{k: g[k] for k in fields})
                                for g in groups["poll_groups"]]
            result["tick_rate"] = data["tick_rate"]
            for key in ("num_write_ops", "read_latency_ticks", "write_latency_ticks"):
                result[key] = [stats[f"disk{i}"][key] for i in range(1, OWNERS + 1)]
        return result

    cmd = ["/opt/spdk/build/bin/nvmf_tgt", "--no-pci", "--no-huge", "-r", socket,
           "-s", "1024", "-m", mask]
    if watch_fd is not None:
        check(pollers is None, "target timing requires one poller")
        cmd = ["./tower_target", "1024", socket, str(watch_fd)]
    if read_fd is not None:
        check(pollers is None and watch_fd is None and len(images) == 4, "invalid read recording")
        cmd = ["./tower_reads", socket, str(read_fd), "set-delay" if delay else "set"]
    check(not delay or read_fd is not None, "delay requires the instrumented target")
    if sync_fd is not None:
        check(read_fd is not None and sync_fd != read_fd, "flush recording requires separate read trace")
        cmd[0] = "./tower_syncs"
        cmd.append(str(sync_fd))
    target_env = flush_fd = None
    if flush:
        mode, flush_fd, fault = flush
        check(pollers == 1 and watch_fd is read_fd is sync_fd is None and
              mode in ("inline", "aio") and fault in (None, "submit1", "submit2", "complete1", "complete2", "pause2"),
              "invalid flush comparison")
        cmd[0] = "./tower_flush"
        target_env = {k: v for k, v in os.environ.items() if not k.startswith("TOWER_FLUSH_")}
        target_env["TOWER_FLUSH_MODE"] = mode
        if flush_fd is not None:
            target_env["TOWER_FLUSH_FD"] = str(flush_fd)
        if fault:
            target_env["TOWER_FLUSH_FAULT"] = fault
    write_fd = None
    if capsule is not None:
        check(capsule in (4096,16384) and len(images)==4 and epoch=="start" and not read_delay_us
              and all(x is None for x in (pollers,watch_fd,read_fd,sync_fd,flush)),
              "capsule comparison requires the dedicated loopback target")
    if write_clock is not None:
        write_fd,control = write_clock
        check(len(images)==4 and epoch=="start" and not read_delay_us and
              all(x is None for x in (pollers,watch_fd,read_fd,sync_fd,flush)) and
              type(control) is bool,"write timing requires one dedicated target")
        cmd = ["./tower_writes",socket,str(write_fd),"control" if control else "measure"]
        if capsule is not None:
            check(not control,"delay injection would bias the capsule test")
            cmd[-1] = f"inline{capsule//1024}"
    if receive_fd is not None:
        check(cmd[0]=="./tower_reads" and not delay and epoch=="load" and receive_fd!=read_fd,
              "receive timing needs the isolated packed target")
        target_env = dict(os.environ,TOWER_PDU_FD=str(receive_fd))
    if poll_group_fd is not None:
        check(receive_fd is not None and poll_group_fd not in (receive_fd,read_fd),"missing transport clocks")
        target_env["TOWER_POLL_GROUP_FD"] = str(poll_group_fd)
    if work_fd is not None:
        check(poll_group_fd is not None and work_fd not in (receive_fd,read_fd,poll_group_fd),
              "target work needs the poll timeline")
        target_env["TOWER_WORK_FD"] = str(work_fd)
        if aio_calls:
            target_env["TOWER_WORK_AIO"] = "1"
        else:
            target_env.pop("TOWER_WORK_AIO",None)
    fds = (watch_fd, read_fd, sync_fd, flush_fd, write_fd, receive_fd, poll_group_fd, work_fd)
    with subprocess.Popen(cmd, stdout=sys.stderr, env=target_env,
                          pass_fds=tuple(fd for fd in fds if fd is not None)) as proc:
        try:
            end = time.monotonic() + 15
            while not Path(socket).is_socket():
                check(proc.poll() is None and time.monotonic() < end, "target failed to start")
                time.sleep(.05)
            if capsule is None:
                rpc("nvmf_create_transport", "-t", "TCP")
            else:
                rpc("nvmf_create_transport","-t","TCP","-c",str(capsule))
                transport, = json.loads(rpc("nvmf_get_transports"))
                check(transport["in_capsule_data_size"]==capsule,"wrong inline data limit")
                counters.transport = {k:transport[k] for k in
                                      ("in_capsule_data_size","max_io_size","io_unit_size","max_queue_depth")}
            for i, (image, identity) in enumerate(images.items(), start=1):
                name = f"disk{i}"
                nqn = NQN if i == 1 else f"{NQN}.{i}"
                rpc("bdev_aio_create", image, name, str(sector))
                if i == 1 and read_delay_us:
                    rpc("bdev_delay_create","-b",name,"-d","delayed","-r",str(read_delay_us),
                        "-t",str(read_delay_us),"-w","0","-n","0")
                    name = "delayed"
                rpc("nvmf_create_subsystem", nqn, "-a", "-s", f"TOWER{i:04}")
                # A new target otherwise assigns fresh namespace identities
                # even though we are reopening the same four backing files.
                rpc("nvmf_subsystem_add_ns", nqn, name, "-u", str(identity),
                    "-g", identity.hex, "-e", identity.hex[:16])
                rpc("nvmf_subsystem_add_listener", nqn, "-t", "tcp", "-a", HOST, "-s", "4420")
            measuring = False
            check(counters()["bytes_written"] == [0] * OWNERS, "fresh controller counters")
            measuring = True
            counters.process = proc  # The isolated stats trial can pause its own target.
            try:
                yield counters
            except subprocess.CalledProcessError as error:
                stop_after_failure(proc, error)
                raise
        finally:
            if proc.poll() is None:
                kill(proc)


def resident(pid):
    fields = Path(f"/proc/{pid}/status").read_text().splitlines()
    return {k: int(next(line.split()[1] for line in fields if line.startswith(k + ":")))
            for k in ("VmRSS", "VmHWM")}


def interrupt(client, command, step):
    started = time.monotonic_ns()
    with subprocess.Popen(command, env=env) as loader:
        try:
            while client.dbsize() < step + step // 2:
                check(loader.poll() is None and time.monotonic_ns() - started < 600 * 10**9,
                      "missed load interruption")
                time.sleep(.01)
            kill(loader)
        finally:
            if loader.poll() is None:
                kill(loader)
    deadline = time.monotonic() + 20
    while True:
        stats = client.info()
        if stats["connected_clients"] == 1 and not any(
                stats[f"reactor_{i}_publishing"] for i in range(OWNERS)):
            return time.monotonic_ns() - started
        check(time.monotonic() < deadline, "client operations failed to drain")
        time.sleep(.02)


def mset_counters(stage, client):
    info = client.info()
    check(info["async_writes"], "expected asynchronous writes")
    stage["combine"] = bool(info["coalesce_mset"])
    for field in ("mset_extents", "mset_commands", "mset_commits"):
        stage[field] = [info[f"reactor_{i}_{field}"] for i in range(OWNERS)]


def run(root, work, count, pages, step, timeout, *, recover=False, interrupt_only=False, verify_only=False,
        combine=False):
    check(not combine or not (recover or interrupt_only or verify_only),
          "the coalesced drill includes its own interruption and cold verification")
    first = LIMIT - count
    scan = parse(subprocess.check_output(["./route_counts", str(first), str(count), "4"]))
    layout = plan(scan["bins"], OWNERS)
    counts = layout["counts"]
    geometry = Geometry(pages, OWNERS)
    check(layout["pages"] <= pages, "insufficient space for this live range")
    journal = root / "capacity.db"
    paths = [root / f"controller{i}" for i in range(OWNERS)]
    identities = root / "identities.json"
    if recover or verify_only:
        check(all(p.is_file() and not p.is_symlink() for p in [journal, identities, *paths])
              and all(p.stat().st_size == pages * 4096 for p in paths),
              "expected the original journal, identifiers and four image files")
        ids = [uuid.UUID(x) for x in json.loads(identities.read_text())]
        check(len(ids) == len(set(ids)) == OWNERS, "changed namespace identifiers")
        images = dict(zip(paths, ids))
        # A writer killed mid-commit can leave a hot SQLite rollback journal.
        with capacity_journal.journal(journal, readonly=verify_only) as db:
            cursor = capacity_journal.read(db)
        check(not verify_only or cursor.done == count, "verification requires a complete journal")
        check((cursor.first, cursor.count, cursor.step) == (first, count, step), "wrong population")
        actions = ["verify"] if cursor.done == count else ["resume", "verify"]
    else:
        check(shutil.disk_usage(root).free > OWNERS * pages * 4096 + 4 * 1024**3, "low space in test VM")
        images = {path: uuid.uuid4() for path in paths}
        for image in images:
            with image.open("xb") as f:
                os.posix_fallocate(f.fileno(), 0, pages * 4096)
        with identities.open("x") as ids:
            json.dump([str(identity) for identity in images.values()], ids)
            ids.flush()
            os.fsync(ids.fileno())
        actions = ["load"] if interrupt_only else ["load", "resume", "verify"]
    certificates(work)
    opts = dict(startup=300, limit=geometry.keys, nvme_set=four_controllers(work), mtls=(HOST, work))

    def cmd(action):
        return [sys.executable, "-B", LOADER, action, journal, HOST, "6502", work, "--workers", str(WORKERS),
                "--socket-timeout", str(timeout),
                *([] if action == "verify" else ["--progress"]),
                *(["--msetnx"] if combine and action != "verify" else [])]

    result = dict(socket_timeout=timeout, count=count, first=first, pages_per_owner=pages, keys_per_owner=geometry.keys,
                  step=step, counts=counts, id_sum=scan["id_sum"], hash_sum=scan["hash_sum"], stages=[])
    if verify_only:
        # Bind the timed opens to the same seed, range and ordered controllers.
        identity = cursor.digest() + b"".join(uid.bytes for uid in ids)
        result["population_sha256"] = hashlib.sha256(identity).hexdigest()
        result["binary_sha256"] = hashlib.sha256(Path("./towerd").read_bytes()).hexdigest()
        result["run_id"] = uuid.uuid4().hex
    if interrupt_only:
        result["incomplete"] = True
    if combine:
        result["coalesce_mset"] = True
    for epoch, action in enumerate(actions):
        print("starting", action, count, flush=True)
        with target(work, images, epoch, pollers=1 if combine else None) as media:
            if verify_only:
                # The target can probe its own backing files before towerd starts.
                baseline = media()
            begin = time.monotonic_ns()
            flags = ["--initialize"] if action == "load" else []
            if combine and action != "verify":
                flags.append("--coalesce-mset")
            with serve(OWNERS, "--ring", *flags, **opts) as (proc, client):
                stage = dict(action=action, open_ns=time.monotonic_ns() - begin, initial=client.dbsize(),
                             open_kib=resident(proc.pid), native_mtls=client.info()["native_mtls"])
                if verify_only:
                    stage["before_open_media"] = baseline
                    stage["open_media"] = media()
                if (recover or verify_only) and epoch == 0:
                    info = client.info()
                    initial = [info[f"reactor_{i}_keys"] for i in range(OWNERS)]
                    result["starting"] = dict(done=cursor.done, snapshot=snapshot(client, initial, 0, geometry))
                if action == "load":
                    command = cmd(action) + ["--count", str(count), "--first", str(first),
                                             "--checkpoint-keys", str(step)]
                    stage["interrupt_ns"] = interrupt(client, command, step)
                else:
                    stage["report"] = json.loads(subprocess.check_output(cmd(action), env=env, timeout=3600))
                with capacity_journal.journal(journal, readonly=True) as db:
                    state = capacity_journal.read(db)
                stage["done"] = state.done
                stage["final"] = client.dbsize()
                stage["end_kib"] = resident(proc.pid)
                if action == "load":
                    check(step == state.done < stage["final"] < step * 2, "wrong partial chunk")
                    info = client.info()
                    partial = [info[f"reactor_{i}_keys"] for i in range(OWNERS)]
                stage["snapshot"] = snapshot(client, partial if action == "load" else counts, 0, geometry)
                if combine:
                    mset_counters(stage, client)
                kill(proc)
            counters = media()
            stage["controller_bytes"] = counters["bytes_written"]
            if combine:
                stage["controller_writes"] = counters["num_write_ops"]
        name = f"{action}-{uuid.uuid4()}" if recover or verify_only else action
        with (root / f"{name}.json").open("x") as record:
            json.dump(stage, record)
        result["stages"].append(stage)
        print(json.dumps(stage), flush=True)
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--million", action="store_true", help="use 16 GiB on the temporary Docker filesystem")
    cli.add_argument("--scratch", type=Path, help="retain the four images and journal in a private directory")
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--recover", action="store_true", help="reopen existing scratch files without initializing")
    mode.add_argument("--verify-only", action="store_true", help="time a complete image and refuse to resume writes")
    mode.add_argument("--interrupt-only", action="store_true", help="leave a partial load to exercise --recover")
    cli.add_argument("--socket-timeout", type=int, default=5)
    args = cli.parse_args()
    check(1 <= args.socket_timeout <= 300, "invalid socket timeout")
    size = (1_000_000, 1048576, 65536) if args.million else (16384, 32768, 4096)
    with args.output.open("x") as out, tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        root = args.scratch or Path(tmp)
        check(args.scratch or not (args.recover or args.interrupt_only or args.verify_only), "these modes require --scratch")
        if args.scratch and not (args.recover or args.verify_only):
            root.mkdir(mode=0o700)
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = run(root, Path(tmp), *size, args.socket_timeout,
                         recover=args.recover, interrupt_only=args.interrupt_only, verify_only=args.verify_only)
            print(json.dumps(result), file=out, flush=True)
            if args.interrupt_only:
                print("incomplete drill, reopen with --recover", flush=True)
            else:
                validate(result)
        finally:
            os.close(fd)
