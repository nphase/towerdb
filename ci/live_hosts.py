# SPDX-License-Identifier: BUSL-1.1
"""Run the pinned live schedule across two hosts with separate client and server clocks."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

import live_churn_trial as trial
import capacity_journal as journal
import client_placement
from durable_report import check
import live_capture
import live_churn
from peer_trial import channel
from powercheck import connect
import read_interval
import wire_hosts

# The only control operations during the schedule are the storage counter
# request and its response. INFO and the bounds on the controller query
# are timed on the same kernel that runs latency.
FRAMES = struct.Struct("!I")
JSON_LIMIT = 4 << 20
STREAM_LIMIT = 1 << 20
FIXTURES = {"pilot": (16000, 16, 4, 3000), "span": (16000, 70, 10, 16000),
            "million": (1000000, 150, 30, 16000)}


def send(link, data, limit=JSON_LIMIT):
    if not isinstance(data, bytes):
        data = json.dumps(data, allow_nan=False).encode("ascii")
    check(len(data) <= limit, "oversized benchmark frame")
    link.sendall(FRAMES.pack(len(data)))
    link.sendall(data)


def receive(stream, limit=None):
    header = stream.read(FRAMES.size)
    check(len(header) == FRAMES.size, "missing benchmark frame")
    n, = FRAMES.unpack(header)
    check(n <= (JSON_LIMIT if limit is None else limit), "oversized benchmark frame")
    data = stream.read(n)
    check(len(data) == n, "short benchmark frame")
    return json.loads(data) if limit is None else data


def address(host, loopback):
    if loopback:
        check(host == "127.0.0.1", "loopback requires local IPv4")
        return
    ip = IPv4Address(socket.gethostbyname(host))
    check(any(ip in IPv4Network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")),
          "use the private IPv4 address of the server")


def schedule(args):
    count, seconds, pause, rate = FIXTURES[args.fixture]
    first, last = args.window
    check(1 <= first <= last <= seconds and (last-first+1)*rate <= live_capture.LIMIT,
          "invalid capture interval")
    check(not args.even_pairs or args.order in client_placement.EVEN_PAIRS, "even pairs require eight trials")
    return dict(count=count, seconds=seconds, read_seconds=pause, rate=rate, order=args.order,
                window=args.window, even_pairs=args.even_pairs, loopback=args.loopback,
                capture_target=args.capture_target, capture_cpu=args.capture_cpu)


def session(args, stack):
    link = channel(args, stack, 0)
    link.settimeout(1800)
    return link, stack.enter_context(link.makefile("rb"))


class Peer:
    def __init__(self, args, stack):
        self.plan = schedule(args)
        self.host = args.host
        self.certs = args.certs
        self.link, self.stream = session(args, stack)
        hello = receive(self.stream)
        check(hello["plan"] == self.plan, "different schedules")
        self.topology = hello["topology"]
        self.cpus = (client_placement.masks(self.topology, prepare=True)["F"] if args.loopback
                     else client_placement.dedicated(self.topology))
        salt = bytes.fromhex(hello["salt"])
        check(len(salt) == 32, "invalid kernel challenge")
        self.kernels = dict(client=hello["client"], server=wire_hosts.marker(salt).hex())
        if args.loopback:
            check(self.kernels["client"] == self.kernels["server"], "loopback kernel mismatch")
        else:
            wire_hosts.same_pair([dict(kernels=self.kernels)], required=True)
        send(self.link, dict(cpus=self.cpus, kernels=self.kernels))

    def issue(self, folder, state, counters, paired):
        self.started = time.monotonic()
        check(state.done == state.count, "incomplete initial load")
        # Only the disposable payload seed crosses the authenticated
        # control channel. Both sides supply their own PKI and password.
        send(self.link, dict(trial=folder.name, seed=state.seed.hex(), step=state.step))
        message = receive(self.stream)
        written = None
        if message == "counters":
            written = counters()["bytes_written"]
            send(self.link, written)
            message = receive(self.stream)
        check(isinstance(message, dict) and message["trial"] == folder.name, "wrong peer trial")
        log = folder/"stream.txt"
        with log.open("xb") as f:
            f.write(receive(self.stream, STREAM_LIMIT))
            f.flush()
            os.fsync(f.fileno())
        if message["status"] != 0:
            error = receive(self.stream, 8192)
            sys.stderr.buffer.write(error)
            raise subprocess.CalledProcessError(message["status"], ["live_churn.py", "run"], stderr=error)
        check(written is not None and message["observation"]["written"] == written,
              "missing or different controller observation")
        check(message["recorded"] is paired, "different peer recording policy")
        if paired:
            with live_capture.sidecar(log).open("xb") as f:
                f.write(receive(self.stream, live_capture.size(live_capture.LIMIT, self.plan["capture_cpu"])))
        result = live_churn.inspect(log, state, trial.OWNERS)
        check(result["pinned_cpus"] == self.cpus and result["digest"] == message["digest"]
              and live_capture.cpu_mode(result.get("capture", {})) == (paired and self.plan["capture_cpu"])
              and paired == bool(result.get("capture_stages"))
              and ("preparation" in result) == folder.name.endswith(("-G", "-T"))
              and ("due_sends" in result) == folder.name.endswith("-T")
              and message["observation"]["start_ns"] == result["start_ns"], "peer result mismatch")
        plan = result["live"]
        check((plan["rate"], plan["read_seconds"], result["seconds"]) ==
              (self.plan["rate"], self.plan["read_seconds"], self.plan["seconds"])
              and ("capture" in result) == paired and
              (not paired or [result["capture"][k] for k in ("first", "last")] == self.plan["window"]),
              "wrong peer schedule or capture window")
        return dict(result, client_cpus=self.cpus), message["observation"]


def client(args):
    with ExitStack() as stack:
        link, stream = session(args, stack)
        salt = secrets.token_bytes(32)
        identity = wire_hosts.marker(salt).hex()
        topology = client_placement.topology()
        plan = schedule(args)
        send(link, dict(plan=plan, client=identity, salt=salt.hex(), topology=topology))
        hello = receive(stream)
        pair = hello["kernels"]
        check(pair["client"] == identity and (pair["server"] == identity) == args.loopback,
              "wrong client or server kernel")
        cpus = (client_placement.masks(topology, prepare=True)["F"] if args.loopback
                else client_placement.dedicated(topology))
        check(cpus == hello["cpus"], "unexpected CPU selection")
        witness = args.output/"fixture.db"
        for i, mode in enumerate(args.order, 1):
            start = receive(stream)
            name = f"{i}-{mode}"
            check(start["trial"] == name, "unexpected trial order")
            count = plan["count"]
            state = journal.Progress(10**11-count, count, start["step"], bytes.fromhex(start["seed"]), count)
            if i == 1:
                with journal.journal(witness, create=True) as db:
                    journal.save(db, state)
            else:
                with journal.journal(witness, readonly=True) as db:
                    check(journal.read(db) == state, "changed live fixture")
            folder = args.output/name
            folder.mkdir()
            log = folder/"stream.txt"
            record = not args.even_pairs or i in (3, 4, 7, 8)
            cmd = ["taskset", "-c", ",".join(map(str, cpus)), sys.executable, "-B",
                   trial.LOADER.with_name("live_churn.py"), "run", witness, log,
                   args.host, "6502", args.certs, "--latency", "./latency", "--rate", str(plan["rate"]),
                   "--seconds", str(plan["seconds"]), "--read-seconds", str(plan["read_seconds"]),
                   "--ttl-ms", "100", "--pin-workers"]
            if record:
                cmd.extend(["--capture-window", *map(str, args.window), "--live-stages"])
                if args.capture_cpu:
                    cmd.append("--capture-attempts" if args.capture_cpu == 2 else "--capture-cpu")
            if mode in ("G", "T"):
                cmd.append("--prepare-values")
            if mode == "T":
                cmd.append("--due-sends")

            def workload():
                return json.loads(subprocess.check_output(cmd, stderr=subprocess.PIPE, timeout=1800))

            def counters():
                send(link, "counters")
                return dict(bytes_written=receive(stream))

            print("issuing", name, flush=True)
            try:
                with connect(args, socket_timeout=12) as observer:
                    observer.info()
                    result, observations = read_interval.observe(workload, observer, log, plan["seconds"],
                                                                  plan["read_seconds"], counters)
            except subprocess.CalledProcessError as exc:
                send(link, dict(trial=name, status=exc.returncode))
                send(link, log.read_bytes() if log.exists() else b"", STREAM_LIMIT)
                send(link, (exc.stderr or b"")[-8192:], 8192)
                raise
            check(result["client_cpus"] == cpus and result["pinned_cpus"] == cpus, "worker mask changed")
            send(link, dict(trial=name, status=0, digest=result["digest"], recorded=record,
                            observation=observations))
            send(link, log.read_bytes(), STREAM_LIMIT)
            if record:
                send(link, live_capture.sidecar(log).read_bytes(), live_capture.size(live_capture.LIMIT, args.capture_cpu))
        check(receive(stream) == "recovered", "server did not confirm all restarts")


def server(args):
    with tempfile.TemporaryDirectory() as d, ExitStack() as stack:
        peer = Peer(args, stack)
        plan = schedule(args)
        trial.run(Path(d), args.output, plan["count"], plan["seconds"], plan["rate"], 95,
                  plan["order"], settle=True, read_seconds=plan["read_seconds"],
                  capture_window=args.window, capture_even_pairs=args.even_pairs, capture_stages=True,
                  peer=peer, capture_target=args.capture_target, capture_cpu=args.capture_cpu)
        send(peer.link, "recovered")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("server", "client", "loopback"))
    parser.add_argument("output", type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--certs", type=Path)
    parser.add_argument("--fixture", choices=FIXTURES, default="pilot")
    parser.add_argument("--order", choices=client_placement.PINNED, default="GF")
    parser.add_argument("--window", type=int, nargs=2, default=[6, 11])
    parser.add_argument("--even-pairs", action="store_true")
    cpu = parser.add_mutually_exclusive_group()
    cpu.add_argument("--capture-cpu", action="store_true", help="bound CPU time inside client polling gaps")
    cpu.add_argument("--capture-attempts", action="store_const", dest="capture_cpu", const=2,
                     help="also measure CPU bounds around TLS transfer attempts")
    parser.add_argument("--capture-target", action="store_true", help="include the server-local SPDK target poller")
    args = parser.parse_args()
    args.port = 6502
    args.loopback = args.role == "loopback"
    schedule(args)
    address(args.host, args.loopback)
    os.umask(0o077)
    if args.loopback:
        check(not args.certs, "loopback creates a fresh test PKI")
        args.output.mkdir()
        with tempfile.TemporaryDirectory() as d, ThreadPoolExecutor(max_workers=1) as runner:
            args.certs = Path(d)
            trial.certificates(args.certs)
            os.environ["TOWER_PASSWORD"] = trial.env["TOWER_PASSWORD"]
            other = SimpleNamespace(**vars(args))
            other.role, other.output = "client", Path(d)
            args.role = "server"
            future = runner.submit(client, other)
            server(args)
            future.result()
    else:
        check(args.certs and os.environ.get("TOWER_PASSWORD"), "supply test-only credentials on each host")
        args.output.mkdir()
        trial.env["TOWER_PASSWORD"] = os.environ["TOWER_PASSWORD"]
        (server if args.role == "server" else client)(args)


if __name__ == "__main__":
    main()
