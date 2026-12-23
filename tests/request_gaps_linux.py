# SPDX-License-Identifier: BUSL-1.1
"""Full client capture and forced restart on an isolated, file-backed SPDK target."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from resume_capacity import HOST, env, target
from cycle_wire import issue, wire_order
from cycle_trial import run
from durable_report import check
import request_gaps
import request_tcp
from spdk_group import ticks
from tls import certificates


def trial(path, tcp=False, sockets=False):
    case = wire_order("pcie-commands")[0]
    path = path/case
    path.mkdir(parents=True)
    os.sched_setaffinity(0, {9})
    os.environ["TOWER_PASSWORD"] = env["TOWER_PASSWORD"]
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        args = SimpleNamespace(host=HOST, certs=root, separate_kernels=False, queue_origins=None)
        images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
        for i, image in enumerate(images):
            with image.open("xb") as f:
                f.truncate(1 << 30 if i == 0 else 64*4096)

        def driver(out, proc):
            with ExitStack() as stack:
                fd = stack.enter_context(request_gaps.record())
                tcp_fd = stack.enter_context(request_tcp.record()) if tcp else None
                before = ticks(proc)
                meta, data = issue(args, case, gap_fd=fd, tcp_fd=tcp_fd)
                meta.update(ticks=ticks(proc)-before, hz=os.sysconf("SC_CLK_TCK"))
                (out/"client").write_bytes(data)
                request_gaps.save(out/"gaps.bin", fd, data)
                if tcp:
                    request_tcp.save(out/"requests.tcp", tcp_fd, data)
                return meta

        scratch = dict(slot=1, serial="TOWER0001", pci=None, trace=True, pace=False, publications=False)
        with target(root, images, 0), ExitStack() as stack:
            if sockets:
                from request_delivery import capture
                scratch = stack.enter_context(capture(path, scratch))
            row = run(path, driver, mtls=(HOST, root), scratch=scratch)
    counts = request_gaps.inspect(path/"gaps.bin", (path/"client").read_bytes(), include_tail=True)
    check(counts["GET"] == 816000 and counts["SET"] == 144000 and row["checked"] == 58000 and
          row["info"]["scratch_pcie"] == row["CAPACITY"]["refused"] == 0, "incomplete local trial")
    if tcp:
        row["tcp"] = request_tcp.inspect(path/"requests.tcp", (path/"client").read_bytes())
        print(json.dumps(row["tcp"], sort_keys=True))
    row.update(fixture="file-nvme-tcp", gaps=counts)
    (path/"verified").write_text(json.dumps(row, separators=(",",":"))+"\n")
    print(case, counts, "GET p99 ns", row["GET"]["p99_ns"], "verified", row["checked"])


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--request-tcp", action="store_true")
    cli.add_argument("--request-sockets", action="store_true")
    args = cli.parse_args()
    trial(args.out, args.request_tcp, args.request_sockets)
