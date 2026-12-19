# SPDX-License-Identifier: BUSL-1.1
"""Keep same-kernel controls out of the private two-host comparison."""
from hashlib import sha256
from ipaddress import IPv4Address, IPv4Network
from pathlib import Path
import re
from uuid import UUID

from durable_report import check


def private_endpoint(host, suite):
    check(suite in ("handoff", "turnover", "pcie", "pcie-space", "pcie-sockets", "pcie-minute", "pcie-maintenance",
                    "pcie-commands", "pcie-rotation"), "unsupported two-host schedule")
    address = IPv4Address(host)
    check(any(address in IPv4Network(net) for net in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")),
          "expected the private server IPv4 address")


def marker(salt):
    boot = UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip())
    check(boot.int != 0, "missing boot ID")
    return sha256(salt + boot.bytes).digest()


def announce(link, stream, salt):
    link.sendall(salt + marker(salt))
    check(stream.readline(16) == b"READY\n", "server rejected kernel comparison")


def preflight(link, stream):
    packet = stream.read(64)
    check(len(packet) == 64, "short peer challenge")
    server = marker(packet[:32])
    client = packet[32:]
    check(server != client, "client and server share a kernel")
    link.sendall(b"READY\n")
    return {"server": server.hex(), "client": client.hex()}


def same_pair(rows, required=False):
    if not required and all("kernels" not in row for row in rows):
        return
    pair = rows[0].get("kernels") if rows else None
    check(isinstance(pair, dict) and set(pair) == {"server", "client"}
          and all(isinstance(v, str) and re.fullmatch("[0-9a-f]{64}", v) for v in pair.values())
          and pair["client"] != pair["server"]
          and all(row.get("kernels") == pair for row in rows),
          "need the same two independent kernels throughout the schedule")
