# SPDX-License-Identifier: BUSL-1.1
"""Compare two offline towerctl health snapshots from the same ordered controllers."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


def check(ok, why):
    if not ok:
        raise ValueError(why)


def raw(text, size):
    check(len(text) == 2*size and re.fullmatch("[0-9a-f]+", text), "malformed health field")
    return bytes.fromhex(text)


def snapshot(path):
    check(path.stat().st_size <= 256*1024, "oversize snapshot")
    data = path.read_bytes()
    check(data.endswith(b"\n"), "empty or truncated snapshot")
    lines = data.decode("ascii").splitlines()
    tag, mode, width, count, bound = lines[0].split()
    n, owners = int(count), int(width)
    check(tag == "TOWER_HEALTH_V1" and 1 <= n <= owners <= 64 and
          owners % n == 0 and len(lines) == n + 1, "invalid snapshot header")
    if mode == "health-set":
        layout = raw(bound, 33 + 60*n)
        check(n >= 2 and layout[0] == n and re.fullmatch(b"[0-9a-f]{32}", layout[1:33])
              and layout[1:33] != b"0"*32, "invalid set identity")
    else:
        check(mode in ("health-tcp", "health-pcie") and n == owners == 1 and bound == "-",
              "invalid device mode")
        layout = None
    ids, pages = set(), []
    for i, line in enumerate(lines[1:]):
        name, ident, group, smart, endurance = line.split()
        identity = raw(ident, 108)
        serial = identity[:20].rstrip(b" \0")
        check(name == "MEMBER" and serial and serial not in ids, "invalid or repeated controller")
        ids.add(serial)
        if layout:
            begin = 33 + 60*i
            member = layout[begin:begin+60]
            check(serial.ljust(20, b"\0") + identity[92:] + identity[68:92] == member,
                  "namespace or serial differs from set")
        gid = int(group)
        check(0 <= gid < 65535 and (endurance == "-") == (gid == 0), "invalid endurance group")
        pages.append((identity, gid, raw(smart, 512), raw(endurance, 512) if gid else None))
    return lines[0], pages


def number(data, offset):
    # The counters span two little-endian 64-bit words. Keep all bits.
    return int.from_bytes(data[offset:offset+16], "little")


def difference(a, b, offset):
    before, after = number(a, offset), number(b, offset)
    check(before <= after < (1 << 128)-1, "decreasing or saturated counter")
    return after - before


def compare(first, last):
    header, start = first
    other, finish = last
    check(header == other and len(start) == len(finish), "different controller layout")
    result = []
    for index, ((ident, gid, a, ax), (current, end_gid, b, bx)) in enumerate(zip(start, finish)):
        check((ident, gid) == (current, end_gid), "identity, firmware or endurance group changed")
        check(any(a) and any(b), "empty SMART log, controller telemetry unavailable")
        check(a[5] <= b[5], "decreasing percentage used")
        units = difference(a, b, 48)
        row = dict(member=index, controller=hashlib.sha256(ident).hexdigest(),
                   critical_warning=[a[0], b[0]], percent_used=[a[5], b[5]],
                   host_write_commands=difference(a, b, 80),
                   host_data_units_written=units,
                   host_bytes_estimate=units*512_000 if units else None,
                   power_cycles=difference(a, b, 112),
                   unsafe_shutdowns=difference(a, b, 144), media_errors=difference(a, b, 160),
                   error_entries=difference(a, b, 176), endurance_group=None)
        if gid:
            check(any(ax) and any(bx), "empty endurance group page")
            host = difference(ax, bx, 64)
            media = difference(ax, bx, 80)
            row["endurance_group"] = dict(id=gid, host_gb=host, media_gb=media,
                                          media_per_host=media/host if host and media else None)
        result.append(row)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--require-media", action="store_true",
                        help="fail unless every member has advancing group host and media counters")
    args = parser.parse_args()
    members = compare(snapshot(args.before), snapshot(args.after))
    print(json.dumps(dict(members=members), sort_keys=True))
    if args.require_media:
        check(all(r["endurance_group"] and r["endurance_group"]["media_per_host"] is not None
                  for r in members), "media write evidence missing or below counter resolution")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        sys.exit(f"invalid wear comparison: {error}")
