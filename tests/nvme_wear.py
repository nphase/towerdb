# SPDX-License-Identifier: BUSL-1.1
"""Use synthetic NVMe pages. Check full-size counters, identities and missing telemetry."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"tools"))
from nvme_wear import compare, snapshot


def unit(page, offset, n):
    page[offset:offset+16] = n.to_bytes(16, "little")


def sample(path, after=False, *, group=True, devices=2, base=2**64-1, firmware=b"1.0"):
    members = []
    binding = bytes([devices]) + b"a"*32
    for i in range(devices):
        serial = f"CTRL{i}".encode()
        nguid, uuid, eui = bytes([40+i])*16, bytes([80+i])*16, bytes([100+i])*8
        ident = serial.ljust(20) + b"test".ljust(40) + firmware.ljust(8) + nguid + eui + uuid
        binding += serial.ljust(20, b"\0") + uuid + nguid + eui
        smart = bytearray(512)
        smart[0] = 2 if after else 0
        smart[5] = 10 + after
        unit(smart, 48, base + after*(4000+i))
        unit(smart, 80, 12000 + after*7000)
        unit(smart, 112, 16 + after)
        unit(smart, 144, 9 + after)
        unit(smart, 160, 2 + after)
        unit(smart, 176, 21 + 10*after)
        extra = bytearray(512)
        unit(extra, 64, 10 + 2*after)
        unit(extra, 80, 20 + 3*after)
        members.append(f"MEMBER {ident.hex()} {i+1 if group else 0} {smart.hex()} "
                       f"{extra.hex() if group else '-'}")
    header = f"health-set 4 {devices} {binding.hex()}" if devices > 1 else "health-pcie 1 1 -"
    path.write_text("TOWER_HEALTH_V1 " + header + "\n" + "\n".join(members) + "\n")
    return snapshot(path)


def refuse(action, *args):
    try:
        action(*args)
    except ValueError:
        return
    raise AssertionError("invalid health data accepted")


with tempfile.TemporaryDirectory() as d:
    first, last = Path(d)/"first", Path(d)/"last"
    before, after = sample(first), sample(last, True)
    members = compare(before, after)
    assert len(members) == 2
    for i, member in enumerate(members):
        assert member["host_bytes_estimate"] == (4000+i) * 512_000
        assert member["host_write_commands"] == 7000 and member["error_entries"] == 10
        assert member["unsafe_shutdowns"] == member["media_errors"] == member["power_cycles"] == 1
        assert member["percent_used"] == [10, 11] and member["critical_warning"] == [0, 2]
        assert member["endurance_group"] == dict(id=i+1, host_gb=2, media_gb=3, media_per_host=1.5)
    cmd = [sys.executable, "-B", str(repo/"tools/nvme_wear.py"), first, last, "--require-media"]
    assert json.loads(subprocess.check_output(cmd)) == {"members": members}
    refuse(compare, after, before)
    refuse(compare, before, sample(last, True, base=1))
    refuse(compare, before, sample(last, firmware=b"2.0"))
    refuse(compare, before, sample(last, group=False))
    refuse(compare, before, sample(last, devices=1))
    good = first.read_text()
    head, one, two = good.splitlines()
    for broken in ("", good[:-1], good[:-3], "\n".join([head, two, one, ""]),
                   good.replace(" 1 ", " 0 ", 1), good.replace("MEMBER", "BAD", 1),
                   good.replace("MEMBER 43", "MEMBER 44", 1),
                   good.replace("health-set 4", "health-set 3"), good+"extra\n"):
        last.write_text(broken)
        refuse(snapshot, last)
    same = compare(before, before)
    assert same[0]["endurance_group"]["media_per_host"] is None
    assert same[0]["host_bytes_estimate"] is None
    start, stop = sample(first, devices=1, group=False), sample(last, True, devices=1, group=False)
    assert compare(start, stop)[0]["endurance_group"] is None
    failed = subprocess.run(cmd, capture_output=True)
    assert failed.returncode and b"media write evidence missing" in failed.stderr
    fields = last.read_text().splitlines()[1].split()
    fields[3] = "00"*512
    last.write_text(last.read_text().splitlines()[0] + "\n" + " ".join(fields) + "\n")
    refuse(compare, start, snapshot(last))
    print("verified SMART and endurance page accounting with synthetic 128-bit counters")
