# SPDX-License-Identifier: BUSL-1.1
"""Crash an offline installation on stall.sh's disposable 4 MiB target."""
import json
import signal
import subprocess
import sys

from spdk_group import refused


def stats():
    row, = json.loads(subprocess.check_output(
        ["rpc.py", "bdev_get_iostat", "-b", "scratch"], timeout=10))["bdevs"]
    return row["bytes_written"], row["bytes_unmapped"]


after = int(sys.argv[1])
assert 0 <= after < 4 and stats() == (0, 0)
cut = subprocess.run(["./replacement_tests", "--interrupt-loopback", str(after)], timeout=30)
assert cut.returncode == -signal.SIGKILL, cut.returncode
# The marker, 17 three-page SETs per owner and the published descriptors.
expected = 1 + (4 * 17 * 3 + after if after else 0)
before = stats()
assert before == (expected * 4096, 0), (before, expected)
for width in (4, 2, 1):
    refused(width, b"no valid commit page", "--ring")
    reason = b"requires blank commit pages" if width > 1 else b"no valid commit page"
    refused(width, reason, "--ring", "--initialize")
assert stats() == before
print(f"INTERRUPT published={after} pages_written={expected} normal_refused=3 "
      "initialize_refused=3 restart_writes=0 restart_unmaps=0", flush=True)
