# SPDX-License-Identifier: BUSL-1.1
"""Read-only native scan of known versions. The caller resolves uncertain SETs."""
import subprocess


def scan(args, first, count, seed, owners, workers, *, commands=0, ttl_ms=0, prefix=None, cut=None,
         owner_lanes=False):
    prefix = prefix or []
    pending = sorted(cut["pending"]) if cut else []
    fields = [args.port, first, count, owners, workers, commands, int(bool(ttl_ms)), int(bool(cut)),
              int(args.paired_pttl), len(prefix), len(pending), *prefix, *pending, seed.hex()]
    # Keep the journal seed off the command line. TOWER_PASSWORD stays in the environment.
    cmd = [args.native_verifier, *(["--owner-lanes"] if owner_lanes else []), args.host, args.certs / "server-ca.crt",
           args.certs / "client.crt", args.certs / "client.key"]
    result = subprocess.run(cmd, input=" ".join(map(str, fields)).encode("ascii"), stdout=subprocess.PIPE)
    if result.returncode:
        raise ValueError(f"native verification failed (exit {result.returncode})")
    rows = [list(map(int, line.split())) for line in result.stdout.splitlines()]
    if len(rows) != owners:
        raise ValueError("incomplete native owner results")
    for i, row in enumerate(rows):
        if len(row) != 7 or row[0] != i or min(row) < 0:
            raise ValueError("invalid native owner row")
        _, keys, sets, changed, expired, within, skipped = row
        if not (expired <= changed <= min(keys, sets) and within <= sets <= commands
                and skipped <= len(pending) and (ttl_ms or not expired)):
            raise ValueError("inconsistent native counts")
    names = ("keys", "sets", "changed", "expired", "sets_in_window", "skipped")
    counts = {name: [row[j] for row in rows] for j, name in enumerate(names, 1)}
    if sum(counts["keys"]) != count - len(pending) or sum(counts["skipped"]) != len(pending):
        raise ValueError("incomplete native coverage")
    if cut or not prefix:
        del counts["sets_in_window"]
    return counts
