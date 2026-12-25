# SPDX-License-Identifier: BUSL-1.1
"""Read-only native scan of known versions. The caller resolves uncertain SETs."""
import subprocess


def verifier(binary, recovery_id):
    return [binary] if recovery_id is None else [binary, "--recovery-id", recovery_id]


def scan(args, first, count, seed, owners, workers, *, commands=0, ttl_ms=0, prefix=None, cut=None,
         owner_lanes=False, recovery_id=None):
    prefix = prefix or []
    pending = sorted(cut["pending"]) if cut else []
    fields = [args.port, first, count, owners, workers, commands, int(bool(ttl_ms)), int(bool(cut)),
              int(args.paired_pttl), len(prefix), len(pending), *prefix, *pending, seed.hex()]
    # Keep the journal seed off the command line. TOWER_PASSWORD stays in the environment.
    cmd = [*verifier(args.native_verifier, recovery_id), *(["--owner-lanes"] if owner_lanes else []),
           args.host, args.certs / "server-ca.crt",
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


def sparse(args,db,keys,pending,owners,*,recovery_id=None):
    """Feed sorted changes through a bounded pipe. Uncertain IDs stay with Python."""
    workers = args.verify_workers
    if not (1<=workers<=64 and 1<=owners<=64 and 1<=keys<=100_000_000_000 and
            len(pending)<=1024 and all(0<=k<keys for k in pending)):
        raise ValueError("invalid sparse scan plan")
    count = db.execute("SELECT COUNT(*) FROM versions").fetchone()[0]
    fields = [args.port,keys,owners,workers,count,len(pending),*sorted(pending)]
    cmd = [*verifier(args.native_verifier.resolve(), recovery_id),"--sparse",args.host,args.certs/"server-ca.crt",
           args.certs/"client.crt",args.certs/"client.key"]
    checksum = 0
    with subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as proc:
        try:
            with proc.stdin as stream:
                stream.write((" ".join(map(str,fields))+"\n").encode("ascii"))
                for k,v in db.execute("SELECT id,version FROM versions ORDER BY id"):
                    stream.write(f"{k} {v}\n".encode("ascii"))
                    checksum += v
        except BrokenPipeError as e:
            raise ValueError("native verifier stopped before consuming sparse history") from e
        data = proc.stdout.read()
        if proc.wait():
            raise ValueError(f"native sparse verification failed (exit {proc.returncode})")
    return coverage(data,keys,owners,workers,count,len(pending),checksum)


def coverage(data,keys,owners,workers,changed,skipped,checksum):
    rows = [list(map(int,line.split())) for line in data.splitlines()]
    if len(rows)!=owners:
        raise ValueError("incomplete native sparse owner results")
    mask = (1<<64)-1
    for i,row in enumerate(rows):
        if len(row)!=7 or row[0]!=i or min(row)<0 or max(row)>mask:
            raise ValueError("invalid native sparse owner row")
        _,n,updates,missing,batches,_,_ = row
        if not (updates<=n+missing and (n+6)//7<=batches<=min(n,(n+6*workers)//7)):
            raise ValueError("inconsistent native sparse batches")
    names = ("checked","changed","skipped","batches","id_sum","version_sum")
    result = {name:[r[j] for r in rows] for j,name in enumerate(names,1)}
    if (sum(result["checked"])!=keys-skipped or sum(result["skipped"])!=skipped or
            sum(result["changed"])!=changed or sum(result["version_sum"])&mask!=checksum&mask or
            sum(result["id_sum"])&mask!=(keys*(keys-1)//2)&mask):
        raise ValueError("incomplete native sparse coverage")
    return result
