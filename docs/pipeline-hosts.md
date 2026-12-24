# Pipelining between two Linux hosts

The [driver](../ci/pipe_pair.py) compares serial dispatch and a four-command window on the [versioned 85/15 workload](cycle.md). It uses two independent kernels and client-local arrival times. It tests whether the [single-machine result](pipeline.md) carries over to a separate client through a direct private IPv4 connection. The [scratch server](../tests/scratch.hpp) is for a blank disposable PCIe device only. Each trial writes a fresh region. Never use a controller holding data.

## Protocol

Run two halves in reverse order. Compare each adjacent pair within its own half. Each trial has a 58,000-key preload and a one-minute schedule over 20 persistent mutual TLS connections. Two polling workers run on client CPUs 0 and 1. Keys are 8, 64 or 256 bytes with 1, 4 or 8 KiB values. A subset of the writes sets a 100 ms expiry. Four server owners run on CPUs 2, 4, 6 and 8 with one SPDK queue pair each. The log is 512 MiB, the cleaning threshold is 93%, and both publication barriers are enabled. The test rotates commit metadata through 512 pages per owner.

| Rate per second | Cache MiB | Per-request recording | First window in half one |
|---:|---:|---|---|
| 4,000 | 0 | Yes | Serial |
| 8,000 | 0 | Yes | Four |
| 16,000 | 0 | Yes | Serial |
| 16,000 | 0 | No | Four |
| 16,000 | 512 | Yes | Serial |

Both settings report [arrival backlog](pipeline.md#counting-commands-ahead-at-arrival). The unrecorded pair omits per-request client output and server tracing. Each recorded command uses the same connection number and sequence on the two machines. Only compare durations computed within one kernel. Under pipelining some of the client's round trip can overlap earlier replies.

After the last reply, the runner kills the server, invokes the [controller reset procedure](remote-ssd.md#failed-recovery-on-direct-reattachment) and reopens the same region with an empty cache. It verifies all keys, values and expirations against an independently regenerated ledger. A process restart on a virtual controller cannot establish power-loss safety.

## Run on disposable hardware

Use the [PCIe fixture](remote-ssd.md) with a private link, control channel on TCP 6590, database on TCP 6502, and fresh test certificates and password. Build `towerd_scratch` with SPDK on the server and `latency_scratch` with OpenSSL on the client. Set `TOWER_PASSWORD` on both machines. On the server supply the verified serial in `TOWER_SCRATCH_SERIAL`, the controller address in `BDF` and an absolute executable reset hook in `REBIND`. The operator must verify the entire controller is disposable. The last reservation ends at page 71,436,288 exclusive. Keep the source in `/src` and run from each machine's build directory.

```sh
set -eu
# Server, once per fresh controller
mkdir "$OUT"
for trial in $(python3 -B /src/ci/pipe_pair.py order); do
    python3 -B /src/ci/pipe_pair.py server "$HOST" "$CERTS" "$OUT/$trial" \
        --scratch-pci "$BDF" --scratch-rebind "$REBIND"
done
```

```sh
# Client, once for the complete sequence
python3 -B /src/ci/pipe_pair.py client "$HOST" "$CERTS"
```
