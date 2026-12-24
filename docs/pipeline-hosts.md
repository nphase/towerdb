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

## Joining two clocks

The [collector](../ci/pipe_report.py) pairs a verified client reply and the [server record](../ci/pipe_timing.py) by connection and sequence. It checks command type and owning shard against the independent workload, replays the per-connection send credit, and checks reply order, histograms, overlap, outstanding commands at each second boundary and the final drain. The only timestamps subtracted from each other come from the same host.

- **Scheduled time** runs from planned arrival through client verification. Dispatch ends when the client starts the exchange. Round trip covers the rest.
- **Server time** covers admission through sending the reply. It includes the read between submission and observed completion, the two inter-owner message waits, queueing before execution, and all other work in that interval.
- **Outside time** is round trip minus server time for the same command. It includes client work, both network directions, and server time before admission. A pipelined command can also wait for an earlier reply there. Keep negative observations so that measurement error remains visible.
- A **free GET** had no earlier unverified command on its connection when due. This is independent of when the client actually sent it. Classify free round trips reaching 250 µs by which interval alone reached 250 µs. When both intervals were shorter, their sum crossed the threshold.
- Subtracting a read or the full server interval from scheduled time holds every other observed interval fixed. This accounts for observed time. A faster path could also change subsequent queueing.

A stage summary stores total nanoseconds, the exact nearest-rank p99 in nanoseconds and the count at or above 250 µs. Client p99 uses the existing bounded histogram. The width breakdown uses the scheduled value size, including reads of expired records. Pool sums and counts to compute means. Percentiles are never added.

Keep each server directory with its client log and optional binary trace until collection finishes. The archive contains digests and aggregated measurements. Replay the recording on the analysis host as follows.

```sh
set -eu
for trial in $(python3 -B ci/pipe_pair.py order); do
    python3 -B ci/pipe_report.py --collect "$OUT/$trial"
done > "$OUT/comparison.jsonl"
python3 -B ci/pipe_report.py --results "$OUT/comparison.jsonl"
```

## Controls without mixed SSD traffic

After the last SSD check, [compare](../ci/pipe_ping.py) an identical client workload on the server machine and the other machine. The endpoint is the server's private IPv4 address in both cases. Use the same private certificates and password. The local client also needs the test client certificate and key. Build the ordinary `towerd` and `latency_scratch` targets on the server, and `latency_scratch` on the peer. The server uses a temporary file and a 16 MiB cache per owner. No PCIe controller is accessed during this comparison.

Run the following commands in their respective build directories, starting the server first.

```sh
# Server
python3 -B /src/ci/pipe_ping.py server "$HOST" "$CERTS" > "$OUT/controls.jsonl"
# Peer
python3 -B /src/ci/pipe_ping.py client "$HOST" "$CERTS"
# Analysis host
python3 -B ci/pipe_controls.py "$OUT/controls.jsonl"
```

Each trial uses 20 persistent connections and two polling workers for five seconds. PING skips key lookup and storage. GET uses 128 preloaded keys with a fixed value size. Each placement and workload runs twice, reversing order in the second half. These controls exercise authentication and TCP with different client CPUs and kernel paths. They cannot isolate the network link or establish performance on the mixed workload.
