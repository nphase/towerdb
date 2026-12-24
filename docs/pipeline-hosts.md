# Pipelining between two Linux hosts

The [driver](../ci/pipe_pair.py) compares serial dispatch and a four-command window on the [versioned 85/15 workload](cycle.md). It uses two independent kernels and client-local arrival times. It tests whether the [single-machine result](pipeline.md) carries over to a separate client through a direct private IPv4 connection. The [scratch server](../tests/scratch.hpp) is for a blank disposable PCIe device only. Each trial writes a fresh region. Never use a controller holding data.

## First pair without a placement policy

**Four commands per connection improved scheduled GET p99 in all four uncached 16,000/s comparisons.** The reductions were 13.4–32.6%, including two comparisons without tracing. Serial dispatch p99 was 849–954 µs. With a window of four it fell to 21–23 µs. Round-trip p99 and SET p99 each increased in several comparisons. At 8,000/s serial won twice. At 4,000/s and with the 512 MiB cache, the winner changed between repeats. Keep the window optional.

On December 24, 2026 we ran [4f2d0eb](https://github.com/nphase/towerdb/commit/4f2d0eb1bddb58d91a200dac2c13bb793e8e092f) on a 16-vCPU N2 server and 8-vCPU N2 client in us-central1-a. The Ubuntu guests used Linux 7.0.0-1022-gcp. The server used SPDK 25.05 and two disposable Local SSDs on one virtual NVMe controller. A fresh private network carried the traffic. Physical distance was unknown.

The [20 runs](results/pipeline/hosts.jsonl) completed 14.4 million scheduled commands. All 2,160,000 durable SETs were accepted. Across all commands, 226 replies arrived after the scheduled minute ended. The longest drain took 1.56 ms. There were 63 reads close enough to a TTL deadline to admit either outcome under the [expiry rule](cycle.md). After each forced stop, reset and cold restart, the verifier checked 58,000 values or expected absences and their expiry state. All 1,160,000 checks passed.

### Deadlines and queueing

Every one of the 12,240,000 GETs took at least 250 µs from dispatch to verification. All 1,200 one-second windows failed. At 4,000/s only 49 of 816,000 GETs arrived behind another command. The 16 recorded runs had 8,566,300 GETs due on free connections. For **every one** of those GETs, the time outside the measured server interval alone reached 250 µs. Even the cached runs, which issued zero asynchronous GET reads, missed. Removing read time from each recorded GET still leaves the deadline out of reach.

The window column gives the allowed commands per connection. Queued GETs had at least one earlier unfinished command at scheduled arrival. Max ahead counts earlier commands at the most congested GET arrival.

| Trial | Rate/s | Window | Cache MiB | Trace | GET p99 µs | RTT p99 µs | SET p99 µs | Queued GETs | Max ahead |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 4,000 | 1 | 0 | Yes | 1,095.7 | 1,093.6 | 1,396.7 | 3 | 1 |
| 2 | 4,000 | 4 | 0 | Yes | 1,110.0 | 1,108.0 | 1,423.4 | 2 | 1 |
| 3 | 8,000 | 4 | 0 | Yes | 1,114.1 | 1,112.1 | 1,601.5 | 7 | 2 |
| 4 | 8,000 | 1 | 0 | Yes | 1,077.2 | 1,073.2 | 1,632.3 | 19 | 2 |
| 5 | 16,000 | 1 | 0 | Yes | 1,925.1 | 1,267.7 | 2,437.1 | 137,099 | 5 |
| 6 | 16,000 | 4 | 0 | Yes | 1,298.4 | 1,292.3 | 2,433.0 | 72,047 | 5 |
| 7 | 16,000 | 4 | 0 | No | 1,718.3 | 1,695.7 | 3,235.8 | 93,043 | 10 |
| 8 | 16,000 | 1 | 0 | No | 1,984.5 | 1,282.0 | 2,482.2 | 153,671 | 5 |
| 9 | 16,000 | 1 | 512 | Yes | 910.3 | 905.2 | 1,179.6 | 737 | 2 |
| 10 | 16,000 | 4 | 512 | Yes | 894.0 | 886.8 | 1,155.1 | 367 | 5 |
| 11 | 16,000 | 4 | 512 | Yes | 912.4 | 907.3 | 1,169.4 | 493 | 5 |
| 12 | 16,000 | 1 | 512 | Yes | 899.1 | 894.0 | 1,157.1 | 428 | 10 |
| 13 | 16,000 | 1 | 0 | No | 1,900.5 | 1,267.7 | 2,420.7 | 131,965 | 6 |
| 14 | 16,000 | 4 | 0 | No | 1,314.8 | 1,310.7 | 2,437.1 | 75,905 | 6 |
| 15 | 16,000 | 4 | 0 | Yes | 1,343.5 | 1,337.3 | 2,494.5 | 82,042 | 5 |
| 16 | 16,000 | 1 | 0 | Yes | 1,839.1 | 1,230.8 | 2,400.3 | 116,394 | 5 |
| 17 | 8,000 | 1 | 0 | Yes | 1,077.2 | 1,075.2 | 1,615.9 | 7 | 3 |
| 18 | 8,000 | 4 | 0 | Yes | 1,087.5 | 1,083.4 | 1,620.0 | 11 | 2 |
| 19 | 4,000 | 4 | 0 | Yes | 1,062.9 | 1,062.9 | 1,364.0 | 2 | 1 |
| 20 | 4,000 | 1 | 0 | Yes | 1,081.3 | 1,079.3 | 1,394.7 | 42 | 41 |

| Trial | Free GETs | RTT ≥250 µs | Server only | Outside only | Both | Neither alone | Late excluding read | Late excluding server |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 203,997 | 203,997 | 0 | 193,276 | 10,721 | 0 | 203,997 | 203,997 |
| 2 | 203,998 | 203,998 | 0 | 192,215 | 11,783 | 0 | 203,998 | 203,998 |
| 3 | 407,993 | 407,993 | 0 | 388,360 | 19,633 | 0 | 407,993 | 407,993 |
| 4 | 407,981 | 407,981 | 0 | 385,253 | 22,728 | 0 | 407,981 | 407,981 |
| 5 | 678,901 | 678,901 | 0 | 600,557 | 78,344 | 0 | 678,901 | 678,901 |
| 6 | 743,953 | 743,953 | 0 | 654,450 | 89,503 | 0 | 743,953 | 743,953 |
| 9 | 815,263 | 815,263 | 0 | 815,258 | 5 | 0 | 815,263 | 815,263 |
| 10 | 815,633 | 815,633 | 0 | 815,632 | 1 | 0 | 815,633 | 815,633 |
| 11 | 815,507 | 815,507 | 0 | 815,505 | 2 | 0 | 815,507 | 815,507 |
| 12 | 815,572 | 815,572 | 0 | 815,569 | 3 | 0 | 815,572 | 815,572 |
| 15 | 733,958 | 733,958 | 0 | 641,372 | 92,586 | 0 | 733,958 | 733,958 |
| 16 | 699,606 | 699,606 | 0 | 624,123 | 75,483 | 0 | 699,606 | 699,606 |
| 17 | 407,993 | 407,993 | 0 | 388,938 | 19,055 | 0 | 407,993 | 407,993 |
| 18 | 407,989 | 407,989 | 0 | 387,932 | 20,057 | 0 | 407,989 | 407,989 |
| 19 | 203,998 | 203,998 | 0 | 193,775 | 10,223 | 0 | 203,998 | 203,998 |
| 20 | 203,958 | 203,958 | 0 | 193,129 | 10,829 | 0 | 203,958 | 203,958 |

Mean intervals for free GETs, weighted by the number of requests in each trial, are in microseconds.

| Cache MiB | Value KiB | Free GETs | Dispatch µs | Read µs | Handoff µs | Queue µs | Other server µs | Outside µs | Scheduled µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 1,765,688 | 3.39 | 125.11 | 6.06 | 7.07 | 16.60 | 715.93 | 874.17 |
| 0 | 4 | 1,767,924 | 3.39 | 147.12 | 6.19 | 7.13 | 19.71 | 727.27 | 910.80 |
| 0 | 8 | 1,770,713 | 3.39 | 168.65 | 6.39 | 7.03 | 23.51 | 741.11 | 950.08 |
| 512 | 1 | 1,086,393 | 4.11 | 0.00 | 4.30 | 0.42 | 9.86 | 735.87 | 754.56 |
| 512 | 4 | 1,087,489 | 4.11 | 0.00 | 4.23 | 0.43 | 12.87 | 747.16 | 768.81 |
| 512 | 8 | 1,088,093 | 4.11 | 0.00 | 4.17 | 0.46 | 16.76 | 761.02 | 786.51 |

### One connection stalled for 208 ms

In trial 20, a GET on connection 6 was due 37.231250 seconds into the run. This connection was free. Dispatch took 617 ns, the round trip took 207.743 ms and the server took 146.346 µs including a 127.227 µs storage read.

The [recorded sequence](results/pipeline/hosts-stall.json) places **at least 206.805 ms after the server cleared its TLS output buffer** to the precision shown. On the client, 211.966326 ms passed between verification of the preceding reply and this one. On the server, 5.161381 ms passed between the preceding admission and [clearing the current reply](../src/server.cpp). The preceding admission had to happen before the preceding verification. The difference gives a lower bound of 206.804945 ms when the two clocks advance at the same rate. No clock offset is assumed. Clock drift and timestamp error affect the bound.

While this request was outstanding, all 19 other connections completed 786 entire exchanges. Of these, 372 ran on the same polling worker. A pause affecting the whole worker cannot have lasted that entire interval. The server timestamp records a local send, with no evidence of when TCP delivered the bytes. Each kernel counted one retransmission during the trial, including preload. The counters lack connection IDs and event times. They cannot establish packet loss on connection 6.

The queue reached 41 earlier commands at GET arrival. In this sequence 34 GETs and six SETs reached the [old 47.186 ms threshold](remote-ssd.md#what-caused-the-47-ms-tail). The other 39 commands had each waited at least that long for a prior reply before dispatch. This explains a new burst. The first delayed exchange in the original 47 ms p99 minute remains unknown.

### PING and fixed-size reads

The [controls](results/pipeline/hosts-controls.jsonl) ran after the mixed trials. The first and second values are the forward and reverse passes. Remote PING alone exceeded 250 µs at both rates. At 4,000/s the mean remote RTT increased by roughly 40 µs between PING and an 8 KiB GET. The client executable on the peer matched the mixed run byte for byte. The server-local client came from the SPDK-enabled build of the same source and had a different binary digest. Machine, build and network path changed together.

| Operation | Rate/s | Client | Scheduled p99 µs | RTT p99 µs | Mean RTT µs |
|---|---:|---|---:|---:|---:|
| PING | 4,000 | Local | 71.6 / 89.6 | 70.0 / 89.1 | 43.1 / 47.2 |
| PING | 4,000 | Remote | 798.7 / 799.7 | 789.5 / 798.7 | 717.4 / 713.4 |
| PING | 16,000 | Remote | 783.4 / 789.5 | 780.3 / 786.4 | 692.7 / 688.3 |
| PING | 16,000 | Local | 35.5 / 39.0 | 34.9 / 38.0 | 21.9 / 22.8 |
| GET 1 KiB | 4,000 | Remote | 825.3 / 829.4 | 825.3 / 827.4 | 733.8 / 737.6 |
| GET 1 KiB | 4,000 | Local | 100.7 / 102.7 | 99.8 / 102.5 | 60.5 / 58.1 |
| GET 8 KiB | 4,000 | Local | 119.2 / 117.1 | 118.9 / 116.7 | 72.1 / 72.3 |
| GET 8 KiB | 4,000 | Remote | 865.3 / 884.7 | 865.3 / 883.7 | 758.7 / 759.5 |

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

Replay the [long exchange](#one-connection-stalled-for-208-ms) from the archived excerpt or rebuild it from the original recordings. The extractor checks both digests before selecting the longest GET, its preceding command and all subsequent commands through the next free arrival. It also preserves the client timestamps for exchanges on other connections that started and finished during the long round trip.

```sh
python3 -B ci/pipe_stall.py docs/results/pipeline/hosts.jsonl docs/results/pipeline/hosts-stall.json
python3 -B ci/pipe_stall.py "$OUT/comparison.jsonl" "$OUT/excerpt.json" \
    --capture "$OUT/cycle-nativeinlinepipe-4000-1-0-0-58000-packed-2"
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
