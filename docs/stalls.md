# Finding the first slow request

A client can finish all requests by the end of a run after falling hundreds of milliseconds behind. To see where each delay starts, the [latency client](../tools/latency.cpp) and [reactor](../src/reactor.hpp) can record the same individual requests. This diagnostic is off by default. It records no keys, payloads, credentials or addresses.

## How to read a trace

Pass `--trace-requests` to both `towerd --reactor` and `latency` (before any other client option). Each timed connection reserves a unique number with `TOWER.TRACE n` after authentication. Only an explicitly tracing reactor accepts this command. Connections 1 through 64 each have a sequence starting at zero. Preload uses an unmarked connection. Use a fresh process for each trial, one outstanding request per connection, and at most 65,536 timed operations. The client also accepts `--spin-us N` between the trace option and any auth options. It asks to wake that many microseconds before the deadline and busy waits the remainder. The default is 60 µs.

The [bounded log](../src/request_trace.hpp) allocates request and poll gap storage at startup. The server writes to stdout after graceful shutdown, the client after verifying all replies. Redirect each to a separate file. A lost connection, missing timestamp, duplicate request, overflow or inconsistent total invalidates the comparison. The [analyzer](../ci/stall_report.py) joins the two logs by connection and sequence. No subtraction across machines is required.

| Row | Fields in order, times in ns |
|---|---|
| CLIENT | Connection, sequence, operation, scheduled arrival, send start and verified reply relative to the schedule start |
| SERVER | Connection, sequence, operation, admission, execution start, async I/O submission, last data completion, first flush completion, descriptor completion, reply ready and final send return on the server's steady clock |
| GAP | From poll return to next poll entry for gaps of at least 250 µs after tracing starts. Omits idle poll sleep and includes descheduling |
| TRACE_END | Number of requests and gaps, then an overflow flag |

A zero timestamp means the stage was absent. For GETs, the data completion is when the reactor observes the DMA result. A cache hit needs no submission. For SETs the reactor observes each completion and submits the next operation before timestamping the transition. The final flush interval includes cache installation and commit accounting. Preparation includes any synchronous work, waiting for a slot and draining earlier reads. A send return only means the kernel accepted the last bytes.

## Results

These are local ARM64 Docker trials with a RAM-backed SPDK NVMe/TCP target, unrelated to the [earlier virtual PCIe machines](network.md#two-host-spdk-comparison). Every pass started a fresh 512 MiB namespace with asynchronous data writes, two durable publication barriers, a 4 MiB cache, read depth 8, 4,096 preloaded 8 KiB values and 16 loopback connections. The 85/15 deterministic schedule ran for eight seconds. Hot means 90% of operations target 128 keys. The target used CPU 1, the server pinned its loop to CPU 0 and client threads shared CPUs 6–7. The VM shares host resources. These instrumented measurements cannot predict production latency.

Times below are µs. Late GETs took at least 250 µs from scheduled arrival to verified reply. Dispatch and Server count late GETs whose respective interval alone consumed at least 250 µs. The sets can overlap. Server spans admission through final send. Blocked counts all operations whose preceding reply on that connection finished after they were due. In window counts requests completed within eight seconds, including SETs. All scheduled operations were verified and no commands were rejected.

### Rate sweep

| Mix | Rate | Spin µs | GET P99 | P99.9 | SET P99 | Late GETs | Dispatch ≥250 | Server ≥250 | Blocked | Max gap | In window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | 1000 | 60 | 1,892.4 | 1,962.0 | 1,962.0 | 2,958 | 2,877 | 6 | 0 | <250 | 8,000 |
| hot | 1000 | 60 | 2,265.1 | 3,579.9 | 2,367.5 | 4,940 | 681 | 0 | 0 | <250 | 8,000 |
| uniform | 3000 | 60 | 315.9 | 1,298.4 | 402.9 | 880 | 96 | 10 | 0 | 3,518.4 | 24,000 |
| hot | 3000 | 60 | 318.0 | 896.0 | 418.8 | 609 | 132 | 10 | 0 | 2,391.2 | 24,000 |
| uniform | 4500 | 60 | 373.8 | 15,892.5 | 619.5 | 574 | 225 | 105 | 175 | 4,291.2 | 35,999 |
| hot | 4500 | 60 | 225,443.8 | 263,979.0 | 234,618.9 | 9,113 | 5,643 | 1,021 | 5,211 | 76,007.9 | 36,000 |

In the [rate sweep](results/docker-stall-sweep.json), 2,877 of 2,958 late uniform GETs at 1,000/s were already late when sent. At 4,500/s the first uniform GET was sent 3.756 ms late. The longest round trip in that pass was a SET taking 21.315 ms. Its server trace spent 7.830 ms in the data interval and 3.356 and 9.523 ms in the two flush intervals. These times include scheduling delays. For hot traffic at 4,500/s the busiest connection's backlog began with a SET that waited 89.193 ms in the server queue. The largest gap between socket polls reached 76 ms. All 36,000 requests still finished within the window.

### Client scheduling comparison

| Mix | Rate | Spin µs | GET P99 | P99.9 | SET P99 | Late GETs | Dispatch ≥250 | Server ≥250 | Blocked | Max gap | In window |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | 1000 | 60 | 1,957.9 | 2,932.7 | 2,025.5 | 2,602 | 2,473 | 9 | 0 | 808.4 | 8,000 |
| uniform | 1000 | 300 | 5,611.5 | 17,629.2 | 8,618.0 | 1,514 | 1,164 | 58 | 12 | 8,093.7 | 8,000 |
| uniform | 1000 | 300 | 745.5 | 8,912.9 | 2,082.8 | 512 | 220 | 25 | 0 | 7,638.7 | 8,000 |
| uniform | 1000 | 60 | 794.6 | 846.8 | 871.4 | 6,355 | 2,012 | 2 | 0 | 1,921.6 | 8,000 |
| uniform | 4500 | 60 | 266.2 | 4,948.0 | 416.8 | 399 | 90 | 39 | 57 | 3,354.4 | 36,000 |
| uniform | 4500 | 300 | 170,655.7 | 211,550.2 | 188,743.7 | 2,216 | 1,938 | 539 | 2,216 | 50,878.5 | 36,000 |
| uniform | 4500 | 300 | 215.3 | 2,678.8 | 464.9 | 230 | 73 | 32 | 17 | 1,050.2 | 36,000 |
| uniform | 4500 | 60 | 245.0 | 349.2 | 343.6 | 252 | 2 | 2 | 0 | <250 | 36,000 |

The [reversed comparison](results/docker-stall-pacing.json) changed only the client's requested wake time. At 4,500/s a 300 µs lead produced both the fastest and the slowest P99. In the slow pass, the first operation to block the next one was a GET with 4.960 ms RTT, of which the server measured 529 µs. A later SET spent 159 ms waiting to start. Waking earlier did not give a repeatable improvement. Keep the 60 µs default. The results motivate a separate test of yielding the reactor when reads would block socket service. They cannot establish why the earlier two-VM trial stalled.

### Reproduce

Use the [SPDK container](../ci/Dockerfile) with eight or more available virtual CPUs. The script runs entirely on a new RAM target. It needs no physical storage access or external network. Use a fresh output directory per invocation.

```sh
docker build --target spdk -t towerdb-spdk - < ci/Dockerfile
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh sweep
python3 -B ci/stall_report.py "$out"/{uniform,hot}-1000 "$out"/{uniform,hot}-3000 "$out"/{uniform,hot}-4500
```

Replace `sweep` with `pacing` for the second experiment. Analyze the subdirectories in run order using `"$out"/1000-{base-1,early-1,early-2,base-2} "$out"/4500-{base-1,early-1,early-2,base-2}` in Bash. Add `--json` to export compact summaries. The first blocked operation in schedule order and the first SET to block a successor are reported separately. To find the onset of the largest backlog, the analyzer starts at the greatest wait for a preceding reply and walks backward on that connection until reaching a request whose predecessor had finished in time. The resulting operation need not be the longest round trip.
