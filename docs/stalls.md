# Finding the first slow request

A client can finish all requests by the end of a run after falling hundreds of milliseconds behind. To see where each delay starts, the [latency client](../tools/latency.cpp) and [reactor](../src/reactor.hpp) can record the same individual requests. This diagnostic is off by default. It records no keys, payloads, credentials or addresses.

The [same-host measurements](#timing-both-sides-of-the-reactor) split local GET delays into four intervals. See the [subsequent two-host run](network.md#two-host-replay-with-paired-traces) for the actual client, proxy, virtual PCIe and publication measurements.

For multiple pinned owners use the [multicore trace](routes.md). It distinguishes queued socket transfers from storage service time.

## How to read a trace

Pass `--trace-requests` to both `towerd --reactor` and `latency` (before any other client option). Each timed connection reserves a unique number with `TOWER.TRACE n` after authentication. Only an explicitly tracing reactor accepts this command. Connections 1 through 64 each have a sequence starting at zero. Preload uses an unmarked connection. Use a fresh process for each trial, one outstanding request per connection, and at most 65,536 timed operations. The client also accepts `--spin-us N` between the trace option and any auth options. It asks to wake that many microseconds before the deadline and busy waits the remainder. The default is 60 µs.

The [bounded log](../src/request_trace.hpp) allocates request, poll gap and [maintenance interval](pressure.md) storage at startup. Each has a separate limit of 65,536 entries. The server writes to stdout after graceful shutdown, the client after verifying all replies. Redirect each to a separate file. A lost connection, missing timestamp, duplicate request, overflow or inconsistent total invalidates the comparison. The [analyzer](../ci/stall_report.py) joins the two logs by connection and sequence. No subtraction across machines is required.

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

## Yielding between read batches

**Keep the current policy as the default.** The experimental `--yield-reads` setting improved the two cleaning passes but gave inconsistent results with uniform traffic. It can trade a wait in the reactor for a longer wait in the command queue. The largest queue on the two untraced uniform passes rose from 4 and 6 commands to 15 and 15.

The [reactor](../src/reactor.hpp) can normally wait for a read slot or finish earlier reads before issuing a write. With `--yield-reads`, an ineligible command joins the existing bounded FIFO. The reactor services sockets between completion polls. It stops admitting new reads ahead of the queue once the active publication finishes. At most one read depth's worth of submissions can be outstanding or complete before the batch must drain. Newly arriving work cannot continually reuse the same slot while an older read waits. When maintenance is due it takes priority after the outstanding work completes. The policy requires `--reactor --overlap-reads`. Both barriers and the dependency filter remain in force. Reaching the admission limit still returns BUSY.

The [deterministic test](../tests/reactor.cpp) completes the newest read first. Without a batch limit, refilling its slot could indefinitely delay the oldest read on this simulated device. The test checks a full queue of read slots, old and new values around a SET, two maintenance ticks, sustained unrelated reads and recovery. A separate 10,000-operation run compares replies with a version history across bank reuse. This policy bounds admissions. It cannot force a device to complete a stuck operation.

### Forward and reverse trials

The [results](results/docker-yield.jsonl) cover 20 fresh SPDK RAM targets and 720,000 verified operations. All trials used the same placement and workload as the rate sweep at 4,500/s. Plain runs had tracing off. Traced runs measured gaps at least 250 µs long. Clean used uniform traffic on a smaller 192 MiB target. Each clean run switched banks twice. The 512 MiB runs had no checkpoints. The CPU column measures server process time divided by wall time over preload and execution, including the trace client's final output. Deferred counts commands delayed specifically by the new admission rule. P99.9 is for GET. All timings are µs.

| Workload | Mode | GET P99 | P99.9 | SET P99 | Ops/s | vCPU | Deferred | Queue peak | Max gap |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | base-1 | 269.3 | 725.0 | 458.8 | 4,500.000 | 0.285 | 0 | 4 | — |
| uniform | yield-1 | 1,042.4 | 6,791.2 | 1,808.4 | 4,499.750 | 0.291 | 231 | 15 | — |
| uniform | yield-2 | 281.6 | 2,338.8 | 474.6 | 4,500.000 | 0.289 | 63 | 15 | — |
| uniform | base-2 | 329.7 | 5,546.0 | 573.4 | 4,500.000 | 0.281 | 0 | 6 | — |
| hot | base-1 | 24,150.0 | 65,077.2 | 31,096.8 | 4,500.000 | 0.232 | 0 | 15 | — |
| hot | yield-1 | 19,431.4 | 55,377.9 | 20,578.3 | 4,500.000 | 0.209 | 301 | 15 | — |
| hot | yield-2 | 242.2 | 4,562.9 | 338.4 | 4,500.000 | 0.166 | 46 | 15 | — |
| hot | base-2 | 3,039.2 | 22,085.6 | 5,054.5 | 4,499.750 | 0.208 | 0 | 8 | — |
| uniform traced | base-1 | 229.9 | 820.2 | 310.8 | 4,499.875 | 0.221 | 0 | 2 | 1,685.7 |
| uniform traced | yield-1 | 297.5 | 3,883.0 | 426.5 | 4,500.000 | 0.200 | 106 | 13 | 2,733.8 |
| uniform traced | yield-2 | 230.1 | 413.7 | 321.0 | 4,500.000 | 0.205 | 19 | 9 | 843.5 |
| uniform traced | base-2 | 240.4 | 983.0 | 349.7 | 4,500.000 | 0.201 | 0 | 3 | 1,204.8 |
| hot traced | base-1 | 214.5 | 847.9 | 297.0 | 4,500.000 | 0.159 | 0 | 2 | 356.0 |
| hot traced | yield-1 | 229.9 | 652.3 | 310.8 | 4,500.000 | 0.155 | 21 | 11 | 581.5 |
| hot traced | yield-2 | 1,599.5 | 22,183.9 | 6,840.3 | 4,500.000 | 0.174 | 115 | 15 | 6,218.0 |
| hot traced | base-2 | 466.4 | 4,300.8 | 848.9 | 4,500.000 | 0.183 | 0 | 5 | 2,872.4 |
| clean | base-1 | 612.4 | 5,505.0 | 911.4 | 4,500.000 | 0.240 | 0 | 7 | — |
| clean | yield-1 | 228.6 | 297.5 | 359.9 | 4,500.000 | 0.215 | 37 | 2 | — |
| clean | yield-2 | 299.5 | 4,050.9 | 466.4 | 4,500.000 | 0.221 | 97 | 11 | — |
| clean | base-2 | 29,196.3 | 74,842.1 | 37,158.9 | 4,500.000 | 0.264 | 0 | 14 | — |

Rerun the container command above with `fairness` and `cleaning` in separate fresh output directories. Run `python3 -B ci/yield_report.py "$fairness" "$cleaning"` to [check all passes](../ci/yield_report.py). The report requires verified counts, no rejections, both checkpoint completions on the smaller device and no full-slot spin waits with yielding enabled. Compare with larger devices and longer runs before drawing a conclusion about steady-state cleaning.

## Separating proxy and TLS costs

**The local control showed extra CPU consumption for TLS, with substantial variability in latency even on direct TCP.** The untraced HAProxy process used 0.135–0.142 vCPU forwarding plaintext over loopback and 0.174–0.201 vCPU terminating mutual TLS. All 12 proxy passes reported zero connections queued for the backend and zero backend connection or response errors. This counter measures pending connections. It cannot rule out delays moving data through established sockets.

The [trial](../ci/proxy_trial.py) keeps AUTH enabled for all three routes. Direct uses the TowerDB listener. Proxy adds HAProxy with a plaintext listener restricted to the isolated container's loopback interface. TLS uses the [deployment configuration](../deploy/haproxy.cfg) with disposable certificates. Each pass uses a fresh RAM-backed SPDK namespace and the same 4,500/s workload as the rate sweep. HAProxy 2.8 runs on CPU 4. Each distribution runs in forward and reverse order followed by one traced pass per route. All 648,000 operations completed with checked replies and zero rejections.

Client percentiles below are µs from scheduled arrival. CPU is average vCPUs during the client process including preload. In window counts verified operations within the eight-second schedule. Max queued comes from the HAProxy backend qmax counter over its lifetime.

| Workload | Route | GET P99 | P99.9 | SET P99 | In window | Server CPU | Proxy CPU | Max queued |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| uniform | direct 1 | 359.4 | 477.7 | 426.5 | 36,000 | 0.210 | 0.000 | — |
| uniform | proxy 1 | 316.9 | 557.1 | 390.7 | 35,999 | 0.197 | 0.137 | 0 |
| uniform | tls 1 | 9,322.5 | 37,027.8 | 13,090.8 | 35,999 | 0.238 | 0.186 | 0 |
| uniform | tls 2 | 366.6 | 1,435.6 | 434.7 | 36,000 | 0.202 | 0.174 | 0 |
| uniform | proxy 2 | 1,910.8 | 14,975.0 | 3,493.9 | 35,999 | 0.214 | 0.142 | 0 |
| uniform | direct 2 | 369.2 | 921.6 | 430.6 | 36,000 | 0.203 | 0.000 | — |
| uniform traced | direct 1 | 34,668.5 | 75,104.3 | 45,613.1 | 35,999 | 0.277 | 0.000 | — |
| uniform traced | proxy 1 | 816.1 | 16,564.2 | 1,343.5 | 36,000 | 0.214 | 0.137 | 0 |
| uniform traced | tls 1 | 36,831.2 | 84,279.3 | 25,198.6 | 35,999 | 0.215 | 0.182 | 0 |
| hot | direct 1 | 330.2 | 573.4 | 407.0 | 35,999 | 0.161 | 0.000 | — |
| hot | proxy 1 | 434.2 | 12,550.1 | 577.5 | 35,998 | 0.166 | 0.139 | 0 |
| hot | tls 1 | 1,452.0 | 5,070.8 | 1,800.2 | 36,000 | 0.201 | 0.201 | 0 |
| hot | tls 2 | 311.8 | 817.2 | 422.4 | 36,000 | 0.170 | 0.178 | 0 |
| hot | proxy 2 | 302.6 | 13,402.1 | 410.6 | 35,999 | 0.163 | 0.135 | 0 |
| hot | direct 2 | 223.0 | 1,124.4 | 320.0 | 36,000 | 0.162 | 0.000 | — |
| hot traced | direct 1 | 232.7 | 1,304.6 | 368.6 | 36,000 | 0.173 | 0.000 | — |
| hot traced | proxy 1 | 280.6 | 3,543.0 | 450.6 | 35,999 | 0.171 | 0.137 | 0 |
| hot traced | tls 1 | 289.3 | 2,170.9 | 389.1 | 36,000 | 0.161 | 0.167 | 0 |

The [paired measurements](results/docker-proxy.jsonl) show different starts to the longest backlogs. On direct uniform traffic, the first blocking GET on that connection took 5.231 ms round trip with 5.058 ms between read submission and observed completion. On uniform TLS, the initial GET was dispatched 3.510 ms late and took another 11.530 ms round trip. The server measured 1.624 ms from admission through send. Time outside those boundaries can include both hosts' scheduling, network buffers and proxy work. The direct and TLS examples show why aggregate percentiles cannot locate the first delay.

The untraced uniform TLS result changed from 9.323 ms to 367 µs when repeating the same route. No route met 250 µs consistently. Keep mutual TLS and measure both hosts during the next [remote run](network.md#two-host-spdk-comparison). This control cannot explain the earlier multi-second backlog or establish that a different TCP stack would help.

Run inside the isolated SPDK container as described under [reproduction](#reproduce). The image needs HAProxy, redis-py and OpenSSL. The test only initializes its own new loopback RAM namespace.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh transport
python3 -B ci/proxy_report.py "$out"
python3 -B ci/proxy_report.py docs/results/docker-proxy.jsonl
```

## Sharing publication between queued SETs

**Keep individual publication as the default.** The [two-host traces](network.md#where-the-delays-began) suggested reducing the number of descriptor writes while several clients wait. The [grouping option](server.md#grouping-queued-sets) saved 423 publications across 68,390 timed SETs with grouping enabled, about 0.62%. Large stalls occurred with both policies and client P99 did not improve consistently.

The [reactor](../src/reactor.hpp) never starts a timer for a group. It can apply up to seven more consecutive, already queued unconditional SETs to the same pending commit. It tracks all affected keys, submits the staged extents in order and releases all successful replies only after the second flush. A request at capacity stays at the head of the queue for normal processing. This policy can only help when multiple writes are already waiting. Most SETs in these runs reached the engine individually.

These are untraced local ARM64 Docker runs on fresh 704 MiB SPDK NVMe/TCP RAM namespaces with the same 16 clients, 8 KiB values, 4 MiB cache, 85/15 mix and eight-second schedule as the [rate sweep](#rate-sweep). The first and last run of each group used single publication. The middle two allowed eight SETs per commit. Groups counts only publications with multiple commands. Saved commits counts additional SETs in those groups. Each pass checked 4,096 preloaded keys and all timed replies, with 912,000 timed responses in total. Every run had zero rejections and zero bank switches. Times are µs from scheduled arrival. [All passes](results/docker-groups.jsonl)

| Mix | Ops/s | Policy | GET P99 | P99.9 | SET P99 | In window | Groups | Saved commits | Largest |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| uniform | 4,500 | single-1 | 423.4 | 2,375.7 | 599.0 | 35,999 | 0 | 0 | — |
| uniform | 4,500 | eight-1 | 233.0 | 539.6 | 321.0 | 36,000 | 1 | 1 | 2 |
| uniform | 4,500 | eight-2 | 26,935.3 | 64,749.6 | 40,042.5 | 35,999 | 47 | 126 | 8 |
| uniform | 4,500 | single-2 | 319.0 | 1,800.2 | 498.2 | 36,000 | 0 | 0 | — |
| uniform | 12,000 | single-1 | 222.2 | 1,243.1 | 431.1 | 96,000 | 0 | 0 | — |
| uniform | 12,000 | eight-1 | 164.1 | 1,212.4 | 276.0 | 95,998 | 12 | 15 | 4 |
| uniform | 12,000 | eight-2 | 241.2 | 2,445.3 | 392.7 | 96,000 | 25 | 37 | 5 |
| uniform | 12,000 | single-2 | 249,036.8 | 276,299.8 | 254,541.8 | 95,999 | 0 | 0 | — |
| hot | 12,000 | single-1 | 238,551.0 | 278,396.9 | 241,958.9 | 96,000 | 0 | 0 | — |
| hot | 12,000 | eight-1 | 736.3 | 3,252.2 | 1,402.9 | 96,000 | 95 | 148 | 6 |
| hot | 12,000 | eight-2 | 1,095.7 | 5,873.7 | 1,398.8 | 96,000 | 48 | 96 | 8 |
| hot | 12,000 | single-2 | 131.3 | 354.8 | 228.1 | 96,000 | 0 | 0 | — |

The 12,000/s hot single runs ranged from 131 µs to 239 ms GET P99. In the slow run, dispatch P99 was 237.8 ms and RTT P99 was 836 µs. All 96,000 operations still finished by the end of that window. The count alone conceals a large temporary backlog. The two grouped runs sat between these extremes. Only one grouped uniform pass at 4,500/s met the 250 µs target. These runs cannot establish the impact on a physical controller or the earlier remote stall.

[Crash tests](../tests/crash.cpp) check 54 combinations of torn writes and interruption points across two 8 KiB SETs from separate clients. Recovery must expose the entire old or new pair before acknowledgment and the new pair after acknowledgment. Neither client nor a dependent reader may receive an early reply. [Reactor tests](../tests/reactor.cpp) cover the group bound, repeated keys, conditionals, a capacity error, disconnects, target reuse and completion timestamps. The [delayed SPDK socket test](../tests/nvme_delay.py) queues three SETs behind a prior publication and checks dependent reads, pipelining, reply timing and recovery.

To reproduce, use the [SPDK container](#reproduce) and a fresh output directory. The grouping comparison reserves 1,536 MiB for the RAM target process.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh group
python3 -B ci/group_report.py "$out"
python3 -B ci/group_report.py docs/results/docker-groups.jsonl
```

## Timing both sides of the reactor

The [local fixture](../ci/proxy_trial.py) runs the client, proxy and server in one Linux container with a common monotonic clock. For this fixture only, pass `--trace-loopback` to the client and `--trace-requests` to the server. The client checks that its destination is 127.0.0.1 and emits a single `LOOPBACK_START` timestamp after the run. A loopback address alone cannot establish a shared clock through a tunnel or across time namespaces. For separate hosts use [ordinary paired traces](network.md#two-host-replay-with-paired-traces).

The [report](../ci/stall_report.py) matches each request and checks that dispatch, admission, reply readiness and verification occur in that order. It splits each GET into four intervals.

1. Dispatch covers the scheduled arrival until the client starts its request. It includes time waiting for a previous reply on that connection.
2. Before admission covers client send, proxy forwarding if present, TCP, socket service and RESP parsing up to reactor admission.
3. In server covers admission through the final send return recorded by the server, capped at the client's verified reply.
4. After send covers any remaining time through proxy forwarding, client wakeup, reading and verification.

A client can verify a reply before the server thread records its return from `send`. In that case the last interval is zero. Overlap counts these cases separately across all GETs. Each request's intervals must sum to its scheduled latency. A late GET has exactly one classification in the second table. The first four count requests with just that interval at or above 250 µs. Multiple means two or more intervals reached the threshold. Combined means none did individually. The third table uses nearest-rank percentiles across all GETs. Its columns cannot be added to reproduce the client P99.

All passes use [the same isolated RAM-backed SPDK setup](#separating-proxy-and-tls-costs), durable writes, 16 connections, 8 KiB values and 4,500 requests/s over eight seconds. The three routes run first in forward order and then in reverse for each distribution. Every pass is traced. Times are µs and CPU is measured in vCPUs.

| Workload | Route | GET P99 | P99.9 | SET P99 | In window | Server CPU | Proxy CPU | Max queued |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| uniform traced | direct 1 | 5,939.2 | 18,808.8 | 9,486.3 | 36,000 | 0.435 | 0.000 | — |
| uniform traced | proxy 1 | 2,465.8 | 7,585.8 | 2,592.8 | 36,000 | 0.281 | 0.172 | 0 |
| uniform traced | tls 1 | 90,832.9 | 147,324.9 | 108,920.8 | 36,000 | 0.261 | 0.196 | 0 |
| uniform traced | tls 2 | 284.7 | 832.5 | 358.4 | 35,999 | 0.204 | 0.172 | 0 |
| uniform traced | proxy 2 | 303.6 | 852.0 | 415.2 | 36,000 | 0.213 | 0.140 | 0 |
| uniform traced | direct 2 | 241.7 | 1,052.7 | 332.8 | 36,000 | 0.212 | 0.000 | — |
| hot traced | direct 1 | 252.4 | 2,086.9 | 351.7 | 36,000 | 0.166 | 0.000 | — |
| hot traced | proxy 1 | 496.6 | 4,988.9 | 778.2 | 35,999 | 0.178 | 0.143 | 0 |
| hot traced | tls 1 | 433,586.2 | 520,093.7 | 444,596.2 | 35,998 | 0.397 | 0.304 | 0 |
| hot traced | tls 2 | 4,800.5 | 21,037.1 | 5,857.3 | 35,998 | 0.193 | 0.182 | 0 |
| hot traced | proxy 2 | 648.2 | 3,440.6 | 1,001.5 | 35,996 | 0.187 | 0.142 | 0 |
| hot traced | direct 2 | 53,870.6 | 103,678.0 | 77,594.6 | 36,000 | 0.257 | 0.000 | — |

| Mix | Route | Late GETs | Dispatch | Before admission | In server | After send | Multiple | Combined | Overlap |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | direct 1 | 13,319 | 1,954 | 656 | 377 | 720 | 3,051 | 6,561 | 47 |
| uniform | proxy 1 | 7,086 | 350 | 406 | 83 | 363 | 942 | 4,942 | 3 |
| uniform | tls 1 | 3,743 | 680 | 157 | 94 | 86 | 856 | 1,870 | 0 |
| uniform | tls 2 | 834 | 11 | 19 | 2 | 5 | 23 | 774 | 0 |
| uniform | proxy 2 | 964 | 28 | 20 | 9 | 9 | 8 | 890 | 0 |
| uniform | direct 2 | 258 | 33 | 19 | 10 | 1 | 12 | 183 | 22 |
| hot | direct 1 | 315 | 85 | 15 | 4 | 3 | 55 | 153 | 36 |
| hot | proxy 1 | 1,069 | 98 | 56 | 3 | 24 | 131 | 757 | 3 |
| hot | tls 1 | 11,821 | 3,643 | 664 | 90 | 294 | 4,917 | 2,213 | 1 |
| hot | tls 2 | 2,291 | 295 | 144 | 8 | 74 | 351 | 1,419 | 0 |
| hot | proxy 2 | 1,612 | 139 | 97 | 5 | 54 | 158 | 1,159 | 1 |
| hot | direct 2 | 3,260 | 1,358 | 154 | 42 | 68 | 732 | 906 | 85 |

| Mix | Route | Dispatch P99 | Before admission P99 | In server P99 | After send P99 |
|---|---|---:|---:|---:|---:|
| uniform | direct 1 | 3,961.8 | 920.8 | 721.4 | 1,169.0 |
| uniform | proxy 1 | 818.2 | 692.8 | 305.4 | 689.3 |
| uniform | tls 1 | 90,157.2 | 592.5 | 429.9 | 432.2 |
| uniform | tls 2 | 127.0 | 111.8 | 52.0 | 78.3 |
| uniform | proxy 2 | 139.4 | 107.4 | 66.0 | 75.0 |
| uniform | direct 2 | 152.4 | 61.9 | 62.8 | 31.8 |
| hot | direct 1 | 165.0 | 77.0 | 42.3 | 41.5 |
| hot | proxy 1 | 174.1 | 153.2 | 47.4 | 119.9 |
| hot | tls 1 | 431,333.9 | 4,218.3 | 2,511.8 | 2,337.1 |
| hot | tls 2 | 2,580.6 | 309.4 | 59.9 | 256.2 |
| hot | proxy 2 | 197.9 | 202.9 | 56.3 | 162.5 |
| hot | direct 2 | 52,065.3 | 759.3 | 199.9 | 442.8 |

### What the intervals show

All 432,000 replies verified. Of 367,668 GETs, 46,572 reached 250 µs. For **21,827 of those late GETs**, all four intervals were individually below budget. Another 11,236 exceeded or reached the threshold in multiple intervals. Just 727 had only the in-server interval reach 250 µs. The client verified 198 GETs before the server recorded its send return. In all, 431,990 responses finished within their scheduled windows. The [saved results](results/docker-loopback.jsonl) include the per-pass totals, the first blocking request in the largest backlog and its four intervals.

The first hot TLS pass had the worst tail. The GET that started the largest backlog on connection 12 was already 176.598 ms late at dispatch. Of its subsequent 85.031 ms round trip, 66.031 ms passed before admission, **6.334 µs** in the server and 18.994 ms after send. That GET required no device access. In contrast, the largest backlog in the second hot direct pass began with a SET spending 11.271 ms in the server, including both flushes.

These traces locate time in the local test. They cannot isolate proxy processing from scheduling or explain the [remote PING result](network.md#ping-and-cached-get-controls). P99 varied sharply between repeats, even on direct TCP. Retain all passes, separate CPU scheduling and proxy work on each host and repeat without tracing before changing the runtime or TCP stack.

### Reproduce the local timing comparison

Use the [SPDK container](#reproduce) with HAProxy and TLS support. No physical device or external network is involved.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh loopback
python3 -B ci/proxy_report.py --loopback "$out"
python3 -B ci/proxy_report.py --loopback docs/results/docker-loopback.jsonl
```
