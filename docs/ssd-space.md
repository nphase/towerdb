# Does running the cleaner explain the SSD stalls?

Use the same two hosts, same 58,000 mixed records, same arrival order, same client and owner placement and same durable settings as the [virtual PCIe recovery test](remote-ssd.md). The first comparison uses native TLS and 20 persistent connections. The only configured difference within a pair is the number of pages in each of four rings. Each trial starts in its own zero-checked region. The physical block addresses necessarily differ.

## What changes

A 512 MiB region has 32,768 pages per owner. With a 93% trigger the cleaner starts at 30,468 pages. Preload takes 28,871, 29,539, 28,992 and 28,614 pages. Each owner must reclaim space during the minute.

A 2 GiB region has 131,072 pages per owner and starts cleaning at 121,891 pages. The [arrival replay](../ci/pcie_space.py) charges one, two or three pages per SET and an additional page for every expiring SET. Even without packing, the maximum foreground use through the minute is 103,515, 105,432, 102,599 and 101,564 pages. This leaves enough space to avoid any cleaning. Check the actual per-owner cleaner commits, retired and relocated pages, reads and writes in both geometries. Keep the same in-memory key limit.

Run one minute on the smaller and then the larger region with instrumentation disabled. Run 16 seconds on the larger and then the smaller region with tracing. Repeat these four configurations in reverse. Each short traced trial has 256,000 commands, below the regular recorder's 262,144-command limit. Compare durations only within matched pairs. Include the startup period and all completions after scheduled end. After a forced stop, reclaim the controller and verify all values and expected expirations just as in the original experiment.

## How to read the measurements

- The scheduled GET latency includes both dispatch delay and round trip. A connection cannot send its next command until the preceding reply is verified. For each exchange, sum the time it overlaps **all** later GETs already due on that connection. Count waiting for an earlier GET, waiting for a SET and remaining gaps separately. A stall can delay multiple future requests, so cumulative waiting time can exceed wall time.
- Match the server record to the client by connection and sequence. Recompute the operation, key owner, client p99 and total blocked time. Measure durations on each host independently. Server time runs from admission through sending the reply. The residual includes time before admission and after the server sends, including network and client work. It can be negative when the peer finishes receiving before the local send returns. Keep these observations. Each column has its own percentile.
- The owner recorder counts reads, writes and flushes in whole server-clock seconds between the first admission and last send. I/O duration runs from submission to observed completion. A long polling gap can delay completion detection. These are guest observations and cannot establish physical media latency. Per-command stages can include concurrent work. Multiple SETs can share one publication.
- Client MiB counts the keys and values of accepted SETs including preload. The numerator of the write ratio is TowerDB's cumulative 4 KiB page count through the final server snapshot, including publication and reclamation. It measures engine writes, without estimating physical NAND wear. Peak backlog is sampled at second boundaries. Rebind and reopen are separate intervals.

## Reproduce

Use the [dedicated disposable PCIe procedure](remote-ssd.md#procedure), including the external reset hook. Replace the suite option with `--pcie-space` on both hosts and use a fresh output directory. Reserve the range from 8 GiB up to 24 GiB on namespace 1 exclusively for the eight trials. Each reservation spans 2 GiB. Narrow trials use its first 512 MiB. The selector still checks all pages it will use and refuses to initialize a nonzero region. The server and offline tool use explicit test-only builds. The standard binaries have no test-region addressing.

From the build directory, after all trials have verified, run the following with the same ROOT and OUT as the server.

```bash
python3 -B "$ROOT/ci/wire_report.py" --pcie-space --separate-kernels --collect "$OUT" > space.jsonl
python3 -B "$ROOT/ci/wire_report.py" --pcie-space --separate-kernels --results space.jsonl
python3 -B "$ROOT/ci/pcie_trace.py" space.jsonl --collect "$OUT" > traces.jsonl
python3 -B "$ROOT/ci/pcie_trace.py" space.jsonl --results traces.jsonl
```

## Matched results on virtual NVMe

On December 19, 2026 both orders showed the same effect. **With room to avoid cleaning, scheduled GET p99 fell by about two thirds.** The one-minute controls with no cleaner activity reached 666 and 674 µs, versus 1,972 and 2,044 µs with cleaning. The large region still missed 250 µs in all 120 seconds. For 775,557 and 774,199 of the 816,000 GETs per run, the round trip alone consumed at least 250 µs while dispatch was below budget. Even instantaneous dispatch would leave most reads late.

The larger log also had a cost. Reopen took 6.75 seconds in both one-minute controls versus 1.04 seconds on the smaller log. Engine bytes per client byte fell from 5.87–5.88 to 2.77. A larger ring postpones cleaning. These short runs give no evidence that the gain survives a full wrap of that ring.

The [eight measurements](results/gce-cycle-pcie-space.jsonl) cover 4,864,000 scheduled operations, 729,600 durable SETs, zero refusals and 464,000 key checks. The same two guests ran [fa115d5](https://github.com/nphase/towerdb/commit/fa115d5ff14b2d092b0abfa946fe0783420b607a) after the [guarded restart schedule](remote-ssd.md#guarded-restarts-on-eight-regions). In slot 9 the original verifier reopened the database, then failed in Python before comparing keys. A [verifier correction](https://github.com/nphase/towerdb/commit/3c0e535e141576491f8bf79dea634ae18ebfcce0) isolated the key lookup from the counter loop. The reset and reopen times for slot 9 are from the **retry** on the unchanged region. The timed client data are from the original pass. No trial reinitialized an occupied region.

The first accounting report rejected the controls because it required each foreground SET to occupy separate rounded pages. The [group append path](../src/engine.cpp) can share the last page with the next record. The [revised check](../ci/cycle_ledger.py) allows at most one saved rounding boundary per joined SET and separately charges every reported relocation page. The ratio uses the original page counter. Both hosts used the same scheduled SET versions across matching durations. Run `python3 -B ci/wire_report.py --pcie-space --separate-kernels --results docs/results/gce-cycle-pcie-space.jsonl` to regenerate these tables.

| Slot | Region MiB | Sockets | Trace | Seconds | GET p99 µs | Dispatch p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Missed seconds | Refused |
|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 9 | 512 | 20 | no | 60 | 1,972.2 | 1,525.8 | 677.9 | 3,641.3 | 783,604 | 60 | 0 |
| 10 | 2048 | 20 | no | 60 | 665.6 | 46.5 | 533.5 | 2,723.8 | 782,762 | 60 | 0 |
| 11 | 2048 | 20 | yes | 16 | 844.8 | 365.6 | 559.1 | 2,977.8 | 213,540 | 16 | 0 |
| 12 | 512 | 20 | yes | 16 | 2,248.7 | 1,787.9 | 771.1 | 3,842.0 | 213,843 | 16 | 0 |
| 13 | 512 | 20 | yes | 16 | 2,232.3 | 1,765.4 | 755.7 | 3,870.7 | 213,609 | 16 | 0 |
| 14 | 2048 | 20 | yes | 16 | 650.2 | 34.2 | 537.6 | 2,633.7 | 213,609 | 16 | 0 |
| 15 | 2048 | 20 | no | 60 | 673.8 | 71.7 | 523.3 | 2,760.7 | 781,759 | 60 | 0 |
| 16 | 512 | 20 | no | 60 | 2,043.9 | 1,593.3 | 683.0 | 3,711.0 | 782,360 | 60 | 0 |

| Slot | TLS | New/s | Client MiB | Engine MiB written | Write ratio | Cleaner commits | Peak backlog | Drain ms | Rebind ms | Reopen ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 9 | Inline | 0 | 876.35 | 5,150.27 | 5.88 | 102,491 | 30 | 0.315 | 273.3 | 1,037.3 |
| 10 | Inline | 0 | 876.35 | 2,428.27 | 2.77 | 0 | 17 | 0.249 | 278.5 | 6,753.4 |
| 11 | Inline | 0 | 417.52 | 1,144.43 | 2.74 | 0 | 20 | 0.261 | 278.7 | 2,435.7 |
| 12 | Inline | 0 | 417.52 | 1,978.89 | 4.74 | 30,672 | 17 | 0.279 | 273.2 | 1,034.0 |
| 13 | Inline | 0 | 417.52 | 1,980.52 | 4.74 | 30,705 | 15 | 0.305 | 276.9 | 1,035.1 |
| 14 | Inline | 0 | 417.52 | 1,145.26 | 2.74 | 0 | 14 | 0.237 | 277.3 | 2,535.9 |
| 15 | Inline | 0 | 876.35 | 2,427.95 | 2.77 | 0 | 16 | 0.240 | 266.9 | 6,753.9 |
| 16 | Inline | 0 | 876.35 | 5,147.65 | 5.87 | 102,430 | 20 | 0.275 | 277.4 | 1,035.5 |

## Where the delay accumulated

The [four trace summaries](results/gce-pcie-traces.jsonl) matched 1,024,000 exchanges on the two guests. The [initial summaries](https://github.com/nphase/towerdb/blob/691a8051bf991bb4db9baff888bfaaa3a5d73eff/docs/results/gce-pcie-traces.jsonl) had identical SHA-256 digests on the server and when reconstructed locally. Replaying the same raw traces locally added the two classifications below and reproduced every original field. The repository retains the summaries and input digests. The machine-local timestamps and raw binary recordings stay out of the repository.

- With cleaning active, **13,590 of 16,697 GETs taking at least 1 ms** spent at least half that time waiting for earlier replies. Earlier SET exchanges accounted for 74.3–74.8% of blocked GET time despite being 15% of requests. With more space, the total wait fell to 2.26–2.77 seconds from 11.94–12.23 seconds over the same 16-second schedule.
- Of **2,958 GET round trips** taking at least 1 ms with cleaning, 2,769 spent at least half of the round trip queued at the storage owner. Only 43 spent at least half in the data read. For SETs the corresponding owner queue count was 11,812 of 19,777. The queue interval can include other work on that owner.
- SET descriptor publication reached 2.44–2.47 ms at p99 with cleaning and 1.42–1.98 ms without it. Neither flush reached 31 µs at p99. The [stage boundaries](../src/reactor.hpp) include submitting the following step. During the measured whole seconds with cleaning, 35,065 storage commands took at least 250 µs and none included a polling gap that long. These measurements do not separate virtual device service from the hypervisor.
- No single slow operation in these shorter captures explains the seven earlier bursts. The traces show why regularly occurring SET delays can affect subsequent GETs. They also show a separate round-trip cost. A change to admission or connection count should be evaluated on both.

The second table classifies each earlier SET by whichever of two stages occupied more than half of its round trip. All durations shown there are cumulative waits by subsequent GETs. In the two runs with cleaning, **68.4–68.9% of the time behind SETs** overlapped SETs dominated by the owner queue and 24.8–25.4% overlapped SETs dominated by descriptor publication. These are associations with whole exchanges. The two clocks cannot establish the overlap of a specific remote stage with a client's wait. The remaining category includes ties and any negative residuals.

The third table partitions GET round trips reaching 250 µs. A request falls in the final column if neither component alone reached that limit. This happened for **95.3–95.9% of late round trips without cleaning**, and 90.9–91.6% with cleaning. Outside time includes client polling, reply validation, the network and work before admission. Treating all of it as network latency would overstate the case for changing the TCP stack.

Use `python3 -B ci/pcie_trace.py docs/results/gce-cycle-pcie-space.jsonl --results docs/results/gce-pcie-traces.jsonl` to regenerate the tables. The fourth table shows p99 of each interval independently.

| Slot | GETs ≥1 ms | Majority blocked | Wait behind GET s | Wait behind SET s | Wait between requests s |
|---:|---:|---:|---:|---:|---:|
| 11 | 1,861 | 1,726 | 0.574 | 2.186 | 0.013 |
| 12 | 8,505 | 6,942 | 3.013 | 9.146 | 0.074 |
| 13 | 8,192 | 6,648 | 3.008 | 8.867 | 0.061 |
| 14 | 1,284 | 1,200 | 0.460 | 1.780 | 0.017 |

| Slot | Queue > half of SET RTT (s) | Descriptor > half of SET RTT (s) | Other SETs (s) |
|---:|---:|---:|---:|
| 11 | 0.968 | 1.111 | 0.107 |
| 12 | 6.255 | 2.325 | 0.566 |
| 13 | 6.111 | 2.199 | 0.557 |
| 14 | 0.663 | 0.690 | 0.426 |

| Slot | GET RTT ≥250 µs | Server alone | Outside alone | Both | Only combined |
|---:|---:|---:|---:|---:|---:|
| 11 | 213,450 | 7,246 | 2,680 | 145 | 203,379 |
| 12 | 213,599 | 15,466 | 3,559 | 353 | 194,221 |
| 13 | 213,306 | 14,990 | 2,699 | 233 | 195,384 |
| 14 | 213,514 | 6,747 | 1,855 | 101 | 204,811 |

| Slot | Op | RTT µs | Server µs | Owner queue µs | Probe µs | Data µs | Flush µs | Descriptor µs | Final flush µs | Outside µs |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 11 | GET | 559.1 | 366.6 | 176.1 | 0.0 | 217.9 | 0.0 | 0.0 | 0.0 | 259.3 |
| 11 | SET | 2,973.7 | 2,789.4 | 1,493.0 | 223.0 | 162.8 | 27.8 | 1,976.3 | 24.4 | 258.8 |
| 12 | GET | 771.1 | 555.0 | 333.8 | 0.0 | 241.4 | 0.0 | 0.0 | 0.0 | 278.0 |
| 12 | SET | 3,821.6 | 3,629.1 | 2,846.7 | 238.8 | 238.8 | 30.3 | 2,469.9 | 27.7 | 274.4 |
| 13 | GET | 755.7 | 555.0 | 344.1 | 0.0 | 234.0 | 0.0 | 0.0 | 0.0 | 265.7 |
| 13 | SET | 3,850.2 | 3,661.8 | 2,891.8 | 235.5 | 227.1 | 29.0 | 2,437.1 | 26.4 | 262.7 |
| 14 | GET | 537.6 | 349.2 | 173.1 | 0.0 | 211.2 | 0.0 | 0.0 | 0.0 | 246.8 |
| 14 | SET | 2,609.2 | 2,433.0 | 1,060.9 | 215.8 | 152.8 | 29.7 | 1,423.4 | 26.7 | 249.6 |

| Slot | Seconds | Reads | Writes | Flushes | ≥250 µs | With poll gap ≥250 µs | ≥5 ms | Owner phases ≥5 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 11 | 15 | 238,402 | 75,667 | 75,225 | 1,796 | 0 | 0 | 0 |
| 12 | 15 | 359,297 | 132,092 | 129,762 | 18,434 | 0 | 1 | 0 |
| 13 | 15 | 358,676 | 131,963 | 129,724 | 16,631 | 0 | 0 | 0 |
| 14 | 15 | 238,161 | 75,853 | 75,514 | 1,152 | 1 | 0 | 0 |

## Separating reply waits from service time

The [original 47 ms result](remote-ssd.md#what-caused-the-47-ms-tail) makes queueing on an individual connection a plausible cause of long scheduled latencies. The next comparison varies the number of sockets on both region sizes. Keep the 20 logical arrival streams. Run the existing [client connection experiment](socket-count.md) over private mutual TLS with two polling threads. The 60-socket client assigns each key to a fixed connection by key ID modulo 60. All operations on a key remain ordered. Check every socket's GET and SET counts against the scheduled key IDs and compare the final versions. More sockets also change concurrency, owner assignment for incoming connections and client polling work.

For this comparison only, use `--pcie-sockets` in the [two-host procedure](remote-ssd.md#procedure), including collection and reporting. Use a fresh directory and reserve 24 GiB through 40 GiB exclusively on the same disposable namespace. These eight trials use the streaming reporter for both socket counts. Each lasts a minute without new sessions, tracing or value caching. Run 20 then 60 on 512 MiB, 60 then 20 on 2 GiB and then reverse all four. Keep misses, refusals and worst seconds. Compare the scheduled end-to-end tail, the round trip, and the total GET delay from previous replies separately. A backlog can include many future requests waiting behind one late exchange.

## A full minute of request timing

The [seven bursts](remote-ssd.md#what-caused-the-47-ms-tail) occurred in one minute. A 16-second trace could miss most of them. Use a single 60-second pass of the 512 MiB configuration with 20 persistent connections and inline TLS. Record all 960,000 request pairs. This run measures an instrumented system. Compare with the uninstrumented trials separately.

Only the Linux test targets `towerd_scratch` and `latency_scratch` accept this many paired samples. The server requires its sealed, preallocated recording file. Build the first target on the server and the second on the client. Use `--pcie-minute` in the [two-host procedure](remote-ssd.md#procedure), including collection and reporting. Reserve a fresh 512 MiB region starting at 40 GiB. Keep the same reset and verification hook. Allow at least 2 GiB of extra memory for offline analysis and keep the raw files private.

For each scheduled second, identify the single exchange that overlapped the most waiting time across later GETs on that connection. A later GET can wait behind several exchanges. Sum only its actual overlap with each one. The verifier checks the operation, owner and wait against an independent pass through arrivals. The final table retains the eight largest examples from different seconds. Times on the server are relative intervals. The wait column adds simultaneous waits and can exceed the duration of a request.

```bash
python3 -B "$ROOT/ci/pcie_trace.py" --pcie-minute minute.jsonl --collect "$OUT" > peaks.jsonl
python3 -B "$ROOT/ci/pcie_trace.py" --pcie-minute minute.jsonl --results peaks.jsonl
```
