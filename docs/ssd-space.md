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

## Connection count results

All [eight runs](results/gce-cycle-pcie-sockets.jsonl) used [f7c279b](https://github.com/nphase/towerdb/commit/f7c279b6c5f0e279fa2a3de40118144a4999ec96) on the same pair on December 19. The two orders matched on the direction of the change. With the smaller log, 60 sockets reduced scheduled GET p99 by **32–37%**. With the larger log the reduction was **16–19%**. At the same time, cumulative GET delay behind prior replies fell by **68–83%** across the four paired comparisons.

| Region | Sockets | Scheduled GET p99 µs | GET RTT p99 µs | 8 KiB GET p99 µs | Seconds meeting target |
|---|---:|---:|---:|---:|---:|
| 512 MiB | 20 | 2,011 / 2,007 | 654 / 669 | 2,044 / 2,046 | 0 of 120 |
| 512 MiB | 60 | 1,266 / 1,366 | 768 / 843 | 1,335 / 1,430 | 0 of 120 |
| 2 GiB | 20 | 650 / 658 | 527 / 515 | 669 / 698 | 0 of 120 |
| 2 GiB | 60 | 544 / 531 | 522 / 508 | 570 / 557 | 0 of 120 |

The 512 MiB comparison is particularly informative. **GET round-trip p99 rose** at 60 sockets in both orders. The improvement in scheduled p99 comes with a reduction in waiting before sending. On 20 sockets, second 11 in slot 17 reached 36.83 ms GET p99, 36.04 ms dispatch p99 and 1.43 ms round-trip p99. Its repeat's worst second reached 4.01 ms. Keep both trials. The 36.83 ms figure describes a single second within a 2.01 ms run. It does not reproduce the original 47.25 ms whole-minute p99.

Even the best 60-socket control had 778,309 of 816,000 GET round trips at or above 250 µs. A client with more connections can limit the impact of a slow request on later commands. It cannot deliver the target here on its own. Preserve 20 sockets as the baseline, and repeat both counts on physical storage through full log turnover before choosing pool sizes.

All scheduled commands completed, including 1,152,000 durable SETs, with no refusals. Eight forced restarts verified 464,000 key states. The first reporting attempt on the guest required an unrelated module used only by the local scaling test. The guest validated the saved measurements after deferring that import. A local regression test then caught a name collision with a test module. The shared counter check now lives in the request ledger. Both paths use the same check without importing the local scaling test into the remote fixture.

Regenerate the following tables with `python3 -B ci/wire_report.py --pcie-sockets --separate-kernels --results docs/results/gce-cycle-pcie-sockets.jsonl`. The counts after GET and SET use the immediately preceding command on the same connection. The earlier overlap calculations count every command that occupied the connection during a wait.

| Slot | Region MiB | Sockets | Trace | Seconds | GET p99 µs | Dispatch p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Missed seconds | Refused |
|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 17 | 512 | 20 | no | 60 | 2,011.1 | 1,579.0 | 654.3 | 3,678.2 | 783,823 | 60 | 0 |
| 18 | 512 | 60 | no | 60 | 1,265.7 | 238.8 | 768.0 | 3,608.6 | 783,874 | 60 | 0 |
| 19 | 2048 | 60 | no | 60 | 543.7 | 23.1 | 521.7 | 2,682.9 | 783,292 | 60 | 0 |
| 20 | 2048 | 20 | no | 60 | 650.2 | 46.9 | 527.4 | 2,707.5 | 783,527 | 60 | 0 |
| 21 | 2048 | 20 | no | 60 | 658.4 | 82.2 | 515.1 | 2,727.9 | 780,768 | 60 | 0 |
| 22 | 2048 | 60 | no | 60 | 531.5 | 21.2 | 507.9 | 2,678.8 | 779,419 | 60 | 0 |
| 23 | 512 | 60 | no | 60 | 1,366.0 | 374.3 | 842.8 | 3,706.9 | 782,766 | 60 | 0 |
| 24 | 512 | 20 | no | 60 | 2,007.0 | 1,550.3 | 668.7 | 3,657.7 | 784,370 | 60 | 0 |

| Slot | Sockets | Blocked GETs | Wait after GET | Wait after SET | Blocked s | Other dispatch s | 8 KiB GET p99 µs | Worst second p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 17 | 20 | 35,691 | 17,252 | 18,439 | 56.456 | 2.059 | 2,043.9 | 36.831 |
| 18 | 60 | 10,758 | 2,777 | 7,981 | 9.675 | 2.494 | 1,335.3 | 1.907 |
| 19 | 60 | 2,191 | 434 | 1,757 | 2.059 | 2.147 | 570.4 | 0.638 |
| 20 | 20 | 7,970 | 3,854 | 4,116 | 7.910 | 2.042 | 668.7 | 4.153 |
| 21 | 20 | 8,441 | 3,965 | 4,476 | 7.545 | 1.962 | 698.4 | 2.462 |
| 22 | 60 | 2,185 | 416 | 1,769 | 1.963 | 1.964 | 557.1 | 0.672 |
| 23 | 60 | 12,244 | 3,320 | 8,924 | 11.371 | 2.446 | 1,429.5 | 2.757 |
| 24 | 20 | 37,064 | 17,845 | 19,219 | 35.706 | 2.185 | 2,046.0 | 4.010 |

| Slot | TLS | New/s | Client MiB | Engine MiB written | Write ratio | Cleaner commits | Peak backlog | Drain ms | Rebind ms | Reopen ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 17 | Inline | 0 | 876.35 | 5,152.08 | 5.88 | 102,503 | 15 | 0.782 | 268.3 | 1,035.7 |
| 18 | Inline | 0 | 876.35 | 5,153.91 | 5.88 | 102,563 | 24 | 0.701 | 272.4 | 1,033.4 |
| 19 | Inline | 0 | 876.35 | 2,428.62 | 2.77 | 0 | 9 | 0.286 | 273.4 | 6,751.6 |
| 20 | Inline | 0 | 876.35 | 2,428.47 | 2.77 | 0 | 23 | 0.237 | 266.3 | 6,755.0 |
| 21 | Inline | 0 | 876.35 | 2,428.49 | 2.77 | 0 | 18 | 0.231 | 277.6 | 6,651.3 |
| 22 | Inline | 0 | 876.35 | 2,428.99 | 2.77 | 0 | 15 | 0.237 | 268.3 | 6,753.5 |
| 23 | Inline | 0 | 876.35 | 5,142.33 | 5.87 | 102,282 | 18 | 0.436 | 279.4 | 1,033.5 |
| 24 | Inline | 0 | 876.35 | 5,153.12 | 5.88 | 102,586 | 22 | 0.255 | 276.5 | 1,035.3 |

## A full minute of request timing

The [seven bursts](remote-ssd.md#what-caused-the-47-ms-tail) occurred in one minute. A 16-second trace could miss most of them. Use a single 60-second pass of the 512 MiB configuration with 20 persistent connections and inline TLS. Record all 960,000 request pairs. This run measures an instrumented system. Compare with the uninstrumented trials separately.

Only the Linux test targets `towerd_scratch` and `latency_scratch` accept this many paired samples. The server requires its sealed, preallocated recording file. Build the first target on the server and the second on the client. Use `--pcie-minute` in the [two-host procedure](remote-ssd.md#procedure), including collection and reporting. Reserve a fresh 512 MiB region starting at 40 GiB. Keep the same reset and verification hook. Allow at least 2 GiB of extra memory for offline analysis and keep the raw files private.

For each scheduled second, identify the single exchange that overlapped the most waiting time across later GETs on that connection. A later GET can wait behind several exchanges. Sum only its actual overlap with each one. The verifier checks the operation, owner and wait against an independent pass through arrivals. The final table retains the eight largest examples from different seconds. Times on the server are relative intervals. The wait column adds simultaneous waits and can exceed the duration of a request.

```bash
python3 -B "$ROOT/ci/pcie_trace.py" --pcie-minute minute.jsonl --collect "$OUT" > peaks.jsonl
python3 -B "$ROOT/ci/pcie_trace.py" --pcie-minute minute.jsonl --results peaks.jsonl
```

## Which requests held up the most reads

On December 19, 2026 [the instrumented run](results/gce-cycle-pcie-minute.jsonl) used [2fe5a12](https://github.com/nphase/towerdb/commit/2fe5a121abdaf6cfdbb4e43f8fe34422daf7a174) and the same pair of hosts. **In 59 of 60 seconds, a SET caused the most waiting for subsequent GETs on its connection.** In 34 of the 60 examples, the earlier command spent more than half its round trip in the owner queue. In four, it spent more than half in descriptor publication.

The most expensive exchange in [the paired recording](results/gce-pcie-peaks.jsonl) was a 9.274 ms SET in second 3, including 7.819 ms queued at the owner. It occupied its connection during 29.415 ms of cumulative waiting by later GETs. Across the minute, SETs accounted for **75.2%** of the 38.98 seconds of blocked GET time. Of the 4,272 GET round trips lasting at least a millisecond, 3,917 spent at least half the interval queued at their owner. A long owner queue can build while that owner processes earlier writes or runs the cleaner. The measurements do not identify its precise contents.

All 960,000 commands completed, including 144,000 durable SETs. The forced restart verified all 58,000 keys and expected expiries. The worst one-second GET p99 was 5.005 ms. The longest single GET took 10.133 ms. The [earlier seven bursts](remote-ssd.md#what-caused-the-47-ms-tail) did not recur. No storage command was observed taking at least 5 ms in the 59 complete seconds. The 9.274 ms SET covered multiple stages.

Both the workload and trace reports reproduced byte for byte from the private recordings on a different machine. Regenerate the tables from the repository root with the following commands.

```bash
python3 -B ci/wire_report.py --pcie-minute --separate-kernels --results docs/results/gce-cycle-pcie-minute.jsonl
python3 -B ci/pcie_trace.py --pcie-minute docs/results/gce-cycle-pcie-minute.jsonl --results docs/results/gce-pcie-peaks.jsonl
```

| Slot | Region MiB | Sockets | Trace | Seconds | GET p99 µs | Dispatch p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Missed seconds | Refused |
|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 25 | 512 | 20 | yes | 60 | 2,095.1 | 1,636.4 | 696.3 | 3,756.0 | 784,570 | 60 | 0 |

| Slot | TLS | New/s | Client MiB | Engine MiB written | Write ratio | Cleaner commits | Peak backlog | Drain ms | Rebind ms | Reopen ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 25 | Inline | 0 | 876.35 | 5,142.81 | 5.87 | 102,359 | 22 | 0.271 | 277.0 | 1,033.4 |

| Slot | GETs ≥1 ms | Majority blocked | Wait behind GET s | Wait behind SET s | Wait between requests s |
|---:|---:|---:|---:|---:|---:|
| 25 | 25,865 | 21,328 | 9.491 | 29.295 | 0.192 |

| Slot | Queue > half of SET RTT (s) | Descriptor > half of SET RTT (s) | Other SETs (s) |
|---:|---:|---:|---:|
| 25 | 19.478 | 7.672 | 2.145 |

| Slot | GET RTT ≥250 µs | Server alone | Outside alone | Both | Only combined |
|---:|---:|---:|---:|---:|---:|
| 25 | 782,968 | 50,836 | 9,611 | 734 | 721,787 |

| Slot | Op | RTT µs | Server µs | Owner queue µs | Probe µs | Data µs | Flush µs | Descriptor µs | Final flush µs | Outside µs |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 25 | GET | 696.3 | 497.2 | 295.4 | 0.0 | 231.4 | 0.0 | 0.0 | 0.0 | 263.7 |
| 25 | SET | 3,715.1 | 3,530.8 | 2,748.4 | 229.6 | 233.0 | 31.2 | 2,412.5 | 28.0 | 260.1 |

| Slot | Seconds | Reads | Writes | Flushes | ≥250 µs | With poll gap ≥250 µs | ≥5 ms | Owner phases ≥5 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 25 | 59 | 1,320,917 | 486,105 | 478,384 | 57,818 | 7 | 0 | 0 |

| Second | Op | Origin → owner | Later GET wait ms | Dispatch ms | RTT ms | Owner queue ms | Data ms | Descriptor ms | Outside ms |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | SET | 0 → 1 | 29.415 | 0.003 | 9.274 | 7.819 | 0.199 | 0.064 | 0.186 |
| 29 | SET | 1 → 0 | 28.327 | 0.000 | 9.096 | 2.473 | 0.298 | 2.974 | 0.217 |
| 2 | SET | 0 → 2 | 21.893 | 1.397 | 6.651 | 5.511 | 0.269 | 0.081 | 0.193 |
| 30 | SET | 0 → 1 | 18.791 | 0.004 | 7.503 | 1.745 | 0.518 | 4.648 | 0.202 |
| 9 | SET | 0 → 1 | 18.056 | 0.001 | 7.360 | 4.009 | 0.219 | 2.063 | 0.141 |
| 8 | SET | 1 → 3 | 17.402 | 0.002 | 7.228 | 4.002 | 0.205 | 2.161 | 0.219 |
| 1 | SET | 2 → 3 | 16.872 | 0.003 | 7.122 | 4.368 | 1.758 | 0.129 | 0.158 |
| 7 | SET | 0 → 0 | 15.691 | 0.004 | 6.884 | 3.984 | 0.157 | 2.011 | 0.161 |

## What ran while SETs were queued

The [owner timing comparison](results/gce-pcie-queue.jsonl) uses the same server recordings for all five traced runs. **With cleaning active, 41–43% of SET queue time fell outside the execution of any traced foreground command on that owner.** Without cleaning that fell to 9–11%. During the short trials the unmatched interval totaled 5.15–5.19 seconds with cleaning and 0.22–0.23 seconds without. In the full minute, 16.60 of 40.49 seconds of waiting fell outside any foreground command. Only 7.98 seconds overlapped the data, flush and descriptor stages of an earlier foreground SET.

This narrows the next experiment. Record when the owner is reclaiming space, expiring keys, handling sockets or waiting to run on its CPU. In the same run observe both client polling threads. The unmatched time can include any of those owner activities. The log-size comparison also changes physical addresses, occupancy and write traffic. It cannot prove the cleaner caused every unmatched interval or the original 47 ms result.

For each queued request the [analyzer](../ci/pcie_queue.py) uses the interval from local admission or remote dequeue to issue. Merge all intervals from issue to reply readiness on **the same owner**. A request can be in flight while that owner processes another command. The columns measure elapsed time. They include intervals when the CPU might be idle. Concurrent waiters each contribute their own delay.

Group members share completion boundaries. Count the interval from the earliest submission through final completion once per publication. Check each owner's publication count against scheduled writes minus followers. Subtract these nonoverlapping stages from the merged foreground intervals. The remaining covered time includes GETs, overwrite probes and other foreground processing. All intervals use the server clock. Raw input digests must match the earlier paired trace summaries.

Reproduce the table from the repository root with `python3 -B ci/pcie_queue.py --results docs/results/gce-pcie-queue.jsonl`. To recompute it on the original recordings, pass `--collect SHORT MINUTE` with the respective trial directories. The command checks the recorded digests before using either set.

| Slot | Op | Queue s | Data s | First flush s | Descriptor s | Last flush s | Other foreground s | No foreground s | No foreground % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 11 | GET | 1.117 | 0.020 | 0.001 | 0.026 | 0.001 | 0.993 | 0.077 | 6.9 |
| 11 | SET | 2.472 | 0.060 | 0.015 | 1.138 | 0.034 | 1.006 | 0.218 | 8.8 |
| 12 | GET | 3.465 | 0.072 | 0.007 | 0.277 | 0.009 | 2.271 | 0.829 | 23.9 |
| 12 | SET | 12.344 | 0.223 | 0.037 | 2.003 | 0.058 | 4.870 | 5.153 | 41.7 |
| 13 | GET | 3.596 | 0.069 | 0.007 | 0.309 | 0.010 | 2.302 | 0.899 | 25.0 |
| 13 | SET | 12.167 | 0.208 | 0.038 | 1.935 | 0.058 | 4.735 | 5.194 | 42.7 |
| 14 | GET | 1.058 | 0.020 | 0.001 | 0.008 | 0.001 | 0.955 | 0.073 | 6.9 |
| 14 | SET | 2.127 | 0.096 | 0.018 | 0.796 | 0.037 | 0.952 | 0.228 | 10.7 |
| 25 | GET | 11.197 | 0.216 | 0.022 | 0.793 | 0.031 | 7.492 | 2.644 | 23.6 |
| 25 | SET | 40.488 | 0.738 | 0.135 | 6.894 | 0.216 | 15.907 | 16.599 | 41.0 |
