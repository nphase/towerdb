# Separating the client, database and NVMe target

In the [single-host trial](cleaner-slots.md), delaying a third automatic cleaner sometimes coincided with more time spent cleaning concurrently and a large client backlog. Run the same policy comparison with independent Linux kernels. This test uses a RAM-backed target. Its synthetic persistence covers server process loss while the target remains online.

The test used three Ubuntu 24.04 VMs in one compact placement group in us-central1-a. TowerDB ran on an N2 standard VM with 16 vCPUs and four owners on CPUs 2, 4, 6 and 8. The client and the SPDK 25.05 target each had eight vCPUs. The target used one polling core, 4 KiB AIO blocks and a sparse tmpfs file. The control protocol checked distinct Linux boots. It cannot establish separate physical machines.

The server acknowledged all 576,000 measured SETs, including 36,000 with 100 ms expiry. After each minute and client drain the harness killed TowerDB with `SIGKILL`, reopened the same region with empty caches and ordinary cleaning, and checked every value or expected absence and expiry state. All 464,000 key checks passed. The target remained online. These eight restarts do not add to [virtual PCIe recovery coverage](remote-ssd.md#recovery-coverage) or establish physical power-loss durability.

## Client latency

The first percentile column starts at the scheduled arrival and ends after reply validation. RTT starts at dispatch. A second passes with at most 68 of its 6,800 GETs reaching 250 µs. Peak backlog is the most commands still outstanding at a second boundary.

| Trial | Wait µs | Traced | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Peak backlog | Worst second µs | Passing seconds |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0 | yes | 255.0 | 254.5 | 931.8 | 4,837 | 2 | 305.2 | 17 |
| 2 | 250 | yes | 251.4 | 250.9 | 905.2 | 4,253 | 2 | 351.2 | 31 |
| 3 | 250 | no | 253.7 | 253.2 | 929.8 | 4,624 | 2 | 266.8 | 23 |
| 4 | 0 | no | 246.0 | 244.7 | 916.5 | 3,509 | 2 | 267.8 | 51 |
| 5 | 0 | no | 249.3 | 248.1 | 838.7 | 3,943 | 2 | 16,515.1 | 41 |
| 6 | 250 | no | 253.4 | 252.9 | 920.6 | 4,598 | 3 | 274.9 | 25 |
| 7 | 250 | yes | 250.1 | 249.9 | 916.5 | 4,092 | 3 | 274.4 | 33 |
| 8 | 0 | yes | 248.8 | 248.3 | 905.2 | 3,902 | 2 | 262.7 | 35 |

**Leave the limit disabled.** At 8,000 commands/s, three of four unrestricted minutes passed and none of the limited minutes passed. The limit improved GET p99 only in the first pair. It made both untraced comparisons worse, regardless of order. Just 256 of 480 individual seconds met the deadline. One set of VMs, a 58,000-key population and a RAM target cannot establish sustained latency on physical NVMe.

### Size and prior replies

Each size column shows scheduled GET p99 for that record class, including expired records. Late behind replies counts late GETs that waited any time on the previous reply. RTT ≥250 counts the GETs whose round trip alone used the deadline. These two counts can overlap. The final four columns partition only the latter count. Combined only means neither TowerDB’s admission-to-send interval nor the remainder of the round trip reached 250 µs alone. The remainder includes work at both endpoints and both directions on the wire.

| Trial | 1 KiB µs | 4 KiB µs | 8 KiB µs | Late behind replies | RTT ≥250 | Combined only | Server alone | Outside alone | Both |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 240.6 | 254.2 | 265.2 | 23 | 4,751 | 4,281 | 335 | 123 | 12 |
| 2 | 237.3 | 250.6 | 261.4 | 9 | 4,179 | 3,734 | 308 | 117 | 20 |
| 3 | 240.1 | 252.2 | 264.2 | 10 | 4,551 | — | — | — | — |
| 4 | 232.2 | 245.5 | 256.0 | 0 | 3,362 | — | — | — | — |
| 5 | 234.8 | 246.5 | 262.7 | 182 | 3,756 | — | — | — | — |
| 6 | 239.6 | 251.6 | 262.7 | 3 | 4,534 | — | — | — | — |
| 7 | 238.6 | 249.6 | 260.1 | 4 | 4,034 | 3,586 | 320 | 123 | 5 |
| 8 | 234.0 | 248.1 | 258.6 | 9 | 3,825 | 3,388 | 303 | 119 | 15 |

The 1 KiB class passed in all eight runs. The 8 KiB class missed in every run, even when the minute passed. Record width also changes the key width and storage work. The experiment cannot assign this difference to sending more bytes alone. In the four traces, 14,989 of 16,789 round trips at or above 250 µs (89.3%) crossed the threshold only in combination. Only 45 late GETs waited at all behind a previous reply in those traces.

### The burst inside a passing minute

The table includes every one-second window with scheduled GET p99 at least 1 ms. The prior-wait bounds use the [same argument](../ci/pcie_wait.py) as the [original 47 ms investigation](remote-ssd.md#what-caused-the-47-ms-tail). Bounds round outwards.

| Trial | Second | Late | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Prior p99 ≥ ms | Waits ≥13 ms, at least | Without prior p99 ≤ ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 21 | 254 | 16.515 | 14.057 | 0.283 | 10.197 | 66 | 4.126 |

In trial 5, second 21, at least 69 of 6,800 GETs took 14,041,088 ns or more before dispatch, the lower edge of the p99 histogram bin. All dispatch work other than waiting for an earlier reply totaled 3,843,182 ns. Even assigning that entire amount to any one of the 69 leaves at least 10,197,906 ns waiting. To have waited less than 13 ms costs at least 1,041,089 ns of other work per GET. The budget covers only three such exceptions.

Holding all remaining work fixed and deleting only the prior-reply wait would leave p99 at most the RTT p99 ceiling plus that same budget, or 4,125,805 ns. The 2.112 seconds of summed wait across concurrent requests in that second can exceed wall time. Only one command was outstanding at the second boundary. Sampling at that boundary misses the buildup. The minute recorded five TCP retransmissions on the database VM. Without per-request timestamps, neither those counters nor the target averages identify the initiating exchange.

### Where the longest waits began

For each recorded minute, find the GET that waited longest for the preceding reply on its connection. Follow the connection back to the first request in its uninterrupted queue, retaining the prior second’s state. A reply verified exactly at the next scheduled arrival releases the connection. Slots start at zero. The first request was the immediate predecessor in all four examples.

| Trial | Second | Lane | First slot | Op | RTT µs | Admission to send µs | After send ≥ µs | GET waited µs |
|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 1 | 49 | 10 | 391,749 | GET | 5,565.8 | 5,482.2 | 0.0 | 3,065.9 |
| 2 | 29 | 16 | 227,055 | SET | 9,213.3 | 298.1 | 8,846.0 | 6,713.3 |
| 7 | 9 | 16 | 66,435 | GET | 3,550.1 | 3,449.1 | 8.5 | 1,050.5 |
| 8 | 30 | 13 | 235,372 | SET | 4,498.7 | 4,439.5 | 0.0 | 1,998.7 |

- **Trials 1 and 7** began with GETs that spent 5.437 and 3.430 ms in the asynchronous read interval. The final empty completion polls started 5.405 and 3.409 ms after submission. Their largest poll gaps were 22.8 and 48.6 µs. The delay includes the NVMe/TCP path and target. These traces cannot assign it to the physical network or any one thread.
- **Trial 2** began with a SET. At least 8.846 ms of its 9.213 ms round trip elapsed after the [server emptied its application output buffer](../src/server.cpp). This can include transport, socket queues, client scheduling and validation. It does not establish a retransmission on that connection.
- **Trial 8** began with a SET whose first flush interval took 4.110 ms. Its data write, descriptor write and final flush took 51, 170 and 40 µs. Keep both barriers when testing durable writes.

The [replay](../ci/isolated_arrivals.py) applies the [clock constraints](exchange-bounds.md) across all 480,000 exchanges in each minute. It permits an arbitrary offset and 0.95–1.05 client ns per server ns. A server send can return after a client has received a reply. The bound requires only that admission follows client dispatch and that the reply is ready before client verification.

For example, in trial 2 slot 227,057 was ready 6,280 server ns before the send marker for slot 227,055. The client verified 227,057 at 28,382,235,694 ns. The marker can therefore be no later than 28,382,242,288 client ns, including the 5% allowance. The SET finished at 28,391,088,349 ns, leaving at least 8,846,061 ns after that marker. A lower bound of zero elsewhere leaves the actual delay open.

Across these 240 seconds the p99 wait for prior replies was always zero. These are individual long waits. Neither the unrecorded burst in trial 5 nor the [original SSD burst](remote-ssd.md#what-caused-the-47-ms-tail) has the paired logs needed to repeat this calculation.

### Was the client worker paused?

The [worker replay](../ci/reply_progress.py) found nine requests with a guaranteed interval of at least 1 ms between the server send marker and client verification. The groups in trials 1, 2 and 8 finished within 10.106, 10.218 and 2.149 µs of one another, respectively. Every group spanned both workers. During each interval the **same worker** continued to dispatch and verify requests on other connections. Trial 7 had no such delay.

| Trial | Slot | Lane | Op | After send ≥ µs | Full exchanges | Same worker | Visits ≥ | Gap ≤ µs |
|---:|---:|---:|---|---:|---:|---:|---:|---:|
| 1 | 52,697 | 18 | GET | 3,557.0 | 22 | 12 | 12 | 712.6 |
| 1 | 52,706 | 7 | GET | 2,423.2 | 15 | 7 | 6 | 842.6 |
| 1 | 52,707 | 8 | GET | 2,311.3 | 15 | 8 | 7 | 800.3 |
| 1 | 52,710 | 11 | GET | 1,895.8 | 12 | 6 | 5 | 577.6 |
| 2 | 227,055 | 16 | SET | 8,846.0 | 60 | 29 | 30 | 825.6 |
| 2 | 227,062 | 3 | GET | 8,236.5 | 57 | 29 | 29 | 717.4 |
| 2 | 227,069 | 10 | GET | 7,323.2 | 49 | 24 | 26 | 684.8 |
| 8 | 387,852 | 13 | GET | 3,982.3 | 28 | 14 | 15 | 820.4 |
| 8 | 387,857 | 18 | GET | 3,338.6 | 23 | 12 | 12 | 636.3 |

Start at the latest plausible send marker from the clock calculation above and end at client verification. Count only exchanges on other connections that started and finished strictly inside that interval. The client [visits sockets in order](../tools/latency.cpp) with ten connections per worker. One visit does at most one TLS transfer. Writing the request and verifying the reply on the same connection require different visits.

Rotate the worker’s order so that the pending connection comes last. Each time the observed socket position decreases or repeats, the worker must have visited the pending connection between those observations. Drop duplicate timestamps to avoid inferring any order within ties. For two successive required visits, the maximum possible separation runs from the start of the earlier interval to the end of the later interval. Include both boundary gaps. Omitted observations can loosen these bounds.

In trial 2 the worker had to check lane 16 at least 30 times in 8.846 ms. It could not have been absent for the entire delay. Checks need not complete a TLS record. Only one server-wide TCP retransmission was counted that minute, and none in trials 1 and 8. The logs do not identify the packet, queue or thread causing any of the groups. The [segment experiment](segments.md) adds client-side receive and progress observations.

Run `python3 -B ci/segment_report.py --previous` to check the [retained peer exchanges](results/pipeline/reply-progress.jsonl) against the original client and server trace digests and regenerate this table. To rebuild the file, use `python3 -B ci/segment_report.py --rebuild-previous "$OUT"` with the original trial directories described under [Replay](#replay).

## Cleaner reservations

Each slice includes the source reads, relocation and both durability barriers. Owner seconds sums the four individual cleaning clocks inside the measured server window. The final column counts wall time with at least three simultaneous slices, counting a four-way overlap once. The ordinary limit is two. Replaying the recorded intervals after removing exactly the slices that bypassed the limit found no instant when three ordinary cleaners ran together in either limited trace.

| Trial | Slices | Fewest per owner | Min free pages | Deferred | Timed out | Urgent | Owner seconds | 3+ owners ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 55,574 | 12,972 | 2,287 | 0 | 0 | 0 | 26.657 | 50.59 |
| 2 | 55,629 | 12,943 | 2,288 | 163 | 32 | 41 | 25.370 | 11.19 |
| 3 | 55,607 | 12,973 | 2,288 | 212 | 42 | 34 | — | — |
| 4 | 55,644 | 12,955 | 2,287 | 0 | 0 | 0 | — | — |
| 5 | 55,557 | 12,971 | 2,282 | 0 | 0 | 0 | — | — |
| 6 | 55,585 | 12,954 | 2,283 | 227 | 44 | 36 | — | — |
| 7 | 55,531 | 12,966 | 2,287 | 186 | 42 | 32 | 25.515 | 9.72 |
| 8 | 55,615 | 12,963 | 2,288 | 0 | 0 | 0 | 25.292 | 33.61 |

The limit reduced three-way or greater overlap by 78% in trials 1–2 and 71% in trials 8–7. The unrestricted baselines spent less than 0.1% of the measured window in that state. The 2,282-page minimum free reserve across all trials and zero write refusals gave no evidence of space exhaustion here.

### Did the reactor get CPU time during the wait?

| Trial | Waits | Total ms | Median µs | p99 µs | Max µs | ≥250 µs | Gap ≥250 µs | Wall − CPU ≥250 µs | CPU ≥90% when late |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 163 | 23.88 | 124.9 | 511.5 | 946.0 | 39 | 5 | 0 | 39 |
| 7 | 186 | 27.16 | 117.9 | 562.1 | 573.1 | 49 | 4 | 0 | 49 |

The recorder pairs each decision with the next cleaning interval on the same owner. Each retained event gives the decision, first failed attempt or immediate bypass time, successful attempt time, thread CPU consumed between samples, number of failed attempts, largest interval between attempt starts, and the start and end of cleaning. Times are in ns. A free slot after a retry (`L`) can arrive after 250 µs. Only a forced start under contention counts as a timeout (`T`) or an urgent start (`U`). Urgency includes space pressure, expiry, explicit checkpoints and helping a queued SET. Immediate urgent starts appear in the previous table and are excluded from wait times.

Among the 349 waits, 88 lasted at least 250 µs. All 88 spent at least 90% of the measured time on CPU. Nine included a single retry gap this long. The reactor can service foreground requests between attempts. The counts give little support to descheduling as the dominant source of the waits. The CPU and wall clock samples are taken a few instructions apart. Wall minus CPU is approximate and the counters cannot separate individual pieces of work within a retry gap.

## Storage and scheduling

| Trial | Target reads | Mean µs | Target writes | Mean µs | Target run queue ms | DB run queue ms | DB retransmits | Client retransmits |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 694,216 | 5.02 | 379,916 | 4.06 | 5.86 | 462.88 | 0 | 1 |
| 2 | 694,437 | 3.87 | 379,999 | 3.06 | 5.26 | 437.19 | 1 | 1 |
| 3 | 694,345 | 4.90 | 379,958 | 3.96 | 5.96 | 417.88 | 0 | 0 |
| 4 | 694,495 | 3.86 | 380,045 | 3.02 | 5.03 | 380.97 | 0 | 0 |
| 5 | 694,151 | 4.02 | 379,819 | 3.17 | 5.13 | 418.00 | 5 | 0 |
| 6 | 694,261 | 4.49 | 379,919 | 3.71 | 5.59 | 535.75 | 0 | 0 |
| 7 | 694,039 | 3.84 | 379,819 | 3.16 | 5.20 | 388.77 | 0 | 0 |
| 8 | 694,381 | 3.82 | 379,967 | 3.14 | 5.12 | 459.03 | 0 | 0 |

The mean latencies cover the target’s AIO block device. They exclude the NVMe/TCP round trip and cannot show the tail of a particular request. Run queue time sums Linux `schedstat` wait times for threads observed at both endpoints of the measurement interval. Retransmits are VM-wide kernel TCP counts. These broader measurements include setup and preload. None can date a stall on another host.

### Write cost and restart

| Trial | Key + value bytes | Target pages | INFO pages less init | Relocated | Generation pages less init | Target / payload | Reopen ms | Checked |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 591,480,184 | 790,465 | 790,465 | 335,868 | 190,040 | 5.474× | 825.52 | 58,000 |
| 2 | 591,480,184 | 791,013 | 791,013 | 336,356 | 190,098 | 5.478× | 825.52 | 58,000 |
| 3 | 591,480,184 | 790,729 | 790,729 | 336,100 | 190,072 | 5.476× | 826.07 | 58,000 |
| 4 | 591,480,184 | 791,138 | 791,138 | 336,468 | 190,115 | 5.479× | 826.11 | 58,000 |
| 5 | 591,480,184 | 790,316 | 790,316 | 335,751 | 190,015 | 5.473× | 726.16 | 58,000 |
| 6 | 591,480,184 | 790,605 | 790,605 | 335,996 | 190,054 | 5.475× | 842.37 | 58,000 |
| 7 | 591,480,184 | 790,100 | 790,100 | 335,534 | 190,006 | 5.471× | 825.85 | 58,000 |
| 8 | 591,480,184 | 790,835 | 790,835 | 336,193 | 190,086 | 5.477× | 727.06 | 58,000 |

The target and TowerDB agreed to the page in all eight trials. Each owner initialized one descriptor before the target started counting. Subtract those four pages from the final server total. The target stops before the final INFO sample, so subsequent maintenance could create a difference in another run. Each generation writes a descriptor. Relocation counts data pages copied during cleaning.

The [client ledger](../ci/cycle_ledger.py) accounts for the key and value lengths of 58,000 inserts and 72,000 updates. No refusals occurred. Dividing the target's 4,096-byte page traffic by those bytes gives **5.471–5.479×**. This includes the preload, expiry and cleaning. The RAM target cannot measure physical [media amplification](operations.md#measuring-controller-and-media-writes).

### From submission to GET completion

| Trial | Reads | Read p99 µs | Long | Empty ≥250 | Gap ≥250 | No peers | Peers | No read | No queue or read | No server |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 397,249 | 148.2 | 180 | 143 | 1 | 0.03% | 0.04% | 214 | 202 | 159 |
| 2 | 397,251 | 140.7 | 185 | 135 | 6 | 0.04% | 0.03% | 228 | 217 | 149 |
| 7 | 397,246 | 141.7 | 172 | 136 | 1 | 0.03% | 0.05% | 200 | 187 | 143 |
| 8 | 397,248 | 138.5 | 203 | 171 | 0 | 0.04% | 0.06% | 196 | 185 | 149 |

The read count covers only asynchronous GETs. Long means at least 250 µs from return after submission to reactor handling of the completion. Empty ≥250 counts long reads whose last zero-completion poll began at least 250 µs after submission. Gap ≥250 counts long reads with a gap that large between poll starts, including the initial submission. No peers and Peers compare the long-read rate at submission while the serving owner was outside cleaning. Match by scheduled second, owner and record size, weighting both sides by the smaller sample count in each shared group.

The last three columns count late GETs after subtracting the read, both the owner queue and read, or the whole server interval, one request at a time. Each calculation keeps dispatch and all other measured durations fixed.

Only 740 of 1,588,994 asynchronous reads reached 250 µs. Of these, 585 still had an empty poll beginning past the deadline and eight had a poll gap that long. Unlike the [virtual SSD experiment](qpair-clock.md#cleaning-on-other-owners), the matched rate did not consistently rise during peer cleaning. The target, transport and offered load all changed between experiments.

## Could eliminating the overlap close the gap?

| Trial | Late GETs | 3+ exposed | Remove 3+ | Remove 2+ | Remove 1+ | Save 5 µs | Save 10 µs | Save 20 µs | Save 40 µs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4,837 | 41 | 4,797 | 3,922 | 1,281 | 4,058 | 3,534 | 2,434 | 1,311 |
| 2 | 4,253 | 8 | 4,245 | 3,613 | 1,296 | 3,637 | 3,188 | 2,220 | 1,241 |
| 7 | 4,092 | 3 | 4,089 | 3,441 | 1,259 | 3,494 | 3,059 | 2,215 | 1,212 |
| 8 | 3,902 | 14 | 3,888 | 3,256 | 1,159 | 3,317 | 2,928 | 2,022 | 1,140 |

3+ exposed counts late GETs whose own read overlapped at least three concurrent cleaners for any positive interval. Remove 3+ counts remaining misses after deleting the entire read time for just those requests. The next two columns repeat this with lower concurrency thresholds. The savings columns separately subtract up to the stated duration from every asynchronous GET read. Each calculation starts from the original schedule. Earlier replies, indirect pressure on the queues, CPU contention and subsequent operations are held fixed. This measures how many requests are within reach of a change. It cannot predict a new run.

In the three missed traces, even eliminating the full read of every GET exposed to three active cleaners leaves 4,797, 4,245 and 4,089 late GETs, above the 4,080 allowance. In trial 7 the deficit was only 12 GETs and just three were exposed. Saving up to 5 µs on every asynchronous read would bring all four traces inside the minute budget under the fixed-duration assumption. That is a reason to measure common costs across record widths and follow the occasional long exchange separately. It does not establish a gain from a new runtime.

## Protocol

[The schedule](../ci/isolated_hosts.py) runs eight one-minute trials with a fresh 58,000-key population in each of eight disjoint regions. It uses 20 serial private mutual TLS connections, two client workers, 8,000 scheduled commands/s, 85% reads and 15% durable writes, including 100 ms expiry. Keys are 8, 64 and 256 bytes with corresponding values of 1, 4 and 8 KiB. All runs use [early overwrite verification](probe-hosts.md), four owners, eight read slots per owner, packing, both flushes, 512 descriptor pages per owner, no page or overwrite cache and a 93% cleaning threshold. The budget is 4,080 GETs at or over 250 µs per minute, with all 72,000 SETs accepted.

Compare an unrestricted baseline with the same binary using `--scratch-cleaner-delay-us 250`. Use four adjacent pairs. In the first and last pairs record every request, storage completion window, owner maintenance interval and cleaner wait. Turn off recording in the two middle pairs. Reverse the order within each type of pair.

- Use three disposable hosts on a new, isolated private subnet. Run TowerDB at 10.77.0.2, the client at 10.77.0.3 and the storage target at 10.77.0.4. Admit TCP 6502 and 6590 on the database from the client only. Admit TCP 4420 and 6591 on the target from the database only. The NVMe/TCP data path has no authentication. Do not expose it to public networks or other tenants.
- Use the [SPDK build](publish-gets.md) for the server and target, with `towerd_polls` on the server and SPDK `nvmf_tgt` and `rpc.py` on the target. Build `latency_scratch` on the client. The target creates a new sparse file under `/dev/shm`. Keep space available for the populated regions. The target and database use no physical NVMe devices.
- Issue disposable mutual TLS credentials with both private server IPs covered. Put a fresh identical 32-byte random file named `challenge` in each certificate directory. Use a shared test-only `TOWER_PASSWORD` on the client and database. The control connections carry salted boot markers. The database checks all three are distinct and verifies the target serial when attaching.
- From the build directories start `python3 -B /src/ci/isolated_hosts.py target /tmp/pki` on the target and the corresponding `client` invocation on the client. On the database run the following with `OUT` set to a fresh directory. The target stays up through all eight cold reopens.

```sh
set -eu
schedule=$(python3 -B /src/ci/isolated_hosts.py order)
for trial in $schedule
do
    python3 -B /src/ci/isolated_hosts.py server /tmp/pki "$OUT/$trial"
done
```

Keep each trial’s `verified` and `client` files plus `requests.bin`, `polls.bin` and `observers.bin` for recorded trials. The target samples block-device counters around the client invocation including preload, handshake and drain, ending before recovery. Its thread scheduling counters and the database process counters cover threads present at both samples. The application’s timed request windows exclude preload. Compare durations within each host. No absolute time synchronization between hosts is assumed.

### Keeping client arrival records on controls

For a new comparison add `--control-arrivals` to the **client** invocation only. This selects the load generator’s `--trace-arrivals` on all four controls. It exports scheduled, dispatch and verified-reply times from the existing window samples after the workers finish. The client sends no trace command to the database on those connections. Additional output and transfer can change the time until the process kill and the broader target measurements. Keep this choice consistent for each comparison. The original eight runs omitted this option, so only trials 1, 2, 7 and 8 retained individual client samples.

Run `python3 -B ci/isolated_arrivals.py "$OUT/$trial"` on a directory with individual samples to print one JSON object per second. The result includes exact p99 with the prior wait subtracted from each GET and the first exchange leading to the longest prior wait. Paired recordings also retain the server stages, completion polls and supporting clock observation when there is a positive post-send bound. A client-only record cannot separate time inside the database from time in transit.

## Replay

Run `python3 -B ci/isolated_report.py` from the repository root to validate the [eight summaries](results/pipeline/isolated.jsonl) and regenerate the tables. The [tests](../tests/pipe_replay.py) compare the output with this page and exercise boundary times, misassigned reservations, altered counters, duplicate recordings and recovery failures.

Rebuilding the summaries requires the original files above. With the eight trial directories under `OUT`, use the following commands from the repository root.

```sh
set -eu
schedule=$(python3 -B ci/isolated_hosts.py order)
for trial in $schedule
do
    python3 -B ci/isolated_report.py --collect "$OUT/$trial"
done > "$OUT/isolated.jsonl"
python3 -B ci/isolated_report.py --results "$OUT/isolated.jsonl"
```

The [collector](../ci/isolated_report.py) checks the client digest and the schedule, reconstructs the write and expiry counts, and verifies a cold reopen for each trial. In recorded trials it pairs requests by connection and sequence, reproduces the per-size latency histograms at p99 and checks the owner clocks against the storage observations. The published summaries retain the reservation decisions and timing aggregates. The per-request binary files and private test credentials are excluded from the repository.
