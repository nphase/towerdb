# Where full-size replies wait

**Start with time waiting to run on the storage owner.** Across the two Linux client runs at 16,000/s, 71,924 of 72,158 GETs reaching 47.186 ms had already waited that long for the previous reply. Replaying each connection without the queue between dequeue and execution reduced the number of GETs at or above 250 µs by 40.84%. Removing the GET storage read itself reduced it by 3.81%. Neither replay met the target. All measured minutes missed it too.

**A second delay remains outside those server markers.** Even after subtracting the entire measured server interval and one longest client check gap, the remaining time alone produced 10,996 and 9,517 late GETs in the two Linux replays. Each minute allows 8,158. The macOS path through Docker fell far behind at the same load and missed nearly every deadline even at 4,000/s. This path is unsuitable as a stand-in for a separate physical client.

The [follow-up comparison](versioned-queue.md) separates owner waiting during reclamation, probe reads and publication from other waits. It tests bounded service of independent GETs against the current queue with the same memory budget, client and durability, including untraced controls. Repeat on dedicated hosts with a physical controller before using the result to choose a runtime. The [Seastar comparison](protect-cache.md) used one owner. These runs keep the native four-owner server fixed.

## Eight one-minute schedules

All eight runs matched every client command to one server record and checked every GET against the latest acknowledged version. All 721,092 timed durable SETs succeeded, with two barriers per publication and zero refusals. After the replies drained and cleaning settled, each run killed the server, restarted the target and opened without cache. The eight restarts verified 65,536 final values and wrote zero bytes. This tests process loss on volatile storage. It leaves power loss and a live 100 billion key population open.

One Mac hosted the Linux guest and the macOS client. The Linux client used the guest network stack. The macOS client used a loopback-only Docker port. Client OS, CPU placement, TLS builds and transport differ. Neither configuration isolates the client from the machine running storage. The driver alternated client placement in opposite orders at two rates. Both used 16 persistent mutual TLS connections and two polling workers. Each connection could have one command outstanding. A cumulative backlog includes arrivals still waiting to be sent.

The [versioned workload](queue-onset.md) used 8,192 keys of 256 bytes and 8 KiB values. It selected 512 hot keys 90% of the time. Four native SPDK owners accessed separate 32 MiB RAM files through an NVMe/TCP target. The 16 MiB protected page cache fit one sixth of the 96 MiB of live extents. Cleaning began at 93% occupancy. Every run started from fresh storage with the same preload. The 4,000/s minutes used the first quarter of the same operation sequence with four times the spacing. They have fewer overwrites and less total cleaning.

GET p99 runs from scheduled arrival to verification. Reply p99 starts at the first send attempt. Percentiles are histogram estimates. Threshold counts come from individual records, including all completions after the scheduled minute. Each fast minute contained 815,808 GETs and 144,192 SETs. Each slower minute contained 203,919 GETs and 36,081 SETs.

| Run | Client | Rate | GET p99 ms | Reply p99 µs | GETs ≥250 µs | GETs ≥47.186 ms | Prior wait ≥47.186 ms | Unfinished at cutoff | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | linux | 16,000 | 500.171 | 1863.7 | 119,979 | 29,068 | 28,922 | 1 | 0.000006 |
| 2 | macos | 16,000 | 78248.935 | 10666.0 | 815,808 | 814,484 | 814,456 | 496,418 | 80.196678 |
| 3 | macos | 16,000 | 98650.030 | 13582.3 | 815,808 | 815,081 | 815,050 | 574,261 | 100.068799 |
| 4 | linux | 16,000 | 739.246 | 1744.9 | 120,213 | 43,090 | 43,002 | 5 | 0.000709 |
| 5 | macos | 4,000 | 594.543 | 7839.7 | 203,918 | 6,748 | 6,700 | 1,231 | 0.656574 |
| 6 | linux | 4,000 | 10.240 | 961.5 | 6,254 | 1,556 | 1,536 | 0 | 0.000000 |
| 7 | linux | 4,000 | 7.569 | 758.8 | 5,563 | 1,375 | 1,334 | 0 | 0.000000 |
| 8 | macos | 4,000 | 696.254 | 8314.9 | 203,914 | 16,159 | 16,031 | 3 | 0.000149 |

## Replies from 250 µs up to 5 ms

The next four tables select replies by their own duration, independent of time waiting for the previous command. Each component count includes those taking at least 250 µs. Free socket means the previous command had finished by the scheduled arrival. Columns overlap. [Clock definitions](#what-the-clocks-measure) follow the replay.

| Run | GET replies | Free socket | Before issue | Storage read | Through handoff | Write return | Client gap | Residual | Residual with tight polling |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 63,405 | 38,534 | 36,481 | 2,074 | 42,869 | 767 | 11,497 | 8,411 | 3,768 |
| 2 | 762,360 | 13 | 81,948 | 7,776 | 110,241 | 7,899 | 10,165 | 762,199 | 559,008 |
| 3 | 746,940 | 13 | 91,137 | 9,258 | 123,280 | 9,779 | 13,303 | 746,752 | 503,227 |
| 4 | 59,144 | 34,617 | 34,033 | 1,777 | 39,747 | 684 | 10,777 | 7,040 | 2,418 |
| 5 | 197,867 | 179,246 | 4,630 | 320 | 6,259 | 433 | 1,188 | 197,670 | 180,028 |
| 6 | 4,398 | 3,327 | 1,591 | 164 | 2,038 | 75 | 1,203 | 1,055 | 311 |
| 7 | 3,765 | 2,824 | 1,458 | 169 | 1,835 | 56 | 986 | 915 | 357 |
| 8 | 198,529 | 175,883 | 4,756 | 370 | 6,317 | 485 | 714 | 198,269 | 184,895 |

In runs 1 and 4, 70,514 replies spent at least 250 µs before issue. Only 3,851 had a storage read that long. Of the time spent waiting on the destination after dequeue or local admission, about 30% coincided with a foreground SET publication on the same owner. The overlap includes the union of submission through readiness intervals, counting a group only once. The remainder can include cleaning, outstanding reads, overwrite checks and CPU delays. The trace cannot say which GETs were safe to advance.

| Run | Before issue | To dequeue | Owner queue | Local queue | During SET | Outside SET | Queue time during SET |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 36,481 | 11,009 | 26,169 | 7,076 | 7,338 | 19,182 | 30.48% |
| 2 | 81,948 | 44,925 | 38,302 | 6,704 | 9,923 | 22,855 | 37.01% |
| 3 | 91,137 | 54,237 | 38,633 | 7,002 | 11,437 | 23,842 | 38.21% |
| 4 | 34,033 | 8,927 | 25,683 | 6,819 | 7,504 | 19,423 | 29.49% |
| 5 | 4,630 | 3,152 | 1,415 | 248 | 289 | 765 | 28.22% |
| 6 | 1,591 | 1,169 | 462 | 134 | 241 | 340 | 36.93% |
| 7 | 1,458 | 922 | 566 | 140 | 258 | 455 | 34.60% |
| 8 | 4,756 | 3,366 | 1,421 | 266 | 333 | 875 | 32.21% |

The two common paths below are cache hits and GETs submitted to storage. The totals above also include GETs completed by the fallback path. Many late replies with a large residual came from cache hits on a free connection, even when the worker tried to read at least ten times during the exchange.

| Run | Path | GETs | Replies in band | Through handoff | Residual | Residual with free socket | Residual with ≥10 checks |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | cached | 700,962 | 50,974 | 34,050 | 7,313 | 5,701 | 7,299 |
| 1 | issued | 114,834 | 12,429 | 8,819 | 1,098 | 864 | 1,096 |
| 2 | cached | 701,634 | 656,839 | 85,966 | 656,705 | 0 | 656,705 |
| 2 | issued | 114,162 | 105,510 | 24,275 | 105,483 | 12 | 105,482 |
| 3 | cached | 701,601 | 643,956 | 96,380 | 643,799 | 0 | 643,799 |
| 3 | issued | 114,199 | 102,977 | 26,899 | 102,946 | 7 | 102,946 |
| 4 | cached | 701,750 | 47,408 | 31,575 | 6,041 | 4,778 | 6,014 |
| 4 | issued | 114,028 | 11,734 | 8,171 | 997 | 788 | 995 |
| 5 | cached | 176,035 | 170,887 | 4,866 | 170,716 | 154,717 | 170,714 |
| 5 | issued | 27,883 | 26,979 | 1,393 | 26,953 | 24,349 | 26,953 |
| 6 | cached | 176,095 | 3,529 | 1,568 | 911 | 766 | 910 |
| 6 | issued | 27,824 | 869 | 470 | 144 | 121 | 144 |
| 7 | cached | 176,064 | 2,991 | 1,418 | 805 | 726 | 803 |
| 7 | issued | 27,853 | 774 | 417 | 110 | 96 | 109 |
| 8 | cached | 176,061 | 171,590 | 4,977 | 171,365 | 151,811 | 171,365 |
| 8 | issued | 27,857 | 26,938 | 1,340 | 26,903 | 23,817 | 26,903 |

The SET columns use the same band. The last three columns cover all replies of the indicated type. There were no reversals in the ordering of the comparable durations through handoff. The first successful GET read and verification returned in the same measured step. This does not resolve time inside that step.

| Run | SET replies | Before issue | Publication | Through handoff | Residual | GET first and final stamps equal | Send marker longer than GET reply | Clock reversals |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 35,049 | 13,055 | 10,310 | 28,164 | 1,436 | 815,808 | 919 | 0 |
| 2 | 131,150 | 21,049 | 16,879 | 58,062 | 131,120 | 815,808 | 43 | 0 |
| 3 | 126,433 | 22,702 | 18,506 | 59,813 | 126,395 | 815,808 | 52 | 0 |
| 4 | 33,806 | 13,087 | 10,309 | 27,485 | 1,181 | 815,808 | 916 | 0 |
| 5 | 34,702 | 1,095 | 1,234 | 5,709 | 34,668 | 203,919 | 0 | 0 |
| 6 | 1,864 | 385 | 558 | 1,221 | 208 | 203,919 | 48 | 0 |
| 7 | 1,679 | 438 | 493 | 1,119 | 176 | 203,919 | 32 | 0 |
| 8 | 34,726 | 1,065 | 917 | 4,419 | 34,671 | 203,919 | 4 | 0 |

## Replaying each socket

These are sensitivity tests on the recorded costs. Keep the original order and scheduled time of each command. Its own cost starts at the later of that time and the previous reply on the socket. Subtract one interval from that cost, then recompute when every subsequent command can start. Preserve the full drain. The server columns clip any subtraction at the client's reply time. Each column changes one thing independently. None estimates how a real change would affect other requests or contention across sockets.

- **No GET read** removes observed storage read time from GETs. **No publication** removes each SET's time from submission to readiness, including data, descriptor and both barriers. It leaves the wait of other sockets intact. Every measured write still used both barriers.
- **No server** removes the entire recorded admission-to-send duration. **No longest gap** removes one longest client socket check interval per command.
- **Cap short** limits replies below 5 ms to 1 ms. **Cap long** does the same only to replies of 5 ms or longer. Use the same cap at both rates. Each socket has 1 ms between arrivals at 16,000/s and 4 ms at 4,000/s.
- **Residual alone** gives each command only the conservative residual described below, including zero other dispatch cost. It recomputes prior waiting using that cost on GETs and SETs.
- **No inbox** removes admission to dequeue for forwarded requests. **No queue** removes the time from dequeue to issue, starting at admission for a local command. **No SET overlap** removes only the portion of that queue interval that coincided with observed SET publication on the same owner.

The first table counts scheduled GETs still taking at least 250 µs. The second uses 47,185,920 ns, the lower edge of the [original virtual SSD incident's p99 bin](remote-ssd.md#which-gets-waited-the-entire-47-ms-before-send). That minute lacked the individual records required for this analysis.

| Run | Observed ≥250 µs | No GET read | No publication | No server | No longest gap | Cap short | Cap long | Residual alone | No inbox | No queue | No SET overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 119,979 | 115,209 | 113,568 | 29,857 | 93,743 | 98,222 | 96,062 | 10,996 | 103,648 | 70,800 | 105,363 |
| 2 | 815,808 | 815,808 | 815,808 | 815,808 | 815,808 | 815,808 | 815,808 | 815,807 | 815,808 | 815,808 | 815,808 |
| 3 | 815,808 | 815,808 | 815,808 | 815,808 | 815,808 | 815,808 | 815,808 | 815,802 | 815,808 | 815,808 | 815,808 |
| 4 | 120,213 | 115,834 | 112,829 | 30,560 | 88,465 | 100,577 | 90,237 | 9,517 | 104,325 | 71,288 | 105,913 |
| 5 | 203,918 | 203,917 | 203,918 | 203,880 | 203,912 | 203,918 | 203,918 | 203,734 | 203,916 | 203,918 | 203,918 |
| 6 | 6,254 | 5,979 | 6,138 | 2,989 | 4,834 | 6,077 | 5,309 | 1,219 | 5,181 | 5,605 | 6,037 |
| 7 | 5,563 | 5,291 | 5,360 | 2,262 | 4,391 | 5,387 | 4,445 | 1,073 | 4,633 | 4,471 | 5,185 |
| 8 | 203,914 | 203,914 | 203,914 | 203,843 | 203,907 | 203,914 | 203,914 | 203,650 | 203,913 | 203,914 | 203,914 |

| Run | Observed ≥47.186 ms | No GET read | No publication | No server | No longest gap | Cap short | Cap long | Residual alone | No inbox | No queue | No SET overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 29,068 | 27,227 | 24,023 | 15 | 13,825 | 20,071 | 2 | 0 | 22,582 | 3,908 | 19,446 |
| 2 | 814,484 | 814,460 | 814,462 | 814,263 | 814,390 | 807,263 | 814,267 | 814,209 | 814,394 | 814,479 | 814,480 |
| 3 | 815,081 | 815,040 | 815,066 | 814,924 | 815,034 | 814,525 | 814,854 | 814,905 | 815,034 | 815,036 | 815,070 |
| 4 | 43,090 | 41,530 | 36,742 | 3,542 | 20,040 | 34,629 | 521 | 158 | 35,643 | 18,992 | 33,912 |
| 5 | 6,748 | 6,718 | 6,723 | 4,744 | 6,547 | 6,090 | 0 | 3,251 | 6,659 | 6,634 | 6,738 |
| 6 | 1,556 | 1,474 | 1,357 | 88 | 707 | 1,364 | 0 | 0 | 1,350 | 646 | 1,176 |
| 7 | 1,375 | 1,322 | 1,084 | 5 | 687 | 1,221 | 0 | 3 | 1,102 | 233 | 857 |
| 8 | 16,159 | 15,600 | 15,223 | 6,234 | 14,636 | 8,595 | 0 | 4,200 | 14,841 | 13,308 | 15,078 |

Capping the longest replies at 1 ms left just 523 of 72,158 extremely late GETs across the two faster Linux runs. Yet it still left 186,299 above the 250 µs threshold. A fix that prevents spectacular stalls can easily miss the latency goal.

The last table counts scheduled seconds with more than 1% of their GETs at or above 250 µs. Reply only drops all dispatch time and measures each observed reply directly. Even at 4,000/s both Linux runs drained on time while missing the target in 26 or more seconds.

| Run | Observed | Reply only | No GET read | No queue | No server | Residual alone |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 55 | 54 | 54 | 50 | 45 | 26 |
| 2 | 60 | 60 | 60 | 60 | 60 | 60 |
| 3 | 60 | 60 | 60 | 60 | 60 | 60 |
| 4 | 59 | 59 | 59 | 57 | 50 | 19 |
| 5 | 60 | 60 | 60 | 60 | 60 | 60 |
| 6 | 34 | 33 | 34 | 34 | 19 | 10 |
| 7 | 26 | 23 | 25 | 25 | 14 | 9 |
| 8 | 60 | 60 | 60 | 60 | 60 | 60 |

## What the clocks measure

The [versioned client](../tools/latency.cpp) accepts `--trace-requests --versioned-capacity --windows-gaps --poll-workers 2`. It keeps a bounded history for up to 960,000 arrivals. Each connection has one outstanding command. All its keys are private to that connection. Every 8 KiB value repeats a key and version throughout its payload. SETs use the one-based arrival number. The client advances the expected version on acknowledgment and checks every GET against it.

The new mode appends five numbers to each relative CLIENT record after the usual socket, sequence, command, due time, first send attempt and verified finish. They give the end and length of the largest gap between socket checks, the return of the last successful write, the return of the first read that supplied plaintext and the number of read calls up to and including that read. Each time is in nanoseconds relative to the client schedule. A gap includes work in a socket call, checks of other sockets and time off CPU. Read calls can return without data. The additional clock reads, storage for the marks and server recording all have costs. The client writes the log only after its workers finish.

Use the existing Linux `towerd_expiry` test binary with a sealed, correctly sized request file. An ordinary server's tracing capacity may be smaller. The [join](../ci/versioned_report.py) matches only socket and sequence. It checks the seeded key schedule, operation, expected storage owner, stable socket assignment, expiry decision, timestamps, duplicate records, completion markers and full coverage of all arrivals. Each observed GET path and all overwrite probes must match the corresponding counters on each owner. A submitted GET measures the time from the recorded submission through observed completion. That interval can include other owner work. The per-second totals must match the client windows, including arrivals that finish during the drain.

A forwarded request can wait in two places before owner execution. It first goes through the inbox and can then queue on the destination. Before issue includes all time from admission to issue. Owner queue covers the part after dequeue, starting at admission on a local command. Through handoff is the full interval from admission until the result is available on the socket owner. For a local command it ends at reply readiness. For forwarded commands it includes return to the socket owner. The final server interval, Write return, ends when TowerDB observes that its output buffer is empty. The operating system may already have delivered bytes to the client. The full server duration can therefore exceed a client reply interval. Clock reversals count cases where even the interval through handoff exceeds first send attempt through first successful read. Compare durations on the two monotonic clocks assuming comparable clock rates, never their absolute readings.

For each request the conservative **residual** starts with the time from the client's completed write to its first successful read. Subtract the entire server interval from admission through the final send marker. Also subtract the single largest measured client gap. Clamp at zero. These subtractions can overlap. They deliberately give the server and one client gap every opportunity to explain the delay. The remainder can include waiting for admission, transport in either direction, TLS and other client delays. It cannot locate packet delay or prove a cause. Tight polling means every socket check interval was below 50 µs. A free socket had no wait for the previous reply at its scheduled arrival.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with CPUs 0–11 available and a native macOS client built with TLS. The [driver](../ci/versioned_pair.py) creates new temporary RAM files on each run, binds the host port only on loopback and exchanges ephemeral credentials in a private directory. The storage and management ports stay inside the guest. The raw joined inputs require about 1.4 GB. Keep them outside the working tree.

```sh
set -eu
out=$(mktemp -d)
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target latency
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd towerd_expiry latency
  '
python3 -B ci/versioned_pair.py "$out/build" "$out/fast"
python3 -B ci/versioned_pair.py "$out/build" "$out/slow" --low
python3 -B ci/versioned_report.py pack "$out/fast" "$out/slow" "$out/packed"
```

The [archive](results/versioned-pair) contains client windows, recovery and device counters, per-path totals and replay counts by scheduled second, plus the largest residual example in each nonempty band per second and path. Hashes identify both raw inputs and both executables. The archive supports consistency checks and table regeneration. Recomputing the individual replay clocks requires the raw input files. The [tests](../tests/versioned_endpoints.py) cover independent clock offsets, malformed samples, return markers after client verification and queue replay. A [socket test](../tests/request_trace.py) checks the actual client and server protocol.

```sh
python3 -B ci/versioned_report.py
python3 -B tests/versioned_endpoints.py
```
