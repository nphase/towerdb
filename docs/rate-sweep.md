# How the 500-connection client falls behind

**This guest missed the 250 µs GET p99 target at every tested rate.** At 400/s all four runs finished their work inside the minute, yet GET p99 ranged from 24.87 to 356.52 ms. Across 24 runs at 400–4,000/s, 21 finished with every request dispatched. Only 31 of the 564 one-second samples showed commands waiting for dispatch. Severe stalls at different rates and in different orders leave the sustainable rate unresolved.

Two measurements explain why clearing the backlog alone is insufficient.

- **Most deadline misses happened during a read.** Of 489,600 GETs, 436,661 were late. Of those, 328,664 (75.3%) crossed the threshold while awaiting the data read. In 322,981 GETs the data interval alone took at least 250 µs. Its p99 ranged from 2.37 to 16.22 ms.
- **The most delayed GETs spent most of their time waiting to send.** Across the slowest 1% of GETs per run, summed by duration, waiting for an earlier reply on the same socket occupied 75.3%, the owner window 16.6% and the owner queue 5.5%. Long stalls carry more weight in this calculation. The [original 47.25 ms incident](remote-ssd.md#what-caused-the-47-ms-tail) also showed prior-reply delay. These local timings cannot identify the exchange that started that remote stall.

**Keep coalescing optional.** With it enabled, the server issued 3,382 data commands for 7,628 grouped extents, saving 55.7% within those groups. GET p99 improved in seven of twelve pairs. At 4,000/s it improved in both orders, with 7,193 of 7,200 SETs verified by the scheduled deadlines compared with 6,244 for separate writes. At 1,600/s both pairs favored separate writes. At 800/s, switching order moved the long stall to the other policy. The 24 runs verified all 86,400 durable SET replies after drain and passed 384,000 post-restart checks.

The [follow-up](controller-reads.md) splits read time at the target, observes the owner's completion polls and measures overlap with synchronous file flushes on all four controllers.

## Method

The [earlier overload test](inbox.md) used 16,000 commands/s. Here every trial schedules **the same 24,000 commands** across 500 persistent mutual TLS sockets. The two client pollers share a 16-request limit per destination owner. Four native reactors each own one file-backed SPDK NVMe/TCP namespace. All processes share one ARM64 Linux Docker guest with one target poller. The server runs without a value cache. Both durability barriers and the limit of eight SETs per group stay enabled.

Within a series we load the last 16,000 IDs below 100 billion once. The driver stops both processes, copies all four controller images, syncs the copies and compares their hashes with the originals before **every** arm. Each arm reuses those namespace identities and replays the same seed, eight-byte keys, 8 KiB values, 20,400 GETs and 3,600 SETs. Of these SETs, 225 have a 100 ms TTL. The mutation sequence stays fixed. Timing can change which values expire before a read.

A uses separate data commands for a group. B enables `--coalesce-sets`. Both use the normal 75% cleaning trigger. At each rate we switch which policy starts the pair and then run the entire sequence in reverse. Higher rates shorten the run. This holds the logical overwrite count constant while changing the time available to clean, expire keys and clear queues. Repeats in one guest cannot establish a steady-state throughput guarantee.

## Reading the tables

- GET p99 covers the scheduled arrival through verification, including the drain. The client reports histogram bounds. Data p99 uses the exact nearest rank of the GET data submission to completion interval, with zero for GETs without that stage. It includes transport and completion polling. Neither is a physical SSD service time.
- At each second boundary count all commands due strictly before it and still unfinished. A reply verified exactly on the boundary counts as complete. Peak is the largest such sample. Seconds with unsent counts samples where at least one due command had yet to dispatch. A stall can fall between samples.
- Unsent includes waiting for the previous reply on that socket, dispatch work up to the first attempt to take a ticket, and waiting for the owner window. The remaining unfinished commands are in an exchange. The send timestamp is the client poll that obtains the ticket, before writing to TLS. The ticket wait can include time between polls.
- SETs by end counts verified SET replies by the final scheduled boundary out of 3,600. Drain measures time from that boundary through the last verified reply. Cold KiB counts controller writes during the subsequent recovery scan.

The [replay](../ci/rate_report.py) reconstructs the original socket and owner for each arrival, matches client and server timestamps and checks **every** per-second backlog and late GET count. It also reconciles completed commands and SETs per socket, SETs per owner and final drain time. Exactly 250 µs is late. The stage that used the last nanosecond of that budget and the stage that occupied most of a long wait can differ. For the latter measurement, we sum stage durations across the slowest 204 GETs in each trial, choosing the earlier slot first on ties. These durations can overlap across connections.

## Six rates in both orders

| Run | GET p99 ms | Data p99 ms | Peak | Seconds with unsent | Unsent at end | Unfinished at end | SETs by end | Drain ms | Cold KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-A-400 | 40.89 | 9.32 | 44 | 1/60 | 0 | 0 | 3,600 | 0.00 | 0 |
| 02-B-400 | 34.21 | 4.73 | 28 | 1/60 | 0 | 0 | 3,600 | 0.00 | 0 |
| 03-B-800 | 7.92 | 5.58 | 7 | 0/30 | 0 | 0 | 3,600 | 0.00 | 0 |
| 04-A-800 | 904.92 | 14.78 | 680 | 3/30 | 0 | 1 | 3,599 | 1.39 | 0 |
| 05-A-1200 | 13.55 | 7.50 | 18 | 1/20 | 0 | 2 | 3,599 | 3.13 | 0 |
| 06-B-1200 | 824.18 | 12.10 | 922 | 2/20 | 0 | 2 | 3,599 | 2.79 | 0 |
| 07-B-1600 | 18.84 | 6.07 | 8 | 0/15 | 0 | 4 | 3,598 | 7.97 | 0 |
| 08-A-1600 | 3.20 | 2.95 | 4 | 0/15 | 0 | 3 | 3,598 | 3.48 | 0 |
| 09-A-2400 | 1105.20 | 9.63 | 1,620 | 3/10 | 0 | 5 | 3,596 | 2.06 | 0 |
| 10-B-2400 | 3.91 | 2.98 | 5 | 0/10 | 0 | 2 | 3,599 | 1.96 | 0 |
| 11-B-4000 | 15.11 | 3.31 | 13 | 0/6 | 0 | 3 | 3,598 | 3.84 | 0 |
| 12-A-4000 | 1444.94 | 7.89 | 4,724 | 4/6 | 1,021 | 1,055 | 3,438 | 334.82 | 16 |
| 13-A-4000 | 2508.19 | 5.68 | 5,399 | 6/6 | 5,339 | 5,399 | 2,806 | 1747.11 | 8 |
| 14-B-4000 | 15.34 | 3.57 | 11 | 1/6 | 0 | 8 | 3,595 | 3.62 | 0 |
| 15-B-2400 | 5.82 | 3.65 | 7 | 0/10 | 0 | 4 | 3,598 | 2.13 | 0 |
| 16-A-2400 | 377.49 | 7.47 | 674 | 1/10 | 0 | 3 | 3,598 | 4.58 | 0 |
| 17-A-1600 | 6.42 | 3.71 | 50 | 1/15 | 0 | 2 | 3,599 | 0.89 | 0 |
| 18-B-1600 | 673.19 | 7.32 | 1,001 | 2/15 | 937 | 1,001 | 3,436 | 213.00 | 16 |
| 19-B-1200 | 3.49 | 2.93 | 18 | 0/20 | 0 | 18 | 3,596 | 17.91 | 0 |
| 20-A-1200 | 4.12 | 2.37 | 10 | 1/20 | 0 | 0 | 3,600 | 0.00 | 0 |
| 21-A-800 | 7.84 | 5.20 | 6 | 0/30 | 0 | 6 | 3,596 | 25.66 | 0 |
| 22-B-800 | 1281.36 | 16.22 | 797 | 3/30 | 0 | 3 | 3,599 | 1.07 | 0 |
| 23-B-400 | 356.52 | 7.73 | 57 | 1/60 | 0 | 0 | 3,600 | 0.00 | 0 |
| 24-A-400 | 24.87 | 5.76 | 22 | 0/60 | 0 | 0 | 3,600 | 0.00 | 0 |

## Isolating cleaning

The [second series](results/rates/control) uses a fresh seed and another set of images. It keeps SET coalescing on throughout. B starts cleaning at 75%. C moves the trigger to 92%, the first whole percentage that [bounds the scheduled writes](../ci/reclaim_reads_report.py) below the threshold on all four owners. The bound counts three data pages per initial record and SET plus a separate page per possible expiry deletion. At most 15,088 data pages are needed on the fullest owner, below the 15,189-page trigger. The 8,000/s workload lasts just three seconds.

| Run | GET p99 ms | Data p99 ms | Peak | Seconds with unsent | Unsent at end | Unfinished at end | SETs by end | Drain ms | Cold KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 01-B-4000 | 21.27 | 3.43 | 13 | 0/6 | 0 | 5 | 3,597 | 3.00 | 0 |
| 02-C-4000 | 143.65 | 5.63 | 238 | 1/6 | 0 | 2 | 3,599 | 0.20 | 0 |
| 03-C-8000 | 10.76 | 3.50 | 13 | 0/3 | 0 | 12 | 3,591 | 1.81 | 24 |
| 04-B-8000 | 2453.67 | 5.00 | 10,350 | 3/3 | 10,291 | 10,350 | 2,061 | 2151.54 | 8 |
| 05-B-8000 | 1325.40 | 3.16 | 4,356 | 3/3 | 4,292 | 4,356 | 2,961 | 996.15 | 8 |
| 06-C-8000 | 14.39 | 2.94 | 25 | 0/3 | 0 | 19 | 3,592 | 3.90 | 24 |
| 07-C-4000 | 2.21 | 1.89 | 5 | 0/6 | 0 | 2 | 3,599 | 0.17 | 0 |
| 08-B-4000 | 1465.91 | 9.86 | 4,895 | 3/6 | 2,664 | 2,728 | 3,197 | 688.49 | 0 |

At **8,000/s** both B runs had commands waiting for dispatch at every one-second boundary. They finished the schedule with 4,356 and 10,350 commands outstanding. C had zero waiting to dispatch at every boundary and 12 or 19 exchanges still in progress at the end. Scheduled GET p99 fell from 1.33–2.45 seconds to 10.76–14.39 ms. At **4,000/s**, changing the order reversed which policy had lower p99.

Across all four C trials, controller writes during the workload fell to 234,602,496 bytes from 635,133,952 in B. Those counters include background activity until process loss. C leaves obsolete data in place. This is a short control for the effect of cleaning. It measures neither steady-state write amplification nor NAND wear.

Even in C, 52,300 of 81,600 GETs spent at least 250 µs in the data interval alone. The next measurement should separate target service from transport and gaps between completion checks, with an independent client and physical storage. The same run needs to continue through repeated log reuse. Neither increasing the trigger nor switching the runtime is justified by this guest comparison.

## Accounting for cold writes

The driver kills the server and loses the target process after draining replies. A separate server opens the copied images at a 95% cleaning threshold and checks every value and TTL against the workload journal. The guest and its backing files stay powered.

In the first series, three cold scans recorded writes. The last live INFO sample in [12-A-4000](results/rates/12-A-4000/verified.json), [13-A-4000](results/rates/13-A-4000/verified.json) and [18-B-1600](results/rates/18-B-1600/verified.json) reported two, one and two more indexed keys respectively than the expected surviving population. The cold writes totaled 40 KiB, consistent with one deletion page and descriptor per key. INFO precedes the kill. We cannot establish which generations were recovered from that sample alone.

The [audit](../ci/recovery_audit.py) in the second series runs [offline replay](operations.md#inspecting-a-stopped-nvme-database) before and after the cold server. The target counters must stay unchanged during each offline inspection. During the cold scan, the service checks one outstanding expiry candidate per synchronous turn. Every drop in the indexed population must match the expected survivors, consume one tombstone page, advance the generation by one and write exactly 8 KiB including the descriptor. The test rejects any checkpoint or extra controller write. This isolates recovery activity from the measured workload.

For example, [03-C-8000](results/rates/control/03-C-8000/verified.json) removed one expired record on owner 0 and two on owner 3. Those owners wrote 8 and 16 KiB. Neither of the other owners wrote a page.

All eight cold scans passed 128,000 key checks. The four 8,000/s trials together accounted for eight expiry deletions and 64 KiB of controller writes. The four 4,000/s trials recorded no cold writes. Across both series, the checks cover 32 process restarts on 16,000 keys each. Physical power loss, independent-host durability and 100 billion simultaneous live keys remain untested.

## Reproduction

Use the [isolated image and CPU allocation](owner-window.md#reproduction) from the repository root. Each invocation creates new images, credentials and a new seed inside the disposable container. No host storage devices or external network access are required.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd towerctl latency route_counts
    python3 -B /src/ci/rate_sweep.py /out/runs
    python3 -B /src/ci/rate_sweep.py /out/control --rates 4000 8000 --cleaning-control --audit-recovery'
python3 -B ci/rate_report.py "$out/runs" --replay --markdown
python3 -B ci/rate_report.py "$out/control" --rates 4000 8000 --cleaning-control --replay --markdown
```

Rebuild the published tables from the [checked-in evidence](results/rates) without Docker using the following commands.

```sh
python3 -B ci/rate_report.py --markdown
python3 -B ci/rate_report.py docs/results/rates/control --rates 4000 8000 --cleaning-control --markdown
python3 -B tests/rate_profile.py
```

Omit `--markdown` for JSON lines. Each archive folder has the original client stream, recovery receipt and derived profile, including the two timing fingerprints. The [test](../tests/rate_profile.py) also replays the full client and owner recordings for [01-A-400](results/rates/01-A-400) and [12-A-4000](results/rates/12-A-4000). Other profiles retain summaries only. A fresh `--replay` needs both recordings for every run and checks existing summaries against them.
