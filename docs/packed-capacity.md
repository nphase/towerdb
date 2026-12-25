# Checking 4,194,304 live keys through a restart

**Both cold restarts recovered 4,194,304 live keys. Both minutes missed the latency target.** All 288,384 durable SETs succeeded across the two runs. Scheduled GET p99 was 280 ms and 705 ms against a 250 µs goal. Each trial here covered 0.004194304% of 100 billion. All traffic stayed inside a shared Linux VM with RAM-backed storage.

A [follow-up with less free space](packed-wrap.md) checks the same 4,194,304 keys after every owner retired a full log. It separates controller writes for foreground updates from those for cleaning. A [later test with packed appends](append-packing.md) recovered 6,553,600 keys on the same smaller namespaces.

## Population and workload

Each key is a 256-byte binary string. The first eight bytes hold a little-endian ID from 0 through 4,194,303. The suffix contains bytes 0 through 247. The value repeats the ID and the last acknowledged version in 16-byte blocks. Fresh records have version zero. A successful SET records its one-based arrival number. These payloads are deliberately repetitive.

The distribution is illustrative and fits the available RAM. Each group of 128 keys has 112 values of 128 bytes, 15 of 512 bytes and one of 8 KiB. XORing the low seven bits of the ID with the next seven rotates the large value across client connections. The average value is 236 bytes. Values occupy 989,855,744 bytes and keys another 1,073,741,824 bytes. The [one-million-key test](live-capacity.md#one-million-full-values) used 8 KiB for every value and held more payload.

The [client](../tools/latency.cpp) uses eight loaders to issue single-owner MSETNX commands on an empty, durable database. Each worker groups at most 32 pairs per owner and reserves 32 bytes of the 64 KiB frame for the command header. The load ends with an exact DBSIZE check. No other writers may share the database.

The timed workload covers the entire key range. Each of 16 mutually authenticated TCP connections owns its key stripe, with one outstanding request at a time. Two client threads poll replies. Each scheduled arrival chooses a uniform key within its stripe and has an 85% chance of being a GET. Identical random seeds give both minutes 815,808 GETs and 144,192 SETs at 16,000 scheduled operations/s. SETs changed 141,860 distinct keys, and 14,001 GETs read a changed value. The workload uses persistent keys, without TTL churn.

## Latency by size

| Trial | Load s | GET p99 ms | GET p99.9 ms | Late | Late without prior wait | Missed seconds | Ready s | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| initial | 9.66 | 279.970 | 546.308 | 47,846 | 29,165 | 45 | 4.30 | 4,194,304 |
| full | 12.65 | 704.643 | 781.189 | 56,488 | 35,950 | 38 | 2.82 | 4,194,304 |

| Bytes | Keys | GETs | SETs | Late GETs | Allowed | GET p99 ms | GET p99.9 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 128 | 3,670,016 | 713,905 | 126,156 | 49,380 | 7,139 | 704.643 | 781.189 |
| 512 | 491,520 | 95,506 | 16,903 | 6,637 | 955 | 703.594 | 782.238 |
| 8,192 | 32,768 | 6,397 | 1,133 | 471 | 63 | 721.420 | 780.141 |

Only the repeat, labeled **full**, collected per-size latency. Every class exceeded its own late-read allowance. The 8 KiB values accounted for 0.78% of reads. An overall p99 can pass even if every read of that size misses, so check the classes separately. The first run finished all commands within the minute. The repeat had one command left and drained in 120 µs. Both runs include the time from scheduled arrival to verified reply, including drain.

## Why the queue matters

The initial minute had **279.45 ms of dispatch delay at p99**. The elapsed time between send and verified reply was 882.7 µs at p99. These percentiles describe different sets of requests and cannot be added or subtracted. Subtracting only the time each GET waited for its own connection’s previous reply left 29,165 late GETs and an estimated p99 of 899–900 µs. This is arithmetic on observed arrivals. Serving requests concurrently could change the service times.

The repeat added per-size histograms and a [clock observer](../tools/poll_watch.hpp) on guest CPU 7. The polling threads used CPUs 10 and 11. A slow exchange takes at least 5 ms from the later of scheduled arrival and completion of the preceding reply. The client assigns later GETs waiting in that queue to the most recent such exchange. A time gap qualifies only with at least 5 ms of overlap. All of these delays count in the reported client p99.

| Overlap of at least 5 ms | Slow exchanges | Late GETs behind them | Prior wait, s |
|---|---:|---:|---:|
| Both pollers and observer | 107 | 145 | 51.007 |
| Own poller only or partial overlap | 43 | 187 | 127.041 |
| No matching poller gap | 722 | 33,065 | 13647.059 |

| Head | Exchanges | Before send only | Reply only | Both | Combined | Subsequent late GETs | Their prior wait, s |
|---|---:|---:|---:|---:|---:|---:|---:|
| GET | 464 | 0 | 456 | 0 | 8 | 21,949 | 9226.480 |
| SET | 258 | 0 | 256 | 0 | 2 | 11,116 | 4420.579 |

Common gaps of at least 5 ms totaled 132.971 ms. Of this time, 103.847 ms fell in the previously predicted interval.

| Arrival second | GETs | Late GETs | Late without prior wait | Backlog at end | GET p99 ms | Dispatch p99 ms | Reply p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 51 | 13,655 | 1,080 | 947 | 29 | 1.438 | 0.654 | 0.913 |
| 52 | 13,534 | 2,313 | 1,645 | 1,352 | 751.829 | 750.780 | 15.991 |
| 53 | 13,592 | 13,592 | 7,469 | 12,257 | 800.063 | 799.015 | 5.136 |
| 54 | 13,579 | 13,425 | 4,905 | 177 | 525.861 | 524.812 | 2.830 |
| 55 | 13,680 | 2,238 | 1,798 | 1 | 4.727 | 4.039 | 1.608 |

The repeat began 18.012 seconds into the wall-clock minute. The [previous prediction](versioned-pulse.md) of a pause between 9.5 and 10.5 seconds into each minute corresponds to 51.488–52.488 seconds after the start. The largest backlog was at the end of arrival second 53. Every GET due in that second was late. Across the full minute, the estimated p99 after subtracting the preceding wait on each socket was still 946–947 µs.

Of the 33,397 late GETs queued behind a measured slow exchange, 33,065 followed an exchange with no matching gap on its own poller. In 712 of those 722 exchanges, the wait from send through verified reply alone reached 5 ms. The count includes TLS, server queues, storage and time to process the response. These clocks cannot attribute the delay to a particular component. The [follow-up](packed-timing.md) matches new runs of this workload to the database and NVMe/TCP target on the same clock. Avoid treating the difference between two minutes on a shared guest as an instrumentation cost or a prediction for physical SSDs.

## Controller accounting and restart

The [fixture](../ci/packed_capacity_trial.py) uses a native reactor on each of guest CPUs 2, 4, 6 and 8. An SPDK NVMe/TCP target on CPU 1 exports four temporary RAM-backed namespaces of 300,032 pages each with 4 KiB pages. Each reserves 512 pages for descriptor rotation and two guards. The eight-byte index and circular log run without a data cache. The automatic cleaning trigger is 95%.

| Owner | Keys | Batches | Initial pages | SETs | SET commits | Final pages | Replay windows | Extra probes | Extra scan reads |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1,048,318 | 32,765 | 239,107 | 35,643 | 35,060 | 274,743 | 8,586 | 53 | 104 |
| 1 | 1,048,636 | 32,775 | 239,211 | 36,234 | 35,549 | 275,369 | 8,606 | 58 | 114 |
| 2 | 1,049,344 | 32,795 | 239,078 | 36,170 | 35,474 | 275,054 | 8,596 | 68 | 132 |
| 3 | 1,048,006 | 32,754 | 239,048 | 36,145 | 35,489 | 275,144 | 8,599 | 52 | 102 |

The [page counter](../tests/packed_pages.cpp) routes every ID and models each partial batch independently of the server. A record includes 20 bytes of metadata. Sealing a partial page at a command boundary, or when the next header or record would no longer fit, puts 956,444 data pages on the initial images. That averages **934 bytes of log space per 512-byte encoded record**. Including 131,089 MSETNX publications, four initial descriptors and eight guards, the load accounts for 4,454,584,320 controller bytes.

The repeat ended with 1,100,310 committed data pages. The fullest owner reached 91.94% of its data area. No owner wrapped or reclaimed space. Target writes totaled 5,623,738,368 bytes. Subtracting the initial load leaves **1,169,154,048 bytes for 34,083,840 value bytes** in timed SETs, or **34.30×**. This includes data pages and commit metadata. The VM provides no NAND wear measurement. At the observed average, 100 billion initial records would consume about 93.4 TB of log data alone before any spare capacity. That is a linear estimate for this mix and batching pattern. It excludes updates, descriptor reservations and any routing imbalance.

After all replies, the fixture sends SIGKILL to TowerDB and then to the target. The new target reuses the same namespace IDs. The startup clock starts before launching TowerDB and includes mutual TLS authentication. It excludes target setup and the subsequent verification scan. The eight-deep [replay queue](replay-depth.md) scans committed pages in order. The reporter reconciles the scan with target counters, including 24 attach and metadata operations covering 528 pages per controller. Extra probes count candidate reads beyond one for each replacement. The scan column counts extra reads beyond one GET and one PTTL per key.

The [independent Python checker](../tools/stream_check.py) replays the choices on every socket and checks each reported acknowledgment. It compares every recovered byte, requires PTTL of −1 for each key and verifies the final population. Both reopened targets reported zero bytes written during restart and verification. Image hashes before and after the scan matched. The VM stayed powered. The test covers process loss after a drained workload. Power interruption, cleaning under sustained load, SSD endurance and a 100-billion-record deployment remain unverified.

## Reproduce

Build the [Linux allocator image](allocator.md#reproduce) first. The larger run used 14 guest CPUs and about 7.75 GiB of guest RAM. Use at least 12 CPUs and 5 GiB of shared-memory space. Run one fixture at a time. The script uses temporary files on the container's shared-memory filesystem and accepts no device paths. The initial and repeat trials used the same server binary.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" \
  towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd latency
  '
run_capacity_trial() {
  docker run --rm --init --network none --shm-size=5g \
    -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" \
    -w /bin-test -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib \
    towerdb-allocator python3 -B /src/ci/packed_capacity_trial.py "$@"
}
run_capacity_trial /out/pilot.json --pilot
run_capacity_trial /out/full.json
gzip -dc "$out/full.txt.gz" > "$out/client"
python3 -B tools/stream_check.py --deadlines --timing --wait-bounds "$out/client"
```

To run the client separately, use `--versioned-mix --preload-msetnx OWNERS --windows-stream --poll-workers N` with the same endpoint arguments as the [fixed-width version stream](versioned-stream.md). Supply 8192 as the maximum value size. The population must divide evenly across sockets, with at most 8,388,608 keys in the default streamed mixed-width mode. The client and verifier each use up to 64 MiB for dense version history. The [sparse option](sparse-acks.md) supports up to 100 billion IDs and 4,194,304 scheduled commands. The fixed-width limit remains 4,194,304. The benchmark writes to the entire population. Use an empty, isolated database.

To check the archived evidence, build `packed_pages` and run `python3 -B ci/packed_capacity.py build/packed_pages`. The [reporter](../ci/packed_capacity.py) checks the complete [repeat stream](results/packed-capacity/full.txt.gz) against the [recovery report](results/packed-capacity/full.json). For the [first run](results/packed-capacity/initial.json) only the summary and hashes were retained. The reporter checks that run’s schedule, owner totals and controller accounting against the repeat and the page model.

An extra 65,536-key pilot shared CPUs with the initial run’s recovery scan. A GET made no progress for five seconds, so the client failed the pilot. An isolated retry and the subsequent pilot with the clock observer passed. The timeout remains unexplained. The two full timed minutes ran separately. The scans took 263 and 334 seconds, respectively, with other local tests sharing the machine during verification. The reported client hashes identify the measured builds, before a later argument check rejecting owner-routing mode on the new client.
