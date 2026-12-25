# Ten million live keys after a process interruption

**All four fresh servers verified 10,000,000 values and expiries. Every measured second missed the 250 µs GET p99 goal.** This run reached 0.01% of the target of 100 billion live keys. The [100 billion index entries](word-index.md) used synthetic addresses. TowerDB remains a single-node alpha.

## What survived

The server ran on a shared ARM64 Linux guest with four RAM-backed SPDK NVMe/TCP controllers, four native owners and the word index. The client sent 16,000 scheduled requests per second with the 85/15 read/write mix, 16 mutually authenticated TLS connections and 16 pipeline slots per connection. Keys were 256 bytes and the mixed values were 128 bytes, 512 bytes or 8 KiB. The [earlier scan](sparse-scan.md) used the same storage allocation.

The [driver](../ci/sparse_epoch_trial.py) stopped the writer after receiving the window for second 63 of an 80-second schedule. After 40 ms it killed the process with requests outstanding. The surviving client recorded each connection's confirmed prefix and unresolved commands. The SPDK target restarted over the same files. On each fresh server, 32 [verification workers](sparse-scan.md#what-the-verifier-checks) checked the confirmed keys, with separate GET and PTTL checks for uncertain keys. The owner state, recovery decisions and image hashes agreed. Controllers recorded zero writes across all four reopens.

| Replies | Acknowledged SETs | Changed keys | Changed above prior range | In flight | Pending SETs | Previous values | New values | Checked per open |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,008,032 | 151,214 | 150,122 | 8,410 | 256 | 39 | 39 | 0 | 10,000,000 |

Changed keys above the prior range have IDs of at least 9,437,184. All 39 unresolved SETs returned their last acknowledged value after restart. The [client ledger](results/ten-million/epochs/ledger.jsonl), [compressed stream](results/ten-million/epochs/stream.txt.gz) and [device results](results/ten-million/result.json) let the [report](../ci/ten_million_report.py) reconstruct the write prefixes and reconcile owners with the recovered population. This test covers process loss. Testing acknowledged writes through physical power failure remains open.

The first launch accepted the size switch but selected the default 1,048,576 keys. We stopped that run before the planned interruption. The corrected launcher passes a required workload plan to the fixture. The archive test checks its binding, the client header and per-owner population independently.

## Queueing at high occupancy

| Seconds | GETs | SETs | Refused | Late GETs | Missed seconds | Worst second | Worst GET p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 63 | 856,790 | 151,210 | 0 | 592,427 | 63 | 18 | 1916.797 |

The 63 complete seconds cover 1,008,000 scheduled arrivals. Another 32 replies, including four SET acknowledgments, arrived before interruption. The table reports the worst one-second percentile. The planned 80-second schedule did not finish.

| Seconds | GETs | Peak boundary backlog | Wait ≥47.185920 ms, minimum | Still late after slot release | Slot wait p99 ≥ ms |
|---|---:|---:|---:|---:|---:|
| 60 | 815,870 | 24,547 | 254,956 | 584,931 | 1342.753307 |
| 63 | 856,790 | 24,547 | 254,956 | 592,427 | 1339.117210 |

Backlog counts all commands due but unfinished at a second boundary. It includes requests the client has yet to send. The 256 pipeline slots limit concurrent exchanges. They cannot limit the number of scheduled arrivals waiting for one of those slots. In the first 60 seconds, **at least 254,956 GETs waited 47.185920 ms for a slot**, the threshold used in the [remote SSD investigation](remote-ssd.md#what-caused-the-47-ms-tail). All 592,427 late GETs in the 63 seconds still missed 250 µs after subtracting just this wait. A slot becoming available still leaves dispatch, network, server work, ordered reply delivery and verification.

The slot wait p99 column is a conservative lower bound from the complete seconds. It also bounds scheduled GET p99 from below. It comes from the following procedure.

1. For each second, rank GETs by decreasing wait for their pipeline slot. That wait is part of dispatch time, which is part of scheduled latency. Each wait rank is bounded by the same rank in either longer interval.
2. Give the slowest 0.1% the maximum scheduled latency, the next ranks through 1% the scheduled p99.9, and the rest the dispatch p99. Use integer floors for both tail counts. Once the exact number of late GETs is exhausted, cap the remaining waits at 249,999 ns.
3. For a threshold in nanoseconds, give every rank the smaller of its ceiling and the threshold minus one. If the observed total slot wait is larger, fill the ranks with the largest remaining allowances first. This gives the fewest GETs that must reach the threshold.
4. Add those minimum counts across disjoint seconds. Binary search for the largest threshold that forces more than one percent of GETs to reach it. The [tests](../tests/ten_million_archive.py) compare this calculation to known per-request timings, including ties and exact threshold values.

The host ran regression tests concurrently and exhausted its temporary disk space during recovery scans. We retained the verified counts and raw timings for diagnosis. The elapsed times cannot establish a speedup or isolate the cause of the queue. Repeat on dedicated client and storage hosts with sufficient memory and disk headroom.

## Load, cleanup and recovery I/O

The four images occupied 6,643,777,536 bytes. Each owner had 405,504 pages including 514 reserved pages. The initial page counts come from replaying the packing rules for every routed key and checking the observed preload command counts. The writer began cleaning at 90% with separate write and cleaning commits.

| Owner | Keys | Initial pages | Initial fill | Retired ≥ | Recovered pages | Generation |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 2,499,819 | 363,251 | 89.694% | 440,800 | 364,486 | 144,678 |
| 1 | 2,500,790 | 362,836 | 89.591% | 429,161 | 364,486 | 143,851 |
| 2 | 2,498,442 | 361,528 | 89.268% | 392,905 | 364,486 | 141,016 |
| 3 | 2,500,949 | 362,814 | 89.586% | 414,470 | 364,486 | 141,986 |

All owners entered cleanup. The conservative lower bound on retired data pages totals 1,677,336. The calculation subtracts two guard pages, one descriptor per recovered generation, all recovered data pages and an allowance for a final unpublished command on each owner. Target bytes do not measure physical NAND wear.

| Pass | Reads | Open s | Scan s | Keys/s | Startup bytes | Scan reads | Scan bytes | Array bytes saved |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Pages | 4.473 | 34.233 | 292,119 | 6,234,431,488 | 7,914,968 | 33,059,725,312 | 0 |
| 2 | Sectors | 6.797 | 73.366 | 136,303 | 6,234,431,488 | 7,915,750 | 14,687,094,784 | 18,375,740,416 |
| 3 | Sectors | 15.546 | 69.886 | 143,090 | 6,234,431,488 | 7,915,192 | 14,684,685,312 | 18,375,864,320 |
| 4 | Pages | 7.881 | 67.608 | 147,912 | 6,234,431,488 | 7,914,982 | 33,059,782,656 | 0 |

Every open replayed full pages. After replay the verifier used [asynchronous paired reads](array-sectors.md) in every pass. Only the two middle passes enabled shorter reads on the same 512-byte logical sectors. Scan traffic dropped from about 33.06 GB to 14.69 GB, about 55.6%. Parallel workers divide the population differently between batches. All four scans retried 624 fingerprint collisions. Each checked the full binary key before accepting a value.

## Server memory

| Process | Stage | Resident MiB | Peak MiB |
|---|---:|---:|---:|
| Writer | loaded | 123.22 | 123.22 |
| Writer | stopped | 123.89 | 123.89 |
| Open 1 | opened | 121.41 | 121.41 |
| Open 1 | verified | 123.65 | 123.65 |
| Open 2 | opened | 121.41 | 121.41 |
| Open 2 | verified | 129.64 | 129.64 |
| Open 3 | opened | 121.41 | 121.41 |
| Open 3 | verified | 123.73 | 123.73 |
| Open 4 | opened | 121.41 | 121.41 |
| Open 4 | verified | 123.72 | 123.72 |

The fixture sampled the server's Linux `VmRSS` and `VmHWM` after preload, after stopping the writer, after each fresh startup and after each verification. Each restart has its own high-water mark. The server process excludes the target, storage images, operating system and clients. These figures cannot be extrapolated directly to 100 billion keys.

## Reproduce

To check the archive without starting a device, run the following from the repository root.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target packed_footprint
python3 -B ci/ten_million_report.py build/packed_footprint
ctest --test-dir build -R '^ten_million_archive$' --output-on-failure
```

To load the population, use the [isolated Linux image](allocator.md#reproduce) on a host with at least 13 guest CPUs and room for a 7,200 MiB container alongside the operating system. Check host free space for swap and temporary files before starting. Run the benchmark on its own and monitor the host during the scans. The container uses only disposable images and loopback networking.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --memory=4000m --memory-swap=4000m \
  -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator bash -ec '
    cmake -S /src -B /out/build -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build /out/build -j3 --target towerd latency live_verify
  '
docker run --rm --init --network none --shm-size=6500m --memory=7200m --memory-swap=7200m \
  -v "$PWD:/src:ro" -v "$out/build:/bin-test:ro" -v "$out:/out" -w /bin-test \
  -e LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib towerdb-allocator \
  python3 -B /src/ci/sparse_epoch_trial.py /out/ten --continuous --page-policy separate \
  --reclaim-window pages --sector-scans --pipeline-depth 16 --ten-million
python3 -B ci/ten_million_report.py build/packed_footprint --folder "$out/ten"
```
