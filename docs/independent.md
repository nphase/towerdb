# Independent reads during hot writes

**22 of 24 runs** accepted every scheduled operation with GET p99 under 250 µs. The 93% trigger with `--scale-reclaim` handled every write in both scheduled traffic and abrupt bursts. It used about a quarter fewer engine page writes under sustained traffic than the 90% scaled setting. This result is specific to one virtualized shard, 16 hot keys and independent GETs. Eleven of 288 one-second windows missed 250 µs.

The scheduled runs offered 4,608,000 requests. All replies arrived by their 12-second deadlines, including five refusals. All 41,184 post-kill version checks passed. There is no client-side retry or warm-up exclusion.

## Workload

The [mixed-record client](../tools/latency.cpp) separates read and write traffic by key **and** connection. That removes a direct dependency on a preceding SET reply. The two polling threads still share CPU time across the twenty sockets. This is a different workload from the [four-owner tests](prefix.md#mixed-traffic), where a GET could follow a slow write on the same connection. Comparing those numbers cannot isolate the effect of this change.

Each [trial](../ci/independent_trial.py) used one durable owner, 16 MiB of RAM-backed SPDK NVMe/TCP, no value cache, authenticated TCP loopback and an empty log. The owner was pinned to guest CPU 2, the target to 1 and two client workers to 10 and 11. Both reactors used the same depth of eight, grouped publication, asynchronous overwrite probes and relocation, combined relocation writes, paced groups and queued GET progress. The Seastar runs used epoll. The container could not enable its perf event stall detector or real-time scheduling for its timer thread.

1. Preload 1,716 records one at a time in the [same layout as the versioned burst](prefix.md#mixed-record-sizes). This uses 3,447 data pages in a 4,094-page span. The first 16 keys have 256-byte keys and 8 KiB values. The rest cycle through 8, 64 and 256-byte keys with 1, 4 and 8 KiB values respectively.
2. Schedule 16,000 operations/s for 12 seconds. In each block of 20 absolute arrivals, sockets 0, 7 and 14 issue SETs. They cycle through three disjoint subsets of the first 16 keys, one writer per key. A version is the scheduled slot plus one. Preload versions are zero.
3. The other 17 sockets choose among unchanged keys with independent seeded generators. Each run verified 54,085 small, 54,468 medium and 54,647 large GETs byte for byte. Every second has exactly 13,600 reads and 2,400 attempted writes. A storage refusal counts as an error even if the client drains all requests. No retries.
4. Save the refused slots and last acknowledged version for each writer key. Take an INFO snapshot, send SIGKILL and reopen with the native reactor. Verify the entire population against the client's ledger. The [report](../ci/independent_report.py) reconstructs the versions from the schedule and refused slots, including the per-second refusal counts. It reconciles byte and page totals, foreground and maintenance commits, and latency sums across all three widths.

The percentiles include time from scheduled arrival through the verified reply. **Seconds over budget** counts one-second windows with GET p99 at or above 250 µs. A request belongs to its scheduled window even when a previous reply occupies that socket. The page counters include preload and maintenance through INFO. Recovery can perform more cleaning after the snapshot. Device wear and physical power failures remain untested.

## Comparing 90% and 94%

[All 16 runs](results/docker-independent.jsonl) reached the GET p99 target. Fourteen also accepted all writes. The first two native runs at 94% refused five writes between them. The 90% runs accepted all writes at a cost of 1.26–1.28 million engine pages per run, versus about 864,000 at 94%. In one Seastar run GET p99 was 94.2 µs and p99.9 was 10.52 ms.

| Run | Trigger | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Pages moved | Pages written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-fixed-1 | 94% | 4 | 65.4 | 1.13 | 189.2 | 1 | 654,607 | 863,940 |
| native-scaled-1 | 94% | 1 | 63.9 | 2.20 | 781.3 | 1 | 654,841 | 864,241 |
| native-scaled-1 | 90% | 0 | 51.3 | 0.16 | 171.3 | 1 | 1,026,190 | 1,282,045 |
| native-fixed-1 | 90% | 0 | 53.6 | 0.15 | 178.9 | 0 | 1,021,789 | 1,277,098 |
| native-fixed-2 | 90% | 0 | 62.7 | 1.17 | 218.6 | 1 | 1,007,889 | 1,261,458 |
| native-scaled-2 | 90% | 0 | 61.0 | 0.24 | 206.1 | 1 | 1,019,626 | 1,274,652 |
| native-scaled-2 | 94% | 0 | 58.9 | 0.15 | 463.9 | 0 | 654,951 | 864,371 |
| native-fixed-2 | 94% | 0 | 54.8 | 0.15 | 167.4 | 0 | 654,871 | 864,274 |
| seastar-fixed-1 | 94% | 0 | 64.3 | 0.19 | 176.1 | 0 | 654,871 | 864,277 |
| seastar-scaled-1 | 94% | 0 | 94.2 | 10.52 | 1,486.8 | 1 | 653,994 | 863,288 |
| seastar-scaled-1 | 90% | 0 | 58.8 | 0.17 | 174.1 | 0 | 1,026,517 | 1,282,410 |
| seastar-fixed-1 | 90% | 0 | 56.1 | 0.14 | 171.3 | 0 | 1,026,883 | 1,282,826 |
| seastar-fixed-2 | 90% | 0 | 73.0 | 0.41 | 204.0 | 0 | 1,021,311 | 1,276,537 |
| seastar-scaled-2 | 90% | 0 | 108.8 | 4.92 | 1,390.6 | 1 | 1,015,848 | 1,270,366 |
| seastar-scaled-2 | 94% | 0 | 58.6 | 0.14 | 475.1 | 0 | 655,080 | 864,515 |
| seastar-fixed-2 | 94% | 0 | 59.0 | 0.15 | 162.6 | 0 | 654,895 | 864,310 |

## Why try 93%

At 94%, the log starts cleaning at 3,844 pages, leaving 235 pages for foreground writes after reserves. At 93%, it starts at 3,803, leaving 276. To pass 1,700 live extents at the [scaled limit](prefix.md#counting-extents) of 20 per turn takes at least 85 turns. A three-page SET per turn would use 255 pages. This estimate ignores grouping, the exact location of obsolete records and background progress between arrivals. It predicts a useful comparison point for this layout. It cannot guarantee admission.

### Burst check

In the [additional burst runs](results/docker-prefix-middle.jsonl), 93% with scaled cleaning accepted all 320 writes every time. The fixed window refused twelve in each run. The same test with scaled cleaning had two refusals at 94% and zero at 90%. Every version matched on reopen. These paused bursts are separate from latency totals.

| Run | Trigger | Accepted | Refused | Limit hits | Joined SETs | Pages relocated | Pages written | Recovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-fixed-1 | 93% | 308 | 12 | 12 | 212 | 3,399 | 10,044 | 1,716 |
| native-scaled-1 | 93% | 320 | 0 | 0 | 179 | 3,498 | 10,239 | 1,716 |
| native-scaled-2 | 93% | 320 | 0 | 0 | 179 | 3,498 | 10,239 | 1,716 |
| native-fixed-2 | 93% | 308 | 12 | 12 | 212 | 3,399 | 10,044 | 1,716 |
| seastar-fixed-1 | 93% | 308 | 12 | 12 | 212 | 3,399 | 10,044 | 1,716 |
| seastar-scaled-1 | 93% | 320 | 0 | 0 | 179 | 3,507 | 10,249 | 1,716 |
| seastar-scaled-2 | 93% | 320 | 0 | 0 | 179 | 3,507 | 10,249 | 1,716 |
| seastar-fixed-2 | 93% | 308 | 12 | 12 | 212 | 3,399 | 10,044 | 1,716 |

### Scheduled check

[All eight scheduled runs at 93%](results/docker-independent-middle.jsonl) accepted every write. Scaled cleaning averaged 939,434 engine pages per run, 26.5% fewer than at 90% and 8.7% more than at 94%. Native scaled GET p99 stayed at 54–56 µs. Seastar reached 59 and 112 µs. The first Seastar scaled run also had 15.22 ms GET p99.9 and 7.04 ms SET p99. The first native fixed run had 23.63 ms GET p99.9. These short trials support testing 93% further on this layout. Keep the production choice open until testing other record distributions, longer runs and physical devices.

| Run | Trigger | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Pages moved | Pages written |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| native-fixed-1 | 93% | 0 | 117.8 | 23.63 | 8,167.4 | 2 | 718,887 | 936,233 |
| native-scaled-1 | 93% | 0 | 56.2 | 0.13 | 424.4 | 0 | 722,367 | 940,221 |
| native-scaled-2 | 93% | 0 | 54.3 | 0.13 | 418.8 | 0 | 722,359 | 940,213 |
| native-fixed-2 | 93% | 0 | 54.5 | 0.15 | 170.2 | 0 | 722,143 | 939,963 |
| seastar-fixed-1 | 93% | 0 | 73.5 | 0.83 | 198.7 | 0 | 721,296 | 938,991 |
| seastar-scaled-1 | 93% | 0 | 111.9 | 15.22 | 7,036.9 | 1 | 719,556 | 937,014 |
| seastar-scaled-2 | 93% | 0 | 58.8 | 0.19 | 455.7 | 0 | 722,424 | 940,287 |
| seastar-fixed-2 | 93% | 0 | 60.2 | 0.21 | 168.4 | 1 | 722,208 | 940,032 |

## Reproduce

Build the [Seastar fixture](runtime.md#reproduce). The original ARM64 Docker runs used its [allocator image](allocator.md#reproduce) with the system allocator. Each label creates a fresh RAM target. Use at least 12 guest CPUs.

```sh
out=$(mktemp -d)
for suite in prefix-reads-16000 prefix-width-middle prefix-reads-middle; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
        towerdb-allocator bash /src/ci/stall.sh "$suite" || exit 1
done
python3 -B ci/independent_report.py "$out"
python3 -B ci/prefix_report.py --middle "$out"
python3 -B ci/independent_report.py --middle "$out"
```

[Socket tests](../tests/mixed_records.py) check every generated command and refusal handling with both client drivers. To reproduce the published tables, run `python3 -B tests/prefix_results.py`. The [validation register](validation.md#recent-latency-and-capacity-checks) includes the scheduled trials and excludes all paused bursts.
