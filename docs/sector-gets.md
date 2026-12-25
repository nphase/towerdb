# Reading fewer sectors per uncached GET

With 512-byte logical sectors, a maximum-size GET starting on a page boundary read **8,704 bytes instead of 12,288**. The target received the same number of reads. Total read volume fell 24.8% after including the unchanged overwrite probes. Scheduled GET p99 improved in ten short paired comparisons. None reached 250 µs. Keep `--sector-gets` off by default.

## How a record maps to sectors

The engine has the record's start offset at lookup time. It also needs the end to issue one transfer without fetching the header separately. The [12-byte index slot](storage.md#in-memory-read-hints) can spare one more bit because even the largest bank fits into 51 offset bits with the two sentinels. Three bits now store the index of the first end position that covers the record. The positions in bytes are 512, 1,536, 4,096, 4,608, 6,144, 8,192, 8,704 and 12,288 relative to the first page. These are conservative upper bounds. The table covers the common 1, 4 and 8 KiB payloads plus metadata, with all three page boundaries represented. The page count stays exact. The TTL bit and circular index counters retain their positions. Replay derives these hints from the record lengths. The disk layout is unchanged.

The [reactor](../src/reactor.hpp) rounds the start down and the upper bound up to the device sector size. [SPDK](../src/nvme.cpp) checks the owner's full extent and its covered range before submitting a single read. It exposes only the completed bytes to the decoder. A partial transfer bypasses the page cache. The [engine](../src/engine.cpp) checks the length, CRC, locator, full binary key and expiry. A fingerprint collision continues through normal lookup. On a device with 4 KiB sectors the ordinary full-page read path applies.

A shared ordinary GET must cover the exact same sectors. Every follower still has its own admission time, key, reply destination and place in the ordering checks. A later write must respect outstanding readers even after a disconnect. The option adds no queue, batching delay or per-key storage. With `--async-mget`, [packed array reads](array-sectors.md) can also combine ranges before submission. Inline arrays, overwrite probes, background reads, both durability barriers and all write operations remain unchanged. See [server options and counters](server.md).

- [Range tests](../tests/read_path.cpp) enumerate in-bank record lengths at every possible starting offset near the largest bank address. They cover sector sizes from 512 to 4,096 bytes and check corruption and truncation across a sector boundary.
- [Reactor tests](../tests/reactor.cpp) cover distinct slices of one packed page, matching slices for different keys, a nonzero prefix before a three-page record, detachment, collision fallback, TTL changes, short transfers and bad checksums.
- [198 additional interruption cases](../tests/crash.cpp) hold a shortened GET through each step of a single or grouped durable update. Half also join a second reader and drop the first connection. Only stable bytes reach a new engine. Every acknowledged update must survive and a group must be entirely old or entirely new.

## Restarting with sector reads enabled

The [eight socket cases](results/docker-sector-sockets.jsonl) cover the reverse path from the timed comparisons below. A native server first writes full pages with the option disabled. A two-key MSET puts a 3,800-byte value and an 8 KiB value together. The second header starts at byte 3,827. The target recorded two writes totaling 16,384 bytes, accounting for three packed pages and one descriptor. Each subsequent restart rebuilds the read hints with sector reads enabled.

The [fixture](../tests/runtime_shared.py) adds 250 ms of read delay to a disposable 512-byte-sector target. Eight clients issue a GET for another 8 KiB record. The submitting socket and one other client disconnect. A writer sends SET and GET together. All six surviving readers get the old version. The writer receives its acknowledgement followed by the new version. The target counts the GETs plus one full overwrite probe.

| Read sharing | GET submissions | Full probes | Bytes read | Cold verification bytes |
|---|---:|---:|---:|---:|
| Off | 9 | 1 | 90,624 | 21,504 |
| On | 2 | 1 | 29,696 | 21,504 |

The process is killed after the writer's reply. Native reopens Seastar's data and Seastar reopens native's data, four times each. All cold checks read the new version plus both packed records with sharing and cache disabled. After replay the target reports three reads totaling 21,504 bytes, consistent with two 8,704-byte transfers and one full page. These cases are separate from the timed trials. The initial eight-case pass checked the read counts. The published repeat also checks both setup writes.

## Maximum-size records

The [24 runs](results/docker-sector-gets.jsonl) used authenticated sockets on an isolated Linux VM, a 512 MiB SPDK RAM target over NVMe/TCP, durable writes, a circular log, zero page cache, read depth eight and no sharing. There was no TLS or physical SSD. Each fresh namespace started with 2,048 binary keys of 256 bytes and 8 KiB values. Two poll workers offered 16,000 commands per second for four seconds across 16 ordered sockets. Every run completed the same 54,418 GETs and 9,582 SETs. Zero hot keys means uniform access. The skewed schedule sends 90% of operations to 128 keys. The target added either zero or 120 µs per read, including probes.

N reads whole pages. S enables sector reads. Compare adjacent pairs in both orders. `four` is the native four-owner server with 250 µs polling. `idle` is the native single-owner control without that option. `seastar` uses its own single-owner event loop. RTT measures send through reply verification. Scheduled GET latency also includes time waiting to send. A GET is late at 250 µs.

| Runtime | LBA B | Hot keys | Delay µs | Run | Read MiB | GET p50 µs | GET p99 µs | RTT p99 µs | Late GETs |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| four | 512 | 0 | 0 | N1 | 750.00 | 26.9 | 645.1 | 511.5 | 1,704 |
| four | 512 | 0 | 0 | S1 | 564.00 | 26.0 | 557.1 | 438.3 | 1,349 |
| four | 512 | 0 | 0 | S2 | 564.00 | 25.7 | 533.5 | 438.8 | 1,308 |
| four | 512 | 0 | 0 | N2 | 750.00 | 26.4 | 549.9 | 462.8 | 1,345 |
| four | 512 | 0 | 120 | S1 | 564.00 | 150.0 | 750.6 | 652.3 | 3,219 |
| four | 512 | 0 | 120 | N1 | 750.00 | 150.8 | 767.0 | 693.2 | 3,356 |
| four | 512 | 0 | 120 | N2 | 750.00 | 151.3 | 770.0 | 669.7 | 3,319 |
| four | 512 | 0 | 120 | S2 | 564.00 | 149.5 | 744.4 | 652.3 | 3,168 |
| four | 512 | 128 | 120 | N1 | 750.00 | 154.4 | 174,063.6 | 1,894.4 | 12,333 |
| four | 512 | 128 | 120 | S1 | 564.00 | 151.0 | 816.1 | 699.4 | 3,648 |
| four | 512 | 128 | 120 | S2 | 564.00 | 150.0 | 790.5 | 695.3 | 3,678 |
| four | 512 | 128 | 120 | N2 | 750.00 | 151.3 | 817.2 | 697.3 | 3,680 |
| idle | 512 | 0 | 120 | S1 | 564.00 | 1,148.9 | 8,331.3 | 2,330.6 | 42,271 |
| idle | 512 | 0 | 120 | N1 | 750.00 | 1,349.6 | 9,338.9 | 2,334.7 | 44,048 |
| idle | 512 | 0 | 120 | N2 | 750.00 | 1,308.7 | 10,207.2 | 2,330.6 | 43,677 |
| idle | 512 | 0 | 120 | S2 | 564.00 | 1,171.5 | 9,257.0 | 2,302.0 | 42,518 |
| seastar | 512 | 0 | 120 | N1 | 750.00 | 1,247.2 | 9,961.5 | 2,424.8 | 42,664 |
| seastar | 512 | 0 | 120 | S1 | 564.00 | 1,112.1 | 9,060.4 | 2,416.6 | 41,762 |
| seastar | 512 | 0 | 120 | S2 | 564.00 | 1,120.3 | 9,420.8 | 2,428.9 | 41,678 |
| seastar | 512 | 0 | 120 | N2 | 750.00 | 3,723.3 | 50,266.1 | 2,748.4 | 48,803 |
| four | 4096 | 0 | 120 | S1 | 750.00 | 150.5 | 778.2 | 673.8 | 3,401 |
| four | 4096 | 0 | 120 | N1 | 750.00 | 150.0 | 726.0 | 666.6 | 3,194 |
| four | 4096 | 0 | 120 | N2 | 750.00 | 150.0 | 781.3 | 677.9 | 3,360 |
| four | 4096 | 0 | 120 | S2 | 750.00 | 150.5 | 810.0 | 700.4 | 3,582 |

The [runner](../ci/shared_get_trial.py) reads target byte and operation counters before preload and after the last timed reply. All 64,000 reads are accounted for. A full record has 8,468 bytes with key, header and CRC. Each shorter read saves 3,584 bytes, giving 195,034,112 fewer bytes per enabled 512-byte run. Every run wrote exactly 190,545,920 bytes, including preload and descriptor pages. No cleanup ran. After measurement the runner changes a marker per owner, kills the server and checks every value with full pages and cold caches. Single-owner runs reopen on the other runtime.

## Two large delays without a physical SSD

The four-owner hot N1 control and the single-owner Seastar N2 control reached GET p99 of 174.064 and 50.266 ms respectively. The other whole-page control in each pair ran much faster. Keep both outliers in the results. They make an average percentage speedup misleading.

| Control | Only eligible second | GET p99 bin floor | RTT p99 that second | Minimum waiting ≥80% behind earlier replies |
|---|---:|---:|---:|---:|
| Four owners, hot N1 | 4 | 173.801 ms | 6.103 ms | 392 of 544 |
| Seastar N2 | 3 | 50.201 ms | 2.851 ms | 361 of 544 |

In each case just one second had any GET as slow as the bottom of the run's p99 histogram bin. For the slowest 544 GETs, allow all round trips above that second's RTT p99 to be exceptions. For any other GET to spend less than 80% waiting behind an earlier reply, its remaining dispatch time plus RTT must exceed one fifth of the bin floor. Charge every nanosecond of remaining dispatch time across the entire run to that second. The [calculation](../ci/sector_get_report.py) uses the [same bound](../ci/pcie_tail.py) as the SSD analysis. It never subtracts two percentiles.

In the [original cloud minute](ssd-waits.md#before-the-client-sent-the-get), the 1, 4 and 8 KiB groups each had more than 46 ms of p99 delay before sending. Faster reads could reduce waiting on later requests. A GET's own transfer cannot recover time already spent in the queue.

This reproduces how waiting can amplify delays on ordered sockets even with a RAM target. It does not identify what first delayed either control or the [original cloud run](ssd-waits.md). The latency goal still includes that waiting.

## One minute under reclamation

The [four longer tests](results/docker-sector-cycle.jsonl) used a fresh 64 MiB 512-byte-sector RAM target with no injected delay. Four native owners served 20 authenticated sockets at 16,000 commands per second with one ordered socket per key, durable acknowledgements, up to eight SETs per group, asynchronous expiry and packing during reclamation above the 93% trigger. Each run started with 7,820 records. The [workload](../ci/cycle_ledger.py) pairs 8, 64 and 256-byte keys with 1, 4 and 8 KiB values. Each minute issued 816,000 GETs and 144,000 SETs including 9,000 writes with a 100 ms lifetime.

| Run | Refused | Cleanups | Shorter reads | MiB saved | GET p50 µs | GET p99 µs | RTT p99 µs | Late GETs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| pages 1 | 0 | 126,905 | 0 | 0.00 | 24.9 | 707.6 | 489.5 | 25,678 |
| sectors 1 | 0 | 126,944 | 769,799 | 2,154.26 | 24.3 | 852.0 | 490.5 | 27,468 |
| sectors 2 | 0 | 127,238 | 769,800 | 2,153.14 | 23.9 | 693.2 | 482.3 | 25,056 |
| pages 2 | 0 | 126,855 | 0 | 0.00 | 25.0 | 904.2 | 474.6 | 28,097 |

Shorter reads saved over 2 GiB of foreground GET traffic per enabled minute according to the owners. These counters compare each submitted GET with its own full-page extent. The maximum-size runs above independently check bytes at the target. Timing changed the amount of cleanup work in the longer runs. Scheduled GET p99 regressed from 708 to 852 µs in the first pair and improved from 904 to 693 µs in reverse order. No pair establishes an improvement on a physical drive.

Each write carried its own version. The [runner](../ci/cycle_trial.py) compared the client ledger with the independently reconstructed schedule, killed the process, allowed outstanding 100 ms expirations to elapse and reopened with full pages and no cache. All four final version digests matched. Every one of the 31,280 expected values or absences matched after restart. Eight live reads across the four runs overlapped a possible expiry boundary and are recorded as uncertain. Cold checks occurred after those boundaries.

Across both sets of runs, 5,376,000 timed commands completed, with no refusals. All 80,432 post-restart checks passed. These are process-loss checks on disposable RAM targets. Physical power interruption, wear, a separate client and 100 billion live records remain untested here.

## Reproduce

Build the [allocator image](allocator.md#reproduce) first. Use a Linux guest with CPUs 0 through 11 available. Run from the repository root with no host storage device attached to the container.

```sh
set -eu
out=$(mktemp -d)
run_sector_fixture() {
  docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh "$@"
}
run_sector_fixture runtime-ranges $(python3 -B ci/sector_get_report.py --order)
run_sector_fixture sector-cycle
run_sector_fixture runtime-sectors
python3 -B ci/sector_get_report.py --collect "$out" > "$out/summary.jsonl"
python3 -B ci/sector_get_report.py --results "$out/summary.jsonl"
python3 -B ci/sector_get_report.py --collect-cycle "$out" > "$out/cycle.jsonl"
python3 -B ci/sector_get_report.py --cycle "$out/cycle.jsonl"
python3 -B tests/sector_get_results.py
```

The last command checks the published counters, both tables, the two queue bounds and rejection of altered receipts. New measurements will vary.
