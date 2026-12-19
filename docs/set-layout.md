# Recovery and queueing on four NVMe controllers

**Both layouts recovered the expected state twice in every completed trial.** Across 16 trials, the client finished 2,538,000 scheduled operations, including 380,700 durable SETs, with no refusals. Two scans per trial checked 512,000 key states, including expired keys. The first attempt at the eight-minute comparison stopped before its fifth trial because the SPDK target could not start. The four finished trials remain in the register. A fresh comparison ran with a larger shared memory allocation.

**All 16 runs missed 250 µs scheduled GET p99.** Keep two descriptor slots as the default. The [512-slot layout](rotated-set.md) worked through repeated wraps and restarts. A shared Linux VM with file-backed targets cannot tell us which descriptor policy performs better on independent drives.

## What was tested

Each series loaded the highest 16,000 eight-byte IDs below 100 billion with 8 KiB values. The [driver](../ci/live_churn_trial.py) exported one stopped four-member set using `backup-set`. Before each trial it [restored](../ci/set_layout_trial.py) to four new namespace files with new namespace and set identities. A second export had to match the first logical manifest byte for byte, including the hashes and generations of all four images. Each owner had 16,516 logical 4 KiB pages. Rotation added 512 physical pages per owner. The extra space cannot hold more data.

- Four pinned native owners shared a single SPDK NVMe/TCP target poller on a separate guest CPU. All controller files used AIO. Two client threads used 20 ordered connections and native mutual TLS over loopback. The server value cache was off. The host can still cache backing files.
- At 3,000 scheduled operations per second, each minute offered 153,000 GETs and 27,000 durable SETs. Every key changed and 11,000 updates revisited keys. Foreground writes alone exceeded the usable log space on every owner. Each minute ended with 15,001 live keys and 999 expected expirations. The TTL was 100 ms.
- The [cleaner](quiet-pass.md) ran automatically at a 75% trigger. After the last reply we waited for cleanup and expiration to settle, killed the server and target, reopened at a 95% trigger and verified every value or absence and TTL. Recovery scans had to issue zero writes.
- On the first reopen, we requested an explicit checkpoint on each owner. For an interrupted pass we killed the server once all four had retired pages and the whole traversal was still incomplete. For a full pass we required a completed traversal and stable counters. After killing the target and reopening both processes a second time without checkpoint access we repeated the entire scan.

These are software failures with power maintained. The fixture shares a host and filesystem. It cannot validate physical power loss, NAND wear, independent replacement hardware or a population of 100 billion live records. See the [capacity calculation](route-capacity.md#physical-capacity-of-controller-sets) and [live load checks](live-capacity.md#checking-a-planned-population-against-the-live-server).

## Reading the counters

O uses two fixed descriptor slots and R rotates over 512. Uppercase denotes recording in these runs. Lowercase uses the same restoration procedure with the recorder disabled. The [native recorder](owner-watch.md#recording-writes-on-controller-sets) uses bounded memory and records no keys or values. Instrumentation has a cost. Keep controls in both orders.

GET and SET p99 begin at scheduled arrival. RTT begins at send for GET. Backlog counts unfinished commands at a one-second boundary. Drain measures time beyond the last scheduled second. Host writes divided by payload uses all controller writes through automatic settlement over 8,200 bytes per timed SET, including its key. It excludes restore and the later explicit checkpoint. The means use target read and write operation counters. They exclude flushes. A high host write ratio merits endurance testing with drive telemetry.

The [report](../ci/set_layout_report.py) checks that the controller's completed NVMe command count, after subtracting reads and writes, gives two flushes per published generation. It compares each owner's payload and descriptor callback counts against controller writes. Each completed generation has zero or more payload writes, a first flush, a descriptor and a final flush. An empty batch can advance the log head. Timed counts include automatic maintenance through settlement. The callback tables show the worst of four per-owner nearest-rank p99s, plus the single largest duration. A command in the gaps column took at least 250 µs while every gap between checks stayed below 50 µs. Its duration includes transport and target time.

**Ahead** counts generations present at the second restart beyond the final flush callbacks recorded during the explicit pass. A kill can interrupt observation of a command that the target has completed. For each owner the recovered increase must fall between the number of final and first flush callbacks inclusive. With one publication in flight the two counts can differ by at most one. After a full pass both counts must equal the observed increase. A dash means recording was off.

## Three-second pilot

The [pilot](results/reclaim-reads/set-pilot) interrupted checkpoints on both layouts. The rotated run recovered one additional generation on each of two owners. The recovered states matched on both scans. Seeing a generation on reopen gives no permission to acknowledge a pending client write early.

| Trial | Slots | Traced | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Host writes / payload |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-R | 512 | yes | 14.172 | 4.760 | 24.281 | 4,841 | 13 | 12.981 | 13.928 |
| 2-O | 2 | yes | 6.382 | 3.469 | 15.172 | 6,124 | 9 | 6.954 | 15.934 |

| Trial | Writes | Flushes | Commits | Retired pages | Mean read µs | Mean write µs | Pass commits | Ahead | Checked twice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-R | 7,963 | 7,664 | 3,832 | 32,292 | 126.8 | 641.7 | 8 | 2 | 16,000 |
| 2-O | 8,904 | 8,730 | 4,365 | 37,183 | 144.6 | 236.5 | 8 | 0 | 16,000 |

| Trial | Command | Count | ≥250 µs | Of those, gaps <50 µs | Highest owner p99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1-R | payload | 4,131 | 3,723 | 3,500 | 4.136 | 9.622 |
| 1-R | first flush | 3,832 | 3,388 | 3,224 | 3.542 | 9.550 |
| 1-R | descriptor | 3,832 | 2,201 | 2,039 | 2.565 | 7.041 |
| 1-R | final flush | 3,832 | 3,255 | 3,078 | 2.904 | 6.926 |
| 2-O | payload | 4,539 | 3,271 | 3,079 | 3.678 | 5.513 |
| 2-O | first flush | 4,365 | 3,808 | 3,660 | 2.467 | 4.864 |
| 2-O | descriptor | 4,365 | 1,033 | 985 | 2.286 | 6.869 |
| 2-O | final flush | 4,365 | 3,383 | 3,234 | 2.398 | 4.360 |

## Interrupted series

The first four [complete minutes](results/reclaim-reads/set-partial) finished both scans. SPDK reported a shared memory lock failure before the fifth timed run. We retained the slow minutes and excluded the unstarted run. These trials lack the reverse-order controls. The fresh eight-run series below used a separate seed export and a 1 GiB shared memory limit for the disposable container.

| Trial | Slots | Traced | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Host writes / payload |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-o | 2 | no | 85.721 | 3.129 | 96.993 | 117,681 | 251 | 1.824 | 12.354 |
| 2-r | 512 | no | 2,566.914 | 31.031 | 2,579.497 | 146,726 | 5,990 | 2,459.014 | 5.985 |
| 3-R | 512 | yes | 1,805.648 | 33.882 | 1,816.134 | 151,304 | 3,173 | 1,373.982 | 4.628 |
| 4-O | 2 | yes | 4,982.833 | 36.176 | 4,999.610 | 152,807 | 14,338 | 4,310.220 | 4.678 |

| Trial | Writes | Flushes | Commits | Retired pages | Mean read µs | Mean write µs | Pass commits | Ahead | Checked twice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-o | 153,229 | 150,042 | 75,021 | 591,253 | 213.5 | 221.6 | 11 | — | 16,000 |
| 2-r | 93,761 | 83,834 | 41,917 | 280,043 | 408.7 | 475.5 | 8 | — | 16,000 |
| 3-R | 80,720 | 69,498 | 34,749 | 213,874 | 458.5 | 550.9 | 4 | 0 | 16,000 |
| 4-O | 81,115 | 69,848 | 34,924 | 216,430 | 507.9 | 526.1 | 5 | 0 | 16,000 |

| Trial | Command | Count | ≥250 µs | Of those, gaps <50 µs | Highest owner p99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3-R | payload | 45,971 | 37,481 | 33,282 | 6.607 | 127.000 |
| 3-R | first flush | 34,749 | 29,308 | 26,661 | 5.862 | 185.249 |
| 3-R | descriptor | 34,749 | 14,975 | 13,586 | 4.294 | 70.394 |
| 3-R | final flush | 34,749 | 29,854 | 27,185 | 6.095 | 185.245 |
| 4-O | payload | 46,191 | 36,919 | 32,870 | 7.714 | 2,149.997 |
| 4-O | first flush | 34,924 | 29,330 | 26,704 | 6.354 | 287.784 |
| 4-O | descriptor | 34,924 | 14,076 | 12,776 | 4.695 | 24.058 |
| 4-O | final flush | 34,924 | 29,382 | 26,853 | 6.705 | 2,147.353 |

## Matched minutes

The [eight-run comparison](results/reclaim-reads/set-minute) finished both scans in both orders. The fastest unrecorded minute had GET p99 of 5.562 ms. The slowest reached **17.817 seconds**, with 38,729 commands unfinished at a second boundary and a further 17.695 seconds to drain after scheduled arrivals ended. It accepted every write. Both recorded rotated minutes were faster than the two recorded ordinary minutes, while both unrecorded pairs favored ordinary placement. This variability precludes choosing a layout on latency grounds.

| Trial | Slots | Traced | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Host writes / payload |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-o | 2 | no | 5.562 | 2.998 | 14.844 | 116,915 | 38 | 2.427 | 12.322 |
| 2-r | 512 | no | 457.179 | 25.952 | 469.238 | 142,376 | 831 | 0.000 | 5.683 |
| 3-R | 512 | yes | 1,045.430 | 29.786 | 1,054.867 | 149,763 | 2,467 | 52.415 | 4.626 |
| 4-O | 2 | yes | 6,517.948 | 31.949 | 6,526.337 | 145,281 | 18,757 | 884.500 | 4.884 |
| 5-O | 2 | yes | 2,822.767 | 8.077 | 2,826.961 | 121,514 | 8,901 | 2.761 | 9.912 |
| 6-R | 512 | yes | 791.675 | 27.197 | 802.161 | 139,326 | 2,095 | 1.252 | 4.642 |
| 7-r | 512 | no | 17,817.403 | 44.564 | 17,850.958 | 152,052 | 38,729 | 17,694.942 | 4.657 |
| 8-o | 2 | no | 3,686.793 | 14.189 | 3,699.376 | 125,728 | 11,060 | 2.528 | 7.868 |

| Trial | Writes | Flushes | Commits | Retired pages | Mean read µs | Mean write µs | Pass commits | Ahead | Checked twice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-o | 153,143 | 150,194 | 75,097 | 589,426 | 205.2 | 215.3 | 13 | — | 16,000 |
| 2-r | 91,363 | 81,576 | 40,788 | 264,887 | 385.8 | 439.3 | 4 | — | 16,000 |
| 3-R | 80,756 | 69,732 | 34,866 | 213,653 | 440.8 | 518.5 | 5 | 0 | 16,000 |
| 4-O | 84,209 | 74,486 | 37,243 | 225,212 | 416.6 | 476.7 | 5 | 1 | 16,000 |
| 5-O | 131,715 | 127,342 | 63,671 | 470,596 | 233.8 | 248.6 | 8 | 1 | 16,000 |
| 6-R | 82,454 | 73,214 | 36,607 | 212,788 | 385.6 | 439.4 | 9 | 1 | 16,000 |
| 7-r | 80,902 | 69,560 | 34,780 | 215,435 | 576.6 | 690.1 | 9 | — | 16,000 |
| 8-o | 113,483 | 107,888 | 53,944 | 369,838 | 275.0 | 276.9 | 12 | — | 16,000 |

| Trial | Command | Count | ≥250 µs | Of those, gaps <50 µs | Highest owner p99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 3-R | payload | 45,890 | 37,135 | 33,130 | 6.019 | 113.676 |
| 3-R | first flush | 34,866 | 29,783 | 27,119 | 4.601 | 125.680 |
| 3-R | descriptor | 34,866 | 15,380 | 14,027 | 4.341 | 87.190 |
| 3-R | final flush | 34,866 | 30,091 | 27,426 | 4.521 | 68.653 |
| 4-O | payload | 46,966 | 35,563 | 32,220 | 6.820 | 2,289.002 |
| 4-O | first flush | 37,243 | 31,209 | 29,124 | 5.625 | 302.604 |
| 4-O | descriptor | 37,243 | 13,000 | 11,983 | 4.407 | 2,288.863 |
| 4-O | final flush | 37,243 | 30,455 | 28,397 | 5.710 | 2,280.960 |
| 5-O | payload | 68,044 | 49,851 | 46,752 | 3.968 | 1,733.679 |
| 5-O | first flush | 63,671 | 52,258 | 49,972 | 3.050 | 1,733.483 |
| 5-O | descriptor | 63,671 | 17,251 | 16,122 | 2.321 | 103.853 |
| 5-O | final flush | 63,671 | 48,919 | 46,825 | 2.973 | 1,731.196 |
| 6-R | payload | 45,847 | 33,848 | 30,487 | 5.878 | 89.418 |
| 6-R | first flush | 36,607 | 31,426 | 29,163 | 4.574 | 652.396 |
| 6-R | descriptor | 36,607 | 13,872 | 12,657 | 4.133 | 41.241 |
| 6-R | final flush | 36,607 | 30,277 | 28,015 | 4.395 | 652.395 |

## Matching requests and storage callbacks

A separate [pair](results/reclaim-reads/set-joined) recorded every request on the same monotonic clock as its storage owner. These runs completed the explicit checkpoint before the second process loss. Both recorded more than 74,000 published generations through automatic settlement. About twelve bytes reached the target per byte of foreground key and value. The two later full traversals added about another 0.91 bytes each per payload byte.

| Trial | Slots | Traced | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Peak backlog | Drain ms | Host writes / payload |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | 2 | yes | 142.344 | 3.285 | 156.238 | 118,907 | 52 | 2.544 | 12.154 |
| 2-R | 512 | yes | 130.679 | 3.150 | 144.441 | 114,758 | 639 | 4.492 | 12.199 |

| Trial | Writes | Flushes | Commits | Retired pages | Mean read µs | Mean write µs | Pass commits | Ahead | Checked twice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | 151,449 | 148,132 | 74,066 | 581,395 | 212.8 | 223.0 | 4,151 | 0 | 16,000 |
| 2-R | 151,787 | 148,458 | 74,229 | 583,613 | 201.6 | 236.6 | 4,149 | 0 | 16,000 |

| Trial | Command | Count | ≥250 µs | Of those, gaps <50 µs | Highest owner p99 ms | Max ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1-O | payload | 77,383 | 59,697 | 56,296 | 2.953 | 37.925 |
| 1-O | first flush | 74,066 | 60,108 | 57,539 | 2.325 | 35.811 |
| 1-O | descriptor | 74,066 | 20,505 | 19,113 | 2.110 | 24.303 |
| 1-O | final flush | 74,066 | 57,608 | 55,135 | 2.316 | 123.661 |
| 2-R | payload | 77,558 | 59,413 | 56,100 | 2.996 | 92.953 |
| 2-R | first flush | 74,229 | 60,106 | 57,578 | 2.298 | 17.928 |
| 2-R | descriptor | 74,229 | 21,824 | 20,526 | 2.049 | 86.484 |
| 2-R | final flush | 74,229 | 56,836 | 54,507 | 2.281 | 88.277 |

**3,833 of 3,865 GETs taking at least 47 ms spent at least 80% of their delay behind earlier replies.** Just 30 took 47 ms or more from send to reply. In these two minutes more than 95% of queues began with SET. Only 8–9% of cumulative waiting for earlier replies elapsed directly behind that first SET. Most of the delay accrued as the client worked through later requests on the same connection. Removing a single long command from the start of a queue cannot be treated as removing the entire queue.

The [join](../ci/set_queue.py) reconstructs the exact ID, operation, owner, connection and sequence for every request. It matches each SET to the last completed group at readiness, verifies the order of the four callback stages and allows up to eight SETs to share the same commit timestamps. Client arrivals and responses have to reproduce all per-second windows, latency sums and the aggregate wait behind earlier replies. The [saved aggregates](results/reclaim-reads/set-joined/queue.jsonl) include hashes of the uncompressed recordings. Reproducing individual matches requires a fresh run with the raw records retained.

For each earlier request, count the time between the later GET becoming due and the earlier reply, clipped to that earlier request's active interval. Simultaneously waiting GETs each contribute time. The denominator for the first three tables is total waiting time for preceding replies across all GETs in that trial. “First” counts just the queue starter. “All” includes subsequent replies. SET command time counts only the matched foreground group, from submission until callback. The stage table partitions the same wait independently by where each earlier request was in the client or server.

The fourth table zooms in on time in the owner queue alone. It uses this smaller denominator. The checker intersects those intervals with commands issued on the same owner for other SET groups or background work, including expiry and reclamation. The remainder includes reads and time outside the recorded writes and flushes. The last column is a subset of all commands. Time overlap does not establish that a specific command prevented progress. The last two tables count individual GETs against a fixed 47 ms threshold and break down their waiting time.

| Trial | SET groups | Queues | SET heads | Waiting GETs | Wait behind SET-led queues | Directly behind first reply | Directly behind first SET |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | 23,674 | 5,126 | 4,901 | 8,295 | 64.63% | 9.71% | 8.60% |
| 2-R | 23,650 | 5,283 | 5,153 | 8,831 | 81.45% | 8.60% | 8.18% |

| Trial | Earlier replies | GET | SET outside commands | Payload | First flush | Descriptor | Final flush | All commands | With gaps <50 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | First | 1.111% | 5.228% | 1.122% | 0.745% | 0.608% | 0.900% | 3.374% | 1.873% |
| 1-O | All | 35.567% | 47.879% | 8.116% | 3.115% | 2.109% | 3.214% | 16.554% | 7.988% |
| 2-R | First | 0.416% | 3.259% | 1.867% | 0.941% | 0.798% | 1.320% | 4.925% | 3.653% |
| 2-R | All | 38.219% | 40.539% | 11.387% | 3.644% | 2.575% | 3.636% | 21.241% | 10.603% |

| Trial | Earlier operation | Dispatch | Until admission | Handoffs | Owner queue | Prepare and probe | Data through ready | Send and receive |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | GET | 0.65% | 0.74% | 1.46% | 17.24% | 0.01% | 14.93% | 0.53% |
| 1-O | SET | 0.20% | 0.13% | 0.58% | 41.79% | 4.99% | 16.59% | 0.14% |
| 2-R | GET | 0.70% | 0.35% | 1.70% | 18.27% | 0.01% | 16.61% | 0.56% |
| 2-R | SET | 0.13% | 0.06% | 0.29% | 35.81% | 4.09% | 21.29% | 0.11% |

| Trial | During owner queue | Payload | First flush | Descriptor | Final flush | All commands | With gaps <50 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | Other SET | 11.17% | 7.69% | 5.29% | 7.56% | 31.71% | 10.50% |
| 1-O | Background | 11.74% | 8.70% | 6.55% | 14.08% | 41.08% | 13.86% |
| 2-R | Other SET | 15.96% | 7.35% | 5.12% | 6.93% | 35.36% | 15.74% |
| 2-R | Background | 12.86% | 8.19% | 9.51% | 9.18% | 39.74% | 19.47% |

| Trial | GETs ≥47 ms | ≥80% behind earlier replies | Round trip ≥47 ms |
| --- | ---: | ---: | ---: |
| 1-O | 1,959 | 1,944 | 15 |
| 2-R | 1,906 | 1,889 | 15 |

| Trial | Behind replies / elapsed | Owner queue | Own SET commands | Other SET in owner queue | Background in owner queue | Descriptor alone across all three |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-O | 98.61% | 60.83% | 14.72% | 19.44% | 24.69% | 9.02% |
| 2-R | 98.35% | 56.31% | 17.91% | 20.15% | 21.88% | 10.13% |

For the GETs taking at least 47 ms, waiting behind earlier replies occupied **98.61% and 98.35%** of elapsed time. The remaining percentages in the last table use only this waiting time as their denominator. Earlier operations spent 60.83% and 56.31% of it in the server's owner queue. Background writes or flushes coincided with 24.69% and 21.88% of all waiting while these operations queued. Other clients' SET commands coincided with another 19.44% and 20.15%. These are subsets of the owner queue column.

The earlier SET's own commands occupied another 14.72% and 17.91% during its execution. Across these three disjoint categories, descriptor writes alone overlapped 9.02% and 10.13% of all waiting. This is a timing breakdown. A slow command could delay many subsequent operations even after it finishes. Measure how long requests wait to issue during background work before changing the layout or the runtime.

## What this tells us about the original incident

The [original 47.25 ms result](ssd-waits.md) came from two hosts, a different workload and a virtual PCIe controller. There are no per-command callback logs for its seven bursts. Subtracting waits for earlier replies while holding all other intervals fixed leaves p99 between 0.935 and 4.673 ms. This new experiment demonstrates how to separate the first late reply from the rest of the queue and trace the server side when the clocks are shared. It cannot identify the original initiating command.

Keep both durability barriers. Measure individual owners on separate hardware under the same arrival schedule, recording slow reads, commit callbacks, cleaning and queue age together. A server trace on a remote machine needs its own clock bounds. The single-kernel join below is valid only on the local fixture. Compare native SPDK with Linux TCP first. [Seastar](runtime.md) can test single-owner scheduling but cannot open these four-member sets.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve guest CPUs. Allow scratch space for the original, backup, replacement and re-export, as well as recordings and build products. Keep each series in its own disposable container. Killing the target can leave SPDK shared memory allocations behind until container exit.

```sh
set -eu
out=$(mktemp -d)
run_set_fixture() {
  docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" \
    -w /out/build towerdb-allocator bash -ec '
      export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
      export PATH=/opt/spdk/scripts:$PATH
      exec "$@"
    ' fixture "$@"
}
run_set_fixture cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
run_set_fixture cmake --build . -j3 --target towerd towerctl latency route_counts
run_set_fixture python3 -B /src/ci/route_preflight.py
run_set_fixture python3 -B /src/ci/route_preflight.py --rotated
run_set_fixture python3 -B /src/ci/live_churn_trial.py /out/pilot --count 16000 --seconds 3 \
  --compare-layout RO --reopen-pct 95 --settle-cleaning --post-cleanup cut --record-publications
run_set_fixture python3 -B /src/ci/live_churn_trial.py /out/minute --count 16000 --seconds 60 \
  --compare-layout orROORro --reopen-pct 95 --settle-cleaning --post-cleanup cut --record-publications
run_set_fixture python3 -B /src/ci/live_churn_trial.py /out/joined --count 16000 --seconds 60 \
  --compare-layout OR --reopen-pct 95 --settle-cleaning --post-cleanup full --join-publications
python3 -B ci/set_layout_report.py "$out/pilot" RO cut
python3 -B ci/set_layout_report.py "$out/minute" orROORro cut
python3 -B ci/set_layout_report.py "$out/joined" OR full
python3 -B ci/set_queue.py "$out/joined/1-O" "$out/joined/2-R" > "$out/queue.jsonl"
```

The [regression test](../tests/set_layout_results.py) rechecks the published summaries and every table with `python3 -B tests/set_layout_results.py`. It also exercises incomplete publications, shared groups, duplicate identities, bad geometry, inconsistent counters and impossible recovery or queue totals. Raw callbacks and request traces stay outside Git. Keep them if you need to repeat the offline join.
