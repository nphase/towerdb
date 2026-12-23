# Pacing cleanup according to the space it frees

**Keep `--reclaim-feedback` disabled by default.** With 200,000 mostly live records, feedback reduced the number of completed cleanup commits at driver exit by 42% on average. All four runs eventually needed 31,515 cleanup commits. The reduction was temporary. The first pair favored fixed pacing for GET p99 and the second favored feedback.

## How the owner chooses its next wait

The [fixed policy](reclaim-pacing.md) charges for every page retired by the circular log. The [experimental policy](../src/reclaim_feedback.hpp) asks how much data space that work freed. Copying twelve live pages just to retire twelve pages leaves the same amount of room. When there is ample free space, an owner can wait for more foreground growth before taking another turn, allowing more of those records to be overwritten before it has to copy them.

Enable `--reclaim-feedback` alongside `--pace-reclaim` and `--async-reclaim` on a durable ring. Both the native reactor and the single-shard [Seastar experiment](runtime.md) share this code. It changes the choice of the next automatic cleaning turn. It preserves the storage format, admission reserves, acknowledgment rule and explicit checkpoint behavior.

- After the final flush of a slice, the owner computes the space used without wrap padding. Room is the distance from the configured trigger to the data limit, excluding reserves. Only a pass with source pages remaining can adjust the wait.
- For `k` pages retired, the ordinary weight is `2k` in units of half a page. If the slice wrote as many pages as it retired, at least half the original room is still free and enough source pages remain to repay the extra weight, use `4k`. Add `2k` to the outstanding balance. Otherwise subtract up to `k` from both the ordinary weight and the balance.
- The balance never exceeds the source pages left. This bounds each adjusted weight between half and twice the ordinary weight. A new pass starts at zero. If a pass stops early, any unused balance expires.
- The [reactor](../src/reactor.hpp) multiplies the weight by room and divides by twice the trigger page count to set the growth target. It accounts for intervening appends, carries at most one ordinary twelve-page window of surplus credit and rounds any positive wait up to a whole page. Relocation writes cannot fund additional turns. Space pressure and the idle timer still override the growth wait.

INFO reports `reclaim_feedback`. When enabled, `ring_reclaim_extended` and `ring_reclaim_shortened` count adjustments, including adjustments during idle work. Use `reactor_I_` for owner I in a group. These counters report decisions. The growth, pressure and timer counters report what actually caused the next slice to start.

## Matched comparisons

Each series starts from four identical copies of the same initial dataset, one copy per run. Each copy contains four file-backed SPDK NVMe/TCP controllers in one shared ARM64 Linux guest. Four native owners serve 500 persistent mutual TLS connections with a window of 16 per owner and two client polling workers. Both policies use a 75% trigger, 100 ms idle drain, bounded durable groups of up to eight SETs, separate source reads, coalesced relocation writes and no value cache. The driver uses eight-byte keys ending at ID 99,999,999,999, full 8 KiB values and 100 ms TTLs on selected SETs. These are small populations near the top of the ID range.

GET and SET p99 include waiting from scheduled arrival through client verification. Backlog counts unfinished requests at the final scheduled boundary. The client then drains. The first INFO sample after driver exit supplies the completed cleanup commits and published bytes. A further observation checks expiry, no pending work and unchanged owner counters at least 250 ms apart. Total bytes are measured at the target through idle and include foreground writes, expiry, relocation and descriptors. They exclude initial loading and recovery.

After killing the server and target, the runner reopens at a 95% trigger, verifies every expected value and expiry with [paired reads](verification.md) and checks the offline image before and after verification. The 95% setting isolates recovery from new automatic work. The target must record zero recovery writes.

### Starting with 200,000 live keys

Each [eight-second run](results/feedback/start/) offered 20,400 GETs and 3,600 SETs at 3,000 operations/s. Every restart found 199,775 persistent values and 225 expiries. Every owner wrapped once, but the least advanced owner had acknowledged just 868 SETs by the deadline, 1.29% of its 201,178-page data span. Relocations explain how the cursor can wrap this early.

| Run | GET p99 ms | SET p99 ms | Backlog | Cleanup commits at exit | Published bytes at exit | Total controller bytes | First quiet sample after exit |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 fixed | 8.667 | 32.145 | 5 | 1,743 | 149,078,016 | 1,706,287,104 | 26.74 s |
| 2 feedback | 21.856 | 45.351 | 2 | 1,011 | 112,381,952 | 1,707,302,912 | 25.93 s |
| 3 feedback | 5.325 | 22.315 | 5 | 1,009 | 112,414,720 | 1,707,417,600 | 27.40 s |
| 4 fixed | 16.548 | 46.924 | 2 | 1,766 | 150,482,944 | 1,706,516,480 | 27.38 s |

Both feedback runs extended 901 waits by the first sample and shortened 109 and 107 respectively. No pressure or timer override occurred by that sample in any run. More than 91% of all bytes in every run appeared after the first publication sample. Stopping the accounting there would give a misleading impression of write savings. These two policies both pace by page count, so this comparison cannot isolate the earlier [trigger change](verification.md).

### Replacing the entire population repeatedly

Each [one-minute run](results/feedback/turnover/) scheduled 81,600 GETs and 14,400 SETs on 4,000 keys, 1,600 operations/s. All four accepted every write, changed every key, then recovered 3,751 persistent values and 249 expiries. The least advanced owner acknowledged at least 3,348 three-page SETs by the scheduled deadline. That is 2.28 times its 4,394-page span before counting any relocation, padding, expiry or work after the deadline.

| Run | GET p99 ms | SET p99 ms | Peak backlog | Final backlog | GET dispatch p99 ms | GET round trip p99 ms | Earlier replies as share of dispatch time |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 fixed | 4,479.52 | 4,538.24 | 1,851 | 1,721 | 4,462.74 | 128.58 | 66.4% |
| 2 feedback | 10,435.43 | 10,368.32 | 14,790 | 0 | 10,418.65 | 266.86 | 94.1% |
| 3 feedback | 4,085.25 | 4,055.89 | 6,369 | 0 | 4,068.47 | 136.58 | 85.9% |
| 4 fixed | 1,533.02 | 1,572.86 | 2,398 | 834 | 1,518.34 | 101.58 | 66.0% |

Every scheduled second missed the 250 µs GET p99 target. Feedback made GET p99 worse in both matched pairs, even though both feedback runs cleared their backlogs by the end. The waiting fraction divides summed time blocked on a previous reply on the same connection by summed GET dispatch time. Dispatch includes ticket waits and other client work. The three latency percentiles come from separate distributions and cannot be added. The large delays before send show how an earlier stall spreads. This sample does not identify its first cause.

| Run | Minimum SETs by deadline | Pressure starts | Relocated pages | Total cleanup commits | Total controller bytes | First quiet sample after exit |
|---|---:|---:|---:|---:|---:|---:|
| 1 fixed | 3,348 | 0 | 70,311 | 9,573 | 562,991,104 | 0.258 s |
| 2 feedback | 3,415 | 66 | 58,128 | 8,567 | 501,309,440 | 0.389 s |
| 3 feedback | 3,415 | 10 | 63,996 | 9,048 | 532,439,040 | 0.211 s |
| 4 fixed | 3,378 | 0 | 77,415 | 10,176 | 592,764,928 | 7.928 s |

Feedback wrote 10.6% fewer controller bytes across the two sustained runs combined. Both runs copied fewer live pages, but both also needed the low-space override. The latency cost rules out promoting this option on the current evidence. The next test needs isolated client and storage hosts and timestamps for the first blocked operation on each affected connection. Simultaneous measurements should include the owner's free pages, queued writes and both flush durations. Recheck without tracing at the same offered rate.

## Recovery and policy tests

[Virtual-time tests](../tests/reactor.cpp) check the growth boundary, carried credit, pressure, expiry, explicit work and recovery. Simulated passes of one to 2,048 source pages check the balance after each slice, including one-page tails, partial relocation and large logs. [Crash tests](../tests/crash.cpp) added 468 simulated interruptions on a growth restart and 416 on a timer restart. Of those 884 cuts, 468 came after at least one acknowledged SET. Recovery must retain the acknowledged prefix. This is a simulated storage failure model.

The [idle checks](results/feedback/idle.jsonl) ran on native and Seastar with separate and combined source reads. Each produced 256 cleanup commits, 85 extended waits, 170 shortened waits and 255 timer starts following the first slice. Combining reads cut cleanup read requests from 1,023 to 256. Each run wrote 6,542 pages including setup and recovered all 1,023 values in a fresh native process. This checks compatibility. The four-owner latency measurements use only native reactors.

These file-backed tests do not establish physical power-loss behavior, drive wear, the source of the [remote 47 ms incident](remote-ssd.md#what-caused-the-47-ms-tail), or performance with a 100-billion-key population.

## Reproduction

Start from the repository root with the [SPDK test image and CPU layout](owner-window.md#reproduction) and Seastar installed in the image. Each trial requires a fresh output directory. The temporary database images and TLS credentials stay inside the disposable guest.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none --shm-size=2g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j2 --target towerd towerd_seastar latency live_verify towerctl route_counts
    python3 -B /src/ci/feedback_trial.py /out/start start
    python3 -B /src/ci/feedback_trial.py /out/turnover turnover
    python3 -B /src/ci/cleaning_idle.py --pace-reclaim --reclaim-feedback \
      --reclaim-idle-ms 100 --compare-reads >/out/idle.jsonl'
python3 -B ci/feedback_report.py "$out/start" start
python3 -B ci/feedback_report.py "$out/turnover" turnover
```

Run `python3 -B tests/feedback_results.py` to check the archived results without Docker. The [report](../ci/feedback_report.py) reconciles image hashes and workload identity within each series, per-socket deadline progress, owner mapping, published pages, controller bytes and offline generations. The tests also modify copies of the records to ensure that inconsistent results fail validation.
