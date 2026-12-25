# One arrival clock across mixed-size workloads

**TowerDB recovered all 1,048,576 records after 4,320,000 uninterrupted commands. Scheduled GET p99 was 405.799 ms.** The workload accepted all 648,903 durable SETs. It missed the 250 µs deadline on 146,999 of 3,671,097 GETs. Four bursts started 60 seconds apart. The same pattern appeared at different positions in a second run.

## What the client experienced

The full run used one process, two polling workers and 16 persistent, authenticated mutual TLS connections for 270 seconds. The client scheduled 16,000 commands per second with an 85% probability of GET. It replayed the same three 90-second schedules as the [earlier experiment](sparse-epochs.md) with the pauses removed. The schedule includes one second for each group of 16,000 arrivals even when replies arrive late. The percentile uses the combined histogram of individual GETs.

| Interval | GETs | SETs | Late GETs | Late only with wait | Peak second | Peak backlog | End backlog |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1,223,752 | 216,248 | 44,870 | 17,980 | 38 | 5,926 | 0 |
| 1 | 1,223,180 | 216,820 | 70,887 | 35,681 | 98 | 8,922 | 1 |
| 2 | 1,224,165 | 215,835 | 31,242 | 10,527 | 217 | 4,657 | 1 |

Backlog counts all commands due by the cutoff without a verified reply then. The single command outstanding at 180 seconds carried over. At the final cutoff one command took another 5.957 µs to complete. “Late only with wait” counts GETs reaching 250 µs that would fall below it if we subtract the time until the previous reply on that connection. All remaining dispatch and reply time stays in this calculation.

- Measured from first send to verified reply, GET p99 was **445.439 µs**. Scheduled GET p50 was 35.327 µs, p99.9 was 696.254 ms and the maximum was 791.910 ms.
- Removing only the previous reply wait leaves p99 between **460.800 and 461.311 µs** and 82,811 late GETs. A passing run could have at most 36,710. This arithmetic holds the rest of the observed workload fixed. A real change to concurrency could change server queueing.
- The client accumulated 32,560.4 seconds of waiting behind previous replies. Each blocked GET contributes its own wait, including time shared with other arrivals. These totals can exceed elapsed wall time. The five seconds around the largest backlog show how slowly a burst can clear.

| Second | GETs | Late GETs | Backlog | Scheduled p99 ms | Reply p99 ms | Prior wait s |
|---|---:|---:|---:|---:|---:|---:|
| 96 | 13,527 | 71 | 0 | 0.221 | 0.221 | 0.000 |
| 97 | 13,594 | 6,232 | 4,739 | 729.809 | 14.533 | 2320.769 |
| 98 | 13,617 | 13,617 | 8,922 | 732.955 | 4.415 | 7023.987 |
| 99 | 13,615 | 9,893 | 1 | 380.109 | 3.072 | 1840.402 |
| 100 | 13,675 | 2,378 | 1 | 8.143 | 1.591 | 3.264 |

## The recurring backlog

We grouped consecutive seconds ending with at least 1,000 unfinished commands and included the next second to capture the drain. This threshold represents 62.5 ms of arrivals. We chose it after seeing the first run. A second run used the same seeds and an additional interval. The server was killed after the report for second 273. The table uses only complete windows before interruption.

| Run | First s | Last s | Peak backlog | Late GETs | Prior wait s | Seen s | Observer gap ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| full | 37 | 39 | 5,926 | 25,546 | 8021.858 | – | – |
| full | 97 | 99 | 8,922 | 29,742 | 11185.158 | – | – |
| full | 157 | 159 | 5,961 | 26,234 | 9970.838 | – | – |
| full | 217 | 218 | 4,657 | 16,563 | 3344.772 | – | – |
| cut | 8 | 10 | 5,930 | 27,399 | 9219.503 | 11.271 | 90.932 |
| cut | 68 | 70 | 7,407 | 29,131 | 9523.754 | 11.095 | 52.201 |
| cut | 128 | 130 | 9,984 | 32,356 | 15270.195 | 11.428 | 63.682 |
| cut | 188 | 190 | 8,551 | 26,460 | 10687.941 | 11.303 | 78.889 |
| cut | 248 | 249 | 5,175 | 15,815 | 3101.566 | 10.972 | 54.859 |

During the repeat, a Python process pinned to guest CPU 9 checked for the next complete report, sleeping 2 ms between unsuccessful reads. It sent no database requests while monitoring. “Seen s” gives the second of the wall-clock minute when it saw the first report in the group. “Observer gap” measures the longest interval between checks while waiting for the reports in that group. The observer was enabled only for the interrupted repeat.

The five largest observer gaps coincided with the five bursts. They lasted 52.201–90.932 ms. The maximum elsewhere was 26.321 ms. The observer shares the VM, filesystem and scheduler with the workload. It timestamps report availability after the replies complete. This correlation does not tell us which process slowed first or explain the full delay.

In the full run those 11 seconds held 98,085 late GETs. The other 259 seconds still had **48,914** misses. Even if the four bursts had caused no late reads, the full run would have failed. All 111 seconds that missed their individual deadline remain in the reported result.

The burst timing shifted relative to the same key sequence and to the 90-second boundaries. This weakens an explanation tied to a particular request or reseed. [Other local experiments](target-watch.md) have also seen periodic stalls across multiple processes. The original [47 ms remote SSD run](remote-ssd.md#what-caused-the-47-ms-tail) showed the same amplification from earlier replies. Its first slow exchange is still unidentified. Recheck on separate hosts with a common clock for the client, server and storage queue before changing runtime or transport.

### A control without TowerDB

**The once-a-minute stalls also occurred without TowerDB or SPDK.** All nine Linux processes had their largest gap in wall-clock second 10 in both minutes. Their peaks ranged from 23.559 to 50.901 ms. The macOS process never went 10 ms between checks. This places a periodic source of delay outside the database in this setup.

For two minutes the [control](../ci/paired_clocks.py) ran one process on the macOS host and nine on the same Linux VM used for the storage trials. No database, storage target or traffic generator was running in the fixture. The host process and guest CPUs 0 and 9 requested 2 ms sleeps. Seven other guest processes polled their monotonic clocks continuously. The host process could move between cores.

Before the control we identified the second around which the largest observer gaps clustered in the interrupted run. The comparison uses wall-clock seconds 9 through 11 inclusive. For each process we kept its largest gap in each one-second sample, the time that gap began and the number of gaps of at least 10 ms. The table groups those maxima by the wall-clock second of the start of the gap. “Minute” counts 60-second intervals from the shared start.

| Process | Mode | Minute | Gaps ≥10 ms | Peak second | 9–12 s peak ms | Other peak ms |
|---|---:|---:|---:|---:|---:|---:|
| host | sleep | 1 | 0 | 9.999 | 9.504 | 7.468 |
| host | sleep | 2 | 0 | 14.320 | 5.620 | 7.745 |
| guest 0 | sleep | 1 | 7 | 10.376 | 31.653 | 7.824 |
| guest 0 | sleep | 2 | 6 | 10.104 | 50.660 | 12.249 |
| guest 1 | poll | 1 | 2 | 10.377 | 29.479 | 7.308 |
| guest 1 | poll | 2 | 3 | 10.110 | 28.274 | 4.358 |
| guest 2 | poll | 1 | 2 | 10.377 | 26.228 | 7.874 |
| guest 2 | poll | 2 | 2 | 10.110 | 27.383 | 1.851 |
| guest 4 | poll | 1 | 2 | 10.377 | 25.942 | 2.934 |
| guest 4 | poll | 2 | 3 | 10.105 | 33.243 | 12.347 |
| guest 6 | poll | 1 | 2 | 10.378 | 24.577 | 1.487 |
| guest 6 | poll | 2 | 2 | 10.114 | 23.559 | 6.447 |
| guest 8 | poll | 1 | 2 | 10.377 | 25.994 | 7.041 |
| guest 8 | poll | 2 | 2 | 10.105 | 33.856 | 3.387 |
| guest 10 | poll | 1 | 3 | 10.376 | 30.161 | 2.972 |
| guest 10 | poll | 2 | 3 | 10.108 | 29.371 | 3.025 |
| guest 11 | poll | 1 | 2 | 10.377 | 26.129 | 7.451 |
| guest 11 | poll | 2 | 3 | 10.108 | 30.451 | 5.994 |
| guest 9 | sleep | 1 | 6 | 10.364 | 47.453 | 8.619 |
| guest 9 | sleep | 2 | 6 | 10.104 | 50.901 | 12.198 |

The processes used a common UTC start label and measured durations on their own monotonic clocks. Each sampled the difference between wall and monotonic time before and after the run. That difference changed by at most 0.709 ms. No timing bracket exceeded 0.108 ms. This is a coarse comparison across machines. The host probe could run on a core unaffected by a stall of the VM's threads. An [earlier control](client-pacing.md#timing-without-towerdb) found the strongest gaps around second 13. The clock position can shift across experiments.

This control cannot separate the hypervisor, guest scheduling and other shared host activity. It cannot determine how much of the database latency each contributed. In particular, similar durations alone cannot explain the 47 ms result from the remote SSD trial.

Reproduce with the same offline Linux image and at least twelve guest CPUs. The start argument is a Unix timestamp in seconds. The probes write results only after timing ends. Use the checked-in [clock samples](results/continuous/clocks) to reproduce the table.

```sh
out=$(mktemp -d)
start=$(($(date +%s)+15))
docker run --rm --init --network none --memory=700m --memory-swap=700m \
    -v "$PWD:/src:ro" -v "$out:/out" towerdb-allocator \
    python3 -B /src/ci/paired_clocks.py guest "$start" /out/guest.json &
trial=$!
python3 -B ci/paired_clocks.py host "$start" "$out/host.json"
wait "$trial"
python3 -B ci/paired_clocks.py report --folder "$out"
python3 -B ci/paired_clocks.py report
```

## Recovery and log reuse

The [fixture](../ci/sparse_epoch_trial.py) ran native TowerDB with four owners and four SPDK NVMe/TCP controllers in one ARM64 Linux VM. One target thread served four RAM-backed files. No cache was configured for values. Each 256-byte key maps to a 128-byte, 512-byte or 8 KiB value in the [same proportions as before](sparse-epochs.md#what-ran). The server used the word index, packed appends and packed cleanup. The two larger trials used 45,056 pages per owner including 512 descriptor pages and two guard pages. The pilot used 4,608 pages per owner and 65,536 keys. Development and other tests shared the machine, especially during the interrupted repeat.

| Run | Replies | SETs | Earlier versions read | Changed IDs | Pending SETs | Previous | Attempted | Checked |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| pilot | 112,029 | 16,789 | 6,620 | 14,797 | 1 | 1 | 0 | 65,536 |
| full | 4,320,000 | 648,903 | 580,548 | 483,670 | 0 | 0 | 0 | 1,048,576 |
| cut | 4,368,100 | 655,995 | 599,539 | 487,451 | 2 | 2 | 0 | 1,048,576 |

The full run killed the server after draining the workload and collecting owner counters. Each owner retired at least **66.42 log lengths**. The pilot stopped the server after the seventh one-second report. The longer interruption took place three seconds into interval four. In both interruptions, the harness stopped the server for 40 ms and killed it while the client survived. All trials then killed and restarted the target too. The writer used a 90% cleaning trigger. Reopen used 95% with packed writes disabled.

The full run verified 934,520 GETs of updated values, including 580,548 inherited from earlier intervals. The longer interruption left 16 exchanges unresolved. Both outstanding SETs retained their prior versions. Neither counted toward the 655,995 acknowledged writes. Each scan checked the final recoverable state, so an overwrite can hide the result of a previous SET.

| Run | Blocks | Block reads ms | Max block µs | Written B | Reopen writes B | Ready s |
|---|---:|---:|---:|---:|---:|---:|
| pilot | 224 | 0.419 | 12.583 | 340,107,264 | 0 | 0.228 |
| full | 8,448 | 68.641 | 2797.542 | 63,570,612,224 | 0 | 0.561 |
| cut | 8,544 | 68.575 | 540.833 | 61,795,606,528 | 0 | 0.550 |

Controller writes include preload and cleaning. Reopen traffic includes the entire recovery scan. The harness also checked that every namespace digest remained unchanged during recovery. Ready time measures server startup through the authenticated connection after the storage target is available. These checks cover process failures. They cannot establish SSD endurance, survival of a physical power cut or capacity for 100 billion live values.

## Cost of preparing the full run

| Interval | Changed IDs | Index B | Lookups | Hits | Lookup s | Preparation s |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 195,448 | 2,580,480 | 0 | 0 | 0.000 | 0.972 |
| 1 | 195,903 | 4,665,344 | 1,105,157 | 205,624 | 1.771 | 2.990 |
| 2 | 194,983 | 6,598,656 | 1,106,464 | 374,924 | 1.833 | 3.055 |

Lookups count GETs without a preceding write to that key in the same interval. The first interval starts with every version zero, so no database lookup is needed. Hits count GETs returning earlier intervals' writes. Lookup time includes Python and SQLite overhead. Preparation includes those lookups, schedule generation, writing predictions and updating the index. It excludes the server preload and the timed workload.

Preparation took **7.017 seconds** for the three intervals. Scratch space for predictions was 34,560,080 bytes. The index reached 6,598,656 bytes, below the configured 8 MiB SQLite cache. Both lived in temporary memory-backed files. These timings give limited information about a larger index on disk. Client peak usage was 68,708 KiB, separate from Python. The longest client block read took 2.798 ms. The block read times in the table sum elapsed calls across sockets, including waits for CPU. They do not locate those reads within the bursts.

## Preparation across the 100 billion ID range

A [separate local test](../ci/continuous_prepare.py) generated eight schedules covering 11,520,000 commands over 100 billion possible IDs. It took 40.167 seconds to prepare a 92,160,080-byte file. The index grew from 3.52 MB to 29.48 MB on the macOS host filesystem. The mean lookup grew from 1.642 µs in the first interval that queried SQLite to 3.334 µs in the last. This is a single measurement under concurrent load. The OS could cache the file even after it exceeded the SQLite cache.

| Interval | Projected changed IDs | Index B | Lookups | Hits | Mean lookup µs | Preparation s |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 216,606 | 3,522,560 | 0 | 0 | – | 1.758 |
| 1 | 216,402 | 7,016,448 | 1,223,598 | 3 | 1.642 | 3.891 |
| 2 | 215,785 | 10,727,424 | 1,224,214 | 3 | 1.792 | 4.233 |
| 3 | 216,774 | 14,508,032 | 1,223,225 | 8 | 2.093 | 4.963 |
| 4 | 215,381 | 18,239,488 | 1,224,618 | 9 | 2.403 | 5.519 |
| 5 | 216,026 | 21,958,656 | 1,223,971 | 18 | 2.778 | 6.413 |
| 6 | 216,254 | 25,677,824 | 1,223,745 | 13 | 2.614 | 6.114 |
| 7 | 215,883 | 29,478,912 | 1,224,115 | 15 | 3.334 | 7.276 |

Only 69 of 8,567,486 lookups found a projected earlier update. Random draws at this scale rarely revisit keys. A skewed workload is needed to exercise repeated updates frequently. No server was involved and no live capacity or device performance follows from these figures.

```sh
python3 -B ci/continuous_prepare.py
python3 -B ci/continuous_prepare.py --scratch /witness/scratch > preparation.json
```

The first command displays the [saved measurement](results/continuous/preparation.json). The second generates a fresh schedule, records its digest and timings, then discards the scratch files. Compare the byte count and SHA-256 digest across runs. Timings and SQLite file sizes can vary.

## How the surviving client works

This run uses one outstanding request per socket. For the optional [bounded pipeline](window-pipeline.md), add `--pipeline-depth N` to `write --continuous` with N from 1 to 16. Audit and verification read the depth from the journal. The pipeline can leave several unresolved writes to the same key. Their recovered versions must agree with a single prefix of the writes on each socket.

The [earlier interval test](sparse-epochs.md) recorded a sorted change map and restarted the client between schedules. For this run we kept its key draws, request types and version numbers. The [new driver](../tools/continuous.py) makes a stronger assumption about writes. Any refusal invalidates the workload. This lets it calculate what a GET should return ahead of time.

1. Before connecting the workload sockets, Python predicts versions using a disposable SQLite index. Each interval uses a new pair of seeds per socket. Version zero is the initial load. A SET in interval *i*, slot *j* writes *i* × 4,194,304 + *j* + 1. Each socket owns disjoint IDs and issues at most one command at a time. No other socket can race an update to one of its IDs.
2. The temporary file contains an 80-byte header and one eight-byte little-endian version per scheduled operation, ordered by interval, socket and round. Python discards the prediction index before the run. The [client](../tools/continuous.hpp) checks the plan, file length and lane of each nonzero version. Each socket reads up to 512 versions at a time. The first block is prepared ahead of the start. A later slow read can delay dispatch and counts against scheduled latency.
3. The arrival clock and per-socket reply times span all intervals. The client checks each GET byte for byte and requires an accepted SET reply. It records a per-socket running checksum of verified operation types, key IDs and versions. After every worker stops it emits reply counts, SET counts, updated GET counts, checksums and at most one unresolved exchange per socket.
4. [Replay](../tools/stream_check.py) starts from an empty index. It regenerates the schedule, checks all reported prefixes, counts and checksums and applies only confirmed writes. At an interruption some sockets can have crossed the interval boundary while others are still behind. An unresolved SET may leave either the previous confirmed value or exactly the attempted value. The [recovery scan](../tools/sparse_epochs.py) checks all values, PTTL and DBSIZE.
5. The compressed stream has a SHA-256 receipt. The per-socket checksum is a consistency check. Neither protects against a malicious witness. A client crash before it finishes saving the prefixes loses the evidence. Use the [per-intent witness](operations.md#independent-acknowledgment-ledger) for separate power-loss validation.

Each interval must contain a whole number of socket rounds and at most 4,194,304 commands. Seconds may split a round. Total duration is limited to seven days. A continuous 72-hour schedule at 16,000/s needs 33,177,600,080 bytes for predictions plus space for the index, journal and logs. The SQLite index grows with the number of distinct written keys. Python keeps one interval's changes at a time and one preparation record per interval. The client uses 4 KiB of version data per socket in addition to the normal sample queues, histograms and one completion counter per second.

The [isolated cleanup driver](drain-timeout.md) can preserve a ledger even if a drained trial times out. It interrupts the writer while keeping the client alive to record its prefixes. The driver exits 124 after verifying recovery in this case.

## Run on a dedicated fixture

Use an empty durable database reserved for testing with the matching owner count, mutual TLS, AUTH and the [client certificates](operations.md#independent-acknowledgment-ledger). Set `TOWER_PASSWORD` on the surviving client. Use a fresh directory and a scratch filesystem with adequate space. This command loads the database and runs three consecutive 90-second schedules.

```sh
python3 -B tools/sparse_epochs.py write --continuous /witness/run02 tower-test 6502 /private/client \
    --latency build/latency --keys 1048576 --owners 4 --epochs 3 --seconds 90 \
    --rate 16000 --clients 16 --workers 2 --scratch /witness/scratch
```

Exit status 0 means verified completion. Check `deadlines.meets_get_p99` separately. Status 4 means a recognized interruption with recorded prefixes. Any other failure invalidates the run. The driver never interrupts or restarts a server. Audit the saved ledger offline. After reopening the same database without initialization, verify the surviving values.

```sh
python3 -B tools/sparse_epochs.py audit --continuous /witness/run02 --scratch /witness/scratch
python3 -B tools/sparse_epochs.py verify --continuous /witness/run02 tower-test 6502 /private/client --scratch /witness/scratch
```

For a parallel scan, add `--native-verifier ./build/live_verify --verify-workers 4 --verify-stats` to the verify command. The [verification guide](sparse-scan.md#run-against-a-recovered-store) describes the paired reads, recovery decisions and counters.

## Replay and reproduce

The [archive](results/continuous) contains the streams, timing records, binary and image digests, owner snapshots and controller counters. The [live regression](../tests/continuous_client.py) stops a local server across a boundary and checks that the backlog and late reads carry over. It also interrupts a second process, changes a recovered value and tests corrupted histories with recomputed receipts.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target towerd latency packed_footprint
python3 -B ci/continuous_report.py build/packed_footprint
ctest --test-dir build -R '^(continuous|continuous_archive)$' --output-on-failure
```

To repeat the four-controller test, use the [offline image and build steps](sparse-epochs.md#reproduce-the-interruption) through the definition of `run_epoch_trial`. Use a fresh output directory and replace the trial invocations with the following commands.

```sh
run_epoch_trial pilot --continuous --pilot
python3 -B ci/continuous_report.py build/packed_footprint --folder "$out" --pilot-only
run_epoch_trial full --continuous --drain
run_epoch_trial cut --continuous
python3 -B ci/continuous_report.py build/packed_footprint --folder "$out"
```
