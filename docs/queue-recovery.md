# Checking versioned reads during cleaning and restart

All 24 crash tests returned the expected values on the original SPDK namespace and the restored files. During the mixed workload there were **192 refusals without pacing and 10 with pacing** in 344,064 overwrite attempts per setting. The client checked 3,899,400 GET replies during the run, then 110,592 values on each recovery path. These are correctness tests with unthrottled pipelines. See the [scheduled latency measurements](read-queue.md) for a separate experiment.

## Workload

The [stress runner](../tests/dense_recovery.py) creates a fresh 64 MiB RAM-backed SPDK NVMe/TCP namespace and preloads 4,608 distinct 256-byte keys with 8 KiB values. The first 512 retain their original bytes. Sixteen authenticated TCP connections replace each of the remaining 4,096 values once per round for seven rounds. SHAKE256 generates distinct bytes from the slot and version. The next round starts only after all replies arrive.

Each connection pipelines 32 updates at a time with a GET immediately before and after each SET. Additional GETs check a cold key, neighboring slots and more distant slots owned by that client. This keeps every mutable key on a single writer connection while exercising independent server owners. The workload includes 162,475 GETs and 28,672 SETs per run after preload, approximately 85/15. A successful response advances the expected version. A storage refusal must leave the preceding value readable. There are no retries.

The two [read policies](server.md) share the same bounded reactor. Clean resumes consecutive GETs at the front of the queue during cleaner I/O. Commit also admits independent GETs while maintenance waits for a foreground write. Both counters must show the expected paths were exercised. [Pacing](wide.md#group-size-under-storage-pressure) stops adding SETs to a group near the relocation reserve. All runs use durable acknowledgments, up to eight writes per group, depth eight, a 94% trigger, asynchronous reclamation and no value cache.

The native four-owner configuration uses 250 µs of polling and adaptive notification. The single-owner native and Seastar cases use CPU 2 without either option. The target uses CPU 1. Seastar uses the epoll adapter in the [isolated Docker image](runtime.md#reproduce). The VM denied real-time scheduling and the stall detector used its timer fallback. This exercise cannot select a faster runtime.

## Crash and export

The client sends one more version on all 16 connections and reads just the first connection's reply before killing the server with SIGKILL. Each observed final reply was successful. The other 15 writes can recover as the last acknowledged value or the complete new value. The [negative tests](../tests/wide_results.py) reject stale, substituted, missing and mixed versions. The checker retains the acknowledged versions in the surviving client process.

The runner exports the stopped namespace, verifies the export issued no writes or unmaps and restores into separate files. The native server reopens each copy, including those from Seastar, without either experimental read policy. The recovered version of every key must agree across both copies. Across 360 unread writes, 183 new versions were present in both. The client and target stayed powered throughout. This cannot establish physical power-loss durability or independence from the host.

## Results

The [retained rows](results/docker-queue-recovery.jsonl) follow execution order. Each pass reverses policy order between the two pacing settings. The second pass reverses which pacing setting runs first. Refused counts overwrite replies before the partial final wave. Resumed and Before cleaning count GETs that used the two admission paths. The final column counts new versions among the 15 unread replies.

The first pass used a group-specific field name to read the single-owner pacing counter. Four enabled runs therefore have no reliable count of groups ended early. They are marked with a dash and stored as null. The setting itself was checked from INFO in each run. Refusals came directly from replies and were checked against the separate storage counter. The repeat reads the correct field for each configuration and fails if it is missing.

| Pass | Runtime | Owners | Reads | Pacing | Groups ended early | Refused | Resumed | Before cleaning | Unread writes recovered |
|---:|---|---:|---|---|---:|---:|---:|---:|---:|
| 1 | native | 4 | clean | off | 0 | 0 | 3,838 | 0 | 3 |
| 1 | native | 4 | commit | off | 0 | 3 | 1,974 | 4,738 | 11 |
| 1 | native | 1 | clean | off | 0 | 17 | 24,073 | 0 | 7 |
| 1 | native | 1 | commit | off | 0 | 11 | 23,316 | 183 | 7 |
| 1 | seastar | 1 | clean | off | 0 | 15 | 20,457 | 0 | 6 |
| 1 | seastar | 1 | commit | off | 0 | 22 | 18,510 | 210 | 6 |
| 1 | native | 4 | commit | on | 112 | 0 | 1,591 | 4,429 | 9 |
| 1 | native | 4 | clean | on | 86 | 0 | 4,386 | 0 | 7 |
| 1 | native | 1 | commit | on | — | 9 | 21,390 | 197 | 7 |
| 1 | native | 1 | clean | on | — | 0 | 21,507 | 0 | 7 |
| 1 | seastar | 1 | commit | on | — | 0 | 18,133 | 207 | 6 |
| 1 | seastar | 1 | clean | on | — | 0 | 18,557 | 0 | 7 |
| 2 | native | 4 | commit | on | 92 | 0 | 1,608 | 4,737 | 15 |
| 2 | native | 4 | clean | on | 98 | 0 | 5,145 | 0 | 11 |
| 2 | native | 1 | commit | on | 3200 | 0 | 22,970 | 189 | 6 |
| 2 | native | 1 | clean | on | 1873 | 0 | 23,599 | 0 | 7 |
| 2 | seastar | 1 | commit | on | 1996 | 0 | 18,787 | 193 | 6 |
| 2 | seastar | 1 | clean | on | 2187 | 1 | 19,351 | 0 | 6 |
| 2 | native | 4 | clean | off | 0 | 0 | 4,738 | 0 | 7 |
| 2 | native | 4 | commit | off | 0 | 2 | 2,087 | 5,250 | 15 |
| 2 | native | 1 | clean | off | 0 | 14 | 22,157 | 0 | 7 |
| 2 | native | 1 | commit | off | 0 | 25 | 24,605 | 185 | 7 |
| 2 | seastar | 1 | clean | off | 0 | 29 | 19,988 | 0 | 6 |
| 2 | seastar | 1 | commit | off | 0 | 54 | 20,022 | 216 | 7 |

## Single-owner reserve pressure

The repeat also recorded the single-owner cleaner counters. The cleaner may perform up to 16 extra slices before handing control back to a queued SET. The early slices are a subset of the extra work. Limit reached counts a queued SET still under space pressure at the cap.

| Runtime | Reads | Pacing | Extra slices | Early slices | Limit reached | Refused |
|---|---|---|---:|---:|---:|---:|
| native | commit | on | 3,076 | 3,076 | 0 | 0 |
| native | clean | on | 2,461 | 2,461 | 0 | 0 |
| seastar | commit | on | 2,048 | 2,048 | 0 | 0 |
| seastar | clean | on | 2,872 | 2,836 | 1 | 1 |
| native | clean | off | 2,245 | 1,268 | 14 | 14 |
| native | commit | off | 2,700 | 1,440 | 25 | 25 |
| seastar | clean | off | 1,914 | 870 | 29 | 29 |
| seastar | commit | off | 2,537 | 879 | 54 | 54 |

In all eight single-owner repeats the number of limit hits matched the number of refused SETs. With pacing off there were 122 of each. With pacing on there was one of each. These are aggregate counts. A per-command trace would be needed to associate individual events. Across both passes, the four-owner native runs had five refusals without pacing and zero with it. Two single-owner paced runs still refused writes, so pacing alone does not ensure admission.

An earlier automatic cleaning trigger is a candidate for the next comparison. This can leave more free space before a long stretch of live records. It can also increase the number of relocation writes. Compare refused replies and cumulative engine bytes written on the same population before changing any defaults.

## Reproduce

Use the [Seastar image](runtime.md#reproduce) for both binaries. Allow at least nine logical CPUs. These runs use the disposable RAM target without a host device.

```sh
out=$(mktemp -d)
for suite in queue-recovery queue-paced-recovery queue-paced-recovery queue-recovery; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh "$suite"
done
python3 -B tests/wide_results.py
```
