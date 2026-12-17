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

## Earlier cleaning and write cost

In [twelve additional crash tests](results/docker-queue-trigger.txt) we kept pacing on and compared the 94% trigger with 90%. Each runtime uses both read policies, reversing trigger order between clean and commit. The population, devices, seven rounds of versioned overwrites and final crash procedure are unchanged. Each trigger saw 172,032 overwrite attempts. These runs are separate from the 24 above.

**Earlier cleaning increased page writes in all six pairs** by 27% to 105%. No pair had fewer refusals at 90%. The 94% cases refused 3 overwrites in total and wrote 1,886,361 pages. At 90% there were 6 refusals and 3,164,946 pages. The extra space before the relocation reserve came at the cost of copying more live data. These short tests do not justify moving the trigger earlier. Both settings are experimental. The default circular trigger remains 75%.

Page accounting starts after preload and stops before the last 16 operations. Every accepted overwrite and each relocated record occupies three pages. Each foreground or cleaner publication adds one descriptor page. The [report](../ci/queue_trigger.py) checks the page counter against these independent counts before dividing engine bytes written by 8,468 bytes per accepted overwrite. Engine write amplification (WA) excludes drive-internal writes. The client verified 1,949,700 GET replies against exact versions. Each recovery path passed all 55,296 checks.

An initial pair of four-owner clean runs had valid in-process checks but the printed page counter was overwritten by the file restore size. Both had zero refusals. The 94% run relocated 82,178 records and the 90% run relocated 207,748. We corrected the logger and repeated the pair after the other ten runs. The table and retained rows use the replacement pair in the original comparison positions.

| Runtime | Owners | Reads | Trigger | Refused | Relocated | Cleaner commits | Pages written | Engine WA |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| native | 4 | clean | 94% | 0 | 79,896 | 27,013 | 379,902 | 6.41× |
| native | 4 | clean | 90% | 0 | 202,712 | 57,774 | 778,450 | 13.13× |
| native | 4 | commit | 90% | 0 | 204,771 | 58,290 | 785,109 | 13.24× |
| native | 4 | commit | 94% | 0 | 82,464 | 27,655 | 388,396 | 6.55× |
| native | 1 | clean | 94% | 3 | 54,860 | 20,750 | 289,608 | 4.89× |
| native | 1 | clean | 90% | 4 | 79,554 | 26,983 | 368,874 | 6.22× |
| native | 1 | commit | 90% | 0 | 97,925 | 31,567 | 428,662 | 7.23× |
| native | 1 | commit | 94% | 0 | 66,731 | 23,724 | 327,281 | 5.52× |
| seastar | 1 | clean | 94% | 0 | 35,988 | 16,035 | 229,260 | 3.87× |
| seastar | 1 | clean | 90% | 0 | 91,376 | 29,917 | 407,668 | 6.88× |
| seastar | 1 | commit | 90% | 2 | 87,706 | 28,998 | 396,183 | 6.68× |
| seastar | 1 | commit | 94% | 0 | 49,335 | 19,372 | 271,914 | 4.59× |

## GETs queued during publication

Six [additional runs](results/docker-queued-recovery.jsonl) cover [queued mode](write-delays.md#serving-independent-queued-gets). The order is fixed with one run per setting. The workload and 94% trigger are the same as the first 24 checks. The new path served GETs in every case. The client verified 974,850 live GETs, including reads immediately before and after each overwrite. It also checked 27,648 values on the original namespace after SIGKILL and another 27,648 after offline restore. The native server read both copies, including those created by Seastar.

There were 46 refusals in 86,016 overwrite attempts with group pacing off. There were none in the three paced cases. Each final wave of 16 writes returned one observed success before process loss. The checker required agreement on all unread outcomes across the two recovery paths. These short runs do not establish that pacing eliminates refusals under other schedules.

| Runtime | Owners | Pacing | Resumed during publication | Groups ended early | Refused | Unread writes recovered |
|---|---:|---|---:|---:|---:|---:|
| native | 4 | off | 1,448 | 0 | 4 | 3 |
| native | 4 | on | 1,400 | 75 | 0 | 11 |
| native | 1 | off | 12,790 | 0 | 23 | 7 |
| native | 1 | on | 13,583 | 3,026 | 0 | 7 |
| seastar | 1 | off | 9,433 | 0 | 19 | 2 |
| seastar | 1 | on | 10,129 | 1,786 | 0 | 5 |

## Reproduce

Use the [Seastar image](runtime.md#reproduce) for both binaries. Allow at least nine logical CPUs. These runs use the disposable RAM target without a host device.

```sh
out=$(mktemp -d)
for suite in queue-recovery queue-paced-recovery queue-paced-recovery queue-recovery; do
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh "$suite"
done
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh queue-trigger > "$out/trigger.log"
python3 -B ci/queue_trigger.py "$out/trigger.log"
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh queued-recovery
python3 -B tests/wide_results.py
```
