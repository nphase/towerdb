# Asynchronous checkpoint reads

## Decision

**Keep asynchronous checkpointing opt-in and prioritize the remaining synchronous destination work.** Both untraced two-second series showed lower scheduled GET P99 during cleaning in every matched pair. The longer high-rate passes also improved. On the uniform twelve-second runs at 32,000/s, P99 fell from 99.6 and 264.5 ms to 59.1 and 19.6 ms. Hot passes fell from 72.7 and 72.9 ms to 4.28 and 13.43 ms. Large backlogs remain at that rate.

At 4,500/s, both asynchronous hot passes beat the 250 µs target at 236.5 and 240.6 µs. Uniform passes missed at 3.53 ms and 252.4 µs. Results varied even on the roomy target where no checkpoint reads ran. In one traced hot cleaning pass, the asynchronous P99 reached 219.9 ms. Tracing includes host and client delays. These short virtualized loopback tests cannot establish the remote service objective or predict physical SSD performance.

## What runs on the owner

Use `--async-checkpoint` with `--reactor --durability durable --overlap-reads --async-writes` and an SPDK read depth of 2–32. Both the native and [Seastar](runtime.md) frontends use the same storage reactor. This is opt-in. The disk format and acknowledgment point are unchanged.

The [reactor](../src/reactor.hpp) plans up to eight index positions, or four with [work budgets](scheduling.md). It checks the page cache and submits cold source extents into eight additional DMA slots on the same SPDK queue pair. At three 4 KiB pages per slot this adds 96 KiB of DMA storage. The owner retains up to 96 KiB of payloads in strings to release the slots before applying a batch. There is also string capacity and bookkeeping overhead. A slow checkpoint read can span many socket passes. Once a full foreground depth of new reads has been submitted during that window, additional GETs wait so a device completing newest first cannot starve the oldest source read.

Planning leaves the copy cursor unchanged. All active source pages are sealed and append-only. A foreground change is mirrored into the shadow bank as usual. After all source slots return and foreground operations drain, the [engine](../src/engine.cpp) verifies the checkpoint identity, active bank, cursor and current indexed locations. It discards data from an abandoned checkpoint, even if a replacement uses the same bank and cursor. A changed location keeps its mirrored state, including deletion. Unchanged bytes go through the normal length, checksum, expiration and destination checks. Only the owner can publish the bank and reclaim its predecessor. Shutdown drains outstanding DMA and can leave an unfinished shadow unpublished.

On its own this option covers source reads. A separate [asynchronous destination experiment](appends.md) covers writes into the next bank. Shadow key probes, writes, expiration outside copying, allocation and the final two-barrier switch can still occupy the owner. Reset of a reserved index proceeds one region at a time in this mode. INFO reports the option in `async_checkpoint`, cold submissions in `checkpoint_reads`, outstanding and peak slots in `checkpoint_read_pending` and `checkpoint_read_peak`, changed positions in `checkpoint_changed_slots` and admissions deferred for source progress in `checkpoint_read_yields`.

## Correctness

The [reactor tests](../tests/reactor.cpp) hold four source reads across updates, deletion, insertion, a repeated checkpoint request and expiry. They vary completion order and reserved memory, force destination failure and restart at the same cursor. Other cases cover shutdown, a truncated completion, corruption, an I/O failure and a continuous GET stream. Two 10,000-command churn runs compare values with an independent version history through cache eviction and repeated bank reuse.

The [fault model](../tests/crash.cpp) holds source completions across a foreground mutation, releases them in reverse slot order and switches banks twice. The sweep covers 720 simulated interruptions, 486 after acknowledgment, plus 36 uninterrupted completions. It cuts at source submissions and completions, data and descriptor writes and both barriers. It includes updates and deletes with nine tear lengths and both memory policies. Recovery starts from stable bytes with no volatile cache. Two local negative controls compiled temporary engine variants. Applying an obsolete address after a mutation lost an acknowledged change in the crash suite. Removing the checkpoint identity guard failed the reactor test for a replacement at the same cursor. These are software faults. Physical power loss remains untested.

The [delayed SPDK test](../tests/runtime_copy.py) uses 1,024 binary 256-byte keys and 8 KiB values with independent version numbers. The target delays read completions by 1 ms. The native server completes two bank switches, takes 24 more foreground changes during the third and receives SIGKILL after INFO reports pending checkpoint reads. Seastar reopens that target and repeats the sequence. A fresh native server verifies the last state. All 7,168 comparisons passed, including 144 acknowledged updates and deletes across the two runs. The target stays alive and the last INFO observation precedes the kill. The exact device completion at kill time is unknown.

## Experiment design

The fixture matches the [checkpoint pressure comparison](pressure.md). It uses Linux ARM64 in Docker, SPDK NVMe/TCP to a RAM target, authenticated loopback TCP, one pinned native owner, 16 connections, a 4 MiB cache, depth eight, durable writes, 4,096 preloaded keys and 8 KiB values. Each fresh run uses the same 85/15 stream for a given mix and duration. Hot directs 90% of operations to 128 keys. Uniform draws from all 4,096. Clean uses a 192 MiB target. Roomy uses a 512 MiB target where the short run fits without cleaning. The load trials use only the smaller target. Each group reverses the order of the two implementations.

All latency values are µs. Scheduled GET P99 and P99.9 and SET P99 include client backlog. GET RTT P99 starts at send. Ops/s includes drain. CPU is server process time per operation, including preload. In window counts verified replies by the deadline. Switches counts completed bank changes at the INFO sample. Each clean shutdown is followed by a default native reopen and complete comparison of the 4,096 values. The timed client writes the same bytes to a given key. The separate interruption tests distinguish versions.

Across all 88 passes the client verified 8,480,000 timed replies with zero rejections. Of those, 8,445,711 finished within their arrival windows. The servers completed 391 switches, issued 758,867 asynchronous checkpoint reads and detected 126 changed positions during read windows. All 360,448 post-reopen comparisons passed. The two short series and longer runs preceded the additional page counters in the accounting series.

## Longer untraced runs

Steady offers 4,500 requests/s for eight seconds. Long offers 32,000/s for twelve seconds. See the [saved counters](results/docker-checkpoint-load.jsonl).

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| steady-uniform-clean-sync-1 | 280.6 | 553.0 | 389.6 | 214.5 | 36,000 | 4,500 | 48.63 | 2 | — | — | — |
| steady-uniform-clean-async-1 | 3,534.8 | 20,906.0 | 11,518.0 | 329.7 | 36,000 | 4,500 | 50.88 | 2 | — | — | — |
| steady-uniform-clean-async-2 | 252.4 | 531.5 | 331.8 | 133.1 | 36,000 | 4,500 | 46.64 | 2 | — | — | — |
| steady-uniform-clean-sync-2 | 293.9 | 556.0 | 410.6 | 209.9 | 36,000 | 4,500 | 47.64 | 2 | — | — | — |
| steady-hot-clean-sync-1 | 312.8 | 930.8 | 414.2 | 227.3 | 36,000 | 4,500 | 40.90 | 2 | — | — | — |
| steady-hot-clean-async-1 | 236.5 | 674.8 | 321.0 | 109.6 | 36,000 | 4,500 | 37.41 | 2 | — | — | — |
| steady-hot-clean-async-2 | 240.6 | 439.8 | 311.8 | 107.5 | 36,000 | 4,500 | 37.41 | 2 | — | — | — |
| steady-hot-clean-sync-2 | 112,853.0 | 151,781.4 | 127,533.1 | 796.7 | 36,000 | 4,500 | 49.13 | 2 | — | — | — |
| long-uniform-clean-sync-1 | 99,614.7 | 127,270.9 | 102,105.1 | 321.0 | 381,839 | 31,866 | 29.09 | 24 | — | — | — |
| long-uniform-clean-async-1 | 59,113.5 | 101,056.5 | 61,800.4 | 240.9 | 384,000 | 32,000 | 28.88 | 22 | — | — | — |
| long-uniform-clean-async-2 | 19,628.0 | 45,744.1 | 22,511.6 | 190.2 | 383,995 | 32,000 | 28.52 | 22 | — | — | — |
| long-uniform-clean-sync-2 | 264,503.3 | 304,087.0 | 267,649.0 | 318.5 | 374,978 | 31,444 | 29.48 | 24 | — | — | — |
| long-hot-clean-sync-1 | 72,745.0 | 84,017.2 | 75,104.3 | 2,949.1 | 383,999 | 32,000 | 26.64 | 26 | — | — | — |
| long-hot-clean-async-1 | 4,284.4 | 11,337.7 | 6,086.7 | 572.4 | 383,872 | 31,985 | 26.39 | 26 | — | — | — |
| long-hot-clean-async-2 | 13,434.9 | 37,748.7 | 14,975.0 | 899.1 | 383,998 | 32,000 | 26.69 | 26 | — | — | — |
| long-hot-clean-sync-2 | 72,876.0 | 86,507.5 | 75,235.3 | 2,949.1 | 383,999 | 32,000 | 26.69 | 26 | — | — | — |

## Accounting for checkpoint writes

The longer uniform series completed 22 switches in each asynchronous run and 24 in both synchronous runs. With a hot set both modes completed 26 switches, yet asynchronous runs wrote about 6% more pages. To separate source copying from foreground mirroring, the [accounting series](results/docker-checkpoint-cost.jsonl) added engine counters and ran another four seconds at 32,000 requests/s per trial.

Each 8 KiB foreground SET uses three data pages and one descriptor. Each record copied to the shadow or mirrored by a foreground update writes three more data pages. Each completed switch adds one descriptor. The [report](../ci/pressure_report.py) checks this sum against actual page writes. It also checks that the active size equals the foreground pages plus published destination pages minus retired source pages. Shadow work can include a copy in progress at the INFO sample. Min free is the smallest source headroom in pages at a successful switch, including the reserved deletion page. Engine WA divides page bytes written by foreground value bytes, including preload. This excludes internal flash amplification.

All eight runs balanced with zero abandoned checkpoints. In hot traffic, asynchronous copying mirrored 8,794 and 9,105 foreground changes against 4,511 and 4,496. Source records copied declined slightly. This explains the rise from 4.34× to 4.60–4.62× write amplification. With uniform traffic the asynchronous path completed seven switches instead of eight, copied fewer records overall and mirrored more changes. Its minimum free space at a switch fell to 2,315–2,393 pages from 4,250–4,259 of 24,575 pages per bank. That leaves less room for a write burst. Before tuning the window further, measure time spent writing the shadow, test sustained high live fill and preserve an emergency deletion reserve.

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cost-uniform-clean-sync-1 | 79,036.4 | 96,075.8 | 81,657.9 | 309.8 | 126,566 | 31,518 | 30.05 | 8 | — | — | — |
| cost-uniform-clean-async-1 | 12,910.6 | 23,789.6 | 15,777.8 | 192.0 | 127,998 | 32,000 | 28.69 | 7 | — | — | — |
| cost-uniform-clean-async-2 | 328,728.6 | 345,505.8 | 331,874.3 | 252.4 | 127,995 | 31,999 | 29.90 | 7 | — | — | — |
| cost-uniform-clean-sync-2 | 74,711.0 | 87,031.8 | 77,201.4 | 302.1 | 126,602 | 31,530 | 29.45 | 8 | — | — | — |
| cost-hot-clean-sync-1 | 79,429.6 | 98,697.2 | 81,657.9 | 2,908.2 | 128,000 | 32,000 | 26.72 | 8 | — | — | — |
| cost-hot-clean-async-1 | 11,419.6 | 22,642.7 | 13,844.5 | 999.4 | 127,999 | 32,000 | 27.10 | 8 | — | — | — |
| cost-hot-clean-async-2 | 40,697.9 | 58,130.4 | 43,319.3 | 1,400.8 | 127,999 | 32,000 | 27.18 | 8 | — | — | — |
| cost-hot-clean-sync-2 | 70,910.0 | 82,444.3 | 73,138.2 | 2,879.5 | 127,992 | 31,999 | 26.87 | 8 | — | — | — |

| Run | Copied | Mirrored | Shadow pages | Retired | Published | Min free | Page writes | Engine WA |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform-clean-sync-1 | 30,392 | 5,012 | 106,212 | 162,492 | 106,212 | 4,250 | 199,164 | 4.29× |
| uniform-clean-async-1 | 25,016 | 8,364 | 100,140 | 154,116 | 100,140 | 2,393 | 193,091 | 4.15× |
| uniform-clean-async-2 | 24,894 | 8,563 | 100,371 | 154,713 | 100,371 | 2,315 | 193,322 | 4.16× |
| uniform-clean-sync-2 | 30,394 | 5,004 | 106,194 | 162,468 | 106,194 | 4,259 | 199,146 | 4.29× |
| hot-clean-sync-1 | 31,809 | 4,511 | 108,960 | 160,989 | 108,960 | 4,436 | 201,912 | 4.34× |
| hot-clean-async-1 | 31,499 | 8,794 | 120,879 | 173,838 | 120,879 | 2,630 | 213,831 | 4.60× |
| hot-clean-async-2 | 31,483 | 9,105 | 121,764 | 174,771 | 121,764 | 2,351 | 214,716 | 4.62× |
| hot-clean-sync-2 | 31,811 | 4,496 | 108,921 | 160,944 | 108,921 | 4,430 | 201,873 | 4.34× |

A [selective mirroring experiment](mirrors.md) follows up on the extra foreground writes. It lets the later scan pick up changes beyond the pending read window.

## Short runs and paired traces

The two-second passes offer 32,000/s. Plain disables tracing. Trace joins all 64,000 requests per run on one monotonic clock. Copy ms sums time inside maintenance slices doing checkpoint work. In asynchronous mode this covers submission and application. Polling, moving bytes from DMA and waiting between passes happen outside that interval. The overlap columns show the fraction of total GET round trips and long socket poll gaps intersecting these slices. They measure coincidence, with different work inside the slice for each implementation.

The [first series](results/docker-checkpoint-copy.jsonl) produced all 32 result files and passed the reply, recovery and trace checks. Editing the shell script during execution caused a shell parse error after the last result. The [repeat](results/docker-checkpoint-repeat.jsonl) uses a fixed script copy. Both series are retained.

### Initial series

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| plain-uniform-clean-sync-1 | 102,760.4 | 123,338.8 | 104,726.5 | 353.8 | 62,968 | 31,279 | 31.43 | 3 | — | — | — |
| plain-uniform-clean-async-1 | 6,398.0 | 13,647.9 | 8,536.1 | 184.8 | 63,997 | 31,998 | 29.52 | 3 | — | — | — |
| plain-uniform-clean-async-2 | 11,452.4 | 18,251.8 | 13,959.2 | 179.7 | 63,998 | 31,999 | 29.66 | 3 | — | — | — |
| plain-uniform-clean-sync-2 | 82,313.2 | 97,648.6 | 84,279.3 | 309.2 | 62,991 | 31,293 | 30.55 | 3 | — | — | — |
| plain-uniform-roomy-sync-1 | 445.4 | 2,854.9 | 1,040.4 | 221.4 | 63,998 | 31,999 | 27.90 | 0 | — | — | — |
| plain-uniform-roomy-async-1 | 1,548.3 | 4,775.9 | 2,924.5 | 316.4 | 63,994 | 31,994 | 28.64 | 0 | — | — | — |
| plain-uniform-roomy-async-2 | 448.5 | 3,342.3 | 1,290.2 | 194.0 | 63,997 | 31,998 | 28.34 | 0 | — | — | — |
| plain-uniform-roomy-sync-2 | 436.7 | 1,359.9 | 1,047.6 | 256.5 | 63,998 | 31,999 | 29.08 | 0 | — | — | — |
| plain-hot-clean-sync-1 | 91,619.3 | 105,119.7 | 94,109.7 | 2,932.7 | 63,997 | 31,999 | 29.08 | 4 | — | — | — |
| plain-hot-clean-async-1 | 2,981.9 | 6,725.6 | 4,497.4 | 256.5 | 63,997 | 31,995 | 27.61 | 4 | — | — | — |
| plain-hot-clean-async-2 | 2,748.4 | 5,603.3 | 4,145.2 | 425.5 | 63,998 | 31,998 | 28.20 | 4 | — | — | — |
| plain-hot-clean-sync-2 | 369,623.0 | 383,254.5 | 373,817.3 | 3,194.9 | 59,166 | 30,034 | 32.16 | 4 | — | — | — |
| plain-hot-roomy-sync-1 | 1,998.8 | 5,947.4 | 3,420.2 | 209.9 | 63,998 | 31,999 | 24.96 | 0 | — | — | — |
| plain-hot-roomy-async-1 | 13,025.3 | 20,086.8 | 15,237.1 | 173.6 | 63,999 | 31,999 | 24.23 | 0 | — | — | — |
| plain-hot-roomy-async-2 | 8,085.5 | 18,087.9 | 9,437.2 | 134.1 | 63,999 | 31,999 | 23.79 | 0 | — | — | — |
| plain-hot-roomy-sync-2 | 263.2 | 2,736.1 | 823.3 | 132.9 | 63,998 | 31,998 | 23.50 | 0 | — | — | — |
| trace-uniform-clean-sync-1 | 76,283.9 | 88,211.5 | 79,298.6 | 315.9 | 62,878 | 31,174 | 31.13 | 4 | 378.6 | 21.5% | 72.1% |
| trace-uniform-clean-async-1 | 12,566.5 | 22,872.1 | 16,023.6 | 189.2 | 63,997 | 31,999 | 29.96 | 3 | 192.4 | 9.2% | 15.6% |
| trace-uniform-clean-async-2 | 13,336.6 | 25,198.6 | 16,007.2 | 192.5 | 63,998 | 31,999 | 29.81 | 3 | 190.2 | 9.4% | 69.7% |
| trace-uniform-clean-sync-2 | 98,172.9 | 115,736.6 | 101,056.5 | 393.2 | 62,773 | 30,958 | 31.57 | 4 | 410.1 | 20.8% | 69.8% |
| trace-uniform-roomy-sync-1 | 165.4 | 1,730.6 | 398.8 | 131.3 | 63,997 | 31,999 | 27.46 | 0 | 0.0 | 0.0% | 0.0% |
| trace-uniform-roomy-async-1 | 175.6 | 2,514.9 | 450.0 | 134.7 | 63,998 | 31,999 | 27.31 | 0 | 0.0 | 0.0% | 0.0% |
| trace-uniform-roomy-async-2 | 377.9 | 1,826.8 | 1,043.5 | 199.9 | 63,996 | 31,998 | 27.90 | 0 | 0.0 | 0.0% | 0.0% |
| trace-uniform-roomy-sync-2 | 161.8 | 2,269.2 | 373.8 | 127.9 | 63,997 | 32,000 | 27.31 | 0 | 0.0 | 0.0% | — |
| trace-hot-clean-sync-1 | 72,220.7 | 87,031.8 | 73,531.4 | 2,912.3 | 63,999 | 31,999 | 27.90 | 4 | 400.3 | 34.2% | 82.3% |
| trace-hot-clean-async-1 | 5,021.7 | 10,453.0 | 6,733.8 | 559.1 | 63,996 | 31,994 | 27.75 | 4 | 269.0 | 16.9% | 0.0% |
| trace-hot-clean-async-2 | 219,938.8 | 228,851.7 | 222,036.0 | 2,035.7 | 58,144 | 29,388 | 31.72 | 4 | 262.6 | 11.8% | 2.2% |
| trace-hot-clean-sync-2 | 66,256.9 | 80,085.0 | 68,157.4 | 2,904.1 | 63,999 | 32,000 | 27.75 | 4 | 399.2 | 35.2% | 87.5% |
| trace-hot-roomy-sync-1 | 1,968.1 | 10,928.1 | 2,543.6 | 108.7 | 63,998 | 31,998 | 23.50 | 0 | 0.0 | 0.0% | 0.0% |
| trace-hot-roomy-async-1 | 165.1 | 4,595.7 | 444.4 | 111.5 | 63,999 | 32,000 | 23.64 | 0 | 0.0 | 0.0% | 0.0% |
| trace-hot-roomy-async-2 | 130.9 | 616.4 | 293.9 | 103.4 | 63,999 | 31,999 | 23.35 | 0 | 0.0 | 0.0% | — |
| trace-hot-roomy-sync-2 | 133.9 | 321.5 | 319.5 | 107.0 | 63,998 | 31,999 | 23.50 | 0 | 0.0 | 0.0% | — |

### Repeat series

| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| plain-uniform-clean-sync-1 | 82,837.5 | 100,532.2 | 85,327.9 | 314.9 | 62,974 | 31,275 | 30.99 | 3 | — | — | — |
| plain-uniform-clean-async-1 | 10,862.6 | 17,727.5 | 12,992.5 | 183.0 | 63,997 | 31,999 | 29.37 | 3 | — | — | — |
| plain-uniform-clean-async-2 | 41,746.4 | 54,067.2 | 43,122.7 | 255.7 | 63,998 | 31,999 | 29.66 | 3 | — | — | — |
| plain-uniform-clean-sync-2 | 79,822.8 | 91,750.4 | 82,444.3 | 311.8 | 63,079 | 31,322 | 30.69 | 4 | — | — | — |
| plain-uniform-roomy-sync-1 | 140.0 | 703.5 | 414.7 | 121.2 | 63,996 | 31,999 | 27.46 | 0 | — | — | — |
| plain-uniform-roomy-async-1 | 168.7 | 613.4 | 418.3 | 136.4 | 63,997 | 31,999 | 27.31 | 0 | — | — | — |
| plain-uniform-roomy-async-2 | 163.6 | 618.5 | 383.5 | 132.4 | 63,998 | 31,999 | 26.73 | 0 | — | — | — |
| plain-uniform-roomy-sync-2 | 188.2 | 1,767.4 | 597.0 | 138.0 | 63,998 | 32,000 | 26.87 | 0 | — | — | — |
| plain-hot-clean-sync-1 | 69,730.3 | 84,803.6 | 72,089.6 | 2,936.8 | 63,998 | 32,000 | 27.46 | 4 | — | — | — |
| plain-hot-clean-async-1 | 3,731.5 | 7,708.7 | 5,267.5 | 360.4 | 63,996 | 31,994 | 27.46 | 4 | — | — | — |
| plain-hot-clean-async-2 | 36,175.9 | 49,872.9 | 38,600.7 | 1,894.4 | 63,997 | 31,998 | 28.49 | 4 | — | — | — |
| plain-hot-clean-sync-2 | 65,470.5 | 81,657.9 | 67,633.2 | 2,834.4 | 63,999 | 32,000 | 27.31 | 4 | — | — | — |
| plain-hot-roomy-sync-1 | 142.3 | 5,668.9 | 338.9 | 103.2 | 63,999 | 32,000 | 22.91 | 0 | — | — | — |
| plain-hot-roomy-async-1 | 304,087.0 | 323,485.7 | 307,757.1 | 1,255.4 | 63,999 | 32,000 | 27.46 | 0 | — | — | — |
| plain-hot-roomy-async-2 | 258.3 | 9,961.5 | 788.5 | 104.3 | 63,999 | 32,000 | 22.91 | 0 | — | — | — |
| plain-hot-roomy-sync-2 | 7,045.1 | 11,550.7 | 8,437.8 | 226.6 | 63,998 | 32,000 | 24.38 | 0 | — | — | — |
| trace-uniform-clean-sync-1 | 86,376.4 | 97,910.8 | 88,735.7 | 331.8 | 62,952 | 31,225 | 32.45 | 4 | 401.6 | 22.2% | 78.5% |
| trace-uniform-clean-async-1 | 35,979.3 | 61,276.2 | 38,928.4 | 194.3 | 63,997 | 31,999 | 29.81 | 3 | 208.7 | 10.2% | 64.9% |
| trace-uniform-clean-async-2 | 31,195.1 | 45,547.5 | 33,128.4 | 187.1 | 63,998 | 31,999 | 29.81 | 3 | 211.2 | 9.6% | 51.0% |
| trace-uniform-clean-sync-2 | 73,400.3 | 85,852.2 | 76,546.0 | 298.0 | 62,936 | 31,260 | 30.55 | 4 | 378.9 | 22.1% | 85.4% |
| trace-uniform-roomy-sync-1 | 799.7 | 9,601.0 | 1,239.0 | 130.4 | 63,998 | 32,000 | 27.17 | 0 | 0.0 | 0.0% | — |
| trace-uniform-roomy-async-1 | 204.5 | 3,293.2 | 683.0 | 141.3 | 63,998 | 31,998 | 26.87 | 0 | 0.0 | 0.0% | 0.0% |
| trace-uniform-roomy-async-2 | 167.2 | 1,538.0 | 442.4 | 133.1 | 63,997 | 31,998 | 27.31 | 0 | 0.0 | 0.0% | 0.0% |
| trace-uniform-roomy-sync-2 | 192.3 | 2,125.8 | 756.7 | 135.2 | 63,997 | 31,999 | 26.87 | 0 | 0.0 | 0.0% | 0.0% |
| trace-hot-clean-sync-1 | 71,565.3 | 84,148.2 | 73,400.3 | 2,953.2 | 63,517 | 31,902 | 27.75 | 4 | 403.6 | 34.4% | 86.2% |
| trace-hot-clean-async-1 | 3,428.4 | 6,398.0 | 4,603.9 | 343.6 | 63,995 | 31,993 | 27.75 | 4 | 264.4 | 15.6% | 28.8% |
| trace-hot-clean-async-2 | 10,502.1 | 16,646.1 | 12,369.9 | 987.1 | 63,993 | 31,993 | 27.61 | 4 | 266.2 | 16.6% | 37.5% |
| trace-hot-clean-sync-2 | 69,861.4 | 82,313.2 | 71,827.5 | 2,969.6 | 63,629 | 31,907 | 27.90 | 4 | 405.2 | 34.8% | 85.2% |
| trace-hot-roomy-sync-1 | 194.8 | 1,536.0 | 995.3 | 122.9 | 63,999 | 31,999 | 23.20 | 0 | 0.0 | 0.0% | 0.0% |
| trace-hot-roomy-async-1 | 134.9 | 286.7 | 347.6 | 107.4 | 63,997 | 31,999 | 23.79 | 0 | 0.0 | 0.0% | — |
| trace-hot-roomy-async-2 | 134.4 | 2,670.6 | 291.8 | 103.8 | 63,998 | 31,999 | 23.35 | 0 | 0.0 | 0.0% | — |
| trace-hot-roomy-sync-2 | 206.6 | 9,470.0 | 446.5 | 109.8 | 63,998 | 31,998 | 23.35 | 0 | 0.0 | 0.0% | — |

## Reproduce

From the checkout, build the [SPDK image](../ci/Dockerfile) with eight CPUs available. Mount a fresh output directory for each series. Run without device passthrough.

```sh
docker build --target spdk -t towerdb-spdk - < ci/Dockerfile
for suite in copy copy-load copy-cost; do
    out=$(mktemp -d)
    docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-spdk bash /src/ci/stall.sh "$suite"
    python3 -B ci/pressure_report.py --suite "${suite#copy-}" "$out"
done
```

For the cross-runtime recovery test, build the [Seastar image](runtime.md#reproduce) as well.

```sh
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" towerdb-seastar bash /src/ci/stall.sh runtime-copy
```
