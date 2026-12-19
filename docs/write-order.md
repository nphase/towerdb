# Does write latency follow address reuse or publication order?

In the [SSD traces](ssd-commands.md), almost every write taking 250 µs or more targeted two pages per owner. The database writes those pages immediately after a flush. Separate these two effects before proposing any change to the commit format.

## Result on one virtual NVMe controller

**Slow completions followed rapid reuse of two addresses in either write position.** On December 19, 2026, [162d6bd](https://github.com/nphase/towerdb/commit/162d6bd8764c048511ac547037269b0aeef52369) ran all [16 trials](results/gce-write-order.jsonl) on a fresh N2 standard 16-vCPU VM in us-central1-a with SPDK 25.05, Ubuntu 24.04 and Linux 7.0.0-1021-gcp. The probe used namespace 1 on one virtual Local SSD controller. Each trial scheduled 120,000 pairs over 30 seconds. All 3,840,000 writes and 3,840,000 flushes completed. Every region passed readback, clean detach and verification by a new process. These are separate from the [forced database restarts](remote-ssd.md#recovery-coverage).

| First / second pages per owner | First write p99 µs | Second write p99 µs | Scheduled pair p99 ms |
|---|---:|---:|---:|
| 8,192 / 2 | 96–273 | 2,948–3,380 | 26.24–39.47 |
| 2 / 8,192 | 2,953–5,635 | 87–95 | 27.65–3,034.69 |
| 8,192 / 2 spaced 16 MiB apart | 93–95 | 2,682–2,870 | 21.73–24.36 |
| 2 / 2 | 1,108–1,111 | 1,106–1,109 | 43.50–50.29 |
| 8,192 / 8 | 92–324 | 428–5,834 | 0.94–4,107.80 |
| 8,192 / 64 | 90–101 | 231–343 | 0.32–0.48 |
| 8,192 / 512 | 87–94 | 63–65 | 0.156–0.165 |
| 8,192 / 8,192 | 97–104 | 66–72 | 0.167–0.180 |

Across the four trials swapping two adjacent pages and 8,192 pages, 65,951 of 480,000 writes to the pair took at least 250 µs, compared with 2,752 of 480,000 on the longer rotation. The latter count includes 2,733 slow first writes in trial 16. Separating the two pages by 16 MiB left both second-write p99s above 2.6 ms. Conversely, 512 consecutive pages in the same post-flush position produced just **three** late second writes out of 240,000. Only eight flushes across the entire experiment took 250 µs or more. The delay of the post-flush write cannot be explained by its position alone.

Across all trials, 150,392 of 150,946 late writes had no single gap between completion checks of 50 µs or more. The [four-owner overlap test](ssd-commands.md#findings-on-virtual-pcie) found 26,052 isolated groups with a common interval, of which 2,806 met the strict spread criterion. The probe's fixed, staggered schedule differs from database traffic. The experiment identifies a sensitivity to the address pattern on this virtual path. It cannot say which part of the controller, hypervisor or underlying storage implements it.

### How millisecond writes created a 50 ms queue

Trial 13 is the clearest example. The two write positions each cycled through two pages. The longest single write took 3.59 ms. Even the slowest pair required just 6.93 ms of work once its owner became available. Yet **scheduled pair p99 reached 50.29 ms**. Several slow pairs in succession held up the same queue. Of the 1,442 pairs reaching the original GET p99 bin, all spent at least 80% of their latency behind prior pairs. Its mirror trial reached 43.50 ms p99 with another 975 such pairs, all meeting the same 80% test.

Across all sixteen trials, 44,528 of 44,540 pairs reaching 47,185,920 ns spent at least 80% behind earlier work. No pair needed 47 ms of service. The worst backlogs were highly variable. Trial 6 reached 4.108 **seconds** p99 while its mirror reached 941 µs. Trial 15 finished 3.737 seconds beyond its 30-second schedule. Include every late completion, even after the last scheduled arrival.

The [analyzer](../ci/write_order.py) uses the later of a pair's due time and its owner's preceding final callback as the start of service. Waiting is that start minus due time. Service includes all four commands and other elapsed time until the final callback. For a sensitivity check, keep every arrival, flush and other interval unchanged, shorten each write longer than 250 µs to exactly 250 µs, and recalculate the queue recursively per owner. The next pair still has to wait until its own due time and the simulated completion of its predecessor. The longest resulting scheduled interval was 3.605 ms. This is a calculation on the recording. It is neither a measured speedup nor a proposal to time out durable writes.

**Connection to the 47 ms incident.** This demonstrates how a succession of much shorter writes can produce a queue of that magnitude without any network, TLS or client polling. The probe's unit of work is a pair of writes with two barriers. The failed run measured GETs from scheduled arrival to reply, and only its descriptors regularly recycled two pages. The closest probe configuration reached 26–39 ms scheduled pair p99. The [final burst has sparse SET timestamps](ssd-staging.md) but no individual write completion times. This experiment establishes a plausible mechanism, leaving the initiating event in that run unresolved.

The [sequence replay](write-bursts.md) found that 22 consecutive pairs in trial 13 could build 47.703 ms of latency starting from an empty queue. During 98.36% of that interval all four owners had writes outstanding at once. Moving the measured service times one pair at a time reduced calculated p99 to 3.447–3.460 ms across five permutations.

### Engineering decision

The [experimental database build](descriptor-rotation.md) tests a 512-page descriptor rotation with the same data capacity and two barriers as a two-slot control. At 4 KiB per page, the new reservation is 2 MiB per owner. The fixture checks the generation history and checksums on reopen. After fault testing, four remote pairs with 20 persistent connections and 100 ms expiry showed 47–50% lower scheduled GET p99. All 480 seconds still missed the target. Keep the production format unchanged while investigating [read-side latency](read-path-budget.md) and testing on independent physical devices.

## Design

The [probe](../tests/address_probe.cpp) uses the same SPDK queue pairs, DMA transfers and completion callbacks as the synchronous device path. Four owners on CPUs 2, 4, 6 and 8 each issue 1,000 pairs per second. The first pair on each owner starts 250 µs after the preceding owner. Each owner keeps a fixed schedule, runs late after a stall and drains every pair. Each pair consists of a 4 KiB write, a flush, another 4 KiB write and another flush. There is only one outstanding command per owner. The first write may follow an idle interval. The second follows the first flush as soon as the owner can issue it.

| Trial and mirror | First write pages | Second write pages | Second write spacing |
|---|---:|---:|---:|
| 01, 16 | 8,192 | 2 | 4 KiB |
| 02, 15 | 2 | 8,192 | 4 KiB |
| 03, 14 | 8,192 | 8,192 | 4 KiB |
| 04, 13 | 2 | 2 | 4 KiB |
| 05, 12 | 8,192 | 512 | 4 KiB |
| 06, 11 | 8,192 | 8 | 4 KiB |
| 07, 10 | 8,192 | 2 | 16 MiB |
| 08, 09 | 8,192 | 64 | 4 KiB |

Each write position cycles through its own pages in a separate 64 MiB half of the owner's slice. The second pass reverses trial order and swaps physical halves. Every trial starts on a fresh region. The [payload](../tests/address_probe.hpp) identifies the trial, owner, write position and generation in every word. A synchronous scan compares every page, including untouched pages. A second process checks the same expected contents after clean detach.

Each trial records all 480,000 commands in memory. The timer starts just before submission and stops in the SPDK callback. Each entry contains the owner-relative address (all ones for a flush), start and end on the same steady clock, maximum interval between completion checks including the endpoints, and check count. Keep the two flushes separate from the writes. This measures a controller path without client sockets, reads, TLS, maintenance, grouping or the asynchronous reactor. It cannot certify application latency or power-loss durability.

## Per-trial evidence

The first table counts callbacks over the full run including drain time. W1 and W2 are the two writes. F1 and F2 are the two flushes. The last column counts four-owner groups with start spread at least 250 µs and callback spread under 50 µs, followed by all four-owner groups with common overlap.

| Trial | Pages W1/W2 | W1 ≥250 µs | W2 ≥250 µs | W1 p99 µs | W2 p99 µs | F1 ≥250 µs | F2 ≥250 µs | Pair p99 µs | Aligned / four |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 8192/2 | 6 | 16152 | 96.0 | 2947.8 | 0 | 0 | 26238.7 | 268/4015 |
| 2 | 2/8192 | 13853 | 7 | 2953.4 | 86.8 | 0 | 1 | 27646.6 | 221/3437 |
| 3 | 8192/8192 | 10 | 2 | 96.7 | 66.3 | 1 | 0 | 166.7 | 0/0 |
| 4 | 2/2 | 1745 | 1699 | 1108.2 | 1109.3 | 1 | 0 | 43497.8 | 13/258 |
| 5 | 8192/512 | 8 | 1 | 87.4 | 63.3 | 0 | 0 | 155.6 | 0/0 |
| 6 | 8192/8 | 13646 | 26961 | 324.3 | 5834.0 | 0 | 0 | 4107799.5 | 999/2145 |
| 7 | 8192/2 spaced | 12 | 15151 | 95.3 | 2681.9 | 1 | 1 | 21728.0 | 238/3777 |
| 8 | 8192/64 | 7 | 1536 | 100.6 | 343.0 | 0 | 0 | 481.3 | 62/69 |
| 9 | 8192/64 | 9 | 1140 | 89.7 | 230.9 | 0 | 0 | 321.2 | 5/6 |
| 10 | 8192/2 spaced | 10 | 15067 | 92.9 | 2869.9 | 1 | 0 | 24355.7 | 300/3717 |
| 11 | 8192/8 | 10 | 1735 | 91.8 | 428.4 | 0 | 0 | 941.0 | 208/211 |
| 12 | 8192/512 | 5 | 2 | 94.0 | 65.4 | 0 | 0 | 165.2 | 0/0 |
| 13 | 2/2 | 1805 | 1650 | 1111.1 | 1106.3 | 1 | 0 | 50291.7 | 28/290 |
| 14 | 8192/8192 | 27 | 5 | 103.7 | 71.7 | 0 | 0 | 180.0 | 0/0 |
| 15 | 2/8192 | 20740 | 6 | 5634.5 | 95.2 | 0 | 0 | 3034686.9 | 193/5045 |
| 16 | 8192/2 | 2733 | 15206 | 273.4 | 3380.2 | 0 | 1 | 39467.7 | 271/3082 |

The second table counts pairs reaching the lower edge of the original p99 bin, including those spending at least 80% of their time behind prior work. The final two columns give the calculated replay with write durations capped.

| Trial | Service max ms | Prior pair p99 ms | Pair p99 ms | ≥47.186 ms | ≥80% prior | Capped p99 ms | Capped ≥47.186 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 4.192 | 25.239 | 26.239 | 2 | 2 | 0.349 | 0 |
| 2 | 4.871 | 26.647 | 27.647 | 14 | 14 | 0.349 | 0 |
| 3 | 1.182 | 0.000 | 0.167 | 0 | 0 | 0.167 | 0 |
| 4 | 11.087 | 42.498 | 43.498 | 975 | 975 | 0.354 | 0 |
| 5 | 1.956 | 0.000 | 0.156 | 0 | 0 | 0.156 | 0 |
| 6 | 17.795 | 4106.800 | 4107.800 | 36241 | 36229 | 0.512 | 0 |
| 7 | 5.734 | 20.728 | 21.728 | 0 | 0 | 0.348 | 0 |
| 8 | 7.177 | 0.000 | 0.481 | 0 | 0 | 0.319 | 0 |
| 9 | 4.428 | 0.000 | 0.321 | 0 | 0 | 0.304 | 0 |
| 10 | 5.085 | 23.356 | 24.356 | 0 | 0 | 0.348 | 0 |
| 11 | 4.313 | 0.000 | 0.941 | 0 | 0 | 0.317 | 0 |
| 12 | 1.263 | 0.000 | 0.165 | 0 | 0 | 0.165 | 0 |
| 13 | 6.934 | 49.292 | 50.292 | 1442 | 1442 | 0.355 | 0 |
| 14 | 3.245 | 0.000 | 0.180 | 0 | 0 | 0.180 | 0 |
| 15 | 7.653 | 3029.075 | 3034.687 | 5349 | 5349 | 0.364 | 0 |
| 16 | 7.238 | 38.468 | 39.468 | 517 | 517 | 0.507 | 0 |

## Safety and reproduction

The default build excludes this executable. Use only a **new disposable device** with explicit permission to overwrite it. Never attach a live namespace. Follow the [PCIe isolation and serial checks](remote-ssd.md) first. Use an isolated host, a verified scratch controller, namespace 1 and a separate filesystem for traces. The executable requires an exact controller serial. Probe slots 38–53 start at 66 GiB, with 2 GiB reserved per trial. Each trial scans the entire first 512 MiB of its reservation and refuses any nonzero byte before starting any writer. This check cannot prove that a blank region is unallocated. The server and control tool reject all probe slots.

On a Linux host with SPDK and OpenSSL, build the explicit target. The optional [local test](../tests/address_tcp.py) uses a private loopback AIO fixture, four sparse files, CPUs 1, 2, 4, 6 and 8, and a one-second schedule. Run it in the isolated SPDK test container with networking disabled. It checks bounds, serial mismatch, refusal to reuse a region, exact write counts and detection of damaged readback.

```sh
cmake -S . -B build -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build --target address_probe
(cd build && python3 -B ../tests/address_tcp.py)
```

For the 30-second trials, set the verified controller serial, BDF and fresh trace directory outside the tested device. Stop on any failure. Collect both the trace and the verification output for each trial.

```sh
set -eu
export TOWER_SCRATCH_SERIAL
for slot in $(seq -w 1 16); do
    export TOWER_SCRATCH_SLOT="probe-$slot"
    build/address_probe pcie "trtype:PCIe traddr:$bdf" write-new "$out/probe-$slot.bin" > "$out/probe-$slot.done"
    build/address_probe pcie "trtype:PCIe traddr:$bdf" verify > "$out/probe-$slot.verified"
done
python3 -B ci/write_order.py --collect "$out" > writes.jsonl
python3 -B ci/write_order.py --results writes.jsonl
```
