# Reads after overwrites and expiry on four owners

**GET p99 varied too much to claim a reliable 250 µs latency bound.** The [baseline](results/docker-cycle.jsonl) passed the joint latency and write acceptance test in five of eight runs. The [next eight runs](results/docker-cycle-ttl.jsonl) all exceeded the latency budget. All eight [alternating runs](results/docker-cycle-pair.jsonl) also missed the target. Across these 24 runs, all live reply checks and 177,280 key checks after process loss passed. The tests use loopback and a RAM-backed SPDK NVMe/TCP target. They establish neither remote latency nor persistence through a physical power cut.

## Baseline results

| Keys | Run | Refused | Of which PX | GET p99 µs | GET p99.9 ms | SET p99 µs | Misses | Pages written |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 6,600 | single-1 | 0 | 0 | 213.2 | 1.659 | 340.5 | 7,594 | 272,852 |
| 6,600 | packed-1 | 0 | 0 | 385.0 | 4.555 | 629.8 | 7,594 | 204,501 |
| 6,600 | packed-2 | 0 | 0 | 195.1 | 2.978 | 307.7 | 7,594 | 204,623 |
| 6,600 | single-2 | 0 | 0 | 108.0 | 0.947 | 183.3 | 7,594 | 272,942 |
| 7,780 | single-1 | 79 | 17 | 154.9 | 3.793 | 869.4 | 7,210 | 2,397,851 |
| 7,780 | packed-1 | 0 | 0 | 134.1 | 1.606 | 242.9 | 7,291 | 320,077 |
| 7,780 | packed-2 | 0 | 0 | 90.6 | 0.272 | 183.6 | 7,291 | 320,646 |
| 7,780 | single-2 | 75 | 13 | 93.7 | 2.458 | 818.2 | 7,225 | 2,387,738 |

At 6,600 keys, [packing](packing.md) reduced total page writes by 25.0%. Both paired GET p99 values were higher with packing. At 7,780 keys, packing reduced total page writes by 86.6% while accepting every write. Both controls at this fill passed the GET threshold but refused writes. All 154 refusals occurred on owner 2 within the first second, including 30 of the writes with an expiry. Total pages include preload, data, expiry, relocation and publications up to the INFO sample. They measure engine traffic. NAND wear requires a physical drive.

Each owner has 4,094 data pages. Given one sealed extent per initial SET, the two sets of keys need 3,265 / 3,256 / 3,451 / 3,243 pages and 3,834 / 3,864 / 4,045 / 3,833 pages respectively. The busiest owner by initial space therefore needs 84.3% or 98.8%. These are calculated requirements before cleaning. The cleaner can already run during preload at the higher fill.

## What each reply must prove

The [independent socket test](independent.md) reads keys that stay unchanged. Here, all 20 sockets read and update keys. Each key belongs to one socket, so every read has an unambiguous preceding version. The four owners still receive commands from many sockets. This setup excludes racing updates of the same key from different clients.

- Each group of 20 scheduled arrivals contains 17 GETs and three SETs. The write positions rotate across sockets. Each socket samples its keys using a deterministic hash of the arrival number. Every sixteenth group uses SET PX 100 for all three writes, starting with the first group.
- The first 16 keys have the maximum sizes. The remaining records cycle through 8, 64 and 256-byte keys paired with 1, 4 and 8 KiB values. Each payload contains the key ID, the accepted version and deterministic padding. A refusal leaves the prior version and TTL intact.
- A GET must return the entire expected payload or a valid expiry miss. The server samples millisecond time between send and receipt of the SET reply. On this shared host, the client allows one millisecond of clock granularity at each end. It rejects early disappearance, late hits and reappearance after a miss. Only one GET overlapped the resulting uncertainty interval across all eight runs. Either result was possible for that GET.
- The [independent replay](../ci/cycle_ledger.py) checks every final version against the client ledger using the refusal positions, then records a SHA-256 digest of the ordered little-endian 64-bit versions. The [trial](../ci/cycle_trial.py) kills the server after replies and foreground publication, waits for all deadlines, reopens without packing and verifies every key by MGET. The [report](../ci/cycle_report.py) checks each owner's reads, writes, refusals and publications against the scheduled work. The NVMe/TCP target remains alive throughout.

### Replaying repeated arrival schedules

[The verifier](../ci/cycle_ledger.py) retains the expected state for up to four all-accepted plans of at most 65,536 keys and 300 seconds. It keys this state by key count, rate, duration and whether expiry is enabled. The version model needs the identity of expiring writes. The client's per-reply deadline checks still use the actual TTL. Each caller receives a separate copy of the owner counts and final versions.

Every replay checks the individual run's refused slots, per-second errors, updated reads, expiring reads and writes, and counts by value width. A refusal changes the order of accepted versions, so a run with even one refusal follows its own schedule. Larger trials bypass this cache. Cold reopens still check every key on the server.

For a local check, run the old and new replay functions over the [eight delivery rows](results/gce-delivery-cache.jsonl) in order, once with each implementation first. Clear the schedule caches before each comparison. Compare every returned owner count, version and digest. All matched. The old replay used 7.59 and 6.51 CPU seconds and the new one used 2.65 and 1.63, with seven hits per set of eight. This measures the offline Python verifier only. [Tests](../tests/cycle_results.py) deliberately change returned state and repeat the same schedule with inconsistent counters to ensure the cache cannot hide them.

## Expiring writes under pressure

The [baseline revision](https://github.com/nphase/towerdb/commit/637a7a84d208b0aa1ab6e2eb2374c3c91a6dcd48) applied bounded cleaning and asynchronous overwrite reads only to plain SET. In each unpacked high-fill run, the cleaner reached its limit 62 times. The 124 limit hits match the number of refused plain SETs. The 30 remaining refusals were SET PX commands.

The optional `--async-ttl-sets` switch extends the enabled paths to unconditional SET EX and SET PX. It computes the expiration when staging the write, after the overwrite read. The [reactor tests](../tests/reactor.cpp) cover a device delay longer than the TTL, overflow during the wait, a hash collision, conditional and malformed commands, a dependent read, a disconnect and eleven fault cases. At the relocation reserve the tests verify both a successful write after two extra slices and a refusal that preserves the previous value after sixteen.

| Keys | Run | Refused | Of which PX | GET p99 µs | GET p99.9 ms | SET p99 µs | Misses | Pages written |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 6,600 | single-1 | 0 | 0 | 359.4 | 1.118 | 619.5 | 7,594 | 272,731 |
| 6,600 | packed-1 | 0 | 0 | 43057.2 | 86.901 | 43712.5 | 7,592 | 203,771 |
| 6,600 | packed-2 | 0 | 0 | 1230.8 | 5.325 | 1646.6 | 7,594 | 203,926 |
| 6,600 | single-2 | 0 | 0 | 77594.6 | 130.941 | 77987.8 | 7,592 | 269,190 |
| 7,780 | single-1 | 121 | 6 | 248774.7 | 288.883 | 252182.5 | 7,239 | 1,441,241 |
| 7,780 | packed-1 | 0 | 0 | 230424.6 | 267.649 | 230948.9 | 7,267 | 312,240 |
| 7,780 | packed-2 | 0 | 0 | 20709.4 | 42.336 | 21725.2 | 7,289 | 317,262 |
| 7,780 | single-2 | 123 | 5 | 276824.1 | 320.864 | 279445.5 | 7,253 | 1,415,834 |

The [changed revision](https://github.com/nphase/towerdb/commit/a87b749124e91955df3b6a9426026f45e2e5d4c2) submitted 13,670 asynchronous probes for expiring writes. The count excludes inserts with no candidate to verify. At the higher fill without packing, owner 2 reached the cleaner limit 244 times. PX refusals fell from 30 to 11, while plain SET refusals rose from 124 to 233. Packing again eliminated refusals. The two series ran at different times, so these changes alone cannot establish cause.

In the slowest run, GET p99 was 276.8 ms from scheduled arrival. The p99 delay before sending was 276.3 ms. The p99 time from send to the verified reply was 1.10 ms. Those percentiles can refer to different requests. More than 99% of cumulative dispatch delay came from the previous exchange still occupying the socket. A slow response can create a queue of future requests even when each one has a small measured round trip.

## Alternating revisions

The [comparison harness](../ci/cycle_pair.sh) builds the two revisions from Git archives. It runs each against fresh 64 MiB RAM namespaces at 7,780 keys, reversing which revision goes first on the second pass. Base is the plain SET optimization. TTL also covers unconditional EX and PX. The runs use the same client schedule. Dispatch measures time from scheduled arrival to send, including time waiting for an earlier reply. RTT includes receiving and verifying the response.

| Run | Revision | Refused | Of which PX | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Peak backlog at second boundaries |
|---|---|---:|---:|---:|---:|---:|---:|
| single-1 | Base | 610 | 140 | 979.370 | 979.370 | 0.886 | 10,576 |
| single-1 | TTL | 166 | 12 | 1,417.675 | 1,417.675 | 1.282 | 17,554 |
| packed-1 | Base | 0 | 0 | 3.715 | 2.789 | 0.829 | 6 |
| packed-1 | TTL | 0 | 0 | 15.712 | 14.811 | 1.427 | 4 |
| packed-2 | TTL | 0 | 0 | 379.060 | 378.012 | 1.397 | 1,454 |
| packed-2 | Base | 0 | 0 | 14.598 | 13.795 | 1.048 | 1 |
| single-2 | TTL | 120 | 6 | 442.499 | 441.975 | 0.531 | 3,942 |
| single-2 | Base | 301 | 54 | 225.968 | 225.706 | 0.434 | 1,646 |

The baseline also developed a large backlog. Changing the code cannot by itself explain the difference between the first two series. Within this alternating comparison, the TTL revision had worse scheduled GET p99 in **all four pairs**. Without packing, it refused 286 writes versus 911 for the baseline. With packing, both revisions accepted every write. Even the fastest packed run missed the 250 µs target. The two samples per combination provide little evidence about performance on dedicated hardware.

**Keep the extension off by default.** The server now has [separate switches](backlog.md#separating-the-two-ttl-options) for the extra wait (`--ttl-reclaim` with `--async-reclaim`) and overwrite read (`--ttl-probes` with `--async-probes`). The original `--async-ttl-sets` enables both extensions when both underlying paths are active, or just the active one. The [four-owner check](../tests/spdk_group.py) verifies the default and opt-in counters, conditional rejection, two SIGKILL recoveries and removal of the TTL by a plain SET. Run it in the fixture with `bash /src/ci/stall.sh owners-ttl`.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve guest CPUs. Check out the baseline revision and omit `--timed` to rerun the original code. The recorded runs used Linux ARM64, the native reactor on CPUs 2/4/6/8, the target on CPU 1, the harness on 9 and two polling client workers on 10/11. Each run starts a fresh 64 MiB namespace with durable ACKs and a 93% cleaning trigger. Preload uses one separate socket. Each 12-second timed stream offers 16,000 commands per second. The one-second windows include queueing from scheduled arrival and any final drain.

```sh
python3 -B ci/cycle_report.py
python3 -B ci/cycle_report.py --timed
python3 -B ci/cycle_report.py --paired
python3 -B tests/cycle_results.py
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh cycle
python3 -B ci/cycle_report.py --timed --collect "$out" > "$out/cycle.jsonl"
python3 -B ci/cycle_report.py --timed --results "$out/cycle.jsonl"
```

For the alternating comparison, run from a Git checkout containing both revisions. Use a new directory below a temporary parent.

```sh
pair=$(mktemp -d)
bash ci/cycle_pair.sh "$pair/runs"
python3 -B ci/cycle_report.py --paired --collect "$pair/runs" > "$pair/paired.jsonl"
python3 -B ci/cycle_report.py --paired --results "$pair/paired.jsonl"
```
