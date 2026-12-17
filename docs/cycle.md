# Reads after overwrites and expiry on four owners

**Five of eight runs accepted every write and kept scheduled GET p99 under 250 µs.** All eight passed the live reply checks and 57,520 key checks after process loss. The [raw results](results/docker-cycle.jsonl) cover 1,536,000 requests over loopback, with a RAM-backed SPDK NVMe/TCP target. They establish neither remote latency nor persistence through a physical power cut.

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

## Expiring writes under pressure

The [baseline revision](https://github.com/nphase/towerdb/commit/637a7a84d208b0aa1ab6e2eb2374c3c91a6dcd48) applied bounded cleaning and asynchronous overwrite reads only to plain SET. In each unpacked high-fill run, the cleaner reached its limit 62 times. The 124 limit hits match the number of refused plain SETs. The 30 remaining refusals were SET PX commands.

The reactor now includes unconditional SET EX and SET PX in both paths. It computes the expiration when staging the write, after the overwrite read. The [reactor tests](../tests/reactor.cpp) cover a device delay longer than the TTL, overflow during the wait, a hash collision, conditional and malformed commands, a dependent read, a disconnect and eleven fault cases. At the relocation reserve the tests verify both a successful write after two extra slices and a refusal that preserves the previous value after sixteen.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with at least twelve guest CPUs. Check out the baseline revision and omit `--timed` to rerun the original code. The recorded runs used Linux ARM64, the native reactor on CPUs 2/4/6/8, the target on CPU 1, the harness on 9 and two polling client workers on 10/11. Each run starts a fresh 64 MiB namespace with durable ACKs and a 93% cleaning trigger. Preload uses one separate socket. Each 12-second timed stream offers 16,000 commands per second. The one-second windows include queueing from scheduled arrival and any final drain.

```sh
python3 -B ci/cycle_report.py
python3 -B tests/cycle_results.py
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh cycle
python3 -B ci/cycle_report.py --timed --collect "$out" > "$out/cycle.jsonl"
python3 -B ci/cycle_report.py --timed --results "$out/cycle.jsonl"
```
