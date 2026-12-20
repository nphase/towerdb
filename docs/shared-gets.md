# Sharing an uncached read across connections

Keep `--share-gets` off by default. It cut GET transfers by 66–67% with one hot key and a 120 µs read delay on four owners. With uniform traffic the saving fell to about one in a thousand. None of the 32 trials met the 250 µs scheduled GET p99 goal. Across all trials, the server accepted 306,624 timed writes and verified 65,536 key states after process loss.

## What the server does

Use `--share-gets` on an SPDK reactor with `--read-depth` of at least two. The default is off. Both native and single-shard Seastar use the [same completion path](../src/reactor.hpp). The option adds no cache or per-key metadata. A depth of eight still admits at most eight outstanding GETs per owner.

After an ordinary GET passes the ordering checks, the owner plans the record and looks in the page cache as usual. On a miss it can join an outstanding foreground GET for exactly the same first block and page count. With [sector reads](sector-gets.md) enabled, the covered sectors must match as well. It never waits to build a batch. There is one bounded scan of the existing read slots at issue and one link per follower. The source slot owns the transfer. Each follower keeps its own logical slot, key, read time, protocol version and destination. Overlapping ranges of different lengths stay separate. MGET, overwrite probes and maintenance use their own slots.

On completion, the owner checks the transfer length and processes all requests before releasing the DMA buffer. It installs full pages in the optional cache once. Partial transfers require the cache to be disabled. For every reader the engine independently verifies the record length, checksum and full key, follows fingerprint collisions, applies expiry at that request's decision time and builds the reply. A packed page can contain unrelated keys. A later GET for the same key can already be expired. A disconnected reader loses its reply destination while its slot still participates in publication safety. A write to a follower's key must respect the same ordering as a write to the source key.

INFO reports `share_gets`. With it enabled, `shared_gets` counts joined GETs and `shared_get_pages` counts the pages those submissions would have read. `async_gets` counts actual foreground GET submissions. Use the `reactor_I_` prefix for the three per-owner counters on a multi-owner server. The peak and scheduling budgets count logical readers. On these uncached trials every key was present, so submissions plus joined GETs must equal the client GET count.

## Safety and restart tests

- [Simulated reads](../tests/reactor.cpp) cover binary maximum-size records, packed keys, collisions, TTL changes between admissions, RESP2 and RESP3, out-of-order completions, target reuse after disconnect, a short transfer and a bad checksum. A failed transfer must release the source once and return no successful reply. The [publication tests](../tests/probe_queue.cpp) hold a packed page while an overwrite targets only the second reader's key.
- [99 additional interruption cases](../tests/crash.cpp) hold the original transfer through a concurrent durable write. Disconnect the first reader, leave the second outstanding, and cut publication at each boundary with nine torn-write lengths. On reopen every acknowledged single or grouped update survived. No group recovered in part.
- In [eight socket tests](results/docker-shared-sockets.jsonl) the target delayed read completions by 250 ms. Eight sockets requested one key. The first client and one follower disconnected. All six remaining replies held the previous version. A separate socket sent SET and GET together, observed the new version after the ACK, then the server was killed. The other runtime reopened and verified the value. Read volume fell from 30 to 9 pages including the overwrite check and final GET.

## Measurements

[32 trials](results/docker-shared-gets.jsonl) used one 512 MiB SPDK RAM target over NVMe/TCP in the same Linux VM as the load generator and server. An optional target delay adds 120 µs to reads, including overwrite probes. This is a controlled comparison with no external network, physical SSD or TLS. It uses authenticated persistent connections, 256-byte binary keys, 8 KiB values, durable writes, a 95% automatic cleaning trigger, zero page cache, read depth eight and one SET per publication.

Each fresh database starts with 2,048 keys. The timed client offers 16,000 commands per second for four seconds on 16 ordered sockets using two poll workers. Its seeded 85/15 mix gives 54,418 GETs and 9,582 SETs. With skew enabled, 90% of requests target the listed number of hot keys. Zero indicates uniform access. The same key can be selected by different sockets here. The earlier [SSD schedule](../ci/cycle_ledger.py) assigns each key to one ordered socket and cannot exhibit simultaneous GETs of the same key.

The [runner](../ci/shared_get_trial.py) counts target operations and bytes before preload and after the last timed reply. Each GET or overwrite probe takes one three-page transfer. Each preload or scheduled SET writes three data pages and one descriptor, giving 190,545,920 bytes in every run. The two durability barriers remain unchanged. No trial started a cleanup or refused a write. The timed payload is deterministic per key, so after timing the runner changes one marker value per owner before killing the server. It verifies all keys and the extra generations on reopening without sharing. Single-owner tests reopen on the other runtime.

N uses the default. S enables sharing. Each policy runs first in one pair and second in the other. Four owners use native polling, with 250 µs configured. The single-shard labels are `native` for the same polling option, `idle` for native with the option omitted and `seastar` for Seastar with its own event loop. Seastar rejected the native polling flag before accepting traffic in an initial setup attempt. Compare it with the native run without that flag. Seastar ran with its fallback stall detector and without real-time scheduling in this container.

GET latency starts at scheduled arrival. RTT starts at send. Late GETs took at least 250 µs. Peak backlog uses one-second boundaries. The [report](../ci/shared_get_report.py) reconciles request counts, per-owner probes and joins, SPDK operation and byte totals, each arrival window and cold recovery generations.

| Runtime | Hot keys | Added µs | Run | Reads saved | Device reads | GET p50 µs | GET p99 ms | RTT p99 ms | Late GETs | Peak backlog |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| four | 1 | 120 | N1 | 0 | 64,000 | 668.7 | 6.398 | 1.886 | 41,034 | 9 |
| four | 1 | 120 | S1 | 35,905 | 28,095 | 348.2 | 2.777 | 1.595 | 32,171 | 10 |
| four | 1 | 120 | S2 | 36,722 | 27,278 | 663.6 | 493.879 | 3.293 | 38,795 | 7,461 |
| four | 1 | 120 | N2 | 0 | 64,000 | 493.6 | 3.609 | 1.686 | 37,771 | 10 |
| four | 8 | 120 | S1 | 8,245 | 55,755 | 149.5 | 0.744 | 0.673 | 4,573 | 3 |
| four | 8 | 120 | N1 | 0 | 64,000 | 150.0 | 0.819 | 0.730 | 5,162 | 3 |
| four | 8 | 120 | N2 | 0 | 64,000 | 150.5 | 0.762 | 0.700 | 4,824 | 3 |
| four | 8 | 120 | S2 | 8,286 | 55,714 | 149.0 | 0.763 | 0.682 | 4,609 | 3 |
| four | 128 | 120 | N1 | 0 | 64,000 | 150.8 | 0.768 | 0.676 | 3,450 | 7 |
| four | 128 | 120 | S1 | 626 | 63,374 | 150.0 | 0.770 | 0.679 | 3,434 | 3 |
| four | 128 | 120 | S2 | 627 | 63,373 | 149.8 | 0.758 | 0.680 | 3,285 | 3 |
| four | 128 | 120 | N2 | 0 | 64,000 | 153.1 | 101.581 | 1.849 | 10,776 | 252 |
| four | 0 | 120 | S1 | 50 | 63,950 | 150.5 | 0.786 | 0.691 | 3,327 | 4 |
| four | 0 | 120 | N1 | 0 | 64,000 | 150.3 | 0.749 | 0.672 | 3,285 | 4 |
| four | 0 | 120 | N2 | 0 | 64,000 | 151.8 | 0.770 | 0.676 | 3,360 | 4 |
| four | 0 | 120 | S2 | 56 | 63,944 | 150.0 | 0.749 | 0.672 | 3,220 | 4 |
| four | 1 | 0 | S1 | 1,618 | 62,382 | 26.0 | 0.599 | 0.463 | 1,601 | 4 |
| four | 1 | 0 | N1 | 0 | 64,000 | 26.0 | 0.598 | 0.491 | 1,650 | 0 |
| four | 1 | 0 | N2 | 0 | 64,000 | 26.2 | 0.602 | 0.474 | 1,638 | 0 |
| four | 1 | 0 | S2 | 1,575 | 62,425 | 26.2 | 0.546 | 0.463 | 1,473 | 0 |
| native | 1 | 120 | N1 | 0 | 64,000 | 438,304.8 | 608.174 | 2.822 | 54,418 | 8,040 |
| native | 1 | 120 | S1 | 37,279 | 26,721 | 1,075.2 | 20.709 | 1.890 | 46,569 | 12 |
| native | 1 | 120 | S2 | 37,369 | 26,631 | 1,112.1 | 12.091 | 1.872 | 46,947 | 13 |
| native | 1 | 120 | N2 | 0 | 64,000 | 2,240.5 | 23.495 | 1.913 | 51,770 | 39 |
| seastar | 1 | 120 | S1 | 37,842 | 26,158 | 5,980.2 | 25.559 | 2.073 | 52,509 | 127 |
| seastar | 1 | 120 | N1 | 0 | 64,000 | 7,577.6 | 26.182 | 1.995 | 53,598 | 137 |
| seastar | 1 | 120 | N2 | 0 | 64,000 | 6,570.0 | 25.985 | 1.964 | 53,757 | 175 |
| seastar | 1 | 120 | S2 | 37,358 | 26,642 | 1,206.3 | 7.209 | 1.925 | 47,355 | 13 |
| idle | 1 | 120 | N1 | 0 | 64,000 | 21,135.4 | 146.014 | 2.054 | 54,358 | 1,111 |
| idle | 1 | 120 | S1 | 37,432 | 26,568 | 1,382.4 | 71.696 | 2.003 | 48,273 | 135 |
| idle | 1 | 120 | S2 | 37,186 | 26,814 | 982.0 | 8.102 | 1.841 | 45,940 | 23 |
| idle | 1 | 120 | N2 | 0 | 64,000 | 2,981.9 | 29.458 | 1.946 | 52,605 | 73 |

## Interpretation

The 16 sharing runs avoided 318,176 transfers. For four owners with 120 µs added, savings as a fraction of 54,418 GETs fell from 66.0–67.5% for one hot key to 15.2% for eight, 1.15% for 128 and 0.09–0.10% for uniform traffic. Removing the delay took even the one-key case down to about 3%. The device column includes the 9,582 SET checks, which never join a GET.

In the first four-owner one-key pair, GET p99 fell from 6.398 to 2.777 ms. In the reverse pair it rose from 3.609 to 493.879 ms. The latter run had 7,461 requests queued at a second boundary. Its GET p99 before dispatch alone was 492.831 ms, while send-to-reply p99 was 3.293 ms. These percentiles describe different observations and cannot be added or subtracted. A control without sharing also reached 101.581 ms with 128 hot keys. The runs show a repeatable reduction in reads, with no reliable prediction of tail latency.

On a single shard, both runtimes avoided more than 37,000 transfers per enabled run. All six single-shard pairs improved scheduled GET p99 with sharing, but even the fastest enabled run took 7.209 ms. The large spread with the same configuration limits what we can conclude about runtime choice.

This option could help simultaneous requests for popular records on separate connections. The [original 47 ms capture](ssd-waits.md) used a different key assignment and unpacked records. That schedule leaves no opportunity to share a transfer. Its first delay in each burst remains unresolved.

## Reproduce

Build the [allocator image](allocator.md#reproduce) first. Use a Linux guest with CPUs 0 through 11 available. The fixture creates a temporary RAM target inside each isolated container. No host device is attached. Run from the repository root.

```sh
set -eu
out=$(mktemp -d)
run_shared_fixture() {
  docker run --rm --network none --shm-size=1g -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh "$@"
}
run_shared_fixture runtime-shared
for label in $(python3 -B ci/shared_get_report.py --order); do
  run_shared_fixture runtime-share "$label"
done
python3 -B ci/shared_get_report.py --collect "$out" > "$out/summary.jsonl"
python3 -B ci/shared_get_report.py --results "$out/summary.jsonl"
python3 -B tests/shared_get_results.py
```

The last command checks the published results, including the eight socket cases. It also checks that changing individual I/O, configuration, workload and recovery counts fails validation. Fresh timings and the actual number of GETs that overlap will vary.
