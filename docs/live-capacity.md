# Verifying live records across a restart

The [four-controller follow-up](nvme-set.md#live-capacity) repeated the same check at eight times the storage capacity. It verified 522,404 values across two separate loads.

**Both loads stopped at exactly the key limit predicted for the busiest owner.** The server reopened after process loss and returned all 65,133 acknowledged values across the two runs. Each run also tried one extra key. The server refused it even with free positions on other owners. Both refused keys were absent after restart.

Each run used a separate 512 MiB RAM-backed SPDK NVMe/TCP namespace in one Linux ARM64 VM. The first population starts at ID 0. The second ends at ID 99,999,999,999. These [measurements](results/docker-live-capacity.jsonl) cover only the two ranges below. The largest live population here is **32,687 records**. The [100B scan](route-capacity.md) counted the routes of the entire population.

| Accepted ID range, inclusive | Keys on owners 0 / 1 / 2 / 3 | Verified | Spare positions | Refused ID | Owner at limit |
|---|---|---:|---:|---:|---:|
| 0 through 32,686 | 8,151 / 8,169 / 8,190 / 8,177 | 32,687 | 73 | 32,687 | 2 |
| 99,999,967,554 through 99,999,999,999 | 8,190 / 7,971 / 8,125 / 8,160 | 32,446 | 314 | 99,999,967,553 | 0 |

## How to read the result

The [trial](../ci/live_trial.py) finds the longest prefix or suffix that fits using an independent Python hash, then runs the production [routing scan](../tools/route_counts.cpp) over that range. Four native owners use CPUs 2, 4, 6 and 8. Each has 8,190 key positions and 32,768 pages. With the circular log's 75% trigger, the [sizing formula](route-capacity.md#initial-load-sizing) leaves room for 24,570 live pages on the busiest owner. Each value takes three pages. The next data page would reach the trigger. Neither load started a cleaning pass.

The authenticated loopback client used four workers. Each sent up to 16 independent SET NX commands per pipeline. A fresh seed determines a distinct 8 KiB payload for every eight-byte little-endian key. Across both runs the client checked **533,569,536 value bytes**. The server wrote three data pages and one commit page per key, plus one initialization page per owner. The [test](../tests/route_capacity.py) checks the page counts, key distribution, rejected neighbors and generation totals against the saved runs.

After the final deliberate refusal the test sent SIGKILL to the server. The RAM namespace stayed online. On reopen the client checked the count, every value byte and the missing neighbor. The generation totals were unchanged. The load and verification timers include client payload generation. Reopen includes starting a process, waiting for the listener, authenticating and reading server information. These are capacity checks. They use no scheduled 85/15 arrivals and make no p99 or power-loss claim.

## Run the RAM test

Use the [allocator image](allocator.md#reproduce) on an isolated Linux Docker VM with at least twelve guest CPUs. No host storage device is attached.

```sh
set -eu
out=$(mktemp -d)
docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash /src/ci/stall.sh live-capacity
cat "$out"/live-capacity-{low,high}/result
```

## Load and check a private test server

Use a fresh, isolated durable server with [mutual TLS and Redis AUTH](network.md), a trusted client running Python with redis-py and an independent directory for the witness file. Set TOWER_PASSWORD in the client environment. The certificate directory must contain server-ca.crt, client.crt and client.key. The host must match the certificate. Keep all other writers out for the entire drill.

For example, use the same four-owner geometry as above and a new path on the client. The load command writes data and requires an empty database.

```sh
python3 -B tools/live_capacity.py load "$run/ids.json" "$host" "$port" "$certs" \
  --first 99999967554 --count 32446 --workers 4
```

Check for successful exit, retain the witness, restart the server on the same storage with the original geometry, then run the read-only verification.

```sh
python3 -B tools/live_capacity.py verify "$run/ids.json" "$host" "$port" "$certs" --workers 4
```

The [client](../tools/live_capacity.py) uses a fixed number of workers and 16 requests per batch. It can describe an entire 100B range without allocating an array per key. A new witness stores the range, version of the generator and a random seed only after every SET succeeds and the final key count matches. Verification reads the entire recorded range. The [controls](../tests/live_range.py) exercise a wrong seed, a changed final byte, a missing key and a refused write. The [TLS test](../tests/tls.py) separately exercises the command line with ephemeral credentials.

A failed load can leave a partially populated server. Preserve the logs and use a new disposable target and witness for a fresh trial. There is no resume protocol. This check covers a completed initial load. For interruption while writes are in flight, use the [per-write witness](../tools/powercheck.py). A full single-node result still requires enough RAM, a storage layout spanning enough devices, a complete load and restart, and sustained updates under the workload.
