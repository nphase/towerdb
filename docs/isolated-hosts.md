# Separating the client, database and NVMe target

In the [single-host trial](cleaner-slots.md), delaying a third automatic cleaner sometimes coincided with more time spent cleaning concurrently and a large client backlog. Run the same policy comparison with independent Linux kernels. This test uses a RAM-backed target. Its synthetic persistence covers server process loss while the target remains online.

## Protocol

[The schedule](../ci/isolated_hosts.py) runs eight one-minute trials with a fresh 58,000-key population in each of eight disjoint regions. It uses 20 serial private mutual TLS connections, two client workers, 8,000 scheduled commands/s, 85% reads and 15% durable writes, including 100 ms expiry. Keys are 8, 64 and 256 bytes with corresponding values of 1, 4 and 8 KiB. All runs use [early overwrite verification](probe-hosts.md), four owners, eight read slots per owner, packing, both flushes, 512 descriptor pages per owner, no page or overwrite cache and a 93% cleaning threshold. The budget is 4,080 GETs at or over 250 µs per minute, with all 72,000 SETs accepted.

Compare an unrestricted baseline with the same binary using `--scratch-cleaner-delay-us 250`. Use four adjacent pairs. In the first and last pairs record every request, storage completion window, owner maintenance interval and cleaner wait. Turn off recording in the two middle pairs. Reverse the order within each type of pair.

- Use three disposable hosts on a new, isolated private subnet. Run TowerDB at 10.77.0.2, the client at 10.77.0.3 and the storage target at 10.77.0.4. Admit TCP 6502 and 6590 on the database from the client only. Admit TCP 4420 and 6591 on the target from the database only. The NVMe/TCP data path has no authentication. Do not expose it to public networks or other tenants.
- Use the [SPDK build](publish-gets.md) for the server and target, with `towerd_polls` on the server and SPDK `nvmf_tgt` and `rpc.py` on the target. Build `latency_scratch` on the client. The target creates a new sparse file under `/dev/shm`. Keep space available for the populated regions. The target and database use no physical NVMe devices.
- Issue disposable mutual TLS credentials with both private server IPs covered. Put a fresh identical 32-byte random file named `challenge` in each certificate directory. Use a shared test-only `TOWER_PASSWORD` on the client and database. The control connections carry salted boot markers. The database checks all three are distinct and verifies the target serial when attaching.
- From the build directories start `python3 -B /src/ci/isolated_hosts.py target /tmp/pki` on the target and the corresponding `client` invocation on the client. On the database run the following with `OUT` set to a fresh directory. The target stays up through all eight cold reopens.

```sh
set -eu
schedule=$(python3 -B /src/ci/isolated_hosts.py order)
for trial in $schedule
do
    python3 -B /src/ci/isolated_hosts.py server /tmp/pki "$OUT/$trial"
done
```

Keep each trial’s `verified` and `client` files plus `requests.bin`, `polls.bin` and `observers.bin` for recorded trials. The target samples block-device counters around the client invocation including preload, handshake and drain, ending before recovery. Its thread scheduling counters and the database process counters cover threads present at both samples. The application’s timed request windows exclude preload. Compare durations within each host. No absolute time synchronization between hosts is assumed.
