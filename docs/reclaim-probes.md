# Checking a queued SET during a cleaner flush

**Experimental and off by default.** The [previous remote test](cleaner-duty.md#two-host-results) found that SETs still waited for the cleaner even when it ran less often. An uncached overwrite normally has to read the old record to check the full key. The shared [native and Seastar reactor](../src/reactor.hpp) can submit that read while the cleaner is publishing the relocated records.

## Ordering

Enable `--reclaim-probes` with `--async-reclaim --async-probes --work-budgets` on a durable ring. The existing SPDK overlap and asynchronous write requirements apply.

1. Finish reading the cleaner's sources, drain prior GETs and stage relocation. Only during publication can the first queued SET or a new arrival at the head start its check. It must be unconditional. An expiring SET needs the existing TTL probe option. Expiry and source selection do not open this window.
2. Skip unsealed, cached or newly relocated records. Check the projected space after relocation, including the early cleaning allowance. If the SET could require more cleaning, leave it in the queue. Otherwise, charge one group credit, reserve the last foreground slot and account for all GET submissions since the last drain. Optional follower probes keep their usual depth and key checks.
3. Hold subsequent reads of the changing key. Validate the record and release the read buffer as soon as it completes. If the cleaner finishes first, wait for the read. If verification finishes first, wait for the cleaner's final flush. No other relocation can run underneath the pending SET. A collision uses the ordinary full-key lookup.
4. Recheck the address at staging. Start any TTL at this point. The existing rules for independent GETs, grouping, data publication and both flushes still apply. A disconnect detaches the reply and leaves the accepted write pending. No disk layout or protocol changes are required.

INFO reports `reclaim_probes`. With the flag set, `reclaim_probe_reads` counts leader reads started during publication, a subset of `probe_reads`. `reclaim_probe_ready` counts those already observed complete when the cleaner's final flush returns. A read completing on the same poll after that observation only increments the first counter. Use `reactor_I_` on multiple owners. The [earlier GET overlap](early-probes.md) has separate counters.

## Recovery and ordering checks

The [reactor tests](../tests/reactor.cpp) exercise both completion orders, arrivals before and after staging, full-size binary keys and values, TTL, a detached writer, storage pressure, group checks, a short DMA transfer, a read error and a failed final cleaner barrier. The [fault model](../tests/crash.cpp) checks 1,240 histories across both completion orders with separate and coalesced relocation writes. It interrupts reads, writes and barriers, varies the persisted prefix and reopens stable bytes on a new device. All **150 histories with an acknowledgment** recovered the replacement. The rest recovered a complete old or new record. Five unrelated records survived each history.

The [socket test](../tests/runtime_reclaim.py) uses a new SPDK NVMe/TCP RAM target each time. It delays reads by 45 ms and writes by 30 ms. The client queues SET and GET of the same 256-byte key during a six-record checkpoint. It verifies the 8 KiB update, kills the process and checks all six records on the other runtime. All eight reopens passed. The device stayed powered.

| Runtime | Policy | SET acknowledgment, ms | Through GET reply, ms |
|---|---|---:|---:|
| Native | Default | 201.3–213.1 | 248.6–259.3 |
| Native | Overlap | 166.2–180.5 | 211.4–225.7 |
| Seastar | Default | 214.6–232.0 | 257.5–278.2 |
| Seastar | Overlap | 166.8–171.1 | 212.3–216.4 |

The [eight observations](results/docker-reclaim-probes.txt) give runtime, flag, nanoseconds to acknowledgment and nanoseconds through the following GET. Each overlap run completed exactly one verification read before the cleaner returned. These injected delays establish the ordering effect. Two samples per configuration cannot estimate p99.

## Reproduction

From the [isolated SPDK and Seastar setup](allocator.md#reproduce), use a new writable build directory, private loopback and no host devices.

```sh
bash /src/ci/stall.sh runtime-reclaim > /out/reclaim.log
grep '^RECLAIM_PROBE ' /out/reclaim.log
```

For a separate-host comparison the [wire driver](../ci/cycle_wire.py) accepts `--pcie-ahead`. Run the eight cases in its printed order on a disposable controller using the [guarded restart procedure](remote-ssd.md). The test binary reserves distinct slots 98–105 and 512 descriptor pages per owner. Keep the client schedule fixed at 16,000 requests/s, 20 connections, 58,000 keys, a 93% trigger and no cache or cleaner pacing. Record requests, socket polls and publications only on the four traced cases. Compare scheduled GET latency, deadline misses and SET latency together. Moving issue time earlier can make a queue counter look better even if the client sees no gain.
