# Reading past a blocked GET during a durable commit

**Keep the new policy opt-in.** It helped a waiting GET when we deliberately delayed a write. In the two one-minute runs with the policy enabled, it advanced just 32 of 1,632,000 GETs. The ordering of GET p99 reversed between pairs. The results do not establish a general latency improvement.

## Reading during maintenance

The [stage measurements](live-stages.md) motivated a separate experiment. With `--resume-gets maintenance`, the same dependency checks also apply behind a blocked queue head while asynchronous cleaning or expiry holds the writer. Each slice can examine up to 15 entries behind that head. Source reads and publication share the limit. Each advanced GET consumes one of at most `--read-depth` credits, including cache hits and misses. Existing source-read and per-pass limits still apply. The counters distinguish maintenance from foreground publication.

The [reactor tests](../tests/reactor.cpp) hold cleaner reads open, fill the read slots, disconnect the writer and check both the dependent reply and reopened value. They also cover an INFO barrier, a negative reply consuming a credit and a clock rollback during expiry. Use `bash /src/ci/stall.sh runtime-maintenance` in the [isolated SPDK container](allocator.md#reproduce) for a delayed foreground commit under native and Seastar, including a two-owner native replay.

The [short comparison](results/reclaim-reads/maint-pilot) used an identical 16,000-key starting image, 20 connections, four native owners and 3,000 operations/s for three seconds per run. It advanced 11 of 7,650 GETs during maintenance after examining 118 entries. Scheduled GET p99 was 6.94 ms with maintenance and 3.73 ms with foreground scans alone. Each trial recovered 15,913 values and 87 expiries. Keep the setting experimental.

With [480 connections and four controllers](trigger.md#advancing-independent-gets), maintenance advanced 6,514 of 163,200 GETs. All four comparisons improved scheduled GET p99 with only one owner cleaning. The ordering reversed with all four cleaning. All 256,000 key checks after restart passed.

The [versioned comparison](versioned-queue.md) uses full-width records on 16 persistent TLS connections, four native owners, the protected page cache and a hot set. It measures which owner phases coincided with the time queued and separates GETs admitted on arrival from those resumed during maintenance.

### One minute with 200,000 keys

In the [four-arm comparison](results/reclaim-reads/maint-minute) each arm restored the same namespaces and scheduled 153,000 GETs and 27,000 durable SETs. I scans during foreground publication. M adds maintenance. All records had 8 KiB values. No request, owner or target traces were enabled. The workload and database used a shared Linux VM, including file-backed SPDK NVMe/TCP and native TLS.

| Trial | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Foreground advances | Maintenance advances | Maintenance entries checked |
|---|---:|---:|---:|---:|---:|---:|---:|
| I1 | 653.26 | 5.36 | 660.60 | 132,139 | 421 | 0 | 0 |
| M1 | 253.49 | 5.49 | 264.77 | 132,684 | 252 | 1,011 | 6,083 |
| M2 | 2,730.49 | 18.74 | 2,743.07 | 151,726 | 2,039 | 6,464 | 20,309 |
| I2 | 1,946.16 | 18.38 | 1,956.64 | 147,608 | 2,839 | 0 | 0 |

**The latency ordering reversed.** Maintenance advanced 7,475 reads across 306,000 GETs. The second pair had much higher round trips for both settings. Every second missed the target. At least 99.8% of GET dispatch delay was spent waiting for previous replies on the same connection in each run. Such requests cannot be advanced by the server while the client is waiting. The experiment leaves the default unchanged.

All writes were accepted. Restart after killing the server and target verified 198,311 live values and 1,689 expiries per arm on a powered VM. The [controlled delay test](results/docker-maintenance-delay.txt) separately checks the foreground behavior inherited by M. With a 120 ms artificial read delay and 200 ms write delay the unrelated GET took 185–196 ms on native and Seastar versus 589–596 ms with queued reads. Every same-key read returned the new value and all five keys matched on final reopen.

Run these in the [isolated build directory](reclaim-pacing.md#reproduce). The test with artificial delays uses a separate RAM target.

```sh
python3 -B /src/ci/live_churn_trial.py /out/maint-pilot --count 16000 --seconds 3 --compare-cleaning MI --reopen-pct 95
python3 -B /src/ci/live_churn_trial.py /out/maint-minute --count 200000 --seconds 60 --compare-cleaning IMMI --reopen-pct 95
python3 -B /src/ci/reclaim_reads_report.py /out/maint-minute IMMI
bash /src/ci/stall.sh runtime-maintenance
```

## Scheduling and ordering

The existing [queued policy](write-delays.md#serving-independent-queued-gets) can resume consecutive safe GETs at the front of an owner's queue while a foreground write is being published. If the first GET needs a value that the group is changing, it must wait for both barriers. Another connection's GET behind it may need an unrelated value.

With [`--resume-gets independent`](server.md#optional-listener-rotation) the [reactor](../src/reactor.hpp) can serve that second GET before the commit finishes. The option requires asynchronous circular-log reclamation and work budgets. It retains the queued policy's behavior during cleaning and expiry.

- Each foreground publication can inspect at most 15 entries behind a blocked head. A cursor prevents repeated checks across poll iterations. Removing a safe GET preserves the relative order of every remaining entry.
- Look past GETs and simple unconditional SETs only. Stop at a query or any other command. Check the publishing group's mutation filter and the queued key counts before issuing the read. Even a later queued write or a hash collision can conservatively delay a GET. A disconnected writer still owns its changes.
- The same four-read budget per pass and one depth of extra reads per commit apply. A miss or cache hit consumes a credit too. A connection cannot submit its next command until the current reply is ready.
- `ring_independent_checks` counts inspected entries behind the head. `ring_independent_gets` counts advanced GETs, a subset of `ring_queued_commit_gets`. All three are cumulative. On multiple owners the counters use the `reactor_N_` prefix.

The [reactor tests](../tests/reactor.cpp) cover a detached group member, a disconnected queued writer, a hash collision, a timed read at expiry, RESP3, a queued INFO, both work limits, the search bound and ten submission or completion faults in a two-write group. Each simulated failure checks visibility and the bytes recovered after restart.

## Injected storage delay

The [socket test](../tests/runtime_independent.py) delays each storage read by 120 ms and each write by 200 ms on a disposable SPDK RAM target. A cold read holds the engine while a SET, a GET on its key and a cold GET on another key queue on separate connections. The timer starts with that last GET. The SET must be acknowledged before its pipelined GET, and both same-key GETs must return the new value. The unrelated GET must return all 8 KiB. In independent mode this reply arrived before either the write ACK or the dependent GET was readable.

| Runtime | Owners | Queued ms | Independent ms |
|---|---:|---:|---:|
| Native | 1 | 585.2 | 170.5 |
| Seastar | 1 | 589.7 | 179.7 |
| Native, forwarded | 2 | 584.8 | 186.9 |
| Native, forwarded repeat | 2 | 567.9 | 186.8 |

The [observations](results/docker-independent-gets-delay.txt) record owner count, runtime, policy, elapsed nanoseconds and entries inspected. These are individual requests. Each server was killed after the acknowledged write. The next process checked the growing set. The last reopen in each layout verified all five records with the option off. Forwarded requests entered on owner 1 and ran on owner 0.

During test development, checking writer readiness after the separate PING response included its wait behind the write. The final test checks readiness immediately after GET and verifies PING separately. That subsequent PING can itself count as an inspected entry. Seastar used its fallback stall detector in this container, reported a 66 ms stall in both modes and lacked real-time timer priority.

## Encrypted load

The [four runs](results/docker-independent-gets.jsonl) used one Linux ARM64 Docker VM. A RAM-backed 64 MiB NVMe/TCP target ran on CPU 1. Four native owners on CPUs 2, 4, 6 and 8 served mutual TLS and AUTH, with a pending handshake limit of 32. Each trial used depth eight, a maximum group of eight SETs, both durability barriers, packed reclamation at 93%, asynchronous expiry and no cache. Parallel group probes and async MGET stayed off.

Two client workers on CPUs 10 and 11 scheduled 16,000 commands per second over 20 persistent connections. The 7,820 records mixed 8, 64 and 256-byte keys and 1, 4 and 8 KiB values. Each one-minute run had 816,000 GETs and 144,000 SETs, with 100 ms expiry on selected updates. The order of the two policies reversed for the second pair. All 576,000 writes succeeded. After each SIGKILL, all values or expected absences matched the independent version ledger. The storage service stayed powered.

GET latency starts at scheduled arrival. Reply time starts at client dispatch. A late GET takes at least 250 µs. A missed second has more than 136 late GETs out of 13,600. Backlog samples unfinished arrivals at second boundaries. Completed rate includes the final drain. CPU means use process CPU seconds divided by elapsed time for the client process lifetime, including preload. They exclude the target. Clock columns bound movement relative to monotonic time in the guest.

| Policy | GET p50 µs | GET p99 µs | GET p99.9 ms | Reply p99 µs | SET p99 µs | Late GETs | Missed seconds | Peak backlog | Refused SETs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Queued | 29.2 | 66.3 | 2.654 | 65.5 | 161.5 | 2,410 | 1 | 1 | 0 |
| Independent | 29.3 | 67.6 | 2.576 | 66.3 | 169.5 | 3,175 | 2 | 0 | 0 |
| Independent | 29.2 | 62.0 | 0.827 | 61.5 | 137.7 | 1,645 | 2 | 1 | 0 |
| Queued | 29.5 | 81.5 | 31.359 | 74.5 | 203.0 | 3,155 | 2 | 1 | 0 |

| Policy | Queued reads during commits | Entries checked | Reads past head | Completed/s | Server CPUs | Client CPUs | Clock forward µs | Clock back µs | Verified |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Queued | 169 | 0 | 0 | 16,000.0 | 3.96 | 1.97 | 4,094.4 | 0.0 | 7,820 |
| Independent | 229 | 61 | 26 | 16,000.0 | 3.95 | 1.97 | 7,656.6 | 0.0 | 7,820 |
| Independent | 135 | 22 | 6 | 16,000.0 | 3.96 | 1.97 | 334.8 | 0.0 | 7,820 |
| Queued | 274 | 0 | 0 | 16,000.0 | 3.96 | 1.96 | 268.3 | 0.0 | 7,820 |

| Run | Clock pairs | Shortest steady upper bound ms | Wall elapsed ms | Integer wall change ms |
|---:|---:|---:|---:|---:|
| 1 | 8 | 96.103916 | 99.557111 | 100 |
| 2 | 12 | 93.025541 | 99.626486 | 100 |
| 3 | 0 | – | – | – |
| 4 | 0 | – | – | – |

All four whole-run p99 values passed, yet seven of the 240 individual seconds missed the goal. The two independent runs had 4,820 late GETs against 5,565 in the controls. The 32 reads that used the new path are too few to explain the difference directly. Changes in queuing, storage and host scheduling can affect many requests. The shared VM cannot establish a remote latency guarantee.

## Clock samples and expiry

The last table counts pairs of clock observations in which the server's integer millisecond clock advanced at least 100 ms while fewer than 99 ms elapsed on the steady clock. Pairs can overlap and do not count distinct clock corrections. No timed request failed the expiry check in these four trials.

The [sampler](../ci/group_probe_trial.py) reads realtime between two monotonic samples about every 5 ms on CPU 9. The [checker](../ci/clock_bounds.py) uses the interval from before the first wall reading through after the second. It retains each shortest pair as sample number, relative monotonic start, relative wall time and relative monotonic end in nanoseconds. Subtracting whole milliseconds from wall time preserves the phase within a millisecond.

The [replay](../tests/expiry_replay.cpp) applies each shortest pair to the binary key 3,351 and version 865,932 from the [interrupted grouped-write trial](group-probes.md#interrupted-comparison). It models an immediate SET with PX 100 followed by an immediate GET. In the control, wall time advances by the steady upper bound with the same starting fractional millisecond. Both controls return the value. Using the sampled wall readings, the server returns nil and the real client checker flags premature expiry in both cases. Reopening with expiry filtering disabled finds the original 8 KiB value and the correct deadline in all four cases.

This demonstrates a failure of the checker's stable-clock assumption. The samples came from later experiments. They do not reconstruct the interrupted request, identify the clock adjustment's cause or exclude an engine problem in that earlier run. Keep the existing failure threshold and preserve both clock intervals if it recurs.

## Reproduce

Use the [allocator image](allocator.md#reproduce) with twelve allowed CPUs. Keep other work off the machine where possible. The target is disposable and remains inside the container.

```sh
set -eu
out=$(mktemp -d)
for suite in runtime-independent independent-gets; do
  docker run --rm --network none -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
    towerdb-allocator bash /src/ci/stall.sh "$suite"
done
python3 -B ci/independent_gets.py --collect "$out" > "$out/results.jsonl"
python3 -B ci/independent_gets.py "$out/results.jsonl" --logs "$out"
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target reactor_tests expiry_replay
ctest --test-dir build -R '^(reactor|independent_gets)$' --output-on-failure
./build/expiry_replay sample 485472 96103916 99557111
./build/expiry_replay sample 771055 93025541 99626486
```
