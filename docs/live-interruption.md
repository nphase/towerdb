# Checking live writes after a disconnect

The [capacity workload](live-churn.md#run-on-a-dedicated-test-database) can lose the server while the client is still sending requests. `verify-cut` checks the resulting state against the replies the client actually verified. Every interrupted performance run still fails. A successful recovery scan supplies no p99, sustained admission or turnover result.

## Procedure

1. Use a disposable, dedicated durable database. Keep the authenticated load client, completed SQLite journal and output on a separately powered host. Protect the journal and log against replacement. The checksum detects accidental damage. It cannot establish who wrote the file.
2. [Load the fixture and run the timed client](live-churn.md#run-on-a-dedicated-test-database) from a fresh output directory. For a planned process-loss drill, wait for at least one full mixed `WINDOW` line, then stop only the test server abruptly. Leave the client running. The procedure also works with split connections, a GET-only interval or [prepared values](live-payloads.md) in their supported combinations.
3. Preserve the failed run. A TLS send or receive failure, a five-second exchange timeout or a [recognized server refusal](owner-window.md#the-interrupted-runs) during timed traffic can produce `interrupted stream sealed for verify-cut` and a final `CUT_SHA256` line. Require both. A setup failure, process deadline, unrecognized reply, empty SET history, simultaneous client failure or truncated log cannot qualify. Never rerun against an already mutated fixture.
4. Fence writers. Follow the [device recovery procedure](operations.md) before reattaching SPDK storage. Before starting the server, [check the stopped image against the interrupted stream](offline-cut.md) and save the receipt. Reopen the same database without initialization, with the original owner mapping, clock settings and durable mode. Keep other traffic off the database. With the same client environment as the load, run

```sh
python3 -B tools/live_churn.py verify-cut "$run/ids.db" "$run/stream.txt" \
  "$host" "$port" "$certs" --workers 4
```

5. Require a zero **verification** exit, `complete=false`, `checked` equal to the original population and consistent per-owner counts. Save the JSON, the original failed stream, server diagnostics and external fault evidence together. After a backup restore repeat the scan against the isolated copy. Rebuild the test population before a new timed run.

## What the check proves

The [client](../tools/latency.cpp) joins its workers and records one line per logical connection. A checked reply advances that connection. Queued payloads, unsent commands and unverified replies never count as successful writes. An outstanding exchange can leave one unresolved SET on its connection. A prefix can end earlier or later than another connection's prefix. No global timestamp or assumption about synchronized host clocks is used to order writes.

[The checker](../tools/live_cut.py) binds the journal seed fingerprint, ID range, owner count and mixed schedule to the client log. It verifies the acknowledged SET count on each connection. It removes intervening read-only rounds before computing a version and checks the next socket in a split schedule. For each ID the [inverse permutation](../tools/live_schedule.py) gives the last checked SET in that socket's prefix. The extra state grows with the number of connections, even at the 100 billion ID limit. The scan still reads every ID.

The verifier waits through the configured TTL, then checks each GET and PTTL. Persistent records require the exact 8 KiB and PTTL −1. Expired versions require absence and PTTL −2. An untouched key requires its initial value. An unresolved SET allows just the last checked state or the exact attempted state for that one key. `interrupted.pending` maps zero-based offsets from `live.first` to attempted versions.

| JSON field | Meaning |
|---|---|
| `interrupted.acknowledged_sets` | SET replies verified before the client stopped. Per-owner totals appear in `owner_counts.sets`. |
| `interrupted.by_owner` | One entry per storage owner, starting at zero. Each reports `pending_gets`, `pending_sets` and `refusals` reconstructed from the original slots. |
| `interrupted.refusals` | Present only for complete, recognized refusals. Records the zero-based socket, original slot, GET or SET and the refusal reason. A rejected SET leaves the previous version as the only allowed outcome. |
| `pending_previous` | Only the previous state matched. |
| `pending_attempted` | Only the attempted state matched. Its reply remains unconfirmed. |
| `pending_indistinguishable` | Both candidates expired. Absence cannot tell which version survived. |
| `pending_outcomes` | One entry per pending SET in offset order. Compare these with the stopped image using [compare_cut.py](../tools/compare_cut.py). |

The three pending counts must add up to the number of unresolved SETs, both overall and on each storage owner. The verifier reconciles surviving values with DBSIZE and each owner's INFO count. Only the last surviving state per key is observable. Later overwrites, expiry and an accepted unresolved SET can hide the earlier write. Record the number of unresolved SETs separately from acknowledged writes.

With `--owner-window N`, the verifier requires pending GETs, pending SETs and refusals together to fit within N on each owner. A complete refusal stops the worker before it returns a permit. The refused operation holds that permit at shutdown but cannot change a value. A socket waiting for permission has no issued exchange and contributes nothing. The verifier checks the limit both before sealing and on reopening. See the [500-connection breakdown](owner-window.md#which-owner-had-the-outstanding-work).

## Evidence and limits

The [loopback test](../tests/native_tls.py) loads the last 140 IDs below 100 billion into a durable file-backed ring and uses real mutual TLS at 1,600 scheduled operations/s. It kills the server during the schedule, checks that ordinary verification fails, reopens and scans all 140 IDs, then rejects a damaged checksum and the original bytes substituted for a later version. One two-owner run recorded 380 confirmed SETs and six unresolved SETs with 20 connections, then 529 confirmed and ten unresolved on 60 connections. The kill point varies between runs.

The [independent forward simulation](../tests/live_versions.py) checks the reconstructed prefixes, version histories, pending keys and expiry alternatives across 20 through 500 sockets, uneven partitions, repeated visits and a read interval. The [publication tests](publication-cuts.md) separately exercise specific boundaries around the durable barriers.

The client must outlive the server disconnect and finish writing its ledger. This test covers process loss. Physical power-loss guarantees require independent evidence of actual power interruption, controller cache configuration, the storage image and the fault boundary. A TLS failure alone cannot locate that boundary.

## Socket timeout recovery

**A timeout does not decide whether a SET reached storage.** The client now treats a timed socket exchange with five seconds of no progress as unresolved. The [original timeout](live-capture.md#the-failed-fifth-run) went through the general error handler and lost its final prefixes. The new path joins all workers, records each verified prefix and outstanding exchange, flushes the ledger and returns status 4. The wrapper validates and seals that ledger, and still exits with failure. It never retries a SET. A connection setup timeout, invalid value, storage refusal or error outside a timed exchange remains ineligible. No client evidence can be recovered if the client itself dies before writing it.

In the [disposable four-owner harness](../ci/live_churn_trial.py), the observer wakes when the workload stops. If the wrapper reports a sealed interruption, the harness stops the server and target, reopens the same media without initialization and runs `verify-cut` before the temporary images are removed. A successful scan produces `interrupted.json`. The trial still fails, produces no qualifying `verified.json` and does not advance to another arm. This automatic recovery applies to the isolated test harness only. Follow the writer fencing and device steps above for external hardware.

The [SPDK timeout test](../ci/timeout_trial.py) loaded the last 16,000 IDs below 100 billion on four local RAM-backed NVMe/TCP controllers. It used prepared values, a read interval, 16,000 requests/s, 20 sockets, 8 KiB values and durable mode. The test suspended the disposable server after a complete first window. The [client timed out on a SET](results/live-interruption/timeout/timeout.txt) after 5.0003 s with five reply bytes outstanding. It wrote a [sealed log](results/live-interruption/timeout/stream.txt) and exited. The harness resumed the server to collect the [failure snapshot](results/live-interruption/timeout/failure.jsonl), then killed it and restarted both processes.

| [Recovery receipt](results/live-interruption/timeout/interrupted.json) | Count |
|---|---:|
| Verified replies before interruption | 17,335 |
| Acknowledged SETs | 2,595 |
| Unresolved requests | 20 |
| Unresolved SETs | 12 |
| Pending writes matching attempted values | 12 |
| Persistent values | 15,833 |
| Expected absences | 167 |
| IDs checked | 16,000 |

All 12 unresolved SETs matched the attempted version after restart. They remain outside the acknowledgment count. The storage targets recorded 40,960 bytes written during reopening and verification. Because the test resumed the server before killing it, these results locate the versions after restart and cannot date their publication relative to the timeout. The [separate file-backed test](../tests/native_tls.py) leaves the server stopped until it is killed and repeats the scan on 140 IDs. Neither test cuts physical power.

Run from the isolated [SPDK build environment](idle-drain.md#reproduce) with a new output directory.

```sh
cmake --build . --target towerctl
python3 -B /src/ci/timeout_trial.py /out/timeout
python3 -B /src/tests/interrupted_recovery.py
```

The second command checks the archived evidence and requires the repository's results directory.

A [subsequent unplanned timeout](live-capture.md#lower-rate-timeout-with-automatic-recovery) exercised the same path during a 3,000/s benchmark. It preserved 1,491 acknowledged SETs and 10 unresolved SET attempts. All 16,000 IDs passed the restart scan, including the attempted version on the socket that timed out.

### Recovery after a delayed shutdown

After the [failed prepared-value control](client-cpu.md#failed-first-comparison), the harness keeps the client error while it waits for the server and software target to exit. If the first wait times out, a second wait on the same process must confirm SIGKILL. No new process may attach while termination is unconfirmed. A successful recovery still leaves the original performance test failed.

[The repeat](results/live-interruption/late-exit) stopped a real four-owner server during a 16,000/s schedule. A GET on connection 4 timed out after five seconds without progress. The client had verified 16,163 replies. We injected a timeout on the first shutdown wait for each of the server and SPDK target, then required the actual exit status from both children. This checks error handling without claiming that either process really took 15 seconds to exit.

The original sealed prefix described 2,424 acknowledged SETs and 20 unresolved commands. Of those, three were SETs. All three matched their attempted values after restart. The scan checked 15,847 present records and 153 absences. The four controllers reported zero bytes written during recovery. No completed performance or CPU trace was published. This validates the new recovery path on a disposable RAM-backed target. It cannot recover the lost control images or establish physical power-loss survival.

Run `TMPDIR=/dev/shm python3 -B /src/ci/timeout_trial.py /out/late --late-exit` in the disposable SPDK build directory, then run `python3 -B tests/interrupted_recovery.py` from the repository root to verify the checked-in evidence.

[A separate timeout on 480 partitioned sockets](owner-lanes.md#recovery-and-interruptions) left 50 unresolved GETs and 14 unresolved SETs. Both verifiers matched all 16,000 IDs and independently applied the interrupted prefix for each socket. The format 5 stream identifies the original mapping. Use the same `verify-cut` procedure.

## Cross-runtime SPDK recovery

All four stopped images and eight full online scans passed. Across four interrupted schedules the client verified 5,765 SET replies and left nine attempted SETs unresolved. All nine keys contained their previous state. The two reopenings of each image agreed on every ID and finished with matching image hashes. The two readers of one image count as one interruption.

| Writer and [evidence](results/live-interruption) | Connections | Kill after window | Acknowledged SETs | Pending SETs | Indexed offline | Persistent | Expired | Writes per reopen |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [Native](results/live-interruption/native-6) | 60 | 6 | 1,441 | 1 | 1,000 | 1,000 | 0 | 0 |
| [Seastar](results/live-interruption/seastar-6) | 60 | 6 | 1,441 | 6 | 1,000 | 1,000 | 0 | 0 |
| [Native](results/live-interruption/native-8) | 20 | 8 | 1,441 | 0 | 940 | 939 | 61 | 8 KiB |
| [Seastar](results/live-interruption/seastar-8) | 20 | 8 | 1,442 | 2 | 940 | 938 | 62 | 16 KiB |

The [runner](../ci/live_interruption.py) loads 1,000 full 8 KiB records at the top of the ID range on a single 4,096-page file-backed SPDK NVMe/TCP namespace. It uses a 76% cleanup trigger, page pacing, idle drain and a durable 1,600/s schedule. Both writers use the same HAProxy mutual TLS listener and authenticated loopback backend in an isolated ARM64 Linux guest. The Seastar build has no native TLS listener. The two 60-connection cases disable TTL. The other two use a 100 ms TTL on selected writes, run five mixed seconds, read for two seconds and resume writes. Each case crosses one log span of acknowledged foreground data and more than 1,000 cleanup publications before SIGKILL.

After the server is killed, the client finishes sealing its evidence. The runner stops the SPDK target and preserves a copy of the interrupted image. Each inspection and each subsequent server start uses a fresh copy with the original namespace identity. The stopped `towerctl verify-tcp` inspection validates the published records and descriptors without any controller writes. A [second reader](../ci/interrupted_image.py) walks only the published extents, skips the wrap gap and checks record boundaries, padding, checksums, versions and expiry state directly against the private fixture.

**Why can recovery write data?** A pilot rejected an image after online verification changed the file. A diagnostic repeat showed two fewer keys, two new commit generations and 16 KiB written. The target also probed unused namespaces on startup. We kept a strict zero-write and unchanged-image check for the stopped inspection. The online check now distinguishes an expired value awaiting removal from an unexpected mutation.

Both readers reopen at 95% with an expiry budget of one. Each remaining timed record permits exactly one 4 KiB tombstone and one 4 KiB descriptor update. The runner reconstructs the entire resulting image with just those changes, including both alternating descriptor slots. It compares every byte and reconciles the controller bytes, server pages, generations and surviving records. Any other write fails. In a preliminary four-image run, both TTL images needed three tombstones apiece. The table reports the fresh runs with full byte checks. The exact cut and remaining expiry work vary with timing.

The [saved-result test](../tests/interrupted_recovery.py) checks the stream seals, per-connection histories, per-owner counts, stopped inspection, expiry IDs and both online receipts. It also exercises a synthetic wrapped log, an unpublished tail and corruption outside the permitted changes. The public results exclude credentials, client seeds and full device images. Repeating the byte comparison requires a fresh fixture.

### Reproduce the interrupted runs

Use the [allocator image](allocator.md#reproduce) and at least 13 guest CPUs. From the repository root with an empty scratch directory in `$out`, run

```sh
docker run --rm --network none --shm-size=256m -v "$PWD:/src:ro" -v "$out:/out" -w /out/build \
  towerdb-allocator bash -ec '
    export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
    export PATH=/opt/spdk/scripts:$PATH
    cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DTOWER_SEASTAR=ON -DCMAKE_BUILD_TYPE=Release
    cmake --build . -j3 --target towerd towerd_seastar towerctl latency
    python3 -B /src/ci/live_interruption.py /out'
python3 -B tests/interrupted_recovery.py
```

The last command checks the archived runs. This small, single-owner experiment tests storage compatibility during failure. It does not rank runtimes by latency, demonstrate physical power-loss survival or qualify multi-owner Seastar.

## Restoring an interrupted image onto a blank namespace

**Preserve the stopped image before opening the database.** An online GET and PTTL scan can coincide with automatic cleanup, even at a 95% start threshold. A successful application scan does not imply an unchanged device.

The [first installation](results/live-interruption/diagnostic/first-native) passed. The next [interrupted Seastar stream](results/live-interruption/diagnostic/first-seastar) passed the first application scan but failed the check for unexpected image changes. That attempt lacks post-scan counters. It cannot establish why the bytes changed.

The [diagnostic repeat](results/live-interruption/diagnostic/repeat-native/failure.json) caught a concrete cause on a different run with native TowerDB. A restored image with 3,953 occupied pages crossed the 3,885-page trigger. This fixture reserves two descriptor pages, two wrap pages and three relocation pages from 4,096, then rounds 95% of the remaining 4,089 pages up. All 1,000 values matched and no key had a deadline. Automatic cleanup had already completed 11 publications by the first INFO sample and 19 by the last. The controller recorded **729,088 bytes** written, exactly the 178 pages reported by the server. We retained the failure and excluded it from the expiry-only results.

For the following four fresh runs the client continued issuing live traffic after the selected window until an INFO sample showed at most 3,686 occupied pages (90% of the namespace). The runner also checked the stopped occupancy plus every possible remaining expiry page against the 95% threshold. This deliberately selects cuts with room for expiry. It cannot measure how often cleanup starts when an operator reopens an arbitrary image.

The [four replacement runs](results/live-interruption/replacement) recorded **5,771 acknowledged SETs and eight unresolved attempts**. All eight showed the previous version. The installer copied the published data, excluding a two-page wrap gap on each image. For this layout the install also writes a one-page marker and one descriptor page. The measured times include starting the snapshot command and checking the backup and destination.

| Writer and stopped image | Connections | Acknowledged SETs | Pending SETs | Pages occupied | Bytes installed | Install ms | Persistent on both readers |
|---|---:|---:|---:|---:|---:|---:|---:|
| [Native](results/live-interruption/replacement/native-6) | 60 | 1,443 | 0 | 3,656 | 14,974,976 | 237.5 | 1,000 |
| [Seastar](results/live-interruption/replacement/seastar-6) | 60 | 1,445 | 6 | 3,686 | 15,097,856 | 241.6 | 1,000 |
| [Native](results/live-interruption/replacement/native-8) | 20 | 1,442 | 0 | 3,110 | 12,738,560 | 515.1 | 938 |
| [Seastar](results/live-interruption/replacement/seastar-8) | 20 | 1,441 | 2 | 3,110 | 12,738,560 | 226.8 | 939 |

The [snapshot tool](../tools/snapshot.py) exported the stopped source on the first controller. The runner shut down the target and started a new one with the source file omitted. It required a wrong serial to fail without writes, installed on the blank second namespace, required a repeat install to fail without writes and re-exported. The manifests matched. The entire restored namespace matched the exported data file. The original active records and restored active records agreed, even though unused space differed. Both runtimes then verified every ID using the original witness and passed the same byte checks as the direct reopens.

Use `--replacement` with the [runner above](#reproduce-the-interrupted-runs) and an empty output directory. One initial Seastar case stopped during target startup when Docker ran out of shared memory for the SPDK trace. We repeated that case from a new load with `--case seastar-8` and 256 MiB of shared memory. Keep the original interrupted image and restore on physically independent storage for hardware qualification. These virtual namespaces share a host.
