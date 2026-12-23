# Checking live writes after a disconnect

The [capacity workload](live-churn.md#run-on-a-dedicated-test-database) can lose the server while the client is still sending requests. `verify-cut` checks the resulting state against the replies the client actually verified. Every interrupted performance run still fails. A successful recovery scan supplies no p99, sustained admission or turnover result.

## Procedure

1. Use a disposable, dedicated durable database. Keep the authenticated load client, completed SQLite journal and output on a separately powered host. Protect the journal and log against replacement. The checksum detects accidental damage. It cannot establish who wrote the file.
2. [Load the fixture and run the timed client](live-churn.md#run-on-a-dedicated-test-database) from a fresh output directory. For a planned process-loss drill, wait for at least one full mixed `WINDOW` line, then stop only the test server abruptly. Leave the client running. The procedure also works with split connections, a GET-only interval or [prepared values](live-payloads.md) in their supported combinations.
3. Preserve the failed run. A TLS send or receive failure during timed traffic can produce `interrupted stream sealed for verify-cut` and a final `CUT_SHA256` line. Require both. A setup failure, timeout, refusal, bad reply, empty SET history, simultaneous client failure or truncated log cannot qualify. Never rerun against an already mutated fixture.
4. Fence writers. Follow the [device recovery procedure](operations.md) before reattaching SPDK storage. Reopen the same database without initialization, with the original owner mapping, clock settings and durable mode. Keep other traffic off the database. With the same client environment as the load, run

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
| `pending_previous` | Only the previous state matched. |
| `pending_attempted` | Only the attempted state matched. Its reply remains unconfirmed. |
| `pending_indistinguishable` | Both candidates expired. Absence cannot tell which version survived. |

The three pending counts must add up to the number of unresolved SETs. The verifier reconciles surviving values with DBSIZE and each owner's INFO count. Only the last surviving state per key is observable. Later overwrites, expiry and an accepted unresolved SET can hide the earlier write. Record the number of unresolved SETs separately from acknowledged writes.

## Evidence and limits

The [loopback test](../tests/native_tls.py) loads the last 140 IDs below 100 billion into a durable file-backed ring and uses real mutual TLS at 1,600 scheduled operations/s. It kills the server during the schedule, checks that ordinary verification fails, reopens and scans all 140 IDs, then rejects a damaged checksum and the original bytes substituted for a later version. One two-owner run recorded 380 confirmed SETs and six unresolved SETs with 20 connections, then 529 confirmed and ten unresolved on 60 connections. The kill point varies between runs.

The [independent forward simulation](../tests/live_versions.py) checks the reconstructed prefixes, version histories, pending keys and expiry alternatives across 20, 40 and 60 sockets, uneven partitions, repeated visits and a read interval. The [publication tests](publication-cuts.md) separately exercise specific boundaries around the durable barriers.

The client must outlive the server disconnect and finish writing its ledger. This test covers process loss. Physical power-loss guarantees require independent evidence of actual power interruption, controller cache configuration, the storage image and the fault boundary. A TLS failure alone cannot locate that boundary.
