# Crashing while the cleaner moves an acknowledged value

**All ten restarts recovered key 16,997 at version 9,558.** This is one of the [35 final versions found only on retired pages](ssd-image.md) in the failed PCIe capture. We replayed the workload on fresh images. We did not recover the original damaged database.

The client confirmed 146,660 timed SETs. The independent ledger and the reopened server agreed on all 580,000 key checks. Another 35 SETs had no confirmed reply when the process exited. They are distinct from the 35 versions in the earlier PCIe capture.

## Which copy was live?

The client writes key 16,997 on connection 17 at zero-based slot 9,557. Its 64-byte key and 4,096-byte value form a 4,180-byte record with header and checksum. The test stops owner 1 during the first cleanup that moves this exact version. The client must already have verified the SET reply. No newer SET for that key can be pending.

We captured the owner's data and commit pages after process exit, before restart. Offsets are bytes from the beginning of its slice. The destination column shows a complete second copy when one was found. The last column identifies the sole matching copy inside the log selected by the latest valid descriptor. A normal restart with no cache or initialization checked the full value independently.

| Stop after | Pages | SET replies | Unresolved SETs | Source offset | Destination offset | Reopened from |
|---|---:|---:|---:|---:|---:|---|
| Data submitted | 2 | 14,576 | 5 | 124,071,936 | — | source |
| Data submitted | 512 | 14,484 | 3 | 124,076,032 | — | source |
| First flush submitted | 512 | 15,530 | 2 | 124,076,032 | 114,667,520 | source |
| First flush submitted | 2 | 14,540 | 4 | 124,076,032 | 114,667,520 | source |
| Descriptor submitted | 2 | 14,540 | 4 | 124,076,032 | 114,667,520 | source |
| Descriptor submitted | 512 | 14,585 | 3 | 124,076,032 | 114,667,520 | source |
| Final flush submitted | 512 | 14,499 | 3 | 124,076,032 | 114,663,424 | destination |
| Final flush submitted | 2 | 14,563 | 3 | 124,076,032 | 114,663,424 | destination |
| Final flush complete | 2 | 14,565 | 3 | 124,092,416 | 114,679,808 | destination |
| Final flush complete | 512 | 14,778 | 5 | 124,076,032 | 114,708,480 | destination |

- **During the data write**, both runs still had the original record only.
- **During the first flush and descriptor submission**, all four images contained both records. Only the original was inside the committed log. Once submitted, the descriptor could also have completed before the stop. The checker permits that outcome.
- **During and after the final flush**, both copies remained readable in all four images. The newer descriptor had moved the head past the source. Only the destination was live.

The controller stayed powered throughout. A completed descriptor on this target can be visible before the final flush completes. Physical power loss at that instant can produce a different outcome. These results cover process loss during live cleaning on a RAM-backed SPDK NVMe/TCP target. They cannot establish which operation damaged the original PCIe image or validate the SSD's power-loss behavior.

## Reproduce the check

Use the [isolated Linux setup](publication-cuts.md#repeating-the-live-test) with both scratch layouts. The ten snapshots need about 1.3 GiB. The [test hook](../tests/publication_cut.hpp) records the prior generation, planned head, retired and written page counts, destination byte offset and data command count. Production binaries omit the hook.

```sh
cd /out/linux
python3 -B /src/ci/cut_trial.py /out/moves --relocation
python3 -B /src/ci/cut_replay.py --relocation --collect /out/moves > /out/moves.jsonl
python3 -B /src/ci/cut_replay.py --relocation --results /out/moves.jsonl
```

The [snapshot checker](../ci/relocation.py) scans the entire 128 MiB owner slice for the expected record including its CRC32C. It validates the separate 2 MiB descriptor area, checks the consecutive generations and verifies the retiring prefix and append range. The selected move is an interior slice without a wrap during the move. Full-image validation requires the original snapshots. The [compact rows](results/docker-relocation-cuts.jsonl) retain snapshot hashes, offsets, descriptor geometry, client prefixes, unresolved attempts and recovered-state hashes.

From the repository root, run `python3 -B tests/relocation_cuts.py` to check the saved rows, original loss-list membership and rejection of missing copies, contradictory publication stages, bad metadata and stale values.
