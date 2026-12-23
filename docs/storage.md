# Experimental disk format 1

This page describes the default two-bank layout. The [experimental circular log](ring.md#disk-layout) has separate descriptor identifiers, a smaller maximum size per owner and the same record encoding and publication barriers.

Each single-owner Engine uses a fixed-size device with 4096-byte pages. The portable backend uses a locked sparse file with aligned pread/pwrite and fdatasync (F_FULLFSYNC on macOS). Linux also supports O_DIRECT. Device errors fence the process. Reopen with the same geometry after investigating. Never truncate a live database.

## In-memory read hints

Each 12-byte index slot holds a 32-bit fingerprint and a 64-bit locator. Values 0 and 1 mark empty and deleted slots. For a live slot, bits 0–50 encode the bank-relative byte offset plus two, bits 51–53 select an upper bound on the record end within the transfer and bit 54 indicates a TTL. The largest bank has 2³⁹ minus one pages, leaving space for the offset and both sentinels. The [eight end positions](../src/record_location.hpp) include 4,096, 8,192 and 12,288 so full page counts stay exact. Circular indexes retain the high nine bits for dependency counts. Append, replay and checkpoint copy all build the same locator. Existing files need no migration.

By default a GET reads the complete extent of a committed candidate in one transfer, checks its length and CRC, then compares the full key. [Sector reads](sector-gets.md) can omit leading and trailing sectors while retaining these checks. MGET gathers distinct pages across candidates, assembles each record in request order and retries full probes on fingerprint collisions. Unsealed records remain readable in memory. Expiry sweeps skip persistent keys. Checkpoint copies still inspect every live slot. [Read-path tests](../tests/read_path.cpp) count transfers and pages independently, including shared pages, duplicates, replay and TTL handling.

### Expiration and foreground requests

Each bank keeps the earliest possible expiration for each 256-slot region. An eight-byte entry adds about 0.0391 bytes per configured key at 80% load. At 100 billion configured keys that would add about 3.91 GB per bank, or twice that during a checkpoint. Zero indicates no known TTL. Append, replay and checkpoint copy lower the bound when necessary. Overwriting or removing a TTL can leave a conservative earlier timestamp.

An ordinary sweep skips a whole region if no expiration is due. Otherwise it resets the bound and rebuilds it from the surviving TTLs while checking one slot at a time. An interrupted scan resumes inside the group. Writes behind the cursor still update the bound. A checkpoint switch resets the cursor. The owner appends a tombstone using the slot it already verified. Every GET and MGET independently checks absolute expiration. Expired keys can take time to disappear from DBSIZE.

When the shard has queued work, the worker can yield between slots. It can still block on an individual storage operation, a full commit or a bank switch. The sweep budget is 32 units per 10 ms tick, each covering one skipped region or one inspected slot. A checkpoint takes precedence and inspects up to 128 slots per worker iteration.

### Optional page cache

The [eight-way set-associative cache](../src/page_cache.hpp) uses a physical block number by default to select a set and replaces its least recently used page. Each worker owns its cache. A new process replays storage before enabling it. Writes still go to the device and update cached data after transfer. This also covers reuse of an old bank. The two commit pages bypass the cache, including asynchronous publication by a separate handle.

The optional [log-order placement](ring-cache.md) treats the part of the circular log below the durable head as a continuation of the upper part. It drops retired tags after the final flush, including any wrap padding. It keeps the same eight ways, page and tag counts, replacement rule and physical block identities.

A multi-page read needs a complete hit to avoid device I/O. Any missing page causes one transfer for the full extent. An MGET gathers just the distinct missing pages and merges them with hits. Every decoded record still passes CRC32C and full-key checks. A cache hit can delay detection of latent storage damage until a later physical read. Keep offline checks and backup drills in place.

The [single-shard reactor](server.md#single-shard-reactor) shares this cache between GET, MGET and writes. Concurrent GETs borrow up to three page views during completion. CRC32C continues across discontiguous pages, even if the stored checksum straddles a boundary. The first 16 bytes of the header always fit on the first page. The full key and value can cross pages. The reactor finishes encoding into the socket output before releasing the slot or replacing cached pages. On a fingerprint collision it discards the views before probing again, since that lookup can evict cached pages. The reactor installs a completed device read after the record passes decoding and integrity checks, including when a client disconnected before completion. Writes and bank switches wait for outstanding reads to drain, so an old completion cannot overwrite a newer page. Independent misses for the same block can issue duplicate reads. The cache holds no pointers into DMA memory.

### Packed location limits

The largest supported namespace contains 2⁴⁰ pages. After the two descriptors and the bank split, each bank can contain at most 2³⁹ − 1 pages. The [location encoder](../src/record_location.hpp) checks the first byte and the remaining space before computing the last page. Its two slot sentinels, extent bits and TTL hint remain independent of the stored data.

The [read path test](../tests/read_path.cpp) enumerates 34,569,154 combinations of byte offset and encoded length in the last three pages of the maximum bank. It checks every length from 20 to 8,468 bytes that fits, using first and last page numbers to verify the packed extent, then tests out-of-bank offsets, oversize records and wraparound. It exercises arithmetic without allocating the namespace.

### Checksum compatibility

[CRC32C](../src/crc32c.hpp) detects SSE4.2 on supported x86-64 builds. Generic little-endian Linux ARM64 builds with GCC or Clang check the kernel’s hardware capability flags once and call the CRC implementation only when supported. Other little-endian AArch64 builds use ARM CRC instructions when targeting that extension. See the [Linux ARM64 tests and measurements](get.md#linux-arm64-checksum-selection). Other builds use the original table algorithm. The [checksum test](../tests/checksum.cpp) checks known vectors and compares all lengths from 0 through the 8,468-byte maximum record at varying offsets. Run `./build/checksum_tests bench` for the CPU timing comparison. Format 1 and both durable commit barriers are unchanged.

## Commit and recovery

Pages 0 and 1 alternate. Each starts with ASCII TOWER001, then little-endian uint64 generation, bank ID, committed page count and device page count. Padding is zero. The last four bytes hold CRC32C over the preceding 4092 bytes. The two equal-sized banks begin at page 2 and page 2 + floor((blocks - 2)/2).

Records start with TDR1, uint16 key length, uint16 value length (65535 for deletion), uint64 Unix expiration milliseconds (zero for persistent), raw key and value, then little-endian CRC32C over the preceding record. A group packs records into its first page. The final record can span up to three pages. Each header starts in the first page. Zero padding fills the last page. Every commit seals the current group, which trades padding for append-only writes.

First drain data and flush, then publish the next commit page and flush again. Recovery validates both commit pages and selects the highest valid generation. Replay only the named bank through the named boundary. Rebuild the 12-byte-slot index using full-key comparisons. Reject bad geometry, malformed headers, bad checksums and capacity overflow. Crash tests inject failure before each of four commit steps. A failed operation may still have reached durable media.

A checkpoint incrementally walks index slots and copies current records to the other bank. Foreground mutations also update that bank during the walk, including tombstones. Only publish the new bank after the walk completes. Expiry is enforced on reads, independently of the sweep. The current design reserves half the device and allocates a second index while copying. It needs headroom for concurrent mutations. It still scans the committed bank on startup. A CRC is no guarantee against all media loss or deliberate modification.

### Bounded recovery reads

After selecting a valid descriptor, the [startup scan](../src/engine.cpp) reads consecutive committed pages in groups of up to 32 (128 KiB). Each owner with data temporarily allocates one aligned 136 KiB buffer. At most two trailing pages move to the front for an extent that might straddle a refill. The next transfer starts after those pages. At a circular wrap the scan stops before the gap and resumes at page two. The scan never reads into a retired bank or an unpublished tail.

The file backend supports aligned direct reads. SPDK reuses the owner's existing DMA buffer. A device with an active page cache keeps the original per-extent scan. Ordinary reads and writes retain the three-page limit. Both scan paths decode records in publication order and check lengths, CRC32C and zero padding. Full-key comparisons during index rebuild can still issue separate reads. The on-disk format and the two durability barriers are unchanged.

The [engine tests](../tests/engine.cpp) check exact page addresses, both possible partial extents, wrap gaps of zero to two pages, corrupt payloads and padding, failed reads, deletes, overwrites and expiry. On Linux, run `./build/engine_tests direct` on a filesystem that supports `O_DIRECT` to exercise the aligned file path.

## Durable read overlap

With the opt-in [file publisher](../src/overlap.hpp), the shard owner first drains all pending data pages and seals a commit descriptor. One persistent helper thread per shard uses a duplicate file descriptor and private aligned buffer to flush data, write the next commit page, then flush again. The helper owns no index, cache or client state. The owner releases the original batch only after publication succeeds. A failure propagates to the owner and fences the server. Explicit commits, checkpoint publication and the last shutdown commit run on the owner.

For each mutation appended to the active bank, the owner sets a bit selected by the low 12 bits of the full key hash in a 512-byte bitmap. This covers deletions, expiry maintenance and every member of a multi-key write. The bitmap resets on successful publication. While the helper is busy, the owner can execute a single-key GET at the queue head only when the corresponding bit is clear. A collision delays an independent read. A set bit, a write or any other command stops overlap for the remainder of that publication. Commands already in the committing batch wait for it. No client has multiple pending worker requests.

The [SPDK reactor](server.md#overlapping-durable-spdk-commits) uses the same bitmap before any index lookup. It owns the state machine, connection state and queue pair on a single thread. With `--overlap-reads` alone, the engine writes data synchronously and begins at step 2 below. When `--async-writes` is also set, the engine retains each sealed extent in memory, including extents produced by large values, multi-key commands and foreground appends to a checkpoint bank. Staging is limited to one command by default or up to eight unconditional SETs with [grouping enabled](server.md#grouping-queued-sets). Background maintenance defaults to synchronous writes. The [checkpoint append](appends.md) and [circular reclamation](async-reclaim.md) experiments can issue asynchronous writes.

The [publication state machine](../src/io.hpp) proceeds in order.

1. Submit each data extent in append order. Wait for completion before reusing the 12 KiB write DMA buffer. The optional [combined relocation path](coalesce.md) and [combined SET writes](set-runs.md) each enable a shared 48 KiB buffer per owner. A data command can contain up to four physically contiguous extents. Runs stop at a ring wrap. The socket thread can serve unrelated GETs during these waits.
2. Flush the data. Wait for success before writing the commit record.
3. Write the checksummed descriptor to the alternating generation slot using the same DMA buffer. Wait for successful completion.
4. Flush again. Only after success does the engine install the staged pages in the cache, advance its generation, clear the mutation bitmap and release all pending replies in the publication.

The staged bytes stay valid through step 4. A duplicate key in the same MSET or a grouped SET may already point at a staged record. A different key with the same index fingerprint may encounter that record during probing. In both cases the engine compares the full key using staged bytes before consulting the device for that candidate. This avoids reading stale bytes at a reused block address. The mutation bitmap still prevents a changed key from being returned to another connection.

The write DMA buffer and completion are separate from synchronous probes and asynchronous read slots. The queue pair can deliver a write completion while polling for reads. The owner checks that completion before advancing the state machine. An error fences the server and withholds the pending acknowledgment. After an interrupted publication, recovery may still find the complete unacknowledged version. The format and recovery algorithm are unchanged.

The owner may be performing a synchronous data read when the helper finishes. The commit acknowledgment can then wait for that read as well. This option targets read queueing delay and adds scheduling overhead. It does not shorten a drive flush or change the crash guarantees. The SPDK backend uses its original single-owner publication path.

## Reproduce the Linux integration test

From the repository root with Docker and two or more CPUs available:

```sh
docker build -t towerdb-spdk - < ci/Dockerfile
docker run --rm -v "$PWD:/src:ro" towerdb-spdk bash -ec '
  export LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib
  cmake -S /src -B . -G Ninja -DTOWER_SPDK=ON -DCMAKE_BUILD_TYPE=Release
  cmake --build . -j4
  ./engine_tests direct
  ./disk_bench direct /tmp/baseline
  bash /src/ci/nvme.sh'
```

This disposable test uses an SPDK 25.05 NVMe/TCP target on loopback with a 128 MiB malloc namespace and a 64 MiB [file-backed namespace](nvme.md#same-device-comparison) for cross-driver recovery. No host devices are passed through. The optional PCIe driver accepts only an explicit PCI address and uses a 32-page DMA pool and one queue pair per owner. The [multicore layout](owners.md) reserves one fixed region per queue pair. MGET gathers up to 32 distinct pages concurrently, validates full keys, and falls back to complete probes on collisions. The default worker polls for each operation before returning. The optional [single-shard reactor](server.md#single-shard-reactor) submits concurrent full-record GETs across connections using a separate DMA pool. The integration test also starts towerd over SPDK, verifies a 100-key batch and checks a 51-page MGET across two batches with duplicate and missing keys. After a process kill it repeats the page-count and value checks and verifies a deletion. The [GET timing check](../tests/nvme.py) verifies that an uncached 8 KiB GET adds three page reads and nonzero transfer time, then checks that a warm cache hit adds neither. See the [virtual PCIe results](nvme.md#google-cloud-virtual-pcie-results) for guest kernel bypass on a Local SSD. Bare-metal PCIe operation, real power cuts and parallel queue depth require further validation. See [SPDK NVMe](https://spdk.io/doc/nvme.html) and [NVMe-oF](https://spdk.io/doc/nvmf.html).

In one ARM64 Docker run both backends recovered 10,000 keys after 16,993 reads and 3,007 overwrites. GET P99 was 473,599 ns on a container file with O_DIRECT and 39,103 ns on a RAM-backed TCP target. The backing devices differ, so no speedup can be attributed to bypass. A group flush every 128 operations is charged to whichever operation closes the group.

## Capacity pressure

The active bank normally reserves one page for a deletion. Automatic cleanup begins at 75% of bank pages or when deleted index slots exceed one eighth of all slots. After a mostly-live copy the scheduler waits for more writes before triggering another. The cleaner drops an overfull unpublished destination while retaining the authoritative bank. A workload whose live records approach the size of one bank may return OOM. Offline repacking cannot increase the configured disk size.
