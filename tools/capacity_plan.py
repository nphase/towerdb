# SPDX-License-Identifier: BUSL-1.1
"""Shared routing and circular-log sizing for a full-value initial population."""
import json


def check(ok, message):
    if not ok:
        raise ValueError(message)


LIMIT = 100_000_000_000
MASK = (1 << 64) - 1
OWNERS = (1, 2, 4, 8, 16, 24, 32, 48, 63, 64)


def parse(text):
    row = json.loads(text)
    fields = {"first", "count", "workers", "id_sum", "hash_sum"}
    check(isinstance(row, dict) and set(row) == fields | {"bins"} and
          all(type(row[k]) is int for k in fields), "invalid routing counters")
    first, count = row["first"], row["count"]
    check(first >= 0 and count > 0 and first + count <= LIMIT and
          1 <= row["workers"] <= min(count, 128), "invalid ID range")
    bins = row["bins"]
    check(isinstance(bins, list) and len(bins) == 65536 and
          all(type(n) is int and n >= 0 for n in bins) and sum(bins) == count,
          "incomplete partition counts")
    check(row["id_sum"] == (count * (2 * first + count - 1) // 2) & MASK and
          0 <= row["hash_sum"] <= MASK, "invalid checksums")
    return row


def trigger(pages, percent):
    # Engine::ring_start operates on data_limit(), after the two descriptor
    # pages, the two-page wrap allowance and three pages for relocation.
    span = pages - 2
    limit = span - 5
    reserve = 1 + min(9, span // 100)
    return min((limit * percent + 99) // 100, limit - reserve - 2)


def headroom_trigger(pages, percent, indexed):
    """Match Engine::cleaning_trigger, with no credit for skipped wrap pages."""
    check(type(pages) is int and 32 <= pages <= (1 << 39) + 1 and
          type(percent) is int and 75 <= percent <= 95 and
          type(indexed) is int and 0 <= indexed <= pages-7, "invalid headroom inputs")
    return max(trigger(pages, percent), min(trigger(pages, 90), (pages-7+indexed)//2))


def slice_pages(keys, percent):
    check(1 <= keys <= LIMIT and 75 <= percent <= 95, "invalid ring plan")
    lo, hi = 32, (1 << 39) + 1
    live = 3 * keys
    check(trigger(hi, percent) > live, "owner exceeds location range")
    while lo < hi:
        mid = (lo + hi) // 2
        if trigger(mid, percent) > live:
            hi = mid
        else:
            lo = mid + 1
    return lo


def parent_bytes(regions):
    # ExpiryBounds::build allocates 64-way minima up to one root.
    total = 0
    while regions > 1:
        regions = (regions + 63) // 64
        total += 8 * regions
    return total


def slot_count(limit, dense=False, word=False):
    check(not (dense and word), "conflicting index layouts")
    divisor = 8 if word else 6 if dense else 4
    return limit + (limit + divisor - 1) // divisor


def slot_bytes(limit, compact=False, dense=False, word=False):
    check(sum((compact, dense, word)) <= 1, "conflicting index layouts")
    return (8 if word else 9 if dense else 10 if compact else 12) * slot_count(limit, dense, word)


def tag_bits(pages, compact=False, dense=False, word=False):
    check(32 <= pages <= (1 << 39) + 1 and sum((compact, dense, word)) <= 1, "invalid index geometry")
    if word:
        check(pages - 2 < 1 << 33, "word index needs fewer than 2^33 data pages per owner")
        return 53 - max(37, ((pages - 2)*4096 + 1).bit_length())
    if not dense:
        return 16 if compact else 32
    return 59 - max(43, ((pages - 2)*4096 + 1).bit_length())


def plan(bins, owners, percent=75, *, compact=False, dense=False, word=False):
    check(1 <= owners <= 64, "invalid owners")
    counts = [sum(bins[i::owners]) for i in range(owners)]
    peak = max(counts)
    mean_limit = (sum(counts) + owners - 1) // owners
    slots = slot_count(peak, dense, word)
    pages = slice_pages(peak, percent)
    tag_bits(pages, compact, dense, word)
    return dict(counts=counts, peak=peak, mean_limit=mean_limit,
                overflow=sum(max(0, n - mean_limit) for n in counts),
                spare=peak * owners - sum(counts), pages=pages,
                namespace_bytes=owners * pages * 4096,
                slot_bytes=slot_bytes(peak, compact, dense, word) * owners,
                expiry_bytes=8 * ((slots + 255) // 256) * owners,
                parent_bytes=parent_bytes((slots + 255) // 256) * owners)


def set_geometry(owners, members, pages, reserved=0):
    """Equal namespace sizes, in 4 KiB pages. The engine sees only logical pages."""
    check(all(type(n) is int for n in (owners, members, pages, reserved))
          and 2 <= members <= owners <= 64 and owners % members == 0,
          "set members must evenly divide the owner count")
    check(32 <= pages <= (1 << 39) + 1 and reserved in (0, 512), "invalid set slice")
    return dict(nvme_set_members=members, nvme_shard_pages=pages, reserved=reserved,
                nvme_namespace_pages=(owners//members)*(pages + reserved),
                nvme_set_pages=owners*(pages + reserved))


def live_set(info):
    fields = ("nvme_set_members", "nvme_set_pages", "nvme_rotated_pages_per_owner")
    if not any(k in info for k in fields):
        return None
    reserved = info.get("nvme_rotated_pages_per_owner", 0)
    expected = set_geometry(info.get("shards"), info.get("nvme_set_members"),
                            info.get("pages_per_shard"), reserved)
    check(all(type(info.get(k)) is int and info[k] == v for k, v in expected.items() if k != "reserved"),
          "inconsistent logical and physical NVMe set capacity")
    return expected


def layout(routes, first, count, info):
    """Check a full-value population against the live circular-log geometry."""
    check((routes["first"], routes["count"]) == (first, count), "routing range mismatch")
    owners = info.get("shards")
    check(type(owners) is int and 1 <= owners <= 64 and
          info.get("reactor") == info.get("ring") == 1, "expected circular-log reactors")
    limit, pages, pct = (info.get(k) for k in ("key_limit_per_shard", "pages_per_shard",
                                               "ring_start_pct"))
    check(all(type(n) is int for n in (limit, pages, pct)), "missing server geometry")
    if any(k in info for k in ("compact_index", "dense_index", "word_index", "index_aligned_tag_bits",
                               "index_tag_bits", "index_bytes_per_shard")):
        mode, size = info.get("compact_index"), info.get("index_bytes_per_shard")
        dense = info.get("dense_index", 0)
        word = info.get("word_index", 0)
        check(all(type(m) is int and m in (0, 1) for m in (mode, dense, word)) and type(size) is int and
              size == slot_bytes(limit, mode, dense, word), "inconsistent index slot allocation")
        check(info.get("index_aligned_tag_bits") == (16 if word else None), "wrong aligned fingerprint bits")
        if "dense_index" in info or "index_tag_bits" in info or word:
            check(info.get("index_tag_bits") == tag_bits(pages, mode, dense, word), "wrong index fingerprint bits")
    sizing = plan(routes["bins"], owners, pct)
    busiest = sizing["counts"].index(sizing["peak"])
    check(limit >= sizing["peak"],
          f"owner {busiest} needs {sizing['peak']} keys, configured limit {limit}")
    check(pages >= sizing["pages"],
          f"owner {busiest} needs {sizing['pages']} pages to avoid cleaning, configured {pages}")
    result = dict(expected_keys=sizing["counts"], key_limit_per_shard=limit,
                  pages_per_shard=pages, required_pages=sizing["pages"], ring_start_pct=pct)
    if "trim_prefix" in info or "prefix_bytes_per_shard" in info:
        per_owner = info.get("prefix_bytes_per_shard")
        check(info.get("trim_prefix") == 1 and type(per_owner) is int and
              per_owner == (pages-2+3)//4, "inconsistent prefix map size")
        result["prefix_bytes"] = owners * per_owner
    if info.get("reclaim_headroom"):
        # Retain the fixed-trigger provisioning requirement. On the
        # eight-byte ID workload each 8 KiB value has a private extent.
        result["expected_trigger_pages"] = [headroom_trigger(pages, pct, 3*n) for n in sizing["counts"]]
    physical = live_set(info)
    if physical:
        result["nvme_set"] = physical
    return result


def match_counts(counts, info):
    prefix = "worker" if info.get("reactor") == 0 else "reactor"
    actual = ([info.get("keys")] if len(counts) == 1 else
              [info.get(f"{prefix}_{i}_keys") for i in range(len(counts))])
    check(info.get("shards") == len(counts) and all(type(n) is int for n in actual)
          and actual == counts and info.get("keys") == sum(counts),
          f"live key distribution differs from routing scan, expected {counts}, observed {actual}")
    return actual


def match(sizing, info):
    check(live_set(info) == sizing.get("nvme_set"), "NVMe set geometry changed during load")
    check(info.get("trim_prefix", 0) == ("prefix_bytes" in sizing) and
          ("prefix_bytes" not in sizing or info.get("prefix_bytes_per_shard") ==
           sizing["prefix_bytes"] // len(sizing["expected_keys"])), "prefix map changed during load")
    check(info.get("reclaim_headroom", 0) == ("expected_trigger_pages" in sizing),
          "reclaim headroom setting changed during load")
    if "expected_trigger_pages" in sizing:
        counts = sizing["expected_keys"]
        for i, n in enumerate(counts):
            prefix = "" if len(counts) == 1 else f"reactor_{i}_"
            check(info.get(prefix+"ring_indexed_pages") == 3*n and
                  info.get(prefix+"ring_trigger_pages") == sizing["expected_trigger_pages"][i],
                  f"wrong indexed pages or trigger on owner {i}")
    return dict(**sizing, observed_keys=match_counts(sizing["expected_keys"], info))
