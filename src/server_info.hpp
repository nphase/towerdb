// SPDX-License-Identifier: BUSL-1.1
#pragma once
// Telemetry snapshot and Redis INFO formatter for Server.
// Included inside struct Server in src/server.cpp.
    void snapshot() {
        auto [keys, logical] = reactor->visible_counts();
        if (inbox->keys.load(std::memory_order_relaxed) != keys)
            inbox->keys = keys;
        if (inbox->logical.load(std::memory_order_relaxed) != logical)
            inbox->logical = logical;
        if (cfg.expiry_budget && inbox->expiry_interleaves.load(std::memory_order_relaxed) !=
                                     reactor->expiry_interleaves)
            inbox->expiry_interleaves = reactor->expiry_interleaves;
        if (cfg.async_expiry) {
            inbox->expiry_reads = reactor->expiry_reads;
            inbox->expiry_commits = reactor->expiry_commits;
            inbox->gets_during_expiry_reads = reactor->gets_during_expiry_reads;
            inbox->gets_during_expiry_commit = reactor->gets_during_expiry_commit;
        }
        inbox->publishing = reactor->publishing();
        if (inbox->storage_refusals.load(std::memory_order_relaxed) != reactor->storage_refusals) {
            inbox->storage_refusals = reactor->storage_refusals;
            inbox->key_limit_refusals = reactor->key_limit_refusals;
        }
        inbox->submitted = reactor->submitted;
        if (cfg.sector_gets) {
            inbox->get_sector_bytes = reactor->get_sector_bytes();
            inbox->trimmed_gets = reactor->trimmed_gets;
            inbox->get_bytes_saved = reactor->get_bytes_saved;
        }
        if (cfg.poll_gets_before_service) {
            inbox->extra_get_polls = reactor->extra_get_polls;
            inbox->useful_get_polls = reactor->useful_get_polls;
            inbox->extra_get_completions = reactor->extra_get_completions;
        }
        if (cfg.share_gets) {
            inbox->shared_gets = reactor->shared_gets;
            inbox->shared_get_pages = reactor->shared_get_pages;
        }
        if (cfg.cache_mib) {
            inbox->cached_gets = reactor->cached_gets;
            inbox->unplanned_gets = reactor->unplanned_gets;
            inbox->cached_expiry_sources = reactor->cached_expiry_sources;
        }
        if (inbox->mset_commits.load(std::memory_order_relaxed) != reactor->mset_commits) {
            inbox->mset_extents = reactor->mset_extents;
            inbox->mset_pages = reactor->mset_pages;
            inbox->mset_commands = reactor->mset_commands;
            inbox->mset_commits = reactor->mset_commits;
        }
        if (inbox->joined_sets.load(std::memory_order_relaxed) != reactor->joined_sets) {
            inbox->group_extents = reactor->group_extents;
            inbox->group_commands = reactor->group_commands;
            inbox->joined_sets = reactor->joined_sets;
        }
        if (cfg.async_appends) {
            inbox->append_extents = reactor->append_extents;
            inbox->gets_during_append = reactor->gets_during_append;
        }
        if (cfg.pack_reclaim)
            inbox->packed_pages_saved.store(engine->ring_stats.packed_pages_saved,
                                            std::memory_order_relaxed);
        if (cfg.pack_reclaim_records) {
            inbox->repack_splits.store(engine->ring_stats.repack_splits, std::memory_order_relaxed);
            inbox->repack_shrunk_pages.store(engine->ring_stats.repack_shrunk_pages, std::memory_order_relaxed);
        }
        if (cfg.pack_reclaim_set)
            inbox->packed_sets.store(engine->ring_stats.packed_sets, std::memory_order_relaxed);
        if (cfg.pack_reclaim_window) {
            inbox->repacked_windows = engine->ring_stats.repacked_windows;
            inbox->window_pages_saved = engine->ring_stats.window_pages_saved;
        }
        if (cfg.async_reclaim || cfg.allow_shard_checkpoints || cfg.reclaim_headroom || cfg.trim_prefix) {
            // Sample ring occupancy only between publications. While a
            // descriptor is staged its new head cannot be used for sizing.
            const bool busy = reactor->publishing();
            if (!busy) {
                inbox->ring_data_pages.store(engine->pages() - engine->gap_pages(), std::memory_order_relaxed);
                if (cfg.trim_prefix) {
                    inbox->trim_commits.store(engine->ring_stats.trim_commits, std::memory_order_relaxed);
                    inbox->trim_extents.store(engine->ring_stats.trim_extents, std::memory_order_relaxed);
                    inbox->trim_pages.store(engine->ring_stats.trim_pages, std::memory_order_relaxed);
                }
                if (cfg.reclaim_headroom) {
                    inbox->ring_trigger_pages.store(engine->cleaning_trigger(), std::memory_order_relaxed);
                    inbox->ring_indexed_pages.store(engine->indexed_pages(), std::memory_order_relaxed);
                }
                inbox->ring_wraps.store(engine->ring_stats.wraps, std::memory_order_relaxed);
                inbox->retired_pages.store(engine->checkpoints.retired_pages, std::memory_order_relaxed);
                inbox->min_free_pages.store(engine->checkpoints.min_free_pages, std::memory_order_relaxed);
                inbox->relocated_pages.store(engine->ring_stats.relocated, std::memory_order_relaxed);
            }
            inbox->ring_cleanup_pending.store(busy || engine->copying() || engine->needs_cleaning(),
                                              std::memory_order_release);
        }
        if (cfg.async_reclaim) {
            inbox->extra_slices.store(reactor->reclaim_extra_slices, std::memory_order_relaxed);
            inbox->early_slices.store(reactor->reclaim_early_slices, std::memory_order_relaxed);
            inbox->scaled_slices.store(reactor->reclaim_scaled_slices, std::memory_order_relaxed);
            inbox->limit_hits.store(reactor->reclaim_limit_hits, std::memory_order_relaxed);
            if (inbox->extra_runs.load(std::memory_order_relaxed) != reactor->extra_runs) {
                inbox->extra_ns.store(reactor->extra_ns, std::memory_order_relaxed);
                inbox->extra_max_ns.store(reactor->extra_max_ns, std::memory_order_relaxed);
                inbox->extra_ge_250us.store(reactor->extra_ge_250us, std::memory_order_relaxed);
                inbox->extra_runs.store(reactor->extra_runs, std::memory_order_release);
            }
            inbox->reclaim_commits = reactor->reclaim_commits;
            if (cfg.join_reclaim_set) {
                inbox->reclaim_sets = reactor->reclaim_sets;
                inbox->reclaim_set_probes = reactor->reclaim_set_probes;
            }
            inbox->reclaim_extents = reactor->reclaim_extents;
            if (cfg.yield_reclaim)
                inbox->reclaim_yields = reactor->reclaim_yields;
            if (cfg.wide_reclaim)
                inbox->wide_commits = reactor->wide_commits;
            if (cfg.reclaim_by_page) {
                inbox->page_extended_commits = reactor->page_extended_commits;
                inbox->page_extra_extents = reactor->page_extra_extents;
            }
            inbox->reclaim_reads = reactor->copy_reads;
            inbox->reclaim_read_pages = reactor->reclaim_read_pages;
            inbox->reclaim_reused_pages = reactor->reclaim_reused_pages;
            inbox->reclaim_reads_saved = reactor->reclaim_reads_saved;
#ifdef TOWER_CLEANER_SLOTS
            if (cfg.cleaner_group) {
                inbox->cleaner_deferred = reactor->cleaner_slot.deferred;
                inbox->cleaner_elapsed = reactor->cleaner_slot.elapsed;
                inbox->cleaner_urgent = reactor->cleaner_slot.urgent;
            }
#endif
            if (cfg.pace_reclaim || cfg.reclaim_duty_pct) {
                inbox->reclaim_growth = reactor->reclaim_growth_slices;
                inbox->reclaim_timer = reactor->reclaim_timer_slices;
                inbox->reclaim_pressure = reactor->reclaim_pressure_slices;
            }
            if (cfg.reclaim_feedback) {
                inbox->reclaim_extended = reactor->feedback->extended;
                inbox->reclaim_shortened = reactor->feedback->shortened;
            }
            if (cfg.reclaim_read_duty_pct) {
                inbox->reclaim_read_pauses = reactor->reclaim_read_pauses;
                inbox->reclaim_read_pause_ns = reactor->reclaim_read_pause_ns;
            }
            inbox->reclaim_writes = reactor->reclaim_writes;
            inbox->completed_during_reclaim = reactor->completed_during_reclaim;
            inbox->inline_gets = reactor->reclaim_inline_gets;
            if (resume_during_probe(cfg.resume_gets)) {
                inbox->queued_probe_gets = reactor->queued_probe_gets;
                inbox->queued_probe_reads = reactor->queued_probe_reads;
            }
            if (cfg.resume_gets == ResumeGets::probe_scan) {
                inbox->probe_scan_gets = reactor->probe_scan_gets;
                inbox->probe_scan_checks = reactor->probe_scan_checks;
            }
            if (cfg.resume_gets == ResumeGets::maintenance) {
                inbox->maintenance_gets = reactor->maintenance_gets;
                inbox->maintenance_checks = reactor->maintenance_checks;
            }
            if (cfg.resume_gets >= ResumeGets::independent) {
                inbox->independent_gets = reactor->independent_gets;
                inbox->independent_checks = reactor->independent_checks;
            }
            if (cfg.resume_gets >= ResumeGets::queued)
                inbox->queued_commit_gets = reactor->queued_commit_gets;
            if (cfg.resume_gets >= ResumeGets::commit)
                inbox->before_clean_gets = reactor->before_clean_gets;
            if (cfg.resume_gets != ResumeGets::off)
                inbox->resumed_gets = reactor->resumed_gets;
            if (cfg.pace_groups)
                inbox->paced_groups = reactor->paced_groups;
        }
        if (cfg.async_mget) {
            inbox->mgets = reactor->multi.commands;
            inbox->mget_paired = reactor->multi.paired;
            inbox->mget_reads = reactor->multi.reads;
            inbox->mget_read_bytes = reactor->multi.read_bytes;
            inbox->mget_trimmed_reads = reactor->multi.trimmed;
            inbox->mget_bytes_saved = reactor->multi.bytes_saved;
            inbox->mget_shared = reactor->multi.shared;
            inbox->mget_collisions = reactor->multi.collisions;
            inbox->mget_gets = reactor->multi.gets;
        }
        if (cfg.overwrite_cache_mib)
            inbox->overwrite_hits = engine->overwrite_hits;
        if (cfg.publish_during_gets) {
            inbox->overlap_publications = reactor->overlap_publications;
            inbox->overlap_readers = reactor->overlap_readers;
            inbox->overlap_unchecked = reactor->overlap_unchecked;
            inbox->overlap_checked_prefix = reactor->overlap_checked_prefix;
            inbox->overlap_conflicts = reactor->overlap_conflicts;
        }
        if (cfg.reclaim_probes) {
            inbox->reclaim_probe_reads = reactor->reclaim_probe_reads;
            inbox->reclaim_probe_ready = reactor->reclaim_probe_ready;
        }
        if (cfg.early_probes) {
            inbox->early_probe_reads = reactor->early_probe_reads;
            inbox->early_probe_cached = reactor->early_probe_cached;
        }
        if (cfg.group_probes) {
            inbox->group_probe_reads = reactor->group_probe_reads;
            inbox->group_probe_cached = reactor->group_probe_cached;
            inbox->group_probe_joins = reactor->group_probe_joins;
            if (cfg.defer_follower_probes)
                inbox->deferred_follower_probes = reactor->deferred_follower_probes;
        }
        if (cfg.async_probes) {
            inbox->probes = reactor->probe_reads;
            inbox->ttl_probes = reactor->ttl_probe_reads;
            inbox->concurrent_gets = reactor->gets_during_probe;
        }
        inbox->commits = reactor->commits;
        inbox->reads = device->reads;
        inbox->writes = device->writes;
        inbox->epoch = engine->epoch();
        inbox->cleaned = engine->cleaned;
        inbox->hits = device->cache_hits;
        inbox->misses = device->cache_misses;
    }

    std::string info(bool size_only) {
        size_t keys = 0, r = 0, w = 0, c = 0, g = 0, l = 0;
        size_t hits = 0, misses = 0, overlapped = 0, deferred = 0;
        size_t storage_refusals = 0, key_limit_refusals = 0;
        std::vector<size_t> worker_keys;
        if (!size_only && workers.size() > 1)
            worker_keys.reserve(workers.size());
        for (auto& worker : workers) {
            const size_t count = worker->count;
            keys += count;
            if (!size_only && workers.size() > 1)
                worker_keys.push_back(count);
            r += worker->reads;
            w += worker->writes;
            c += worker->commits;
            g += worker->gc;
            l += worker->logical;
            storage_refusals += worker->storage_refusals;
            key_limit_refusals += worker->key_limit_refusals;
            hits += worker->hits;
            misses += worker->misses;
            overlapped += worker->overlapped;
            deferred += worker->deferred;
        }
        size_t total = commands, errors = rejected, routed = 0, depth = 0;
        // Read shared counters once for both the totals and the detail.
        // Do no extra publication work on the normal command path.
        struct Sample {
            size_t keys, logical, epoch, cleaned, commits, joined_sets, expiry_commits,
                reclaim_commits, storage_refusals, key_limit_refusals, forwarded, writes,
                relocated_pages;
        };
        std::vector<Sample> samples;
        if (group) {
            // A queued query can run inside advance() before the next
            // socket pass refreshes this owner's counters.
            snapshot();
            total = errors = 0;
            if (!size_only)
                samples.reserve(cfg.shards);
            for (auto& peer : group->inboxes) {
                if (size_only) {
                    keys += peer.keys;
                    continue;
                }
                auto& sample = samples.emplace_back();
                // Each owner advances independently. Retry a publication
                // crossing the sample, but never wait on a paused reactor.
                for (int attempt = 0; attempt < 3; ++attempt) {
                    const size_t epoch = peer.epoch;
                    sample = {peer.keys, peer.logical, peer.epoch, peer.cleaned, peer.commits,
                              peer.joined_sets, peer.expiry_commits, peer.reclaim_commits,
                              peer.storage_refusals, peer.key_limit_refusals, peer.forwarded,
                              peer.writes, peer.relocated_pages};
                    if (epoch == sample.epoch && epoch == peer.epoch &&
                        (!cfg.async_reclaim || sample.cleaned == sample.reclaim_commits))
                        break;
                }
                keys += sample.keys;
                r += peer.reads;
                w += sample.writes;
                c += sample.epoch;
                g += sample.cleaned;
                l += sample.logical;
                storage_refusals += sample.storage_refusals;
                key_limit_refusals += sample.key_limit_refusals;
                hits += peer.hits;
                misses += peer.misses;
                total += peer.commands;
                errors += peer.rejected;
                routed += sample.forwarded;
                depth += peer.depth;
            }
        } else if (reactor) {
            storage_refusals = reactor->storage_refusals;
            key_limit_refusals = reactor->key_limit_refusals;
            overlapped = reactor->overlapped;
            deferred = reactor->deferred;
            keys = engine->size();
            r = device->reads;
            w = device->writes;
            c = engine->epoch();
            g = engine->cleaned;
            l = engine->logical_bytes;
            hits = device->cache_hits;
            misses = device->cache_misses;
        }
        if (size_only)
            return integer(keys);
        std::string s = "# Server\r\ntowerdb_version:0.1\r\ndurability:" + cfg.mode + "\r\n";
        auto field = [&](View name, size_t value) {
            s += std::string(name) + ":" + std::to_string(value) + "\r\n";
        };
#ifdef TOWER_ALLOC_METER
        const auto m = meter::sample();
        field("meter_mimalloc", meter::mimalloc());
        field("meter_calls", m.calls);
        field("meter_bytes", m.bytes);
        field("meter_frees", m.frees);
        field("meter_cross", m.cross);
        field("meter_cross_bytes", m.cross_bytes);
        field("meter_wide", m.wide);
        field("meter_wide_cross", m.wide_cross);
#endif
        if (cfg.read_only()) {
            field("read_only", 1);
            s += "recovery_id:" + cfg.recovery_id + "\r\n";
        }
        field("connected_clients", group ? group->connected.load() : clients.size() + negotiating);
        field("total_commands_processed", total);
        field("rejected_commands", errors);
        field("storage_refusals", storage_refusals);
        field("key_limit_refusals", key_limit_refusals);
        if (group) {
            field("adaptive_wake", cfg.adaptive_wake);
            field("rotate_accept", cfg.rotate_accept);
            field("reuse_replies", cfg.reuse_replies);
            field("early_replies", cfg.early_replies);
            if (cfg.trace_pass != ReplyPass::disabled)
                field("trace_reply_pass", static_cast<size_t>(cfg.trace_pass));
            field("reply_slots", cfg.reply_slots);
            field("reactor_owner", owner);
            field("reactor_forwarded", routed);
            field("reactor_inbox_depth", depth);
            for (size_t n = 0; n < cfg.shards; ++n) {
                auto& peer = group->inboxes[n];
                const auto& sample = samples[n];
                std::string prefix = "reactor_" + std::to_string(n) + "_";
                if (cfg.file.empty()) {
                    field(prefix + "replay_ns", peer.replay_stats.ns);
                    field(prefix + "replay_pages", peer.replay_stats.pages);
                    field(prefix + "replay_windows", peer.replay_stats.windows);
                    field(prefix + "replay_peak", peer.replay_stats.peak);
                }
                if (cfg.nvme_stats)
                    peer.nvme_stats->report(prefix, ProgressTrace::now(), field);
                if (peer.cpu >= 0)
                    field(prefix + "cpu", peer.cpu);
                if (cfg.adaptive_wake)
                    field(prefix + "pipe_signals", peer.pipe_signals);
                field(prefix + "accepted", peer.accepted);
                if (cfg.reply_slots)
                    field(prefix + "reply_slots", peer.reply_slots);
                field(prefix + "keys", sample.keys);
                if (cfg.async_writes) {
                    field(prefix + "mset_commits", peer.mset_commits);
                    field(prefix + "mset_extents", peer.mset_extents);
                    field(prefix + "mset_pages", peer.mset_pages);
                    field(prefix + "mset_commands", peer.mset_commands);
                }
#ifdef TOWER_TRIGGER_TRIAL
                field(prefix + "trial_pct", cfg.trial_pct(n));
#endif
                if (cfg.expiry_budget)
                    field(prefix + "expiry_interleaves", peer.expiry_interleaves);
                if (cfg.async_expiry) {
                    field(prefix + "expiry_reads", peer.expiry_reads);
                    field(prefix + "expiry_commits", sample.expiry_commits);
                    field(prefix + "gets_during_expiry_reads", peer.gets_during_expiry_reads);
                    field(prefix + "gets_during_expiry_commit", peer.gets_during_expiry_commit);
                }
                field(prefix + "storage_refusals", sample.storage_refusals);
                field(prefix + "key_limit_refusals", sample.key_limit_refusals);
                if (cfg.async_appends) {
                    field(prefix + "append_extents", peer.append_extents);
                    field(prefix + "gets_during_append", peer.gets_during_append);
                }
                if (cfg.pack_reclaim)
                    field(prefix + "ring_packed_pages_saved", peer.packed_pages_saved);
                if (cfg.pack_reclaim_records) {
                    field(prefix + "ring_repack_splits", peer.repack_splits);
                    field(prefix + "ring_repack_shrunk_pages", peer.repack_shrunk_pages);
                }
                if (cfg.pack_reclaim_set)
                    field(prefix + "ring_packed_sets", peer.packed_sets);
                if (cfg.pack_reclaim_window) {
                    field(prefix + "ring_repacked_windows", peer.repacked_windows);
                    field(prefix + "ring_window_pages_saved", peer.window_pages_saved);
                }
                if (cfg.reclaim_headroom) {
                    field(prefix + "ring_trigger_pages", peer.ring_trigger_pages);
                    field(prefix + "ring_indexed_pages", peer.ring_indexed_pages);
                }
                if (cfg.trim_prefix) {
                    field(prefix + "ring_trim_commits", peer.trim_commits);
                    field(prefix + "ring_trim_extents", peer.trim_extents);
                    field(prefix + "ring_trim_pages", peer.trim_pages);
                }
                if (cfg.async_reclaim || cfg.allow_shard_checkpoints || cfg.trim_prefix) {
                    field(prefix + "ring_cleanup_pending", peer.ring_cleanup_pending);
                    field(prefix + "ring_data_pages", peer.ring_data_pages);
                    field(prefix + "ring_retired_pages", peer.retired_pages);
                    field(prefix + "ring_min_free_pages", peer.min_free_pages);
                    field(prefix + "ring_relocated_pages", sample.relocated_pages);
                    field(prefix + "ring_wraps", peer.ring_wraps);
                    field(prefix + "commit_generations", sample.epoch);
                    field(prefix + "pages_written", sample.writes);
                }
                if (cfg.async_reclaim) {
                    field(prefix + "ring_extra_slices", peer.extra_slices);
                    field(prefix + "ring_early_slices", peer.early_slices);
                    field(prefix + "ring_scaled_slices", peer.scaled_slices);
                    field(prefix + "ring_limit_hits", peer.limit_hits);
                    field(prefix + "ring_extra_runs", peer.extra_runs);
                    field(prefix + "ring_extra_ns", peer.extra_ns);
                    field(prefix + "ring_extra_max_ns", peer.extra_max_ns);
                    field(prefix + "ring_extra_ge_250us", peer.extra_ge_250us);
                    field(prefix + "ring_async_commits", sample.reclaim_commits);
                    if (cfg.join_reclaim_set) {
                        field(prefix + "reclaim_sets", peer.reclaim_sets);
                        field(prefix + "reclaim_set_probes", peer.reclaim_set_probes);
                    }
                    if (cfg.yield_reclaim)
                        field(prefix + "ring_reclaim_yields", peer.reclaim_yields);
                    if (cfg.wide_reclaim)
                        field(prefix + "ring_wide_commits", peer.wide_commits);
                    if (cfg.reclaim_by_page) {
                        field(prefix + "ring_page_extended_commits", peer.page_extended_commits);
                        field(prefix + "ring_page_extra_extents", peer.page_extra_extents);
                    }
                    field(prefix + "ring_async_extents", peer.reclaim_extents);
                    field(prefix + "ring_async_reads", peer.reclaim_reads);
                    field(prefix + "ring_reclaim_read_pages", peer.reclaim_read_pages);
                    field(prefix + "ring_reclaim_reused_pages", peer.reclaim_reused_pages);
                    field(prefix + "ring_async_reads_saved", peer.reclaim_reads_saved);
                    field(prefix + "ring_async_writes", peer.reclaim_writes);
#ifdef TOWER_CLEANER_SLOTS
                    if (cfg.cleaner_group) {
                        field(prefix + "cleaner_deferred", peer.cleaner_deferred);
                        field(prefix + "cleaner_elapsed", peer.cleaner_elapsed);
                        field(prefix + "cleaner_urgent", peer.cleaner_urgent);
                    }
#endif
                    if (cfg.pace_reclaim || cfg.reclaim_duty_pct) {
                        field(prefix + "ring_reclaim_growth", peer.reclaim_growth);
                        field(prefix + "ring_reclaim_timer", peer.reclaim_timer);
                        field(prefix + "ring_reclaim_pressure", peer.reclaim_pressure);
                    }
                    if (cfg.reclaim_feedback) {
                        field(prefix + "ring_reclaim_extended", peer.reclaim_extended);
                        field(prefix + "ring_reclaim_shortened", peer.reclaim_shortened);
                    }
                    if (cfg.reclaim_read_duty_pct) {
                        field(prefix + "ring_reclaim_read_pauses", peer.reclaim_read_pauses);
                        field(prefix + "ring_reclaim_read_pause_ns", peer.reclaim_read_pause_ns);
                    }
                    field(prefix + "ring_gets_completed", peer.completed_during_reclaim);
                    field(prefix + "ring_inline_gets", peer.inline_gets);
                    if (resume_during_probe(cfg.resume_gets)) {
                        field(prefix + "ring_queued_probe_gets", peer.queued_probe_gets);
                        field(prefix + "ring_queued_probe_reads", peer.queued_probe_reads);
                    }
                    if (cfg.resume_gets == ResumeGets::probe_scan) {
                        field(prefix + "ring_probe_scan_gets", peer.probe_scan_gets);
                        field(prefix + "ring_probe_scan_checks", peer.probe_scan_checks);
                    }
                    if (cfg.resume_gets == ResumeGets::maintenance) {
                        field(prefix + "ring_maintenance_gets", peer.maintenance_gets);
                        field(prefix + "ring_maintenance_checks", peer.maintenance_checks);
                    }
                    if (cfg.resume_gets >= ResumeGets::independent) {
                        field(prefix + "ring_independent_gets", peer.independent_gets);
                        field(prefix + "ring_independent_checks", peer.independent_checks);
                    }
                    if (cfg.resume_gets >= ResumeGets::queued)
                        field(prefix + "ring_queued_commit_gets", peer.queued_commit_gets);
                    if (cfg.resume_gets >= ResumeGets::commit)
                        field(prefix + "ring_before_clean_gets", peer.before_clean_gets);
                    if (cfg.resume_gets != ResumeGets::off)
                        field(prefix + "ring_resumed_gets", peer.resumed_gets);
                    if (cfg.pace_groups)
                        field(prefix + "ring_paced_groups", peer.paced_groups);
                }
                field(prefix + "async_gets", peer.submitted);
                if (cfg.sector_gets) {
                    field(prefix + "get_sector_bytes", peer.get_sector_bytes);
                    field(prefix + "trimmed_gets", peer.trimmed_gets);
                    field(prefix + "get_bytes_saved", peer.get_bytes_saved);
                }
                if (cfg.poll_gets_before_service) {
                    field(prefix + "extra_get_polls", peer.extra_get_polls);
                    field(prefix + "useful_get_polls", peer.useful_get_polls);
                    field(prefix + "extra_get_completions", peer.extra_get_completions);
                }
                if (cfg.share_gets) {
                    field(prefix + "shared_gets", peer.shared_gets);
                    field(prefix + "shared_get_pages", peer.shared_get_pages);
                }
                if (cfg.cache_mib) {
                    field(prefix + "cached_gets", peer.cached_gets);
                    field(prefix + "unplanned_gets", peer.unplanned_gets);
                    field(prefix + "cached_expiry_sources", peer.cached_expiry_sources);
                }
                field(prefix + "joined_sets", sample.joined_sets);
                if (cfg.group_sets > 1) {
                    field(prefix + "group_extents", peer.group_extents);
                    field(prefix + "group_commands", peer.group_commands);
                }
                if (cfg.async_mget) {
                    field(prefix + "mgets", peer.mgets);
                    field(prefix + "mget_paired", peer.mget_paired);
                    field(prefix + "mget_reads", peer.mget_reads);
                    field(prefix + "mget_read_bytes", peer.mget_read_bytes);
                    field(prefix + "mget_trimmed_reads", peer.mget_trimmed_reads);
                    field(prefix + "mget_bytes_saved", peer.mget_bytes_saved);
                    field(prefix + "mget_shared", peer.mget_shared);
                    field(prefix + "mget_collisions", peer.mget_collisions);
                    field(prefix + "gets_during_mget", peer.mget_gets);
                }
                if (cfg.group_probes) {
                    field(prefix + "group_probe_reads", peer.group_probe_reads);
                    field(prefix + "group_probe_cached", peer.group_probe_cached);
                    field(prefix + "group_probe_joins", peer.group_probe_joins);
                    if (cfg.defer_follower_probes)
                        field(prefix + "deferred_follower_probes", peer.deferred_follower_probes);
                }
                if (cfg.publish_during_gets) {
                    field(prefix + "overlap_publications", peer.overlap_publications);
                    field(prefix + "overlap_readers", peer.overlap_readers);
                    field(prefix + "overlap_unchecked", peer.overlap_unchecked);
                    field(prefix + "overlap_checked_prefix", peer.overlap_checked_prefix);
                    field(prefix + "overlap_conflicts", peer.overlap_conflicts);
                }
                if (cfg.reclaim_probes) {
                    field(prefix + "reclaim_probe_reads", peer.reclaim_probe_reads);
                    field(prefix + "reclaim_probe_ready", peer.reclaim_probe_ready);
                }
                if (cfg.early_probes) {
                    field(prefix + "early_probe_reads", peer.early_probe_reads);
                    field(prefix + "early_probe_cached", peer.early_probe_cached);
                }
                if (cfg.overwrite_cache_mib)
                    field(prefix + "overwrite_hits", peer.overwrite_hits);
                field(prefix + "probe_reads", peer.probes);
                field(prefix + "ttl_probe_reads", peer.ttl_probes);
                field(prefix + "gets_during_probe", peer.concurrent_gets);
                field(prefix + "async_commits", sample.commits);
                field(prefix + "publishing", peer.publishing);
                field(prefix + "inflight", peer.inflight);
                field(prefix + "forwarded", sample.forwarded);
                if (cfg.trace_pass != ReplyPass::disabled) {
                    auto t = peer.reply_log.sample();
                    field(prefix + "reply_turns", t.turns);
                    field(prefix + "reply_visits", t.visits);
                    field(prefix + "reply_checks", t.checks);
                    field(prefix + "reply_local", t.local);
                    field(prefix + "reply_remote", t.remote);
                    field(prefix + "reply_deferred", t.deferred);
                    field(prefix + "reply_sends", t.sends);
                    field(prefix + "reply_partial", t.partial);
                    field(prefix + "reply_failed", t.failed);
                    field(prefix + "reply_pass_ns", t.pass_ns);
                    field(prefix + "reply_ready_ns", t.ready_ns);
                    field(prefix + "reply_send_ns", t.send_ns);
                    field(prefix + "reply_max_ns", t.max_ns);
                    field(prefix + "reply_gap_ns", t.gap_ns);
                    field(prefix + "reply_slow", t.slow);
                    field(prefix + "reply_depth", t.depth);
                }
                if (cfg.early_replies) {
                    field(prefix + "early_local", peer.early_local);
                    field(prefix + "early_forwarded", peer.early_forwarded);
                    field(prefix + "early_partial", peer.early_partial);
                    field(prefix + "early_failed", peer.early_failed);
                }
                if (cfg.reuse_replies)
                    field(prefix + "reply_loans", peer.loans);
            }
        }
        for (size_t n = 0; n < worker_keys.size(); ++n)
            field("worker_" + std::to_string(n) + "_keys", worker_keys[n]);
        field("keys", keys);
        field("shards", cfg.shards);
        field("key_limit_per_shard", cfg.keys);
        if (device)
            field("pages_per_shard", device->blocks);
        field("native_mtls", !cfg.mtls_bind.empty());
#ifdef TOWER_SERVER_TLS
        if (admission)
            admission->report(field);
#ifdef __linux__
        if (handshakes)
            handshakes->report(field);
#endif
#endif
        field("reactor", cfg.reactor);
        if (cfg.nvme_stats) {
            field("nvme_stats", 1);
            if (cfg.nvme_poll_stats)
                field("nvme_poll_stats", 1);
            if (!group)
                device->progress_trace->stats->report("", ProgressTrace::now(), field);
        }
#ifdef TOWER_SEASTAR
        field("seastar", 1);
#endif
        field("read_depth", cfg.read_depth);
        if (reactor && cfg.file.empty()) {
            field("replay_depth", cfg.replay_depth);
            if (!group) {
                field("replay_ns", device->replay_stats.ns);
                field("replay_pages", device->replay_stats.pages);
                field("replay_windows", device->replay_stats.windows);
                field("replay_peak", device->replay_stats.peak);
            }
        }
        field("async_gets", reactor ? reactor->submitted : 0);
        field("sector_gets", cfg.sector_gets);
        if (cfg.sector_gets && !group) {
            field("get_sector_bytes", reactor->get_sector_bytes());
            field("trimmed_gets", reactor->trimmed_gets);
            field("get_bytes_saved", reactor->get_bytes_saved);
        }
        field("poll_gets_before_service", cfg.poll_gets_before_service);
        if (cfg.poll_gets_before_service && !group) {
            field("extra_get_polls", reactor->extra_get_polls);
            field("useful_get_polls", reactor->useful_get_polls);
            field("extra_get_completions", reactor->extra_get_completions);
        }
        field("share_gets", cfg.share_gets);
        if (cfg.share_gets && !group) {
            field("shared_gets", reactor->shared_gets);
            field("shared_get_pages", reactor->shared_get_pages);
        }
        if (reactor && cfg.cache_mib) {
            field("cached_gets", reactor->cached_gets);
            field("unplanned_gets", reactor->unplanned_gets);
            field("cached_expiry_sources", reactor->cached_expiry_sources);
        }
        field("async_read_peak", reactor ? reactor->peak : 0);
        field("async_read_full", reactor ? reactor->full : 0);
        field("poll_us", cfg.poll_us);
        field("profile_get", cfg.profile_get);
        field("overlap_reads", cfg.overlap);
        field("gets_during_commit", overlapped);
        field("async_writes", cfg.async_writes);
        field("descriptor_fua", cfg.descriptor_fua);
        field("async_probes", cfg.async_probes);
        field("async_mget", cfg.async_mget);
        if (cfg.async_mget && !group) {
            field("mgets", reactor->multi.commands);
            field("mget_paired", reactor->multi.paired);
            field("mget_reads", reactor->multi.reads);
            field("mget_read_bytes", reactor->multi.read_bytes);
            field("mget_trimmed_reads", reactor->multi.trimmed);
            field("mget_bytes_saved", reactor->multi.bytes_saved);
            field("mget_shared", reactor->multi.shared);
            field("mget_collisions", reactor->multi.collisions);
            field("gets_during_mget", reactor->multi.gets);
        }
        if (cfg.overwrite_cache_mib) {
            field("overwrite_cache_mib", cfg.overwrite_cache_mib);
            field("overwrite_cache_bytes", engine->overwrite_cache_bytes());
            if (!group)
                field("overwrite_hits", engine->overwrite_hits);
        }
        field("publish_during_gets", cfg.publish_during_gets);
        if (cfg.publish_during_gets && !group) {
            field("overlap_publications", reactor->overlap_publications);
            field("overlap_readers", reactor->overlap_readers);
            field("overlap_unchecked", reactor->overlap_unchecked);
            field("overlap_checked_prefix", reactor->overlap_checked_prefix);
            field("overlap_conflicts", reactor->overlap_conflicts);
        }
        field("join_reclaim_set", cfg.join_reclaim_set);
        if (cfg.join_reclaim_set && !group) {
            field("reclaim_sets", reactor->reclaim_sets);
            field("reclaim_set_probes", reactor->reclaim_set_probes);
        }
        field("reclaim_probes", cfg.reclaim_probes);
        if (cfg.reclaim_probes && !group) {
            field("reclaim_probe_reads", reactor->reclaim_probe_reads);
            field("reclaim_probe_ready", reactor->reclaim_probe_ready);
        }
        field("early_probes", cfg.early_probes);
        if (cfg.early_probes && !group) {
            field("early_probe_reads", reactor->early_probe_reads);
            field("early_probe_cached", reactor->early_probe_cached);
        }
        field("group_probes", cfg.group_probes);
        field("defer_follower_probes", cfg.defer_follower_probes);
        if (cfg.defer_follower_probes && !group)
            field("deferred_follower_probes", reactor->deferred_follower_probes);
        if (cfg.group_probes && !group) {
            field("group_probe_reads", reactor->group_probe_reads);
            field("group_probe_cached", reactor->group_probe_cached);
            field("group_probe_joins", reactor->group_probe_joins);
        }
        field("async_ttl_sets", cfg.ttl_probes || cfg.ttl_reclaim);
        field("ttl_probes", cfg.ttl_probes);
        field("ttl_reclaim", cfg.ttl_reclaim);
        field("probe_reads", reactor ? reactor->probe_reads : 0);
        field("ttl_probe_reads", reactor ? reactor->ttl_probe_reads : 0);
        field("gets_during_probe", reactor ? reactor->gets_during_probe : 0);
        field("yield_reads", cfg.yield_reads);
        field("work_budgets", cfg.work_budgets);
        field("expiry_budget", cfg.expiry_budget);
        field("async_expiry", cfg.async_expiry);
        field("reactor_read_budget_stops", reactor ? reactor->read_budget_stops : 0);
        field("reactor_group_budget_stops", reactor ? reactor->group_budget_stops : 0);
        field("reserve_checkpoint", cfg.reserve_checkpoint);
        field("checkpoint_step_pct", cfg.checkpoint_step_pct);
        field("async_checkpoint", cfg.async_checkpoint);
        field("async_appends", cfg.async_appends);
        field("async_reclaim", cfg.async_reclaim);
        field("coalesce_reclaim", cfg.coalesce_reclaim);
        field("coalesce_reclaim_reads", cfg.coalesce_reclaim_reads);
        field("resume_gets", cfg.resume_gets != ResumeGets::off);
        field("commit_gets", cfg.resume_gets >= ResumeGets::commit);
        field("queued_commit_gets", cfg.resume_gets >= ResumeGets::queued);
        field("queued_probe_gets", resume_during_probe(cfg.resume_gets));
        if (!group && resume_during_probe(cfg.resume_gets)) {
            field("ring_queued_probe_gets", reactor->queued_probe_gets);
            field("ring_queued_probe_reads", reactor->queued_probe_reads);
        }
        field("probe_scan", cfg.resume_gets == ResumeGets::probe_scan);
        if (!group && cfg.resume_gets == ResumeGets::probe_scan) {
            field("ring_probe_scan_gets", reactor->probe_scan_gets);
            field("ring_probe_scan_checks", reactor->probe_scan_checks);
        }
        field("independent_gets", cfg.resume_gets >= ResumeGets::independent);
        field("maintenance_gets", cfg.resume_gets == ResumeGets::maintenance);
        if (!group && cfg.resume_gets == ResumeGets::maintenance) {
            field("ring_maintenance_gets", reactor->maintenance_gets);
            field("ring_maintenance_checks", reactor->maintenance_checks);
        }
        if (!group && cfg.resume_gets >= ResumeGets::independent) {
            field("ring_independent_gets", reactor->independent_gets);
            field("ring_independent_checks", reactor->independent_checks);
        }
        if (!group && cfg.resume_gets >= ResumeGets::queued)
            field("ring_queued_commit_gets", reactor->queued_commit_gets);
        if (!group && cfg.resume_gets >= ResumeGets::commit)
            field("ring_before_clean_gets", reactor->before_clean_gets);
        if (!group && cfg.resume_gets != ResumeGets::off)
            field("ring_resumed_gets", reactor->resumed_gets);
        field("scale_reclaim", cfg.scale_reclaim);
        field("reclaim_pause_us", cfg.reclaim_pause_us);
        field("reclaim_idle_ms", cfg.reclaim_idle_ms);
        field("reclaim_read_duty_pct", cfg.reclaim_read_duty_pct);
        field("reclaim_duty_pct", cfg.reclaim_duty_pct);
#ifdef TOWER_CLEANER_SLOTS
        if (cfg.cleaner_group)
            field("scratch_cleaner_delay_us", cfg.cleaner_group->delay.count());
#endif
        field("allow_shard_checkpoints", cfg.allow_shard_checkpoints);
        field("pace_reclaim", cfg.pace_reclaim);
        field("reclaim_feedback", cfg.reclaim_feedback);
        field("reclaim_headroom", cfg.reclaim_headroom);
        if (cfg.trim_prefix) {
            field("trim_prefix", 1);
            field("prefix_bytes_per_shard", engine->prefix_bytes());
            if (!group) {
                field("ring_trim_commits", engine->ring_stats.trim_commits);
                field("ring_trim_extents", engine->ring_stats.trim_extents);
                field("ring_trim_pages", engine->ring_stats.trim_pages);
            }
        }
        if (cfg.reclaim_headroom && !group) {
            field("ring_trigger_pages", engine->cleaning_trigger());
            field("ring_indexed_pages", engine->indexed_pages());
        }
        field("wide_reclaim", cfg.wide_reclaim);
        field("reclaim_by_page", cfg.reclaim_by_page);
        field("reuse_reclaim_reads", cfg.reuse_reclaim_reads);
        field("yield_reclaim", cfg.yield_reclaim);
        field("pack_reclaim", cfg.pack_reclaim);
        field("pack_reclaim_records", cfg.pack_reclaim_records);
        field("pack_reclaim_window", cfg.pack_reclaim_window);
        field("pack_reclaim_set", cfg.pack_reclaim_set);
        field("pack_appends", cfg.pack_appends);
        field("pace_groups", cfg.pace_groups);
        if (!group && cfg.pace_groups)
            field("ring_paced_groups", reactor->paced_groups);
        field("trace_reclaim_cpu", cfg.trace_reclaim_cpu);
        field("ring", cfg.format == Engine::Format::ring);
        if (cfg.format == Engine::Format::ring) {
            field("compact_index", cfg.ring_index == Engine::RingIndex::compact);
            field("dense_index", cfg.ring_index == Engine::RingIndex::dense);
            if (cfg.ring_index == Engine::RingIndex::word) {
                field("word_index", 1);
                field("index_aligned_tag_bits", 16);
            }
            field("index_tag_bits", engine->index_tag_bits());
            field("index_bytes_per_shard", engine->index_bytes());
        }
        if (cfg.format == Engine::Format::ring)
            field("ring_start_pct", cfg.ring_start_pct ? cfg.ring_start_pct : 75);
        field("append_batches", reactor ? reactor->append_batches : 0);
        field("append_extents", reactor ? reactor->append_extents : 0);
        field("append_peak", reactor ? reactor->append_peak : 0);
        field("gets_during_append", reactor ? reactor->gets_during_append : 0);
        field("defer_mirrors", cfg.defer_mirrors);
        field("skip_empty", cfg.skip_empty);
        field("checkpoint_reads", reactor ? reactor->copy_reads : 0);
        field("checkpoint_read_peak", reactor ? reactor->copy_peak : 0);
        field("checkpoint_read_pending", reactor ? reactor->copy_inflight() : 0);
        field("checkpoint_changed_slots", reactor ? reactor->copy_changed : 0);
        field("checkpoint_read_yields", reactor ? reactor->copy_yields : 0);
        field("reactor_read_yields", reactor ? reactor->read_yields : 0);
        field("reactor_maintenance_yields", reactor ? reactor->maintenance_yields : 0);
        field("group_sets", cfg.group_sets);
        field("coalesce_sets", cfg.coalesce_sets);
        field("coalesce_mset", cfg.coalesce_mset);
        if (cfg.async_writes && !group) {
            field("mset_commits", reactor->mset_commits);
            field("mset_extents", reactor->mset_extents);
            field("mset_pages", reactor->mset_pages);
            field("mset_commands", reactor->mset_commands);
        }
        field("group_extents", reactor ? reactor->group_extents : 0);
        field("group_commands", reactor ? reactor->group_commands : 0);
        field("shared_commits", reactor ? reactor->shared_commits : 0);
        field("joined_sets", reactor ? reactor->joined_sets : 0);
        field("largest_shared_commit", reactor ? reactor->largest_group : 0);
        field("async_commits", reactor ? reactor->commits : 0);
        field("async_data_writes", reactor ? reactor->data_writes : 0);
        field("async_data_pages", reactor ? reactor->data_pages : 0);
        field("reactor_gets_completed_during_data", reactor ? reactor->completed_during_data : 0);
        field("reactor_gets_completed_during_commit",
              reactor ? reactor->completed_during_commit : 0);
        field("commit_queue_stops", deferred);
        field("reactor_commands_deferred", reactor ? reactor->queued : 0);
        field("reactor_queue_depth", reactor ? reactor->waiting() : 0);
        field("reactor_queue_peak", reactor ? reactor->queue_peak : 0);
        field("hardware_crc32c", crc32c::available());
        field("cache_mib", cfg.cache_mib * cfg.shards);
        field("ring_cache", cfg.ring_cache);
        if (cfg.protect_cache)
            field("protect_cache", 1);
        field("cache_page_hits", hits);
        field("cache_page_misses", misses);
        field("pages_read", r);
        field("pages_written", w);
        field("periodic_flush_ms", cfg.mode == "periodic" ? cfg.flush_ms : 0);
        field("commit_generations", c);
        field("checkpoints", g);
        if (device && device->slice) {
            const auto members = device->member_count();
            const auto reserved = device->rotated() ? SetDevice::slots * cfg.shards : 0;
            field("nvme_namespace_pages", (device->slice->pages + reserved) / members);
            if (reserved)
                field("nvme_rotated_pages_per_owner", SetDevice::slots);
            if (members > 1) {
                field("nvme_set_members", members);
                field("nvme_set_pages", device->slice->pages + reserved);
                field("nvme_member", owner / (cfg.shards / members));
            }
            field("nvme_shard_pages", device->blocks);
#ifdef TOWER_SCRATCH
            field("scratch_slot", scratch::region.slot);
            if (scratch::region.rotation)
                field("scratch_descriptor_pages", scratch::region.rotation);
            field("scratch_device_pages", scratch::region.total);
            field("scratch_pcie", !cfg.pci.empty());
#endif
        }
        if (reactor && !group) {
            field("reactor_expired", engine->expired);
            if (cfg.expiry_budget)
                field("reactor_expiry_interleaves", reactor->expiry_interleaves);
            if (cfg.async_expiry) {
                field("reactor_expiry_reads", reactor->expiry_reads);
                field("reactor_expiry_commits", reactor->expiry_commits);
                field("reactor_gets_during_expiry_reads", reactor->gets_during_expiry_reads);
                field("reactor_gets_during_expiry_commit", reactor->gets_during_expiry_commit);
            }
            auto& stats = engine->checkpoints;
            if (cfg.format == Engine::Format::ring) {
                auto& log = engine->ring_stats;
                field("ring_deleted_slots", engine->deleted_slots());
                field("ring_async_commits", reactor->reclaim_commits);
                field("ring_async_extents", reactor->reclaim_extents);
                if (cfg.yield_reclaim)
                    field("ring_reclaim_yields", reactor->reclaim_yields);
                if (cfg.wide_reclaim)
                    field("ring_wide_commits", reactor->wide_commits);
                if (cfg.reclaim_by_page) {
                    field("ring_page_extended_commits", reactor->page_extended_commits);
                    field("ring_page_extra_extents", reactor->page_extra_extents);
                }
                field("ring_async_reads", reactor->copy_reads);
                field("ring_reclaim_read_pages", reactor->reclaim_read_pages);
                field("ring_reclaim_reused_pages", reactor->reclaim_reused_pages);
                field("ring_async_reads_saved", reactor->reclaim_reads_saved);
                field("ring_async_writes", reactor->reclaim_writes);
                if (cfg.pace_reclaim || cfg.reclaim_duty_pct) {
                    field("ring_reclaim_growth", reactor->reclaim_growth_slices);
                    field("ring_reclaim_timer", reactor->reclaim_timer_slices);
                    field("ring_reclaim_pressure", reactor->reclaim_pressure_slices);
                }
                if (cfg.reclaim_feedback) {
                    field("ring_reclaim_extended", reactor->feedback->extended);
                    field("ring_reclaim_shortened", reactor->feedback->shortened);
                }
                if (cfg.reclaim_read_duty_pct) {
                    field("ring_reclaim_read_pauses", reactor->reclaim_read_pauses);
                    field("ring_reclaim_read_pause_ns", reactor->reclaim_read_pause_ns);
                }
                field("ring_extra_slices", reactor->reclaim_extra_slices);
                field("ring_early_limit", Reactor::early_limit);
                field("ring_early_slices", reactor->reclaim_early_slices);
                field("ring_scaled_slices", reactor->reclaim_scaled_slices);
                field("ring_limit_hits", reactor->reclaim_limit_hits);
                field("ring_extra_runs", reactor->extra_runs);
                field("ring_extra_ns", reactor->extra_ns);
                field("ring_extra_max_ns", reactor->extra_max_ns);
                field("ring_extra_ge_250us", reactor->extra_ge_250us);
                field("ring_gets_during_reclaim", reactor->gets_during_reclaim);
                field("ring_gets_completed", reactor->completed_during_reclaim);
                field("ring_inline_gets", reactor->reclaim_inline_gets);
                field("ring_extents", engine->ring_extents());
                field("ring_scanned_extents", log.scanned);
                field("ring_relocated_pages", log.relocated);
                if (cfg.pack_reclaim)
                    field("ring_packed_pages_saved", log.packed_pages_saved);
                if (cfg.pack_reclaim_records) {
                    field("ring_repack_splits", log.repack_splits);
                    field("ring_repack_shrunk_pages", log.repack_shrunk_pages);
                }
                if (cfg.pack_reclaim_set)
                    field("ring_packed_sets", log.packed_sets);
                if (cfg.pack_reclaim_window) {
                    field("ring_repacked_windows", log.repacked_windows);
                    field("ring_window_pages_saved", log.window_pages_saved);
                }
                field("ring_wraps", log.wraps);
                field("ring_skipped_pages", log.skipped_pages);
                field("ring_released_padding", log.released_padding);
                field("ring_gap_pages", engine->gap_pages());
            }
            field("checkpoint_bank_pages", engine->bank_pages());
            field("checkpoint_active_pages", engine->pages());
            field("checkpoint_skipped_slots", stats.skipped);
            field("checkpoint_copied_records", stats.copied);
            field("checkpoint_mirrored_records", stats.mirrored);
            field("checkpoint_deferred_records", stats.deferred);
            field("checkpoint_shadow_pages", stats.shadow_pages);
            field("checkpoint_aborts", stats.aborted);
            field("checkpoint_retired_pages", stats.retired_pages);
            field("checkpoint_published_pages", stats.published_pages);
            field("checkpoint_min_free_pages", stats.min_free_pages);
        }
        field("logical_bytes", l);
        if (profile) {
            profile->report(field);
            if (reactor)
                reactor->timing.report(field);
        }
        return bulk(s);
    }
