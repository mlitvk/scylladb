/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/temporary_buffer.hh>
#include <limits>
#include <map>
#include <seastar/core/scheduling.hh>
#include "db/cache_tracker.hh"
#include "readers/mutation_reader.hh"
#include "readers/mutation_reader_fwd.hh"
#include "replica/logstor/compaction.hh"
#include "readers/mutation_source.hh"
#include "types.hh"
#include "index.hh"
#include "segment_manager.hh"
#include "write_buffer.hh"
#include "cache.hh"
#include "mutation/mutation.hh"
#include "dht/decorated_key.hh"
#include "utils/serialized_action.hh"
#include "utils/updateable_value.hh"

class frozen_mutation;

namespace replica {

namespace logstor {

extern seastar::logger logstor_logger;

struct logstor_config {
    segment_manager_config segment_manager_cfg;
    seastar::scheduling_group flush_sg;
    // The fraction of segment_manager::usable_capacity() that the live records may take. Above it,
    // a write that adds to the live records fails with critical_disk_utilization_exception. The
    // value must be in (0, 1], and 1 disables the check.
    utils::updateable_value<double> critical_disk_utilization_level{1.0};
};

// Thrown when the record found at the indexed location holds a different key than the one that was looked up.
// This can happen if the hashes of the keys collide, or on corruption.
class key_mismatch_error : public std::runtime_error {
public:
    struct cache_location {};
    using location_variant = std::variant<record_location, cache_location>;

    key_mismatch_error(const partition_key& expected, const partition_key& actual, const location_variant& location);
};

class logstor {

    struct stats {
        uint64_t write_failures{0};
        uint64_t writes_rejected_space{0};
        uint64_t writes_admitted_over_space_level{0};
    };

    segment_manager _segment_manager;
    write_buffer_ring _write_buffer;
    cache_tracker _cache_tracker;
    // The live record bytes that the space level allows. A write that adds to the live records fails
    // when its frame would take the live records and the pending frames above this limit.
    uint64_t _space_limit{std::numeric_limits<uint64_t>::max()};
    // The frame sizes of the writes that passed the space check and are not in the index yet, the
    // writes over the limit that add nothing to the live records included. The live record bytes
    // do not count these frames, so without them many writes in flight could pass the check
    // together and take the live records above the limit.
    uint64_t _pending_bytes{0};
    // Set when the shard rejects a write for space, and cleared when the live records are 1% of
    // the usable capacity under the limit, so that a shard at the limit logs one warning, not one
    // for each write.
    bool _over_space_level{false};
    utils::updateable_value<double> _space_level;
    utils::observer<double> _space_level_observer;
    seastar::metrics::metric_groups _metrics;
    stats _stats;
    seastar::gate _async_gate;
    serialized_action _flush_to_separator_action{[this] { return do_flush_to_separator(); }};

public:

    logstor(logstor_config, ::cache_tracker& shared_cache_tracker);

    logstor(const logstor&) = delete;
    logstor& operator=(const logstor&) = delete;

    // Call it once, before start(). The catalog must live until start() returns.
    future<recovery_summary> do_recovery(recovery_catalog&);

    // Starts the store. Call it once, after do_recovery() succeeded.
    future<> start();
    future<> stop();

    size_t get_memory_usage() const;

    segment_manager& get_segment_manager() noexcept;
    const segment_manager& get_segment_manager() const noexcept;

    compaction_manager& get_compaction_manager() noexcept;
    const compaction_manager& get_compaction_manager() const noexcept;

    // Makes the primary index of a table.
    // `with_cache_tracker` is true when the node has the cache. It does not change for the life of
    // the index.
    // `cache_enabled` is the caching option of the table. The table can change it later with
    // primary_index::set_cache_enabled().
    std::unique_ptr<primary_index> make_primary_index(bool with_cache_tracker, bool cache_enabled);

    // Waits until each write that was accepted before the call is in the separator buffer of its
    // group.
    future<> flush_to_separator();

    future<> write(const mutation&, write_target target, db::timeout_clock::time_point timeout) noexcept;

    // Writes a frozen mutation without unfreezing it. s must be the schema version that the
    // mutation was frozen with.
    future<> write(const frozen_mutation&, const schema& s, write_target target, db::timeout_clock::time_point timeout) noexcept;

    // Creates a mutation reader for a partition range.
    // The reader fails with key_mismatch_error if the record or the cached partition at the indexed
    // location holds a different key.
    mutation_reader make_reader(schema_ptr schema,
                                const primary_index& index,
                                reader_permit permit,
                                const dht::partition_range& pr,
                                const query::partition_slice& slice,
                                tracing::trace_state_ptr trace_state = nullptr,
                                streamed_mutation::forwarding fwd = streamed_mutation::forwarding::no,
                                mutation_reader::forwarding fwd_mr = mutation_reader::forwarding::no);

    // Debug introspection for SELECT * FROM MUTATION_FRAGMENTS(): returns one
    // mutation source per place the key's data currently lives in - the
    // in-memory logstor cache (if cached) and the log record - keyed by a name
    // identifying the source. Returns an empty map when the key is not in the
    // index. Neither source reads, populates or otherwise perturbs the cache.
    // The cached mutation is snapshotted here and charged to the given permit,
    // since the cache entry may be evicted before the source is read from.
    std::map<sstring, mutation_source> make_mutation_sources_for_dump(schema_ptr, const primary_index&, const dht::decorated_key&, reader_permit);

private:
    future<> do_flush_to_separator();

    future<> do_write(const schema&, dht::decorated_key, api::timestamp_type, record_value,
            write_target target, db::timeout_clock::time_point timeout);

    // Returns true when the index insert of a write of `frame_size` to `key` at `ts` would add to the
    // live record bytes: the write of a key that `index` does not have, or a write that replaces a
    // record with a smaller frame.
    // A write older than the record in the index adds nothing, because the index keeps the newer
    // record.
    static bool adds_live_record_bytes(const primary_index& index, const primary_index_key& key, api::timestamp_type ts, size_t frame_size);

    // Sets the space limit to `level` of the usable capacity.
    // Returns false and changes nothing when `level` is not in (0, 1].
    bool set_space_level(double level) noexcept;

    // Counts a write that the space level rejects, and logs a warning when the shard starts to
    // reject writes.
    void note_over_space_level() noexcept;

    // Logs that the shard accepts writes again when the live records are under the limit by 1% of
    // the usable capacity, so that a shard at the limit does not log for each write.
    // The caller must call it only when the shard rejected a write for space before.
    void check_under_space_level() noexcept;
};

} // namespace logstor
} // namespace replica
