/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <array>
#include <concepts>
#include <memory>
#include <numeric>
#include <optional>
#include <ranges>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/queue.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/bool_class.hh>
#include <seastar/util/noncopyable_function.hh>

#include "replica/logstor/column_mapping_registry.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/compaction_manager_impl.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/ondisk.hh"
#include "replica/logstor/table_catalog.hh"
#include "replica/logstor/segment_file.hh"
#include "replica/logstor/segment_scanner.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/record_stream.hh"
#include "replica/logstor/segment_pool.hh"
#include "replica/logstor/segment_ref.hh"
#include "replica/logstor/segment_stats.hh"
#include "replica/logstor/segment_types.hh"
#include "replica/logstor/types.hh"
#include "replica/logstor/write_buffer.hh"
#include "utils/chunked_vector.hh"
#include "utils/phased_barrier.hh"
#include "utils/small_vector.hh"

// An internal header of the segment manager. It holds segment_manager_impl, to which the public
// segment_manager of segment_manager.hh forwards its calls, so that more than one source file can
// define the members of the class. Only the source files of the segment manager include this
// header.

namespace replica::logstor {

struct separator_task {
    std::vector<separator_record> records;
    // Where the chunk holding the records was written, which is what the records' own locations are
    // relative to.
    segment_position chunk_position{};
    segment_keep_guard keep_guard;
    segment_sequence seq_num{};
    utils::phased_barrier::operation write_op;
};

// The largest read buffer of a segment scan. It is the largest segment size today
// (segment_descriptor_hist_options), so a scan reads a segment in one buffer.
inline constexpr size_t max_scan_buffer_size = 128 * 1024;

class segment_manager_impl {

    class recovery;

    struct stats {
        std::array<uint64_t, write_source_count> bytes_written{0};
        std::array<uint64_t, write_source_count> data_bytes_written{0};
        uint64_t write_failures{0};
        uint64_t bytes_read{0};
        uint64_t data_bytes_read{0};
        uint64_t bytes_freed{0};
        uint64_t segments_allocated{0};
        uint64_t segments_freed{0};
        uint64_t compaction_bytes_written{0};
        uint64_t compaction_data_bytes_written{0};
        uint64_t separator_bytes_written{0};
        uint64_t separator_data_bytes_written{0};
        uint64_t live_record_bytes{0};
        uint64_t live_padded_record_bytes{0};
        uint64_t live_record_count{0};
        uint64_t separator_task_failures{0};
        uint64_t kept_segments{0};
    };

    segment_geometry _geometry;
    file_manager _file_mgr;
    compaction_manager_impl _compaction_mgr;

    segment_manager_config _cfg;
    table_catalog& _catalog;

    stats _stats;
    record_stream_stats _stream_stats;
    // The statistics of the segments that the groups of this shard own, with their distribution by
    // utilization. Each segment_set of the shard adds its changes to them, see segment_set.
    shard_segment_totals _segment_stats;
    seastar::metrics::metric_groups _metrics;

    static constexpr size_t segment_pool_capacity = 128;

    // One descriptor per segment on disk, so its size is at least actual_max_segments(). Recovery
    // grows it to the segments that it finds, and keeps the descriptors of the files that it
    // retires, which are not used again.
    std::vector<segment_descriptor> _segment_descs;

    // Opens the segments of this shard for the segment allocator.
    class allocator_opener final : public segment_allocator::segment_opener {
        segment_manager_impl& _sm;
    public:
        explicit allocator_opener(segment_manager_impl& sm) noexcept : _sm(sm) {}
        bool is_ready(log_segment_id segment_id) override { return _sm.is_segment_ready(segment_id); }
        future<seg_ptr> open(log_segment_id segment_id) override { return _sm.open_segment(segment_id); }
    };
    allocator_opener _allocator_opener{*this};
    segment_allocator _allocator;

    seg_ptr _active_segment;
    segment_pool _segment_pool;
    std::optional<shared_future<>> _switch_segment_fut;
    segment_sequence _next_segment_seq{1};

    seastar::gate _async_gate;

    // The used segments that recovery could not give whole to a compaction group. start()
    // separates them, because a separator flush needs the segment pool, which start() fills.
    std::vector<log_segment_id> _segments_to_separate;

    // The stage of the segment manager. do_recovery() must run once on a new segment manager, and
    // start() must run once after the recovery succeeded. A recovery that fails leaves the stage at
    // created.
    enum class lifecycle { created, recovered, started };
    lifecycle _lifecycle{lifecycle::created};

    // Fails with an internal error when the segment manager is not at the expected stage.
    void check_lifecycle(lifecycle expected, std::string_view call) const;

    // The registry is declared ahead of the buffer pools, because their buffers and writers point
    // into it.
    column_mapping_registry _column_mappings;

    write_buffer_pool _compaction_buffer_pool;
    write_buffer_pool _separator_buffer_pool;
    abort_source _separator_buffer_abort;
    write_buffer_pool _stream_buffer_pool;
    utils::observer<unsigned> _max_record_stream_sinks_observer;

    // Returns the number of buffers that `max_sinks` record stream sinks hold. The pool has the
    // buffers of one sink at least, so that a limit of 0 does not stop all the streams.
    static size_t stream_buffer_capacity(unsigned max_sinks) noexcept {
        return record_stream_sink_buffers * std::max<size_t>(max_sinks, 1);
    }
    bool _stopping{false};

    static constexpr size_t separator_queue_depth = 16;

    seastar::queue<separator_task> _separator_task_queue;
    seastar::semaphore _separator_enqueue_sem{1};
    future<> _separator_fiber{make_ready_future<>()};

    utils::phased_barrier _writes_phaser{"logstor_sm_writes"};

public:
    static constexpr size_t block_alignment = ondisk::block_alignment;

    segment_manager_impl(segment_manager_config, table_catalog&);

    segment_manager_impl(const segment_manager_impl&) = delete;
    segment_manager_impl& operator=(const segment_manager_impl&) = delete;

    future<recovery_summary> do_recovery();

    future<> start();
    future<> stop();

    future<> write(mixed_write_buffer&);

    // Writes the records of `wb` to a new full segment, completes the writes of `wb`, so that the
    // index points at the records in the segment, and adds the segment to `cg`.
    // If it fails, the writes of `wb` are not complete, `wb` keeps its records, and the segment is
    // freed. The caller can then call it again or abort the writes of `wb`.
    // The first call finishes the chunk of `wb`, so `wb` takes no more records, also when the call
    // fails.
    future<> write_full_segment(full_write_buffer&, logstor_group&, write_source, abort_source* = nullptr);

    future<log_record> read(record_location) noexcept;

    column_mapping_registry& column_mappings() noexcept { return _column_mappings; }
    const column_mapping_registry& column_mappings() const noexcept { return _column_mappings; }

    void drop_table_state(table_id table) noexcept;

    // Returns the registry entry of the schema version of a record that is rewritten from its
    // bytes. A scan delivers a record only after the registry took the entry of its version, so a
    // missing entry is an internal error.
    const schema_mapping& mapping_for_rewrite(const record_header& header, record_location location) const {
        const auto* mapping = _column_mappings.find(header.table, header.schema_version);
        if (!mapping) [[unlikely]] {
            on_internal_error(logstor_logger, fmt::format("Record at {} of table {} has schema version {}, which has no column mapping for the table",
                    location, header.table, header.schema_version));
        }
        return *mapping;
    }

    void on_add_record(record_location) noexcept;
    void on_free_record(record_location) noexcept;
    void on_move_record(record_location from, record_location to) noexcept;

    using register_mappings = bool_class<class register_mappings_tag>;

    // Calls `fn` for each chunk of the segment, in order. With register_mappings::yes, the registry
    // takes the entries of the chunk's schema table before `fn` is called, so that the records of
    // the chunk can be rewritten. A scan that rewrites only records whose versions the registry
    // already has can use register_mappings::no.
    template <typename Func>
        requires std::same_as<std::invoke_result_t<Func&, const scanned_chunk&>, future<>>
    future<> for_each_chunk(log_segment_id segment_id, Func fn, register_mappings reg = register_mappings::yes) {
        const auto buffer_size = std::min<size_t>(_cfg.segment_size, max_scan_buffer_size);
        co_await with_segment_input_stream(segment_id, buffer_size, [&] (seastar::input_stream<char>& in) -> future<> {
            segment_scanner scanner(in, segment_id, _cfg.segment_size);
            while (auto* chunk = co_await scanner.next_chunk()) {
                if (reg) {
                    register_column_mappings(*chunk, segment_id);
                }
                co_await fn(*chunk);
            }
        });
    }

    // Adds the entries of the schema table of `chunk` to the registry.
    // Throws std::runtime_error if the registry rejects an entry. The chunk passed its CRC check, so
    // the cause is a writer bug or a corruption that the CRC does not detect, and the scan fails.
    void register_column_mappings(const scanned_chunk& chunk, log_segment_id segment_id) {
        for (const auto& e : chunk.schema_table()) {
            try {
                _column_mappings.add(e.table, e.schema_version, e.mapping);
            } catch (const std::runtime_error&) {
                std::throw_with_nested(std::runtime_error(fmt::format("The schema table of a chunk in {} is not valid", segment_id)));
            }
        }
    }

    // Calls `fn` for each chunk of the segments, in the order of the segment ids.
    template <std::ranges::input_range Segments, typename Func>
        requires std::same_as<std::ranges::range_value_t<Segments>, log_segment_id>
            && std::same_as<std::invoke_result_t<Func&, const scanned_chunk&>, future<>>
    future<> for_each_chunk(Segments&& segments, Func fn, register_mappings reg = register_mappings::yes) {
        std::vector<log_segment_id> sorted_segments(std::ranges::begin(segments), std::ranges::end(segments));
        std::ranges::sort(sorted_segments);

        for (auto segment_id : sorted_segments) {
            co_await for_each_chunk(segment_id, std::ref(fn), reg);
        }
    }

    // Calls `fn` for each record of the segment, or of the segments in the order of their ids. `fn`
    // is called for each record, also the ones it skips: for those, an `fn` that is not a coroutine
    // and returns a ready future does not allocate.
    template <typename Segments, typename Func>
        requires std::same_as<std::invoke_result_t<Func&, const chunk_record&>, future<>>
    future<> for_each_record(Segments&& segments, Func fn, register_mappings reg = register_mappings::yes) {
        co_await for_each_chunk(std::forward<Segments>(segments), [&fn] (const scanned_chunk& chunk) -> future<> {
            for (const auto& record : chunk.records()) {
                co_await fn(record);
            }
        }, reg);
    }

    struct recovery_stats {
        // The records of a tablet that is not on this shard, which are dropped.
        uint64_t dropped_records{0};
        // The full segments that fit no single compaction group of this shard. Their records are
        // separated one by one.
        uint64_t separated_segments{0};
    };

    using needs_separation = bool_class<class needs_separation_tag>;

    // Gives a full segment that holds a record of an index back to its compaction group.
    // `first_chunk` is the header of the first chunk of the segment, which the scan of the segment
    // returns. Returns needs_separation::yes when the records of the segment must be separated
    // instead: the segment is mixed, or it is full and fits no single group.
    needs_separation place_recovered_segment(log_segment_id, const ondisk::chunk_header& first_chunk, recovery_stats&);

    // Separates the records of the segments that recovery listed in `_segments_to_separate`.
    future<> separate_recovered_segments();

    // Writes the live records of the segment through the separator of the group of each record.
    future<> separate_segment_records(log_segment_id, recovery_stats&);

    using index_resolver = segment_manager::index_resolver;

    // Returns a resolver that gives the index of the table that a record belongs to, or nullptr
    // if the record does not belong to a table or compaction group of this shard.
    index_resolver make_index_resolver(recovery_stats& stats);

    // The schema versions that the schema tables of a segment list, each once.
    using segment_schema_versions = utils::small_vector<table_schema_version, 2>;
    // The segments that list each schema version.
    using segments_by_schema_version = std::unordered_map<table_schema_version, utils::chunked_vector<log_segment_id>>;

    struct rebuild_index_result {
        // The header of the first chunk of each scanned segment, by segment id. A segment with no
        // valid chunk has no header here.
        utils::chunked_vector<std::optional<ondisk::chunk_header>> first_chunk_headers;
        segment_sequence max_segment_seq{0};
        segments_by_schema_version schema_version_segments;
    };

    // Scans every segment below segment_count into the indexes the resolver names, the way
    // recovery does.
    future<rebuild_index_result> rebuild_index(uint64_t segment_count, const index_resolver&);

    struct index_segment_result {
        segment_schema_versions schema_versions;
    };

    // Decides between two records of one key with the same timestamp: returns true if the record at
    // `candidate` replaces the record at `stored` in the index.
    using tie_rule = noncopyable_function<bool(const index_entry& stored, const index_entry& candidate)>;

    // Scans one segment into the resolver's indexes. Of two records of one key, the record with the
    // higher timestamp wins, and `candidate_wins_tie` decides between two records with the same
    // timestamp.
    future<index_segment_result> index_segment_records(log_segment_id, const tie_rule& candidate_wins_tie, const index_resolver&);

    future<> rebuild_index_from_disk(index_resolver resolve);

    compaction_manager& get_compaction_manager() noexcept {
        return _compaction_mgr;
    }

    const compaction_manager& get_compaction_manager() const noexcept {
        return _compaction_mgr;
    }

    uint64_t get_segment_size() const noexcept {
        return _cfg.segment_size;
    }

    segment_sequence segment_seq(log_segment_id segment_id) const noexcept {
        return _segment_descs[segment_id.value].seq;
    }

    uint64_t live_padded_record_bytes() const noexcept {
        return _stats.live_padded_record_bytes;
    }

    uint64_t usable_capacity() const noexcept {
        const uint64_t segment_count = _geometry.segment_count();
        const uint64_t reserved = _segment_pool.reserve_for(write_source::normal);
        return std::saturating_sub(segment_count, reserved) * _cfg.segment_size;
    }

    double space_utilization() const noexcept {
        const uint64_t capacity = usable_capacity();
        return capacity ? double(_stats.live_padded_record_bytes) / double(capacity) : 0;
    }

    sstring get_segment_file_path(log_segment_id segment_id) const {
        return sstring(_file_mgr.file_path(_geometry.position_of(segment_id).file_id).native());
    }

    future<> discard_segments(logstor_group&);

    size_t get_memory_usage() const noexcept {
        return _segment_descs.capacity() * sizeof(segment_descriptor)
                + _compaction_buffer_pool.memory_usage()
                + _separator_buffer_pool.memory_usage()
                + _stream_buffer_pool.memory_usage();
    }

    uint64_t get_disk_usage() const noexcept {
        return _file_mgr.allocated_file_count() * _cfg.file_size;
    }

    uint64_t get_segment_bytes_in_use() const noexcept {
        return segments_in_use() * _cfg.segment_size;
    }

    uint64_t get_space_on_disk() const noexcept {
        return _cfg.sparse_files ? get_segment_bytes_in_use() : get_disk_usage();
    }

    shard_segment_totals& shard_segment_stats() noexcept {
        return _segment_stats;
    }

    const shard_segment_totals& shard_segment_stats() const noexcept {
        return _segment_stats;
    }

    future<owned_write_buffer> allocate_separator_buffer() {
        return _separator_buffer_pool.allocate(_separator_buffer_abort);
    }

    void update_group_count(size_t group_count) {
        _separator_buffer_pool.set_capacity(group_count + separator_flush_reserve);
    }

    future<> await_pending_writes() {
        return _writes_phaser.advance_and_await();
    }

    void begin_stop() noexcept {
        _stopping = true;
    }

    bool stopping() const noexcept {
        return _stopping;
    }

    future<utils::chunked_vector<log_segment_id>> segment_ids(logstor_group&);
    future<> read_chunks(log_segment_id, noncopyable_function<future<>(const scanned_chunk&)> fn);
    future<std::unique_ptr<record_stream_source>> make_record_stream_source(logstor_group& group);
    future<std::unique_ptr<record_stream_sink>> make_record_stream_sink(table_id, utils::phased_barrier::operation table_stream);

    uint64_t available_segment_count() const noexcept {
        return _segment_pool.available_segment_count();
    }

    // The segments on disk: the configured segments, and the segments in the files from an earlier,
    // larger configuration that recovery kept.
    uint64_t actual_max_segments() const noexcept {
        return std::max(_geometry.segment_count(), _file_mgr.allocated_file_count() * _geometry.segments_per_file());
    }

    // The segments holding records: the ones the compaction groups own, the one being written and
    // the ones a read still refers to. The rest of the segments are free for the next write.
    uint64_t segments_in_use() const noexcept {
        return actual_max_segments() - available_segment_count();
    }

    uint64_t available_segment_count(write_source src) const noexcept {
        return _segment_pool.available_segment_count(src);
    }

private:

    // Opens a segment for writes. The first segment of a file allocates the file.
    // The returned segment holds its first reference, so a segment that is dropped before a write
    // goes back to the free list.
    future<seg_ptr> open_segment(log_segment_id);
    // Returns true if the segment can be opened without a wait for the format of its file.
    bool is_segment_ready(log_segment_id);

    future<> request_segment_switch();
    future<> switch_active_segment();
    segment_sequence allocate_segment_seq() noexcept {
        return _next_segment_seq++;
    }
    future<> run_separator_fiber();

    // Makes one pass over the records that the task still has, and moves each of them to the
    // separator buffer of its compaction group. The writes to one group try a failed write again
    // with the policy of separator_retry, and they give up the records of the group that are left
    // when the table of the group stopped, the separator of the group closed, or logstor stops.
    // Clears `complete` if it gives up a record.
    // Fails only for a failure that no group owns, before the writes to the groups start. The caller
    // can then call it again.
    future<> write_task_records(separator_task&, bool& complete);

    // Returns the header of the first chunk of the segment, or nothing if the header is not valid.
    future<std::optional<ondisk::chunk_header>> read_first_chunk_header(log_segment_id);

    // Opens the segment with a read buffer of `buffer_size`, calls `fn` with the stream, and closes
    // the stream on every way out.
    template <typename Func>
        requires std::invocable<Func&, seastar::input_stream<char>&>
    futurize_t<std::invoke_result_t<Func&, seastar::input_stream<char>&>>
    with_segment_input_stream(log_segment_id segment_id, size_t buffer_size, Func fn);

    // Returns the ids of the segments of the group that `filter` accepts. The caller must keep
    // compaction of the group disabled, so that no segment leaves the group and the positions in
    // the segment set stay valid while the walk yields.
    template <std::predicate<const segment_descriptor&> Filter>
    future<utils::chunked_vector<log_segment_id>> collect_segment_ids(logstor_group&, Filter filter);
    // Returns the ids of all the segments of the group.
    // The caller must keep compaction of the group disabled, as for the form with a filter.
    future<utils::chunked_vector<log_segment_id>> collect_segment_ids(logstor_group&);
    // Returns `segment_ids` in the order of the buckets of the free space histogram, the bucket of
    // the least utilized segments first.
    future<utils::chunked_vector<log_segment_id>> order_least_utilized_first(utils::chunked_vector<log_segment_id> segment_ids);

    listed_segment make_listed_segment(log_segment_id segment_id) {
        const auto& desc = get_segment_descriptor(segment_id);
        return listed_segment{make_segment_ref(segment_id), segment_use(desc.seq, segment_id, desc.seq)};
    }

    segment_ref make_segment_ref(log_segment_id seg_id);

    future<seg_ptr> take_segment(write_source src, abort_source* as = nullptr);

    void free_segment(log_segment_id) noexcept;

    segment_descriptor& get_segment_descriptor(log_segment_id segment_id) noexcept {
        return _segment_descs[segment_id.value];
    }

    segment_descriptor& get_segment_descriptor(record_location loc) noexcept {
        return _segment_descs[loc.segment.value];
    }

    log_segment_id desc_to_segment_id(const segment_descriptor& desc) const noexcept {
        uint64_t index = &desc - &_segment_descs[0];
        return log_segment_id(index);
    }

    friend class segment_manager;
    friend class compaction_manager_impl;
    friend struct compaction_buffer;
    friend class compaction_input_releaser;
};

} // namespace replica::logstor
