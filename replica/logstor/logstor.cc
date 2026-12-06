/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/logstor.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/try_future.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/log.hh>
#include <seastar/core/future.hh>
#include <seastar/core/metrics.hh>
#include "keys/keys.hh"
#include "mutation/frozen_mutation.hh"
#include "replica/logstor/key_utils.hh"
#include "replica/logstor/record_merge.hh"
#include "replica/logstor/record_value.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/single_row_partition.hh"
#include "replica/logstor/types.hh"
#include "replica/exceptions.hh"
#include "utils/error_injection.hh"
#include "utils/managed_bytes.hh"
#include <chrono>
#include <random>
#include <stdexcept>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Warray-bounds"
#include <xxhash.h>
#pragma GCC diagnostic pop

namespace replica::logstor {

seastar::logger logstor_logger("logstor");

const uint64_t key_hash_seed = [] {
    std::random_device rd;
    return (uint64_t(rd()) << 32) | uint64_t(rd());
}();

key_hash compute_key_hash(managed_bytes_view key) {
    XXH128_hash_t digest;
    if (!key.is_linearized()) [[unlikely]] {
        XXH3_state_t state;
        XXH3_128bits_reset_withSeed(&state, key_hash_seed);
        for (bytes_view frag : fragment_range(key)) {
            XXH3_128bits_update(&state, frag.data(), frag.size());
        }
        digest = XXH3_128bits_digest(&state);
    } else {
        auto frag = key.current_fragment();
        digest = XXH3_128bits_withSeed(frag.data(), frag.size(), key_hash_seed);
    }
    return key_hash{.low64 = digest.low64, .high64 = digest.high64};
}

primary_index_key::primary_index_key(const dht::decorated_key& dk)
    : primary_index_key(dht::raw_token(dk.token()), compute_key_hash(dk.key())) {
}

// A head buffer of the write buffer ring waits for the sync period when the write rate of the shard
// adds at least 3 records to the buffer in one period. The cost of a chunk that does not depend on
// its size, which is one write request and the padding to a block, is then divided among about 4
// records, and that is most of the gain of a larger chunk for any record size.
// The wait stops below half of that number, so that a rate near 3 records in a period does not
// start and stop the wait at each buffer.
// The rate estimate has a time constant of 2 ms. A shorter time lets a few records that arrive
// together start the wait, and a longer time delays the wait in a burst of writes.
// A buffer with 16 KiB of record frames does not wait. The io queue charges a write request a fixed
// cost and a cost for its size, and on NVMe instance stores the two are equal at about 10 KB. So
// above 16 KiB the size is most of the cost of the chunk, and more records save little.
static constexpr sync_wait_rule write_buffer_sync_wait{
    .start_records = 3,
    .stop_records = 1.5,
    .rate_time_constant = std::chrono::milliseconds(2),
    .max_record_bytes = 16 * 1024,
};

// Checks the configuration of the write buffer ring and returns the configuration.
// Throws std::invalid_argument for a ring size below 2, because the ring size comes from the
// logstor_write_buffer_ring_size option.
static write_buffer_ring_config checked_write_buffer_ring_config(write_buffer_ring_config cfg) {
    if (cfg.ring_size < 2) {
        throw std::invalid_argument(fmt::format("logstor_write_buffer_ring_size must be at least 2, got {}", cfg.ring_size));
    }
    return cfg;
}

logstor::logstor(logstor_config config, ::cache_tracker& shared_cache_tracker, table_catalog& catalog)
    : _segment_manager(config.segment_manager_cfg, catalog)
    , _write_buffer(checked_write_buffer_ring_config(write_buffer_ring_config{
            .buffer_size = _segment_manager.get_segment_size(),
            .flush_sg = config.flush_sg,
            .ring_size = config.write_buffer_ring_size,
            .sync_period_in_us = std::move(config.write_buffer_sync_period_in_us),
            .sync_wait = write_buffer_sync_wait,
        }), [&sm = _segment_manager] (user_write_buffer& buf) { return sm.write(buf); })
    , _cache_tracker(shared_cache_tracker)
    , _admission(_segment_manager, std::move(config.critical_disk_utilization_level),
            config.available_memory, std::move(config.critical_memory_utilization_level)) {

    namespace sm = seastar::metrics;

    _metrics.add_group("logstor", {
        sm::make_gauge("queued_write_count", [this] { return _write_buffer.queued_write_count(); },
                       sm::description("Number of writes currently queued in the write buffer ring.")),
        sm::make_gauge("queued_write_bytes", [this] { return _write_buffer.queued_write_bytes(); },
                       sm::description("Bytes of the records that wait in the write buffer queue for room in a buffer.")),
        sm::make_counter("total_queued_writes", [this] { return _write_buffer.total_queued_writes(); },
                       sm::description("Counts the writes that waited in the write buffer queue for room in a buffer.")),
        sm::make_counter("write_failures", [this] { return _stats.write_failures; },
                       sm::description("Number of writes that failed to be persisted.")),
        sm::make_counter("writes_rejected_space", [this] { return _admission.writes_rejected_space(); },
                       sm::description("Counts the writes that the shard rejected because the live records would take more of the usable logstor store "
                               "than logstor_critical_disk_utilization_level allows. write_failures does not count them.")),
        sm::make_counter("writes_admitted_over_space_level", [this] { return _admission.writes_admitted_over_space_level(); },
                       sm::description("Counts the writes that the shard accepted over logstor_critical_disk_utilization_level, because they do not add "
                               "to the live records: deletes and overwrites of existing keys whose record is not larger than the old one.")),
        sm::make_counter("tied_writes", [this] { return _stats.tied_writes; },
                       sm::description("Counts the writes that found a stored record of the same key with the same timestamp.")),
        sm::make_counter("tied_writes_contained", [this] { return _stats.tied_writes_contained; },
                       sm::description("Counts the writes that stored nothing, because the stored record with the same timestamp already had their content.")),
        sm::make_counter("tied_writes_merged", [this] { return _stats.tied_writes_merged; },
                       sm::description("Counts the writes that stored the merge of their record and the stored record with the same timestamp.")),
        sm::make_counter("writes_rejected_memory", [this] { return _admission.writes_rejected_memory(); },
                       sm::description("Counts the writes that the shard rejected because they add a key to the index while the logstor memory takes more "
                               "of the shard memory than logstor_critical_memory_utilization_level allows. write_failures does not count them.")),
        sm::make_counter("write_buffer_sync_waits", [this] { return _write_buffer.sync_wait_count(); },
                       sm::description("Counts the head buffers of the write buffer ring that waited for the sync period.")),
        sm::make_counter("write_buffer_flushes", [this] { return _write_buffer.flush_count(); },
                       sm::description("Counts the flushes of the write buffer ring, the failed flushes included.")),
        sm::make_counter("write_buffer_flush_time_sec", [this] { return std::chrono::duration<double>(_write_buffer.flush_time()).count(); },
                       sm::description("Total time in seconds of the flushes of the write buffer ring, each from the dispatch of its buffer until the ring reclaims the buffer.")),
    });
}

future<recovery_summary> logstor::do_recovery() {
    auto summary = co_await _segment_manager.do_recovery();
    _admission.after_recovery();
    co_return summary;
}

future<> logstor::start() {
    logstor_logger.info("Starting logstor");

    co_await _segment_manager.start();
    co_await _write_buffer.start();

    logstor_logger.info("logstor started");
}

future<> logstor::stop() {
    if (_async_gate.is_closed()) {
        co_return;
    }
    logstor_logger.info("Stopping logstor");

    _segment_manager.begin_stop();
    co_await _async_gate.close();
    co_await _flush_to_separator_action.join();
    co_await _write_buffer.stop();
    co_await _segment_manager.stop();

    logstor_logger.info("logstor stopped");
}

size_t logstor::get_memory_usage() const {
    return _segment_manager.get_usage().memory_usage + _write_buffer.memory_usage();
}

void logstor::update_total_memory_usage(size_t total) noexcept {
    _admission.update_memory_usage(total);
}

segment_manager& logstor::get_segment_manager() noexcept {
    return _segment_manager;
}

const segment_manager& logstor::get_segment_manager() const noexcept {
    return _segment_manager;
}

compaction_manager& logstor::get_compaction_manager() noexcept {
    return _segment_manager.get_compaction_manager();
}

const compaction_manager& logstor::get_compaction_manager() const noexcept {
    return _segment_manager.get_compaction_manager();
}

std::unique_ptr<primary_index> logstor::make_primary_index(schema_ptr table_schema, bool with_cache_tracker, bool cache_enabled) {
    return std::make_unique<primary_index>(std::move(table_schema), _segment_manager, with_cache_tracker ? &_cache_tracker : nullptr,
            cache_enabled);
}

future<> logstor::flush_to_separator() {
    auto gate_holder = _async_gate.hold();
    utils::get_local_injector().inject("logstor_fail_flush_to_separator", [] {
        throw std::bad_alloc();
    });
    co_await _flush_to_separator_action.trigger();
}

void logstor::drop_table_state(table_id table) noexcept {
    _segment_manager.drop_table_state(table);
}

future<> logstor::flush_group(logstor_group& group) noexcept {
    return get_compaction_manager().flush_group_separator(group, [this] {
        return flush_to_separator();
    });
}

future<> logstor::do_flush_to_separator() {
    co_await _write_buffer.flush();
    co_await _segment_manager.await_pending_writes();
}

future<> logstor::write(const mutation& m, write_target target, db::timeout_clock::time_point timeout) noexcept {
    try {
        return do_write(*m.schema(), m.decorated_key(), record_timestamp(m), encode_record_value(m),
                std::move(target), timeout);
    } catch (...) {
        return current_exception_as_future();
    }
}

future<> logstor::write(const frozen_mutation& m, const schema& s, write_target target, db::timeout_clock::time_point timeout) noexcept {
    try {
        check_schema_version(m.schema_version(), s);
        return do_write(s, m.decorated_key(s), record_timestamp(m), encode_record_value(m),
                std::move(target), timeout);
    } catch (...) {
        return current_exception_as_future();
    }
}

future<> logstor::do_write(const schema& s, dht::decorated_key dk, api::timestamp_type ts, record_value value,
        write_target target, db::timeout_clock::time_point timeout) {
    auto gate_holder = _async_gate.hold();

    auto& index = target.cg->logstor_index();
    const primary_index_key key(dk);
    const auto& mapping = _segment_manager.column_mappings().add(s);
    log_record record{
        .header = {
            .key = std::move(dk),
            .timestamp = ts,
            .table = s.id(),
            .schema_version = s.version(),
        },
        .value = std::move(value),
    };

    auto admitted = _admission.admit(index, key, ts, ondisk::padded_frame_size(ondisk::record_frame_size(record)));
    if (!admitted) [[unlikely]] {
        co_await coroutine::return_exception_ptr(std::move(admitted.error()));
    }
    std::optional<write_admission::pending_frame> pending(std::move(*admitted));
    auto count_failure = defer([this] noexcept { ++_stats.write_failures; });

    bool tie_counted = false;
    while (true) {
        const auto stored = index.find(key);
        if (stored && stored->timestamp > ts) {
            // The stored record is on disk, and both the index and recovery keep it, because its
            // timestamp is higher. So a record of this write would be dead from its append.
            break;
        }

        if (stored && stored->timestamp == ts) {
            if (!std::exchange(tie_counted, true)) {
                ++_stats.tied_writes;
            }
            auto written = co_await coroutine::try_future(try_write_tied(record, mapping, key, *stored, target, timeout, pending));
            if (!written) [[unlikely]] {
                count_failure.cancel();
                co_await coroutine::return_exception_ptr(std::move(written.error()));
            }
            if (*written) {
                break;
            }
            continue;
        }

        const auto outcome = co_await coroutine::try_future(append_and_install(
                log_record_writer(std::move(record), mapping),
                index_insert{.index = &index, .key = key, .timestamp = ts, .pending = &pending},
                target, timeout));
        if (outcome.result != index_insert_result::tied) [[likely]] {
            break;
        }

        // Another write of the key with the same timestamp got into the index during the append.
        // The record of this write is on disk with no index entry, and the write buffer has its
        // value, so the write reads the record back for the next round.
        co_await utils::get_local_injector().inject("logstor_write_wait_before_read_back", utils::wait_for_message(std::chrono::seconds(60)));
        record = co_await coroutine::try_future(_segment_manager.read(*outcome.guard, outcome.location));
    }
    count_failure.cancel();
}

future<index_insert_outcome> logstor::append_and_install(log_record_writer writer, index_insert completion,
        const write_target& target, db::timeout_clock::time_point timeout) {
    auto installed = completion.done.get_future();
    _write_buffer.write(std::move(writer), std::move(completion), timeout, target);
    return installed;
}

future<std::expected<bool, std::exception_ptr>> logstor::try_write_tied(const log_record& incoming, const schema_mapping& incoming_mapping,
        const primary_index_key& key, index_entry stored,
        const write_target& target, db::timeout_clock::time_point timeout, std::optional<write_admission::pending_frame>& pending) {
    auto& index = target.cg->logstor_index();

    // The guard does not keep the index value in place, so the separator and compaction can move
    // the stored record during the read. The lookup after the merge then finds another location.
    auto guarded = index.find_guarded(key);
    // Nothing ran since the lookup of `stored`, so this is the sequence of the segment use that
    // holds the stored record.
    const auto stored_segment_seq = _segment_manager.segment_seq(stored.location.segment);
    const auto stored_record = co_await coroutine::try_future(_segment_manager.read(guarded->guard, stored.location));
    co_await utils::get_local_injector().inject("logstor_write_wait_in_tie_read", utils::wait_for_message(std::chrono::seconds(60)));
    guarded.reset();

    if (stored_record.header.key.key() != incoming.header.key.key()) [[unlikely]] {
        co_await coroutine::return_exception(key_mismatch_error(incoming.header.key.key(), stored_record.header.key.key(), stored.location));
    }

    // The two records can have different schema versions, so the write merges them in the current
    // schema of the table.
    const schema_ptr schema = index.table_schema();
    auto outcome = merge_tied_records(schema, incoming.header.key,
            decode_record_value(stored_record.value, *schema, stored_record.header, _segment_manager.column_mappings()),
            decode_record_value(incoming.value, *schema, incoming.header, _segment_manager.column_mappings()));
    if (outcome.result == merge_result::stored_contains_incoming) {
        ++_stats.tied_writes_contained;
        co_return true;
    }
    // A record that the write appends now cannot replace a stored record that changed during the
    // read, so the write decides again.
    if (index.find(key) != stored) {
        co_return false;
    }

    // The merge is a mutation of the current schema of the table, so its record has the schema
    // version of the table.
    auto header = incoming.header;
    if (outcome.merged) {
        header.schema_version = schema->version();
    }
    log_record_writer writer(log_record{
        .header = std::move(header),
        .value = outcome.merged ? encode_record_value(*outcome.merged) : incoming.value,
    }, outcome.merged ? _segment_manager.column_mappings().add(*schema) : incoming_mapping);
    if (outcome.merged) {
        // A merge can be larger than each of its records. Each replay of the write merges again,
        // so a merge that is too large fails the write on each replay.
        const auto max_size = _write_buffer.max_record_size(writer.mapping());
        if (writer.record_size() > max_size) [[unlikely]] {
            co_await coroutine::return_exception(std::runtime_error(fmt::format(
                    "The merge of a write with the stored record of the same timestamp has size {}, which exceeds the maximum record size {}",
                    writer.record_size(), max_size)));
        }
        // The write was admitted with the frame of `incoming`, and the merge replaces the stored
        // record with a frame that can be larger, so the admission runs again on the merge.
        pending.reset();
        auto admitted = _admission.admit(index, key, incoming.header.timestamp,
                ondisk::padded_frame_size(ondisk::record_frame_size(writer.record())));
        if (!admitted) [[unlikely]] {
            co_return std::unexpected(std::move(admitted.error()));
        }
        pending.emplace(std::move(*admitted));
    }

    co_await utils::get_local_injector().inject("logstor_write_wait_before_append", utils::wait_for_message(std::chrono::seconds(60)));

    // When the install fails, the record stays on disk with no index entry, as the record of a
    // superseded write does.
    const index_replacement replacement{
        .stored = stored,
        .stored_segment_seq = stored_segment_seq,
        .segments = &_segment_manager,
    };
    const auto installed = co_await coroutine::try_future(append_and_install(std::move(writer),
            index_insert{.index = &index, .key = key, .timestamp = incoming.header.timestamp, .pending = &pending, .replaces = &replacement},
            target, timeout));
    if (installed.result != index_insert_result::installed) {
        co_return false;
    }
    if (outcome.merged) {
        ++_stats.tied_writes_merged;
    }
    co_return true;
}

}
