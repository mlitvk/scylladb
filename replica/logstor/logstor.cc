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
#include "exceptions/exceptions.hh"
#include "keys/keys.hh"
#include "mutation/frozen_mutation.hh"
#include "replica/logstor/key_utils.hh"
#include "replica/logstor/record_value.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/types.hh"
#include "replica/exceptions.hh"
#include "utils/managed_bytes.hh"
#include <random>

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

logstor::logstor(logstor_config config, ::cache_tracker& shared_cache_tracker)
    : _segment_manager(config.segment_manager_cfg)
    , _write_buffer(write_buffer_ring_config{
            .buffer_size = _segment_manager.get_segment_size(),
            .flush_sg = config.flush_sg,
        }, [&sm = _segment_manager] (mixed_write_buffer& buf) { return sm.write(buf); })
    , _cache_tracker(shared_cache_tracker)
    , _space_level(std::move(config.critical_disk_utilization_level))
    , _space_level_observer(_space_level.observe([this] (double level) {
        if (set_space_level(level)) {
            logstor_logger.info("Updating the critical disk utilization level to {}", level);
        } else {
            logstor_logger.warn("Ignoring the critical disk utilization level {}, because it is not in (0, 1]. The previous level stays in effect", level);
        }
    })) {
    if (!set_space_level(_space_level())) {
        throw exceptions::configuration_exception(fmt::format("The logstor critical disk utilization level {} must be in (0, 1]", _space_level()));
    }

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
        sm::make_counter("writes_rejected_space", [this] { return _stats.writes_rejected_space; },
                       sm::description("Counts the writes that the shard rejected because the live records would take more of the usable logstor store "
                               "than logstor_critical_disk_utilization_level allows. write_failures does not count them.")),
        sm::make_counter("writes_admitted_over_space_level", [this] { return _stats.writes_admitted_over_space_level; },
                       sm::description("Counts the writes that the shard accepted over logstor_critical_disk_utilization_level, because they do not add "
                               "to the live records: deletes and overwrites of existing keys whose record is not larger than the old one.")),
    });
}

future<recovery_summary> logstor::do_recovery(recovery_catalog& catalog) {
    auto summary = co_await _segment_manager.do_recovery(catalog);
    // Recovery adds the records on disk without the space check, for example after a restart with
    // a lower level, and the shard then rejects the writes that add to the live records from the
    // first one.
    if (_segment_manager.live_record_bytes() > _space_limit) {
        _over_space_level = true;
        logstor_logger.warn("Live records take {} bytes after recovery, which is above the {} bytes that the critical disk utilization level allows. "
                "The shard rejects the writes that add live records until the live records take less", _segment_manager.live_record_bytes(), _space_limit);
    }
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

    co_await _async_gate.close();
    co_await _flush_to_separator_action.join();
    co_await _write_buffer.stop();
    co_await _segment_manager.stop();

    logstor_logger.info("logstor stopped");
}

size_t logstor::get_memory_usage() const {
    return _segment_manager.get_usage().memory_usage + _write_buffer.memory_usage();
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

std::unique_ptr<primary_index> logstor::make_primary_index(bool with_cache_tracker, bool cache_enabled) {
    return std::make_unique<primary_index>(_segment_manager, with_cache_tracker ? &_cache_tracker : nullptr, cache_enabled);
}

future<> logstor::flush_to_separator() {
    auto gate_holder = _async_gate.hold();
    co_await _flush_to_separator_action.trigger();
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
        return do_write(s, m.decorated_key(s), record_timestamp(m), encode_record_value(m, s),
                std::move(target), timeout);
    } catch (...) {
        return current_exception_as_future();
    }
}

future<> logstor::do_write(const schema& s, dht::decorated_key dk, api::timestamp_type ts, record_value value,
        write_target target, db::timeout_clock::time_point timeout) {
    auto& cg = *target.cg;
    primary_index_key key(dk);
    auto writer = log_record_writer(log_record{
        .header = {
            .key = std::move(dk),
            .timestamp = ts,
            .table = s.id(),
        },
        .value = std::move(value),
    });

    // The frame size is what the index insert of a new key adds to the live record bytes.
    // Under the limit the check does not look up the key, so the write path pays for the lookup only
    // on a shard at its space level.
    const size_t frame_size = record_frame_size(writer);
    if (_segment_manager.live_record_bytes() + _pending_bytes + frame_size > _space_limit) [[unlikely]] {
        if (adds_live_record_bytes(cg.logstor_index(), key, ts, frame_size)) {
            note_over_space_level();
            co_await coroutine::return_exception(replica::critical_disk_utilization_exception(fmt::format(
                    "rejected write mutation: logstor store at {:.0f}% of its space", _segment_manager.space_utilization() * 100)));
        }
        ++_stats.writes_admitted_over_space_level;
    } else if (_over_space_level) [[unlikely]] {
        check_under_space_level();
    }
    // The frame leaves the pending bytes after the index insert, in the same continuation, so the
    // check never counts a frame two times and never misses one.
    _pending_bytes += frame_size;
    auto release_pending = defer([this, frame_size] noexcept { _pending_bytes -= frame_size; });
    auto count_failure = defer([this] noexcept { ++_stats.write_failures; });
    auto gate_holder = _async_gate.hold();

    auto [location, op] = co_await coroutine::try_future(
            _write_buffer.write(std::move(writer), timeout, std::move(target)));

    cg.logstor_index().insert(key, index_entry{
        .location = location,
        .timestamp = ts,
    });
    count_failure.cancel();
}

bool logstor::adds_live_record_bytes(const primary_index& index, const primary_index_key& key, api::timestamp_type ts, size_t frame_size) {
    const auto old = index.find(key);
    return !old || (old->timestamp <= ts && frame_size > old->location.size);
}

bool logstor::set_space_level(double level) noexcept {
    if (!(level > 0 && level <= 1)) {
        return false;
    }
    _space_limit = level < 1
            ? static_cast<uint64_t>(level * _segment_manager.usable_capacity())
            : std::numeric_limits<uint64_t>::max();
    return true;
}

void logstor::note_over_space_level() noexcept {
    ++_stats.writes_rejected_space;
    if (!_over_space_level) {
        _over_space_level = true;
        logstor_logger.warn("Rejecting writes, because live records and writes in flight take {} bytes, and a write would take them above the {} bytes "
                "that the critical disk utilization level allows. The usable capacity is {} bytes",
                _segment_manager.live_record_bytes() + _pending_bytes, _space_limit, _segment_manager.usable_capacity());
    }
}

void logstor::check_under_space_level() noexcept {
    const uint64_t margin = _segment_manager.usable_capacity() / 100;
    const uint64_t used = _segment_manager.live_record_bytes() + _pending_bytes;
    if (used + margin < _space_limit) {
        _over_space_level = false;
        logstor_logger.info("Accepting writes again, because live records and writes in flight take {} bytes, under the {} bytes "
                "that the critical disk utilization level allows", used, _space_limit);
    }
}

}
