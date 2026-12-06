/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/write_buffer.hh"

#include <algorithm>
#include <chrono>
#include <cmath>

#include <seastar/core/align.hh>
#include <seastar/core/aligned_buffer.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/core/simple-stream.hh>
#include <seastar/core/timed_out_error.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>

#include "dht/token.hh"
#include "replica/logstor/logstor.hh"

namespace replica::logstor {

void log_record_writer::write_frame(seastar::simple_memory_output_stream& out) const {
    ondisk::write_record_frame(out, _record.header, _record.value);
}

void log_record_bytes_writer::write_frame(seastar::simple_memory_output_stream& out) const {
    ondisk::write_record_frame(out, log_record_bytes_view{_header_bytes, _value_bytes});
}

// chunk_schema_table

size_t chunk_schema_table::growth(const schema_mapping& mapping) const noexcept {
    // The match is by version and not by the entry pointer, because the table lists each version
    // once. The last version that was added is the most likely match, so the loop checks it first.
    for (auto it = _entries.rbegin(); it != _entries.rend(); ++it) {
        if ((*it)->schema_version == mapping.schema_version) {
            return 0;
        }
    }
    return ondisk::schema_table_entry_size(mapping.serialized.size());
}

void chunk_schema_table::add(const schema_mapping& mapping, size_t growth) {
    if (growth > 0) {
        _entries.push_back(&mapping);
        _size += growth;
    }
}

void chunk_schema_table::clear() noexcept {
    _entries.clear();
    _size = ondisk::schema_table_header_size;
}

void chunk_schema_table::write(seastar::simple_memory_output_stream& out) const {
    ser::serializer<uint32_t>::write(out, static_cast<uint32_t>(_entries.size()));
    for (const auto* mapping : _entries) {
        ondisk::write_schema_table_entry(out, ondisk::schema_table_entry{
            .table = mapping->table,
            .schema_version = mapping->schema_version,
            .mapping = bytes_view(mapping->serialized),
        });
    }
}

// chunk_builder

chunk_builder::chunk_builder(size_t buffer_size, segment_kind kind)
        : _buffer_size(buffer_size)
        , _buffer(seastar::allocate_aligned_buffer<char>(buffer_size, ondisk::block_alignment))
        , _segment_kind(kind)
{
    reset();
}

void chunk_builder::reset() {
    _stream = seastar::simple_memory_output_stream(_buffer.get(), _buffer_size);
    _stream.skip(chunk_header_size());
    _record_bytes = 0;
    _record_count = 0;
    _min_token = std::nullopt;
    _max_token = std::nullopt;
    _schema_table.clear();
    _finished_body = std::nullopt;
    _sealed = false;
}

template <log_record_writer_concept Writer>
void chunk_builder::validate_append(const Writer& writer) const {
    if (_finished_body) {
        on_internal_error(logstor_logger, "Cannot append a record to a finished chunk");
    }
    if (const size_t header_size = writer.header_size(); !ondisk::validate_record_header_size(header_size)) {
        on_internal_error(logstor_logger, fmt::format("Record header size {} is outside the range [{}, {}]",
                header_size, ondisk::record_header_fixed_size, ondisk::max_record_header_size));
    }
    const auto& header = writer.header();
    const auto& mapping = writer.mapping();
    if (mapping.schema_version != header.schema_version || mapping.table != header.table) {
        on_internal_error(logstor_logger, fmt::format("Record of table {} schema version {} appended with the column mapping of table {} schema version {}",
                header.table, header.schema_version, mapping.table, mapping.schema_version));
    }
    const size_t frame_size = record_frame_size(writer);
    const size_t schema_table_growth = _schema_table.growth(mapping);
    if (!fits_frame(frame_size, schema_table_growth)) {
        throw std::runtime_error(fmt::format("Record frame of {} bytes, {} with its padding, does not fit the {} bytes left in the buffer, of which the schema table takes {} ({} for schema version {})",
                frame_size, align_up(frame_size, ondisk::record_alignment), _stream.size(),
                _schema_table.size() + schema_table_growth, schema_table_growth, header.schema_version));
    }
}

template <log_record_writer_concept Writer>
frame_extent chunk_builder::append(const Writer& writer) {
    validate_append(writer);

    const auto& header = writer.header();
    const auto& mapping = writer.mapping();
    const size_t frame_size = record_frame_size(writer);
    const size_t schema_table_growth = _schema_table.growth(mapping);
    const size_t padded_size = align_up(frame_size, ondisk::record_alignment);
    const size_t frame_offset = write_offset();

    // Write the frame and its padding through a view of the next padded_size bytes, and move the
    // stream past them only when the frame is complete, so that an append that throws leaves the
    // chunk as it was.
    ostream out(_stream.begin(), padded_size);
    auto frame_out = out.write_substream(frame_size);
    writer.write_frame(frame_out);
    if (frame_out.size() != 0) {
        on_internal_error(logstor_logger, fmt::format("Record frame of {} bytes left {} unwritten", frame_size, frame_out.size()));
    }
    out.fill('\0', out.size());
    // The version goes into the schema table before the stream moves past the frame. So an append
    // that throws leaves the table unchanged too, and the chunk has no frame whose version the
    // table does not list.
    _schema_table.add(mapping, schema_table_growth);
    _stream.skip(padded_size);

    const auto token = header.key.token();
    _record_bytes += frame_size;
    _record_count++;
    _min_token = _min_token ? std::min(*_min_token, token) : token;
    _max_token = _max_token ? std::max(*_max_token, token) : token;

    return frame_extent {
        .offset = static_cast<uint32_t>(frame_offset),
        .size = static_cast<uint32_t>(frame_size),
    };
}

size_t chunk_builder::finish() {
    if (_finished_body) {
        return _finished_body->chunk_size;
    }
    const size_t records_size = write_offset() - chunk_header_size();

    // fits_frame() reserved the room for the table as the records were appended.
    auto table_out = _stream.write_substream(_schema_table.size());
    _schema_table.write(table_out);
    if (table_out.size() != 0) {
        on_internal_error(logstor_logger, fmt::format("Schema table of {} bytes left {} unwritten", _schema_table.size(), table_out.size()));
    }

    const size_t body_end = write_offset();
    const auto body_crc = ondisk::calculate_body_crc(std::span(_buffer.get() + chunk_header_size(), body_end - chunk_header_size()));

    const size_t chunk_size = align_up(body_end, ondisk::block_alignment);
    _stream.fill('\0', chunk_size - body_end);

    _finished_body = finished_body{
        .chunk_size = chunk_size,
        .records_size = static_cast<uint32_t>(records_size),
        .schema_table_size = static_cast<uint32_t>(_schema_table.size()),
        .body_crc = body_crc,
    };

    return _finished_body->chunk_size;
}

bytes_view chunk_builder::seal(segment_sequence segment_seq) {
    if (_segment_kind != segment_kind::mixed) {
        on_internal_error(logstor_logger, "Cannot seal a chunk of a full segment without a table");
    }
    return do_seal(segment_seq, std::nullopt);
}

bytes_view chunk_builder::seal(segment_sequence segment_seq, table_id table) {
    if (_segment_kind != segment_kind::full) {
        on_internal_error(logstor_logger, "Cannot seal a chunk of a mixed segment with a table");
    }
    return do_seal(segment_seq, table);
}

bytes_view chunk_builder::do_seal(segment_sequence segment_seq, std::optional<table_id> table) {
    if (_sealed) {
        on_internal_error(logstor_logger, "Cannot seal a chunk more than once");
    }
    finish();

    ondisk::chunk_header ch {
        .segment = { .segment_seq = segment_seq },
        .flags = 0,
        .records_size = _finished_body->records_size,
        .body_crc = _finished_body->body_crc,
        .schema_table_size = _finished_body->schema_table_size,
    };

    switch (_segment_kind) {
    case segment_kind::mixed:
        break;
    case segment_kind::full:
        ch.segment.v = segment_info::full {
            .table = table.value(),
            .first_token = _min_token.value_or(dht::minimum_token()),
            .last_token = _max_token.value_or(dht::minimum_token()),
        };
        break;
    }

    // The header goes into the room that reset() left ahead of the records.
    ostream out(_buffer.get(), chunk_header_size());
    ondisk::write_chunk_header(out, ch);
    _sealed = true;
    return bytes_view(reinterpret_cast<const int8_t*>(_buffer.get()), _finished_body->chunk_size);
}

bool chunk_builder::fits_frame(size_t frame_size, size_t schema_table_growth) const noexcept {
    // A finished chunk takes no more frames, also when the padding of finish() leaves room in the
    // buffer. The frame is followed by the padding to record_alignment, and the last frame is
    // followed by the schema table, which is also padded to record_alignment.
    const size_t table_size = align_up(_schema_table.size() + schema_table_growth, ondisk::record_alignment);
    return !_finished_body && align_up(frame_size, ondisk::record_alignment) + table_size <= _stream.size();
}

template frame_extent chunk_builder::append<log_record_writer>(const log_record_writer&);
template frame_extent chunk_builder::append<log_record_bytes_writer>(const log_record_bytes_writer&);

// write_buffer_pool

void write_buffer_returner::operator()(rewrite_buffer* wb) noexcept {
    _pool->return_buffer(wb, std::move(_units));
}

write_buffer_pool::write_buffer_pool(config cfg)
    : _buffer_size(cfg.buffer_size)
    , _max_cached(cfg.max_cached)
    , _capacity(cfg.capacity)
    , _available_sem(cfg.capacity)
{
    if (cfg.preallocate > cfg.max_cached || cfg.max_cached > cfg.capacity) {
        on_internal_error(logstor_logger, fmt::format(
                "Invalid logstor write buffer pool configuration: capacity {}, preallocate {}, max cached {}",
                cfg.capacity, cfg.preallocate, cfg.max_cached));
    }
    _free.reserve(_max_cached);
    for (size_t i = 0; i < cfg.preallocate; ++i) {
        _free.push_back(std::make_unique<rewrite_buffer>(_buffer_size));
        ++_stats.buffers_created;
    }
}

future<owned_write_buffer> write_buffer_pool::allocate(abort_source& as) {
    auto buffers = co_await allocate_many(1, as);
    co_return std::move(buffers[0]);
}

future<std::vector<owned_write_buffer>> write_buffer_pool::allocate_many(size_t count, abort_source& as) {
    if (count > _capacity) {
        on_internal_error(logstor_logger, fmt::format("Cannot allocate {} logstor write buffers from a pool of capacity {}", count, _capacity));
    }

    if (would_wait(count)) {
        ++_stats.allocation_waits;
    }
    auto units = co_await get_units(_available_sem, count, as);

    // Take the cached buffers and build the ones that are missing before handing any of them out,
    // so that failing to build one leaves the pool as it was and signals the units back.
    std::vector<std::unique_ptr<rewrite_buffer>> bufs;
    bufs.reserve(count);
    while (bufs.size() < count) {
        if (!_free.empty()) {
            bufs.push_back(std::move(_free.back()));
            _free.pop_back();
        } else {
            bufs.push_back(std::make_unique<rewrite_buffer>(_buffer_size));
            ++_stats.buffers_created;
        }
    }

    std::vector<owned_write_buffer> buffers;
    buffers.reserve(count);
    for (auto& buf : bufs) {
        buffers.emplace_back(buf.release(), write_buffer_returner(*this, units.split(1)));
        ++_in_use;
    }
    co_return buffers;
}

void write_buffer_pool::return_buffer(rewrite_buffer* wb, seastar::semaphore_units<> pool_units) noexcept {
    // Take the buffer back, so that it is destroyed when this returns unless it is kept for reuse.
    auto buf = std::unique_ptr<rewrite_buffer>(wb);
    --_in_use;

    // Hold on to the buffer only as long as the pool is meant to keep one - the units are signalled
    // back either way, so a buffer that is let go here is simply built again when it is needed.
    if (_stopped || _free.size() >= _max_cached || _in_use + _free.size() >= _capacity) {
        return;
    }

    try {
        buf->reset();
        _free.push_back(std::move(buf));
    } catch (...) {
        // The buffer is destroyed when this returns, and the units go back with it, so the pool
        // builds a new buffer when it needs one.
        ++_stats.buffers_dropped;
        logstor_logger.error("Failed to return a write buffer, dropping it from the pool: {:t}", std::current_exception());
    }
}

void write_buffer_pool::set_capacity(size_t capacity) {
    if (capacity == _capacity) {
        return;
    }

    if (capacity > _capacity) {
        _available_sem.signal(capacity - _capacity);
    } else {
        // consume() does not wait: it drives the available units negative when the capacity is
        // lowered while the buffers it stood for are still out, and the returns absorb it.
        _available_sem.consume(_capacity - capacity);
        // Give back the memory the pool no longer needs to hold.
        while (!_free.empty() && _in_use + _free.size() > capacity) {
            _free.pop_back();
        }
    }

    _capacity = capacity;
}

future<> write_buffer_pool::stop() {
    if (_stopped) {
        co_return;
    }
    _stopped = true;
    // Fail pending and future allocations, so that nothing can start using a buffer of a pool that
    // is being stopped.
    _available_sem.broken();
    // A buffer that is still out here is one that its owner never gave back.
    if (used_buffer_count() != 0) {
        on_internal_error_noexcept(logstor_logger, fmt::format(
                "Stopping logstor write buffer pool with {} of {} buffers still in use",
                used_buffer_count(), _capacity));
    }
    _free.clear();
}

void write_rate_estimator::add(clock::time_point now, size_t records) noexcept {
    _rate = rate(now) + records / _time_constant.count();
    _last = now;
}

double write_rate_estimator::rate(clock::time_point now) const noexcept {
    return _rate * std::exp(-(now - _last) / _time_constant);
}

// write_buffer_ring

write_buffer_ring::write_buffer_ring(write_buffer_ring_config cfg, seastar::noncopyable_function<future<>(user_write_buffer&)> flush_func)
        : _flush_sg(cfg.flush_sg)
        , _buffer_size(cfg.buffer_size)
        , _ring_size(cfg.ring_size)
        , _sync_period_in_us(std::move(cfg.sync_period_in_us))
        , _flush_func(std::move(flush_func))
        , _ring()
        , _in_flight(cfg.ring_size)
        , _queued_writes(on_queued_write_expiry{this})
        , _head_flush_timer([this] { on_head_flush_timer(); })
        , _sync_period_observer(_sync_period_in_us.observe([this] (uint32_t) { on_sync_period_changed(); }))
        , _sync_wait(cfg.sync_wait)
        , _write_rate(cfg.sync_wait.rate_time_constant) {

    if (_ring_size < 2) {
        on_internal_error(logstor_logger, fmt::format("Write buffer ring needs at least 2 buffers, got {}", _ring_size));
    }

    if (_buffer_size == 0) {
        on_internal_error(logstor_logger, "Write buffer ring needs a buffer size above 0");
    }

    if (_sync_wait.rate_time_constant <= std::chrono::microseconds(0)) {
        on_internal_error(logstor_logger, "Write buffer ring needs a time constant of the rate estimate above 0");
    }

    _ring.reserve(_ring_size);
    for (size_t i = 0; i < _ring_size; ++i) {
        _ring.emplace_back(_buffer_size);
    }
}

bool write_buffer_ring::has_pending_buffers() const noexcept {
    return _tail < _head || head_buf().has_data();
}

bool write_buffer_ring::should_rotate_head_for_flush() const noexcept {
    return _dispatch_tail == _head && head_buf().has_data() && (_async_gate.is_closed() || _head_deadline_expired);
}

void write_buffer_ring::arm_head_flush_timer() {
    if (_head_deadline_expired || _head_flush_timer.armed()) {
        return;
    }
    auto period = sync_period();
    if (period == std::chrono::microseconds(0)) {
        on_head_flush_timer();
        return;
    }
    if (head_buf().record_bytes() >= _sync_wait.max_record_bytes) {
        on_head_flush_timer();
        return;
    }
    const auto now = seastar::steady_clock_type::now();
    if (!update_sync_wait(period, now)) {
        on_head_flush_timer();
        return;
    }
    ++_sync_wait_count;
    _head_first_write_time = now;
    _head_flush_timer.arm(now + period);
}

bool write_buffer_ring::update_sync_wait(std::chrono::microseconds period, seastar::steady_clock_type::time_point now) noexcept {
    const double records_in_period = _write_rate.rate(now) * std::chrono::duration<double>(period).count();
    const double threshold = _waits_for_sync_period ? _sync_wait.stop_records : _sync_wait.start_records;
    _waits_for_sync_period = records_in_period >= threshold;
    return _waits_for_sync_period;
}

void write_buffer_ring::wake_consumer() noexcept {
    ++_consumer_wakeups;
    _consumer_progress_cv.signal();
}

void write_buffer_ring::on_head_flush_timer() noexcept {
    _head_deadline_expired = true;
    wake_consumer();
}

void write_buffer_ring::cancel_head_flush_timer() noexcept {
    _head_flush_timer.cancel();
    _head_deadline_expired = false;
}

void write_buffer_ring::on_sync_period_changed() noexcept {
    if (!_head_flush_timer.armed()) {
        return;
    }
    auto deadline = _head_first_write_time + sync_period();
    if (deadline <= seastar::steady_clock_type::now()) {
        _head_flush_timer.cancel();
        on_head_flush_timer();
    } else {
        _head_flush_timer.rearm(deadline);
    }
}

void write_buffer_ring::on_queued_writes_changed() noexcept {
    _queued_writes_changed.broadcast();
}

void write_buffer_ring::on_queued_write_removed(const queued_write& w) noexcept {
    _queued_write_bytes -= w.write_size;
}

void write_buffer_ring::fail_write(index_insert& completion, std::exception_ptr ep) noexcept {
    ++_failed_writes;
    completion.on_failed(std::move(ep));
}

void write_buffer_ring::fail_queued_write(queued_write& request, std::exception_ptr ep) noexcept {
    fail_write(request.completion, std::move(ep));
}

bool write_buffer_ring::maybe_advance_head() noexcept {
    if (ring_full() || !head_buf().has_data()) {
        return false;
    }
    // Only a ring with a sync period above 0 uses the rate estimate, so a ring with a period of 0
    // reads no clock here.
    if (sync_period() != std::chrono::microseconds(0)) {
        _write_rate.add(seastar::steady_clock_type::now(), head_buf().record_count());
    }
    cancel_head_flush_timer();
    ++_head;
    wake_consumer();
    return true;
}

// When the record does not go into a buffer, the caller queues the record with its write target and
// the holders of the target. So the function moves from the arguments only when the record goes
// into a buffer.
bool write_buffer_ring::append_to_head_buffer(log_record_writer& writer, write_target& target, index_insert& completion) {
    if (!head_buf().fits(writer) && !maybe_advance_head()) {
        return false;
    }

    bool was_empty = !head_buf().has_data();
    head_buf().write(std::move(writer), std::move(target), std::move(completion));
    if (was_empty) {
        arm_head_flush_timer();
        wake_consumer();
    } else if (_head_flush_timer.armed() && head_buf().record_bytes() >= _sync_wait.max_record_bytes) {
        // cancel_head_flush_timer() also clears the expired flag, so it does not fit here.
        _head_flush_timer.cancel();
        on_head_flush_timer();
    }
    return true;
}

bool write_buffer_ring::try_dispatch_next_buffer() {
    auto idx = _dispatch_tail;
    auto& state = dispatch_tail_write();
    auto& buf = _ring[idx % _ring_size];

    if (_dispatch_tail >= _head || !state.idle() || !buf.has_data()) {
        return false;
    }

    const auto now = seastar::steady_clock_type::now();
    try {
        state.start(run_dispatched_write(idx), now);
    } catch (...) {
        state.start(make_exception_future<>(std::current_exception()), now);
    }
    ++_dispatch_tail;
    return true;
}

future<> write_buffer_ring::run_dispatched_write(size_t idx) {
    auto& buf = _ring[idx % _ring_size];
    auto f = co_await coroutine::as_future(_flush_func(buf));
    wake_consumer();
    if (f.failed()) {
        co_await coroutine::return_exception_ptr(f.get_exception());
    }
}

future<bool> write_buffer_ring::reclaim_completed_tails() {
    bool reclaimed = false;
    while (_tail < _dispatch_tail) {
        auto& state = tail_write();
        if (!state.ready()) {
            break;
        }

        auto completion = state.take_completion();
        auto f = co_await coroutine::as_future(std::move(completion));

        if (f.failed()) {
            _failed_writes += tail_buf().pending_write_count();
            tail_buf().abort_writes(f.get_exception());
        }

        tail_buf().reset();
        ++_flush_count;
        _flush_time += seastar::steady_clock_type::now() - state.dispatch_time;
        state.reset();
        ++_tail;
        reclaimed = true;
        _tail_advanced.broadcast();

        co_await coroutine::maybe_yield();
    }

    co_return reclaimed;
}

future<bool> write_buffer_ring::drain_queued_writes() {
    bool removed_queued_writes = false;
    while (!_queued_writes.empty()) {
        auto& next = _queued_writes.front();

        if (!head_buf().fits(next.writer) && !maybe_advance_head()) {
            break;
        }

        auto request = std::move(next);
        _queued_writes.pop_front();
        on_queued_write_removed(request);
        removed_queued_writes = true;
        try {
            if (!append_to_head_buffer(request.writer, request.target, request.completion)) {
                on_internal_error(logstor_logger, "A queued write found no room in a head buffer that fits it");
            }
        } catch (...) {
            fail_queued_write(request, std::current_exception());
        }
        co_await coroutine::maybe_yield();
    }

    if (removed_queued_writes) {
        on_queued_writes_changed();
    }

    co_return removed_queued_writes;
}

future<> write_buffer_ring::start() {
    logstor_logger.info("Starting the write buffer ring");
    _consumer = with_scheduling_group(_flush_sg, [this] {
        return consumer_loop();
    });
    co_return;
}

future<> write_buffer_ring::stop() {
    if (_async_gate.is_closed()) {
        co_return;
    }
    logstor_logger.info("Stopping the write buffer ring");

    cancel_head_flush_timer();

    // Wake the consumer so it can observe the closing gate and exit.
    auto close_fut = _async_gate.close();
    ++_consumer_wakeups;
    _consumer_progress_cv.broadcast();
    co_await std::move(close_fut);
    co_await std::move(_consumer);

    if (!std::ranges::all_of(_in_flight, &in_flight_write::idle)) {
        on_fatal_internal_error(logstor_logger, "Write buffer ring stopped with a flush in flight");
    }

    logstor_logger.info("Write buffer ring stopped");
}

future<> write_buffer_ring::flush() {
    auto holder = _async_gate.hold();

    // Snapshot the queue insertion boundary. New writes pushed after this point
    // get higher ids and are not our responsibility.
    const uint64_t target_next_id = _next_queued_write_id;

    auto preflush_queued_writes_gone = [this, target_next_id] {
        return _queued_writes.empty() || _queued_writes.front().id >= target_next_id;
    };

    // Drain or let expire all writes that were queued when flush() was called.
    while (!preflush_queued_writes_gone()) {
        co_await drain_queued_writes();
        co_await _queued_writes_changed.wait(preflush_queued_writes_gone);
    }

    // If the current head buffer is non-empty, flush() must first move _head
    // past it so the consumer can dispatch that buffer. The head slot itself
    // is always the buffer that writers are still appending to, so as long as
    // _head stays unchanged that buffer is not yet eligible for dispatch.
    //
    // There are two cases:
    // 1. The head buffer is empty. There is nothing new to seal, so flush()
    //    only needs to wait for buffers that were already dispatched or are
    //    already behind _head.
    // 2. The head buffer is non-empty. flush() must rotate _head to the next
    //    ring slot. After that rotation, the old head becomes dispatchable and
    //    the new _head value is the tail boundary that proves the old head was
    //    fully flushed and reclaimed.
    auto head_before_forced_rotation = _head;
    while (_head == head_before_forced_rotation && head_buf().has_data()) {
        if (maybe_advance_head()) {
            break;
        }
        // Ring is full; wait for tail flush to free a slot.
        co_await _tail_advanced.wait();
    }

    // Wait until all buffers that flush() is responsible for are flushed and
    // reclaimed. If the head was empty, this is just the current _head. If the
    // head had data, this is the new post-rotation _head, which means the old
    // head buffer is now behind the tail.
    co_await _tail_advanced.when([this, flush_tail_goal = _head] {
        return _tail >= flush_tail_goal;
    });
}

// This function is not a coroutine, so that a write that goes straight into the head buffer
// allocates no coroutine frame.
void write_buffer_ring::write(log_record_writer writer, index_insert completion, db::timeout_clock::time_point timeout, write_target target) noexcept {
  try {
    auto holder = _async_gate.hold();

    // The record has to fit the mixed buffer it goes into here and the full segment the separator
    // later rewrites it into, so it is bounded by whichever of the two takes less: one that only
    // fits the buffer it is written to first would be accepted here and then never fit anywhere the
    // separator could put it.
    const size_t max_size = chunk_layout::max_record_size_any_kind(head_buf().buffer_size(), writer.mapping());
    if (writer.record_size() > max_size) [[unlikely]] {
        fail_write(completion, std::make_exception_ptr(std::runtime_error(fmt::format(
                "Write size {} exceeds the maximum record size {} of a {} byte buffer, whose schema table takes {} bytes for schema version {}",
                writer.record_size(), max_size, head_buf().buffer_size(),
                chunk_layout::single_version_schema_table_size(writer.mapping()), writer.header().schema_version))));
        return;
    }
    const size_t key_size = ondisk::record_key_size(writer.header_size());
    if (key_size > ondisk::max_key_size) [[unlikely]] {
        fail_write(completion, std::make_exception_ptr(std::runtime_error(
                fmt::format("Partition key size {} exceeds the maximum {}", key_size, ondisk::max_key_size))));
        return;
    }

    // fast path - if there are no queued writes and there is space in the current head buffer or the next, advance the
    // head buffer if needed and write to it.
    if (_queued_writes.empty() && append_to_head_buffer(writer, target, completion)) {
        return;
    }

    // either there are queued writes or there is no space in the head buffer and ring is full - queue the write.
    queue_write(std::move(writer), std::move(completion), timeout, std::move(target), std::move(holder));
  } catch (...) {
    fail_write(completion, std::current_exception());
  }
}

void write_buffer_ring::queue_write(log_record_writer writer, index_insert completion, db::timeout_clock::time_point timeout,
        write_target target, seastar::gate::holder holder) noexcept {
    const bool queue_was_empty = _queued_writes.empty();
    const auto write_size = writer.record_size();
    queued_write request(std::move(writer), std::move(target), std::move(completion), std::move(holder), timeout, _next_queued_write_id++, write_size);
    try {
        // push_back() allocates before it moves the request, so a request that it does not take
        // still holds its completion.
        _queued_writes.push_back(std::move(request), timeout);
    } catch (...) {
        fail_write(request.completion, std::current_exception());
        return;
    }
    _queued_write_bytes += write_size;
    ++_total_queued_writes;
    if (queue_was_empty) {
        wake_consumer();
    }
}

future<> write_buffer_ring::consumer_loop() {
    try {
        while (true) {
            bool progressed = false;
            // The work below may yield, and a wakeup that comes meanwhile must not be missed.
            auto wakeups = _consumer_wakeups;

            progressed |= co_await reclaim_completed_tails();

            progressed |= co_await drain_queued_writes();

            if (should_rotate_head_for_flush()) {
                progressed |= maybe_advance_head();
            }

            while (try_dispatch_next_buffer()) {
                progressed = true;
                co_await coroutine::maybe_yield();
            }

            if (_async_gate.is_closed() && _queued_writes.empty() && !has_pending_buffers()) {
                break;
            }

            if (!progressed) {
                co_await _consumer_progress_cv.wait([&] { return _consumer_wakeups != wakeups; });
            }

            co_await coroutine::maybe_yield();
        }
    } catch (...) {
        // Without the consumer, nothing completes the accepted writes, the queued writes or the
        // flush() calls. The queued writes and the flush() calls hold the gate, so stop() would wait
        // for them forever.
        on_fatal_internal_error(logstor_logger, fmt::format("The consumer of the write buffer ring failed: {:t}", std::current_exception()));
    }
}

}
