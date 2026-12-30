/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/segment_invalidator.hh"

#include <ranges>

#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/util/log.hh>

#include "replica/logstor/segment_pool.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

segment_invalidator::segment_invalidator(config cfg, segment_allocator& allocator, invalidate_fn invalidate)
    : _cfg(cfg)
    , _allocator(allocator)
    , _invalidate(std::move(invalidate))
{}

void segment_invalidator::reserve(size_t segment_count) {
    _queue.reserve(segment_count);
}

void segment_invalidator::start() {
    _fibers = with_scheduling_group(_cfg.sg, [this] {
        return parallel_for_each(std::views::iota(size_t(0), _cfg.concurrency), [this] (size_t) {
            return run_fiber();
        });
    });
}

future<> segment_invalidator::stop() {
    _stopping = true;
    _retry_abort.request_abort();
    _queue_changed.broadcast();
    co_await std::move(_fibers);
}

void segment_invalidator::submit(log_segment_id segment_id, first_chunk state) noexcept {
    if (state == first_chunk::not_valid) {
        _allocator.free(segment_id);
        return;
    }
    if (!_allocator.is_retired(segment_id)) {
        ++_pending_free_count;
    }
    _queue.push_back(segment_id);
    _queue_changed.signal();
}

future<> segment_invalidator::run_fiber() {
    while (true) {
        while (!_stopping && _queue.empty()) {
            co_await _queue_changed.when();
        }
        if (_stopping) {
            co_return;
        }
        const auto segment_id = _queue.front();
        _queue.pop_front();
        ++_in_flight_count;
        const bool invalid = co_await invalidate_until_done(segment_id);
        --_in_flight_count;
        if (invalid) {
            free_invalid(segment_id);
        } else {
            // The pop above left room for the segment, so this does not allocate.
            _queue.push_front(segment_id);
        }
    }
}

// The fiber keeps the segment across the retry delay, and does not put it back in the queue,
// because another fiber would take it from the queue at once and the delay would not apply.
// So a segment whose invalidation fails each time takes one fiber, and the other fibers go on
// with the segments of the queue.
future<bool> segment_invalidator::invalidate_until_done(log_segment_id segment_id) {
    while (true) {
        auto f = co_await coroutine::as_future(futurize_invoke(_invalidate, segment_id));
        if (!f.failed()) {
            co_return true;
        }
        ++_stats.failures;
        static thread_local logger::rate_limit failure_rate_limit(std::chrono::seconds(10));
        logstor_logger.log(log_level::warn, failure_rate_limit, "Cannot invalidate {}: {:t}. It is not free until an attempt succeeds",
                segment_id, f.get_exception());
        if (_stopping) {
            co_return false;
        }
        auto delay = co_await coroutine::as_future(sleep_abortable(_cfg.retry_delay, _retry_abort));
        delay.ignore_ready_future();
        if (_stopping) {
            co_return false;
        }
    }
}

void segment_invalidator::free_invalid(log_segment_id segment_id) noexcept {
    if (_allocator.free(segment_id)) {
        --_pending_free_count;
    }
}

} // namespace replica::logstor
