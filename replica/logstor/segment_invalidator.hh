/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>

#include <seastar/core/abort_source.hh>
#include <seastar/core/circular_buffer.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/util/noncopyable_function.hh>

#include "replica/logstor/segment_types.hh"
#include "seastarx.hh"

namespace replica::logstor {

class segment_allocator;

// Says if the first chunk of a freed segment can be valid, which means that a scan of the segment
// can find the records of its last use.
enum class first_chunk {
    can_be_valid,
    not_valid,
};

// Takes each freed segment of a shard, and gives the segment to the segment allocator only after
// the first chunk of the segment is not valid. So a scan finds no record of a segment that is on
// the free list.
//
// The segments wait in a queue, and the invalidator makes them invalid in the background, a few
// segments at a time. An invalidation that fails is repeated until it succeeds.
//
// The segment manager owns the invalidator, and gives it each segment that it frees. The
// invalidator refers to the allocator, which must outlive it.
class segment_invalidator {
public:
    // Makes the first chunk of the segment not valid. The change must be durable when the future
    // resolves.
    using invalidate_fn = noncopyable_function<future<>(log_segment_id)>;

    struct config {
        // The highest count of invalidations in flight. An invalidation is one small durable write,
        // and a few of them in flight supply free segments faster than the writes use them, also
        // on a drive whose durable writes are slow.
        size_t concurrency = 8;
        // After a failed invalidation, the next attempt of the same fiber comes after this delay,
        // so that a failure that lasts does not keep the shard busy with attempts that fail.
        std::chrono::milliseconds retry_delay = std::chrono::seconds(1);
        // The scheduling group that the invalidations run in.
        scheduling_group sg = default_scheduling_group();
    };

    struct stats {
        uint64_t failures{0};
    };

    segment_invalidator(config cfg, segment_allocator& allocator, invalidate_fn invalidate);

    // Makes room in the queue for `segment_count` segments. submit() does not allocate, so the
    // caller must make room for every segment that the shard has before it submits one.
    void reserve(size_t segment_count);

    // Starts the invalidations in the background.
    void start();

    // Waits for the invalidations in flight, and starts no other one. The segments that remain in
    // the queue are not given to the allocator.
    // A submit() after stop() keeps its segment in the queue.
    future<> stop();

    // Takes a freed segment. With first_chunk::not_valid the segment goes to the allocator before
    // submit() returns. With first_chunk::can_be_valid the segment waits in the queue.
    // The caller must submit a segment at most one time for each use of the segment.
    void submit(log_segment_id segment_id, first_chunk state) noexcept;

    // Returns the count of the segments that wait for their invalidation, with the segments whose
    // invalidation is in flight.
    size_t queue_size() const noexcept {
        return _queue.size() + _in_flight_count;
    }

    // Returns the count of the segments of queue_size() that go to the free list after their
    // invalidation. A retired segment is not one of them.
    uint64_t pending_free_count() const noexcept {
        return _pending_free_count;
    }

    const stats& get_stats() const noexcept {
        return _stats;
    }

private:
    const config _cfg;
    segment_allocator& _allocator;
    invalidate_fn _invalidate;

    // Holds each segment at most one time, so it never holds more segments than the room that
    // reserve() made.
    seastar::circular_buffer<log_segment_id> _queue;
    size_t _in_flight_count{0};
    uint64_t _pending_free_count{0};

    future<> _fibers{make_ready_future<>()};
    bool _stopping{false};
    // Ends the retry delay of a fiber when the invalidator stops.
    abort_source _retry_abort;
    // Wakes a fiber. Signal it when a segment goes into the queue, and when the invalidator stops.
    seastar::condition_variable _queue_changed;

    stats _stats;

    future<> run_fiber();

    // Repeats the invalidation of the segment until an attempt succeeds, with the retry delay
    // between the attempts. Returns false if the invalidator stopped before an attempt succeeded.
    future<bool> invalidate_until_done(log_segment_id segment_id);

    // Gives a segment whose first chunk is not valid to the allocator.
    void free_invalid(log_segment_id segment_id) noexcept;
};

} // namespace replica::logstor
