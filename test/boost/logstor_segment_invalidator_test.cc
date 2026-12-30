/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// combined_tests has the main function.
#undef SEASTAR_TESTING_MAIN

#include <boost/test/unit_test.hpp>

#include <chrono>
#include <deque>
#include <stdexcept>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>
#include <seastar/testing/thread_test_case.hh>

#include "replica/logstor/segment_invalidator.hh"
#include "replica/logstor/segment_pool.hh"
#include "test/lib/eventually.hh"

using namespace replica::logstor;

namespace {

// The allocator and the invalidator do not write to a segment, so a segment of the test has no
// file, and its size is not used.
constexpr uint64_t test_segment_size = 128 * 1024;

struct test_opener final : segment_allocator::segment_opener {
    bool is_ready(log_segment_id) override {
        return true;
    }

    future<seg_ptr> open(log_segment_id id) override {
        return make_ready_future<seg_ptr>(make_lw_shared<segment>(id, seastar::file(), 0, test_segment_size));
    }
};

// The invalidation of the test. It records its calls, and a test can make the calls fail or wait.
struct test_invalidation {
    std::vector<log_segment_id> calls;
    // The count of the next calls that fail.
    size_t failures_left = 0;
    // While it is set, a call that does not fail waits until release_blocked().
    bool block = false;
    std::deque<promise<>> blocked;

    future<> invalidate(log_segment_id id) {
        calls.push_back(id);
        if (failures_left > 0) {
            --failures_left;
            return make_exception_future<>(std::runtime_error("invalidation failed"));
        }
        if (block) {
            blocked.emplace_back();
            return blocked.back().get_future();
        }
        return make_ready_future<>();
    }

    // Ends the calls that wait, and lets the calls after them end at once.
    void release_blocked() {
        block = false;
        for (auto& pr : blocked) {
            pr.set_value();
        }
        blocked.clear();
    }
};

enum class start_invalidator { yes, no };

// An invalidator over an allocator of `configured_segment_count` segments, with room in its queue
// for `segment_count` segments.
struct test_invalidator {
    test_opener opener;
    segment_allocator alloc;
    test_invalidation invalidation;
    segment_invalidator inv;
    abort_source as;
    bool stopped = false;

    test_invalidator(uint64_t configured_segment_count, size_t segment_count, segment_invalidator::config cfg = {},
            start_invalidator start = start_invalidator::yes)
        : alloc(configured_segment_count, opener)
        , inv(cfg, alloc, [this] (log_segment_id id) { return invalidation.invalidate(id); })
    {
        inv.reserve(segment_count);
        if (start == start_invalidator::yes) {
            inv.start();
        }
    }

    ~test_invalidator() {
        if (!stopped) {
            invalidation.release_blocked();
            inv.stop().get();
        }
    }

    future<> stop() {
        stopped = true;
        return inv.stop();
    }

    void wait_for_calls(size_t count) {
        BOOST_REQUIRE(eventually_true([&] { return invalidation.calls.size() == count; }));
    }

    void wait_for_free_count(uint64_t count) {
        BOOST_REQUIRE(eventually_true([&] { return alloc.free_count() == count; }));
    }
};

} // namespace

BOOST_AUTO_TEST_SUITE(logstor_segment_invalidator_test)

// Checks that a segment whose first chunk can be valid goes to the free list only after its
// invalidation ended, so an allocation that waits for a free segment gets it only then.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_frees_a_segment_only_after_its_invalidation) {
    test_invalidator ti(1, 1);
    auto seg = ti.alloc.allocate(ti.as).get();
    const auto id = seg->id();
    seg = nullptr;
    auto waiting = ti.alloc.allocate(ti.as);

    ti.invalidation.block = true;
    ti.inv.submit(id, first_chunk::can_be_valid);
    ti.wait_for_calls(1);
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 0);
    BOOST_REQUIRE(!waiting.available());
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 1);
    BOOST_REQUIRE_EQUAL(ti.inv.pending_free_count(), 1);

    ti.invalidation.release_blocked();
    BOOST_REQUIRE_EQUAL(waiting.get()->id().value, id.value);
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 0);
    BOOST_REQUIRE_EQUAL(ti.inv.pending_free_count(), 0);
}

// Checks that a segment whose first chunk is not valid goes to the free list in the call, with no
// invalidation.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_frees_a_segment_that_is_not_valid_at_once) {
    test_invalidator ti(2, 2);
    ti.inv.submit(log_segment_id(1), first_chunk::not_valid);
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 1);
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 0);
    BOOST_REQUIRE_EQUAL(ti.inv.pending_free_count(), 0);
    BOOST_REQUIRE(ti.invalidation.calls.empty());
}

// Checks that the segments that are submitted before the start wait in the queue, and that the
// start invalidates them in the order of the queue.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_invalidates_the_segments_that_wait_at_the_start) {
    test_invalidator ti(3, 3, {.concurrency = 1}, start_invalidator::no);
    for (uint32_t id : {2, 0, 1}) {
        ti.inv.submit(log_segment_id(id), first_chunk::can_be_valid);
    }
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 3);
    BOOST_REQUIRE_EQUAL(ti.inv.pending_free_count(), 3);
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 0);

    ti.inv.start();
    ti.wait_for_free_count(3);
    BOOST_REQUIRE(ti.invalidation.calls == std::vector<log_segment_id>({log_segment_id(2), log_segment_id(0), log_segment_id(1)}));
}

// Checks that the invalidator keeps at most the configured count of invalidations in flight.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_limits_the_invalidations_in_flight) {
    test_invalidator ti(3, 3, {.concurrency = 2});
    ti.invalidation.block = true;
    for (uint32_t id = 0; id < 3; ++id) {
        ti.inv.submit(log_segment_id(id), first_chunk::can_be_valid);
    }
    ti.wait_for_calls(2);
    // Gives a third invalidation the time to start, if the limit did not hold.
    seastar::thread::yield();
    BOOST_REQUIRE_EQUAL(ti.invalidation.calls.size(), 2);
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 3);

    ti.invalidation.release_blocked();
    ti.wait_for_free_count(3);
    BOOST_REQUIRE_EQUAL(ti.invalidation.calls.size(), 3);
}

// Checks that a failed invalidation is repeated until it succeeds, and that the segment is not free
// before that.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_repeats_a_failed_invalidation) {
    test_invalidator ti(1, 1, {.retry_delay = std::chrono::milliseconds(1)});
    ti.invalidation.failures_left = 2;
    ti.invalidation.block = true;
    ti.inv.submit(log_segment_id(0), first_chunk::can_be_valid);

    ti.wait_for_calls(3);
    BOOST_REQUIRE_EQUAL(ti.inv.get_stats().failures, 2);
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 0);
    BOOST_REQUIRE_EQUAL(ti.inv.pending_free_count(), 1);

    ti.invalidation.release_blocked();
    ti.wait_for_free_count(1);
    BOOST_REQUIRE_EQUAL(ti.invalidation.calls.size(), 3);
}

// Checks that a retired segment is invalidated and does not go to the free list, and that it is
// not counted as a segment that becomes free.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_invalidates_a_retired_segment_and_does_not_free_it) {
    test_invalidator ti(1, 4);
    ti.invalidation.block = true;
    ti.inv.submit(log_segment_id(3), first_chunk::can_be_valid);
    ti.wait_for_calls(1);
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 1);
    BOOST_REQUIRE_EQUAL(ti.inv.pending_free_count(), 0);

    ti.invalidation.release_blocked();
    BOOST_REQUIRE(eventually_true([&] { return ti.inv.queue_size() == 0; }));
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 0);
}

// Checks that stop() waits for the invalidation in flight, whose segment becomes free, and that it
// starts no invalidation of the segments that remain in the queue, also for a segment that is
// submitted after the stop.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_stop_waits_for_the_invalidation_in_flight) {
    test_invalidator ti(3, 3, {.concurrency = 1});
    ti.invalidation.block = true;
    ti.inv.submit(log_segment_id(0), first_chunk::can_be_valid);
    ti.inv.submit(log_segment_id(1), first_chunk::can_be_valid);
    ti.wait_for_calls(1);

    auto stopped = ti.stop();
    seastar::thread::yield();
    BOOST_REQUIRE(!stopped.available());

    ti.invalidation.release_blocked();
    stopped.get();
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 1);
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 1);

    ti.inv.submit(log_segment_id(2), first_chunk::can_be_valid);
    seastar::thread::yield();
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 2);
    BOOST_REQUIRE_EQUAL(ti.invalidation.calls.size(), 1);
}

// Checks that stop() ends the retry delay of a segment whose invalidation fails, and that the
// segment stays in the queue.
SEASTAR_THREAD_TEST_CASE(test_segment_invalidator_stop_ends_the_retry_delay) {
    test_invalidator ti(1, 1, {.retry_delay = std::chrono::hours(1)});
    ti.invalidation.failures_left = 1;
    ti.inv.submit(log_segment_id(0), first_chunk::can_be_valid);
    BOOST_REQUIRE(eventually_true([&] { return ti.inv.get_stats().failures == 1; }));

    ti.stop().get();
    BOOST_REQUIRE_EQUAL(ti.invalidation.calls.size(), 1);
    BOOST_REQUIRE_EQUAL(ti.inv.queue_size(), 1);
    BOOST_REQUIRE_EQUAL(ti.alloc.free_count(), 0);
}

BOOST_AUTO_TEST_SUITE_END()
