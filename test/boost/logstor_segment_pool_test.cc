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
#include <limits>
#include <stdexcept>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/timed_out_error.hh>
#include <seastar/core/with_timeout.hh>
#include <seastar/testing/on_internal_error.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/defer.hh>

#include "replica/logstor/segment_pool.hh"
#include "test/lib/eventually.hh"

using namespace replica::logstor;

namespace {

// The allocator and the pool do not write to a segment, so a segment of the test has no file, and
// its size is not used.
constexpr uint64_t test_segment_size = 128 * 1024;

// Gives segments over fake files, and records the segments that it opens.
struct test_opener final : segment_allocator::segment_opener {
    static constexpr uint64_t none = std::numeric_limits<uint64_t>::max();

    std::vector<log_segment_id> opens;
    // A segment at or above this id has a file whose format is not done.
    uint64_t not_ready_from = none;
    // open() fails for a segment at or above this id.
    uint64_t fail_open_from = none;
    // open() fails for every segment.
    bool fail_open = false;
    // open() of a segment at or above this id returns the segment only after resume_opens(), as
    // the open of a segment whose file is not formatted yet.
    uint64_t hold_open_from = none;
    shared_promise<> opens_resumed;

    bool is_ready(log_segment_id id) override {
        return id.value < not_ready_from;
    }

    future<seg_ptr> open(log_segment_id id) override {
        opens.push_back(id);
        if (fail_open || id.value >= fail_open_from) {
            return make_exception_future<seg_ptr>(std::runtime_error("open failed"));
        }
        if (id.value >= hold_open_from) {
            return opens_resumed.get_shared_future().then([id] {
                return make_lw_shared<segment>(id, seastar::file(), 0, test_segment_size);
            });
        }
        return make_ready_future<seg_ptr>(make_lw_shared<segment>(id, seastar::file(), 0, test_segment_size));
    }

    // Lets each open() that waits return its segment, and stops the hold of the later ones.
    void resume_opens() {
        if (hold_open_from != none) {
            hold_open_from = none;
            opens_resumed.set_value();
        }
    }
};

struct test_allocator {
    test_opener opener;
    segment_allocator alloc;
    abort_source as;

    explicit test_allocator(uint64_t configured_segment_count)
        : alloc(configured_segment_count, opener)
    {}

    seg_ptr allocate() {
        return alloc.allocate(as).get();
    }
};

// Starts a pool over a test allocator. With `configured_segment_count` equal to the capacity, the
// first refill fills the pool from the new segments, and after that a segment comes only when the
// test frees one.
struct test_pool {
    test_allocator ta;
    segment_pool p;

    test_pool(uint64_t configured_segment_count, segment_pool::config cfg)
        : ta(configured_segment_count)
        , p(cfg, ta.alloc)
    {
        p.start();
        // The destructor does not run when the constructor throws, so stop the refill here.
        try {
            BOOST_REQUIRE(eventually_true([&] { return p.size() == cfg.capacity; }));
        } catch (...) {
            p.stop().get();
            throw;
        }
    }

    // A failed check destroys the pool while an open() still waits, and the stop of the pool waits
    // for the refill, so the destructor resumes the opens first.
    ~test_pool() {
        ta.opener.resume_opens();
        p.stop().get();
    }

    seg_ptr take_now(write_source src) {
        auto f = p.take(src);
        BOOST_REQUIRE(f.available());
        return f.get();
    }

    // Returns the segment to the allocator, as the release of its last reference does.
    void free(seg_ptr seg) {
        auto id = seg->id();
        seg = nullptr;
        ta.alloc.free(id);
    }

    void wait_for_size(size_t size) {
        BOOST_REQUIRE(eventually_true([&] { return p.size() == size; }));
    }
};

// The wait is a coroutine, which the reactor resumes after the abort, so this function
// waits for the result.
bool is_aborted(future<seg_ptr>& f) {
    BOOST_REQUIRE(eventually_true([&] { return f.available(); }));
    BOOST_REQUIRE(f.failed());
    try {
        f.get();
    } catch (const abort_requested_exception&) {
        return true;
    } catch (...) {
    }
    return false;
}

// The time bound of the cases that test it.
// A case that checks a lower bound of time reads the time from lowres_clock, the clock of the
// timers of the pool, on which a timer never ends early. So the check needs no margin.
constexpr auto test_bound = std::chrono::milliseconds(100);

// Waits for `f`, checks that it failed with out_of_space_error, and returns the time at which the
// wait ended.
// A wait that does not end in a long time fails the case, so that a bug does not hang the case.
lowres_clock::time_point wait_for_out_of_space(future<seg_ptr> f) {
    auto result = with_timeout(lowres_clock::now() + std::chrono::seconds(30), std::move(f));
    BOOST_REQUIRE_THROW(result.get(), out_of_space_error);
    return lowres_clock::now();
}

// Waits for `f`, and returns true if it failed with seastar::timed_out_error.
// The function does not use with_timeout(), because with_timeout() fails with the same error.
bool is_timed_out(future<seg_ptr>& f) {
    BOOST_REQUIRE(eventually_true([&] { return f.available(); }));
    BOOST_REQUIRE(f.failed());
    try {
        f.get();
    } catch (const seastar::timed_out_error&) {
        return true;
    } catch (...) {
    }
    return false;
}

} // namespace

BOOST_AUTO_TEST_SUITE(logstor_segment_pool_test)

// Checks that the allocator opens the new segments in order, then the free ones, and waits for a
// free segment when both are used up.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_allocates_new_then_free_then_waits) {
    test_allocator ta(2);
    auto s0 = ta.allocate();
    auto s1 = ta.allocate();
    BOOST_REQUIRE_EQUAL(s0->id().value, 0);
    BOOST_REQUIRE_EQUAL(s1->id().value, 1);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 0);

    auto waiting = ta.alloc.allocate(ta.as);
    BOOST_REQUIRE(!waiting.available());

    auto id0 = s0->id();
    s0 = nullptr;
    BOOST_REQUIRE(ta.alloc.free(id0));
    BOOST_REQUIRE_EQUAL(waiting.get()->id().value, 0);
    BOOST_REQUIRE_EQUAL(ta.alloc.free_count(), 0);
}

// Checks that a new segment whose file is not ready is not used, and the allocator uses a free
// segment without a call to open(), and that the new segment is allocated when its file is ready.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_uses_a_free_segment_when_the_new_one_is_not_ready) {
    test_allocator ta(3);
    auto s0 = ta.allocate();
    auto id0 = s0->id();
    s0 = nullptr;
    ta.alloc.free(id0);

    ta.opener.not_ready_from = 1;
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 0);
    BOOST_REQUIRE_EQUAL(ta.opener.opens.size(), 2);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 2);

    ta.opener.not_ready_from = test_opener::none;
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 1);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 1);
}

// Checks that a new segment whose file is not ready is opened, which waits for the format, when no
// free segment can be used instead.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_opens_a_new_segment_that_is_not_ready_when_nothing_is_free) {
    test_allocator ta(2);
    ta.opener.not_ready_from = 0;
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 0);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 1);
}

// Checks that a new segment for which open() fails is not used, and the allocator uses a free
// segment and tries the new segment again later.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_uses_a_free_segment_when_the_new_one_fails) {
    test_allocator ta(3);
    auto s0 = ta.allocate();
    auto id0 = s0->id();
    s0 = nullptr;
    ta.alloc.free(id0);

    ta.opener.fail_open_from = 1;
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 0);
    BOOST_REQUIRE_EQUAL(ta.opener.opens.size(), 3);
    BOOST_REQUIRE_EQUAL(ta.opener.opens[1].value, 1);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 2);

    ta.opener.fail_open_from = test_opener::none;
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 1);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 1);
}

// Checks that a new segment whose open fails fails the allocation when no free segment can be used
// instead.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_fails_when_the_new_segment_fails_and_nothing_is_free) {
    test_allocator ta(2);
    ta.opener.fail_open = true;
    BOOST_REQUIRE_THROW(ta.allocate(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 2);
}

// Checks that a free segment whose open fails goes back to the free list.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_returns_a_free_segment_whose_open_fails) {
    test_allocator ta(1);
    auto s0 = ta.allocate();
    auto id0 = s0->id();
    s0 = nullptr;
    ta.alloc.free(id0);

    ta.opener.fail_open = true;
    BOOST_REQUIRE_THROW(ta.allocate(), std::runtime_error);
    BOOST_REQUIRE_EQUAL(ta.alloc.free_count(), 1);
    ta.opener.fail_open = false;
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 0);
}

// Checks that an abort ends a wait for a free segment, and that a later allocation with the aborted
// source fails at once if it must wait, but gives a segment that it can give without a wait.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_abort_ends_the_wait) {
    test_allocator ta(1);
    auto s0 = ta.allocate();
    auto waiting = ta.alloc.allocate(ta.as);
    BOOST_REQUIRE(!waiting.available());
    ta.as.request_abort();
    BOOST_REQUIRE_THROW(waiting.get(), abort_requested_exception);
    BOOST_REQUIRE_THROW(ta.allocate(), abort_requested_exception);

    auto id0 = s0->id();
    s0 = nullptr;
    ta.alloc.free(id0);
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 0);
}

// Checks that an abort fails a wait for a free segment also when a segment is freed after the abort
// and before the wait resumes, and that the freed segment stays on the free list.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_abort_fails_the_wait_when_a_segment_is_freed_after_it) {
    test_allocator ta(1);
    auto s0 = ta.allocate();
    auto waiting = ta.alloc.allocate(ta.as);
    BOOST_REQUIRE(!waiting.available());
    ta.as.request_abort();
    auto id0 = s0->id();
    s0 = nullptr;
    ta.alloc.free(id0);
    BOOST_REQUIRE_THROW(waiting.get(), abort_requested_exception);
    BOOST_REQUIRE_EQUAL(ta.alloc.free_count(), 1);
}

// Checks that the allocator takes a new segment before a free segment when it can use both, which
// is the order of the class comment.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_takes_a_new_segment_before_a_free_one) {
    test_allocator ta(3);
    auto s0 = ta.allocate();
    auto id0 = s0->id();
    s0 = nullptr;
    ta.alloc.free(id0);

    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 1);
    BOOST_REQUIRE_EQUAL(ta.alloc.free_count(), 1);
}

// Checks that the first new segment comes after the segments that recovery found.
// Recovery can find more segments than the configured count, in the files of an earlier, larger
// configuration, and then the allocator has no new segment.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_starts_after_the_found_segments) {
    test_allocator ta(4);
    ta.alloc.set_found_segment_count(2);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 2);
    BOOST_REQUIRE_EQUAL(ta.allocate()->id().value, 2);

    test_allocator smaller(2);
    smaller.alloc.set_found_segment_count(3);
    BOOST_REQUIRE_EQUAL(smaller.alloc.new_count(), 0);
}

// Checks that free() retires a segment at or above the configured count, so that the segment does
// not go to the free list and free() returns false.
SEASTAR_THREAD_TEST_CASE(test_segment_allocator_retires_a_segment_outside_the_configured_count) {
    test_allocator ta(2);
    BOOST_REQUIRE(ta.alloc.free(log_segment_id(1)));
    BOOST_REQUIRE(!ta.alloc.free(log_segment_id(2)));
    BOOST_REQUIRE_EQUAL(ta.alloc.free_count(), 1);
}

// Checks that the pool fills itself to its capacity, and refills after a call to take().
SEASTAR_THREAD_TEST_CASE(test_segment_pool_refills_itself) {
    test_pool tp(6, {.capacity = 4, .compaction_reserve = 1});
    BOOST_REQUIRE_EQUAL(tp.ta.opener.opens.size(), 4);
    auto seg = tp.take_now(write_source::normal);
    tp.wait_for_size(4);
    BOOST_REQUIRE_EQUAL(tp.ta.opener.opens.size(), 5);
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().segments_put, 5);
}

// Checks that the available counts include the free segments and the new segments, and that the
// count of a source does not include the segments of its reserve.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_counts_the_free_and_the_new_segments) {
    test_pool tp(5, {.capacity = 2, .compaction_reserve = 1});
    auto seg = tp.take_now(write_source::normal);
    tp.wait_for_size(2);
    // The pool is full, so the freed segment stays on the free list.
    tp.free(std::move(seg));
    BOOST_REQUIRE_EQUAL(tp.ta.alloc.free_count(), 1);
    BOOST_REQUIRE_EQUAL(tp.ta.alloc.new_count(), 2);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(), 5);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::normal), 4);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::compaction), 5);
}

// Checks that the count of a source leaves out its reserve also when the pool holds fewer segments
// than the reserve. Here the refill fails, so the pool stays empty and the new segments stay with the
// allocator.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_count_of_a_source_leaves_out_the_reserve_of_an_empty_pool) {
    test_allocator ta(4);
    ta.opener.fail_open = true;
    segment_pool p({.capacity = 4, .compaction_reserve = 2, .refill_retry_delay = std::chrono::hours(1)}, ta.alloc);
    p.start();
    auto stop_pool = defer([&p] noexcept { p.stop().get(); });
    BOOST_REQUIRE(eventually_true([&] { return p.get_stats().refill_failures >= 1; }));
    BOOST_REQUIRE_EQUAL(p.size(), 0);
    BOOST_REQUIRE_EQUAL(ta.alloc.new_count(), 4);
    BOOST_REQUIRE_EQUAL(p.available_segment_count(), 4);
    BOOST_REQUIRE_EQUAL(p.available_segment_count(write_source::normal), 2);
    BOOST_REQUIRE_EQUAL(p.available_segment_count(write_source::compaction), 4);
}

// Checks that normal writes leave the compaction reserve in the pool, and that compaction takes it.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_keeps_the_compaction_reserve) {
    test_pool tp(4, {.capacity = 4, .compaction_reserve = 2});
    auto n0 = tp.take_now(write_source::normal);
    auto n1 = tp.take_now(write_source::normal);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::normal), 0);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::compaction), 2);

    auto waiting = tp.p.take(write_source::normal);
    BOOST_REQUIRE(!waiting.available());
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().segments_wait[static_cast<size_t>(write_source::normal)], 1);

    auto c0 = tp.take_now(write_source::compaction);
    auto c1 = tp.take_now(write_source::compaction);
    BOOST_REQUIRE_EQUAL(tp.p.size(), 0);
    BOOST_REQUIRE(!waiting.available());

    // The pool must hold more than the reserve before the normal write gets a segment.
    tp.free(std::move(c0));
    tp.free(std::move(c1));
    tp.wait_for_size(2);
    BOOST_REQUIRE(!waiting.available());
    tp.free(std::move(n0));
    BOOST_REQUIRE(eventually_true([&] { return waiting.available(); }));
    // The pool is a queue, and the first segment that the test freed was the first compaction
    // segment.
    BOOST_REQUIRE_EQUAL(waiting.get()->id().value, 2);
    BOOST_REQUIRE_EQUAL(tp.p.size(), 2);
}

// Checks that the separator takes from the separator reserve and leaves the compaction reserve, and
// that normal writes leave both.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_keeps_the_separator_reserve) {
    test_pool tp(4, {.capacity = 4, .compaction_reserve = 1, .separator_reserve = 1});
    BOOST_REQUIRE_EQUAL(tp.p.reserve_for(write_source::normal), 2);
    BOOST_REQUIRE_EQUAL(tp.p.reserve_for(write_source::separator), 1);
    BOOST_REQUIRE_EQUAL(tp.p.reserve_for(write_source::compaction), 0);

    auto n0 = tp.take_now(write_source::normal);
    auto n1 = tp.take_now(write_source::normal);
    auto nw = tp.p.take(write_source::normal);
    BOOST_REQUIRE(!nw.available());
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::separator), 1);

    auto s0 = tp.take_now(write_source::separator);
    auto sw = tp.p.take(write_source::separator);
    BOOST_REQUIRE(!sw.available());
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().segments_wait[static_cast<size_t>(write_source::separator)], 1);

    auto c0 = tp.take_now(write_source::compaction);
    BOOST_REQUIRE_EQUAL(tp.p.size(), 0);

    // The pool serves the separator above the compaction reserve, and the normal write above both
    // reserves.
    tp.free(std::move(c0));
    tp.wait_for_size(1);
    BOOST_REQUIRE(!sw.available() && !nw.available());
    tp.free(std::move(s0));
    BOOST_REQUIRE(eventually_true([&] { return sw.available(); }));
    sw.get();
    BOOST_REQUIRE_EQUAL(tp.p.size(), 1);
    BOOST_REQUIRE(!nw.available());
    tp.free(std::move(n0));
    tp.wait_for_size(2);
    BOOST_REQUIRE(!nw.available());
    tp.free(std::move(n1));
    BOOST_REQUIRE(eventually_true([&] { return nw.available(); }));
    nw.get();
}

// Checks that a new segment goes to a waiting compaction before a waiting separator flush, and to
// the flush before a waiting normal write, and that the waiters of a tier are served in arrival
// order.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_serves_the_tiers_in_order_and_then_in_arrival_order) {
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1});
    auto n = tp.take_now(write_source::normal);
    auto c = tp.take_now(write_source::compaction);

    auto w1 = tp.p.take(write_source::normal);
    auto sw = tp.p.take(write_source::separator);
    auto cw = tp.p.take(write_source::compaction);
    auto w2 = tp.p.take(write_source::streaming);
    BOOST_REQUIRE(!w1.available() && !sw.available() && !cw.available() && !w2.available());

    tp.free(std::move(n));
    BOOST_REQUIRE(eventually_true([&] { return cw.available(); }));
    auto c2 = cw.get();
    BOOST_REQUIRE(!w1.available() && !sw.available() && !w2.available());

    // Here the separator and the normal writes take segments above the same reserve, and the pool
    // serves the separator first.
    tp.free(std::move(c));
    tp.wait_for_size(1);
    BOOST_REQUIRE(!w1.available() && !sw.available());

    tp.free(std::move(c2));
    BOOST_REQUIRE(eventually_true([&] { return sw.available(); }));
    auto s = sw.get();
    BOOST_REQUIRE(!w1.available() && !w2.available());

    tp.free(std::move(s));
    BOOST_REQUIRE(eventually_true([&] { return w1.available(); }));
    auto n1 = w1.get();
    BOOST_REQUIRE(!w2.available());

    tp.free(std::move(n1));
    BOOST_REQUIRE(eventually_true([&] { return w2.available(); }));
    w2.get();
}

// Checks that an abort ends only the wait of the aborted consumer, and that a call to take() with
// an abort that was requested before fails at once.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_abort_ends_only_the_aborted_wait) {
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1});
    auto n = tp.take_now(write_source::normal);
    auto c = tp.take_now(write_source::compaction);

    abort_source as;
    auto w1 = tp.p.take(write_source::compaction, &as);
    auto w2 = tp.p.take(write_source::compaction);
    BOOST_REQUIRE(!w1.available() && !w2.available());

    as.request_abort();
    BOOST_REQUIRE(is_aborted(w1));
    BOOST_REQUIRE(!w2.available());

    auto w3 = tp.p.take(write_source::compaction, &as);
    BOOST_REQUIRE(is_aborted(w3));

    tp.free(std::move(c));
    BOOST_REQUIRE(eventually_true([&] { return w2.available(); }));
    w2.get();
}

// Checks that several compactions can wait for a segment of an empty pool at the same time, and
// that each freed segment goes to one waiter, in arrival order.
// A waiter must not fail while it waits, as it did when the pool kept its segments in a
// seastar::queue, which allows only one waiter (SCYLLADB-5865).
SEASTAR_THREAD_TEST_CASE(test_segment_pool_serves_many_waiting_compactions) {
    constexpr size_t waiter_count = 8;
    test_pool tp(waiter_count, {.capacity = waiter_count, .compaction_reserve = 2});
    std::vector<seg_ptr> taken;
    for (size_t i = 0; i < waiter_count; ++i) {
        taken.push_back(tp.take_now(write_source::compaction));
    }

    std::vector<future<seg_ptr>> waiters;
    for (size_t i = 0; i < waiter_count; ++i) {
        waiters.push_back(tp.p.take(write_source::compaction));
    }

    for (size_t i = 0; i < waiter_count; ++i) {
        const auto freed_id = taken[i]->id();
        tp.free(std::move(taken[i]));
        BOOST_REQUIRE(eventually_true([&] { return waiters[i].available(); }));
        for (size_t j = i + 1; j < waiter_count; ++j) {
            BOOST_REQUIRE(!waiters[j].available());
        }
        BOOST_REQUIRE_EQUAL(waiters[i].get()->id().value, freed_id.value);
    }
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().segments_wait[static_cast<size_t>(write_source::compaction)], waiter_count);
}

// Checks that a failed refill fails the consumers that wait at that time, and that a consumer that
// starts to wait after it waits for the next attempt.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_failed_refill_fails_the_waiters) {
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1, .refill_retry_delay = std::chrono::milliseconds(10)});
    auto n = tp.take_now(write_source::normal);
    auto c = tp.take_now(write_source::compaction);
    auto w1 = tp.p.take(write_source::normal);
    auto cw = tp.p.take(write_source::compaction);

    tp.ta.opener.fail_open = true;
    tp.free(std::move(n));
    BOOST_REQUIRE(eventually_true([&] { return w1.available() && cw.available(); }));
    BOOST_REQUIRE_THROW(w1.get(), std::runtime_error);
    BOOST_REQUIRE_THROW(cw.get(), std::runtime_error);
    // The refill tries again after each short delay, so it can fail again before this check.
    BOOST_REQUIRE_GE(tp.p.get_stats().refill_failures, 1);

    auto w2 = tp.p.take(write_source::compaction);
    BOOST_REQUIRE(!w2.available());
    tp.ta.opener.fail_open = false;
    // The next attempt, after the retry delay, succeeds.
    BOOST_REQUIRE(eventually_true([&] { return w2.available(); }));
    w2.get();
}

// Checks that a pool whose capacity is not larger than its two reserves together cannot be made,
// because a normal write could never take a segment from it. That is an internal error, which does
// not abort the test here.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_capacity_must_exceed_the_reserves) {
    seastar::testing::scoped_no_abort_on_internal_error no_abort;
    test_allocator ta(4);
    BOOST_REQUIRE_THROW(segment_pool({.capacity = 3, .compaction_reserve = 2, .separator_reserve = 1}, ta.alloc), std::runtime_error);
    segment_pool p({.capacity = 4, .compaction_reserve = 2, .separator_reserve = 1}, ta.alloc);
    BOOST_REQUIRE_EQUAL(p.size(), 0);
}

// Checks that a call to take() after the pool stopped fails at once, and that a consumer that waits
// when the pool stops fails. Both are internal errors, which do not abort the test here.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_take_after_stop_fails) {
    seastar::testing::scoped_no_abort_on_internal_error no_abort;
    test_allocator ta(1);
    segment_pool p({.capacity = 1}, ta.alloc);
    p.start();
    // The test stops the pool itself below, so the guard stops the pool only when a check fails
    // before that.
    auto stop_pool = defer([&p] noexcept { p.stop().get(); });
    BOOST_REQUIRE(eventually_true([&] { return p.size() == 1; }));
    auto seg = p.take(write_source::normal).get();
    auto waiting = p.take(write_source::normal);
    BOOST_REQUIRE(!waiting.available());

    stop_pool.cancel();
    p.stop().get();
    BOOST_REQUIRE_THROW(waiting.get(), std::runtime_error);
    BOOST_REQUIRE_THROW(p.take(write_source::normal).get(), std::runtime_error);
}

// Checks that the refill keeps running when an allocation fails at any point while it runs, and
// that no segment is lost.
// The pool holds one of its two segments, and the allocator has no free segment and no new segment,
// so the refill waits in the allocator for a free segment. Then the test does these steps:
// - The test frees a segment, which ends that wait, so the refill fills the pool and waits for a
//   take.
// - The test takes a segment, which wakes the refill, and the allocator waits for a free segment
//   again.
// The sweep fails the allocations from a later one in each round, until no allocation fails.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_refill_survives_allocation_failures) {
    auto& injector = memory::local_failure_injector();
    auto let_the_refill_run = [] {
        for (int i = 0; i < 50; ++i) {
            seastar::thread::yield();
        }
    };
    for (uint64_t round = 0; ; ++round) {
        test_pool tp(2, {.capacity = 2, .refill_retry_delay = std::chrono::milliseconds(10)});
        auto freed = tp.take_now(write_source::normal);
        let_the_refill_run();

        injector.fail_after(round);
        auto cancel = defer([&injector] noexcept { injector.cancel(); });
        // free(), take() and yield() do not allocate, so the failures reach only the refill.
        tp.free(std::move(freed));
        let_the_refill_run();
        auto taken = tp.p.take(write_source::normal);
        let_the_refill_run();
        const bool injected = injector.failed();
        injector.cancel();

        // The pool held a segment at the take, also when the refill failed.
        BOOST_REQUIRE(taken.available());
        tp.free(taken.get());
        tp.wait_for_size(2);
        BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(), 2);
        if (!injected) {
            BOOST_TEST_MESSAGE(fmt::format("The sweep ended after {} rounds", round));
            break;
        }
    }
}

// Checks that the waits of normal writes, of streams and of the separator fail with
// out_of_space_error when no segment reaches their tier for the time bound, and that the wait of
// compaction does not fail. A take after the failure waits for a full bound again.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_bound_fails_the_waits_of_all_consumers_but_compaction) {
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1, .out_of_space_timeout = test_bound});
    auto n = tp.take_now(write_source::normal);
    auto c = tp.take_now(write_source::compaction);
    auto nw = tp.p.take(write_source::normal);
    auto stw = tp.p.take(write_source::streaming);
    auto sw = tp.p.take(write_source::separator);
    auto cw = tp.p.take(write_source::compaction);

    wait_for_out_of_space(std::move(nw));
    wait_for_out_of_space(std::move(stw));
    wait_for_out_of_space(std::move(sw));
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().out_of_space, 3);
    BOOST_REQUIRE(!cw.available());

    for (auto source : {write_source::normal, write_source::separator}) {
        const auto retry_time = lowres_clock::now();
        BOOST_REQUIRE(wait_for_out_of_space(tp.p.take(source)) >= retry_time + test_bound);
    }
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().out_of_space, 5);
    BOOST_REQUIRE(!cw.available());

    // The pool must have no waiter when it stops, so the case serves the wait that has no bound.
    tp.free(std::move(n));
    BOOST_REQUIRE(eventually_true([&] { return cw.available(); }));
    cw.get();
}

// Checks that a segment that compaction takes does not start the bound of the other tiers again,
// because the bound measures the progress of a tier. Compaction takes a segment many times while
// a normal write and a separator flush wait, and both fail before the case stops the compactions.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_compaction_takes_do_not_extend_the_bound_of_other_tiers) {
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1, .out_of_space_timeout = test_bound});
    auto n = tp.take_now(write_source::normal);
    auto seg = tp.take_now(write_source::compaction);
    auto nw = tp.p.take(write_source::normal);
    auto sw = tp.p.take(write_source::separator);

    const auto limit = lowres_clock::now() + std::chrono::seconds(30);
    uint64_t compaction_takes = 0;
    while (!(nw.available() && sw.available()) && lowres_clock::now() < limit) {
        auto cw = tp.p.take(write_source::compaction);
        tp.free(std::move(seg));
        BOOST_REQUIRE(eventually_true([&] { return cw.available(); }));
        seg = cw.get();
        ++compaction_takes;
    }
    BOOST_REQUIRE(nw.available() && sw.available());
    wait_for_out_of_space(std::move(nw));
    wait_for_out_of_space(std::move(sw));
    BOOST_REQUIRE_GT(compaction_takes, 1);
}

// Checks that a segment that reaches the tier of the normal writes starts their bound again. Of two
// waiting normal writes, the second one fails one bound after the first one gets a segment, not one
// bound after the second one started to wait.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_segment_of_the_tier_starts_the_bound_again) {
    // The bound is longer than in the other cases, so that the delay below cannot reach it on a
    // slow machine.
    constexpr auto bound = std::chrono::milliseconds(500);
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1, .out_of_space_timeout = bound});
    auto n = tp.take_now(write_source::normal);
    auto w1 = tp.p.take(write_source::normal);
    auto w2 = tp.p.take(write_source::normal);

    // The segment must come after the waits start, because only then a bound that starts again
    // ends later than a bound that does not.
    seastar::sleep(bound / 2).get();
    const auto free_time = lowres_clock::now();
    tp.free(std::move(n));
    BOOST_REQUIRE(eventually_true([&] { return w1.available(); }));
    w1.get();
    BOOST_REQUIRE(wait_for_out_of_space(std::move(w2)) >= free_time + bound);
}

// Checks that a wait in an empty queue gets a full bound, also when the timer of the tier still
// runs for a wait that ended by its abort.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_wait_after_an_abort_gets_a_full_bound) {
    // The bound is longer than in the other cases, so that the delay below cannot reach it on a
    // slow machine.
    constexpr auto bound = std::chrono::milliseconds(500);
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1, .out_of_space_timeout = bound});
    auto n = tp.take_now(write_source::normal);
    abort_source as;
    auto w1 = tp.p.take(write_source::normal, &as);
    as.request_abort();
    BOOST_REQUIRE(is_aborted(w1));

    // The next take must come after the timer started for the aborted wait, because only then a
    // full bound ends later than the timer of the aborted wait.
    seastar::sleep(bound / 2).get();
    const auto take_time = lowres_clock::now();
    BOOST_REQUIRE(wait_for_out_of_space(tp.p.take(write_source::normal)) >= take_time + bound);
}

// Checks that the waits fail with a timeout, and not with out_of_space_error, when no segment
// reaches their tier for the time bound while the tier has available segments. The refill waits in
// the open of a new segment, as it waits for the format of a new file.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_bound_fails_the_waits_with_a_timeout_when_the_tier_has_segments) {
    test_pool tp(4, {.capacity = 2, .compaction_reserve = 1, .out_of_space_timeout = test_bound});
    tp.ta.opener.hold_open_from = 2;
    auto n = tp.take_now(write_source::normal);
    auto nw = tp.p.take(write_source::normal);
    auto stw = tp.p.take(write_source::streaming);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::normal), 2);

    BOOST_REQUIRE(is_timed_out(nw));
    BOOST_REQUIRE(is_timed_out(stw));
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().out_of_space, 0);

    // The store continues when the open ends.
    tp.ta.opener.resume_opens();
    tp.wait_for_size(2);
    tp.take_now(write_source::normal);
}

// Checks that the waits fail with out_of_space_error when the only available segments are the ones
// that the tier must leave to the reserve, also when one of them is a new segment that the refill
// did not open yet.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_bound_fails_the_waits_as_out_of_space_when_only_the_reserve_has_segments) {
    test_pool tp(4, {.capacity = 3, .compaction_reserve = 2, .out_of_space_timeout = test_bound});
    tp.ta.opener.hold_open_from = 3;
    auto n = tp.take_now(write_source::normal);
    auto c1 = tp.take_now(write_source::compaction);
    auto c2 = tp.take_now(write_source::compaction);
    auto nw = tp.p.take(write_source::normal);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(), 1);
    BOOST_REQUIRE_EQUAL(tp.p.available_segment_count(write_source::normal), 0);

    wait_for_out_of_space(std::move(nw));
    BOOST_REQUIRE_EQUAL(tp.p.get_stats().out_of_space, 1);

    tp.ta.opener.resume_opens();
    tp.wait_for_size(1);
}

// Checks that a wait does not fail when the configuration sets no time bound.
SEASTAR_THREAD_TEST_CASE(test_segment_pool_wait_has_no_bound_without_a_timeout) {
    test_pool tp(2, {.capacity = 2, .compaction_reserve = 1});
    auto n = tp.take_now(write_source::normal);
    auto nw = tp.p.take(write_source::normal);
    seastar::sleep(3 * test_bound).get();
    BOOST_REQUIRE(!nw.available());
    tp.free(std::move(n));
    BOOST_REQUIRE(eventually_true([&] { return nw.available(); }));
    nw.get();
}

BOOST_AUTO_TEST_SUITE_END()
