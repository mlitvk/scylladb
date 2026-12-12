/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <memory>
#include <optional>

#include <absl/container/flat_hash_map.h>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/util/noncopyable_function.hh>

#include "mutation_writer/token_group_based_splitting_writer.hh"
#include "replica/logstor/compaction.hh"
#include "replica/logstor/compaction_driver.hh"
#include "replica/logstor/compaction_policy.hh"
#include "replica/logstor/compaction_rate_controller.hh"
#include "replica/logstor/segment_types.hh"
#include "replica/logstor/write_buffer.hh"
#include "utils/observable.hh"
#include "utils/updateable_value.hh"

// An internal header of the segment manager. It holds compaction_manager_impl, which implements
// the compaction_manager interface of compaction.hh. Only the source files of the segment manager
// include this header.

namespace replica::logstor {

class segment_manager_impl;

class compaction_manager_impl : public compaction_manager, private compaction_driver::host {
public:

    struct compaction_config {
        bool compaction_enabled;
        // The space floor as a fraction of the disk.
        utils::updateable_value<double> compaction_space_floor;
        // A segment is a candidate for automatic compaction while its utilization is at most
        // this, see compaction_rate_controller.
        utils::updateable_value<double> compaction_utilization_threshold;
        // The threshold at the ceiling of the threshold curve and above, see
        // utilization_threshold_curve.
        utils::updateable_value<double> compaction_min_utilization_threshold;
        seastar::scheduling_group compaction_sg;
        utils::updateable_value<float> compaction_static_shares;
        utils::updateable_value<float> compaction_max_shares;
        seastar::scheduling_group separator_sg;
        seastar::scheduling_group split_compaction_sg;
    };

private:
    segment_manager_impl& _sm;
    compaction_config _cfg;

    bool _admission_closed{false};

    bool can_submit_compaction() const noexcept override {
        return !_admission_closed && _cfg.compaction_enabled;
    }

    struct stats {
        uint64_t segments_in{0};
        uint64_t segments_out{0};
        uint64_t records_skipped{0};
        uint64_t records_rewritten{0};
        uint64_t bytes_read{0};
        uint64_t failures{0};
        uint64_t separator_buffers_flushed{0};
        uint64_t separator_segments_freed{0};
        uint64_t separator_flush_failures{0};
    } _stats;

    compaction_shares_controller _shares_controller;
    utils::observer<float> _compaction_static_shares_observer;
    utils::observer<float> _compaction_max_shares_observer;

    struct group_compaction_state {
        shared_future<> completion{make_ready_future<>()};
        abort_source as;
        int compaction_disabled_counter{0};

        bool running() const noexcept {
            return !completion.available();
        }
    };

    using group_compaction_state_map = absl::flat_hash_map<logstor_group*, std::unique_ptr<group_compaction_state>>;
    group_compaction_state_map _groups;

    schema_table_size_estimator _schema_table_sizes;

    compaction_driver _driver;

public:
    compaction_manager_impl(segment_manager_impl& sm, compaction_config cfg);

    future<> start();
    future<> stop();

    const stats& get_stats() const noexcept { return _stats; }
    const compaction_driver& driver() const noexcept { return _driver; }
    void notify_segment_wait() noexcept { _driver.notify_segment_wait(); }

    future<> flush_separator_buffer(separator_buffer&, logstor_group&) override;
    future<> flush_group_separator(logstor_group&, noncopyable_function<future<> ()> wait_for_writes) noexcept override;
    future<owned_write_buffer> allocate_separator_buffer() override;
    future<> flush_all_separator_buffers(std::optional<segment_sequence>);

    void add(logstor_group&) override;

    void submit(logstor_group&) override;
    void on_automatic_compaction_enabled() noexcept override;
    future<> stop_ongoing_compactions(logstor_group&) override;
    future<> remove(logstor_group&) override;
    future<compaction_reenabler> disable_compaction(logstor_group&) override;
    compaction_reenabler disable_compaction_no_wait(logstor_group&) override;
    // `limits` bound the batch that the job selects: the limits of the automatic policy, or any
    // batch with a net gain for a compaction that was asked for explicitly.
    future<> submit_normal_compaction(logstor_group&, compaction_batch_limits limits) override;
    future<> submit_split_compaction(logstor_group&, mutation_writer::classify_by_token_group, split_target_group) override;

    size_t schema_table_size_estimate(table_id table) const noexcept override {
        return _schema_table_sizes.estimate(table);
    }

    // Adds the schema table size of a full segment that joins a compaction group of the table.
    void add_schema_table_size_sample(table_id table, size_t schema_table_size) noexcept {
        _schema_table_sizes.add_sample(table, schema_table_size);
    }

    void erase_schema_table_size_estimate(table_id table) noexcept {
        _schema_table_sizes.erase(table);
    }

private:
    // compaction_driver::host
    future<compaction_driver::ranking> find_top_compaction_candidates(const compaction_batch_limits&, size_t max_candidates,
            compaction_driver::host::group_filter filter) override;
    bool can_start(const logstor_group*) const noexcept override;
    compaction_driver::shard_sample sample() const noexcept override;

    future<> submit_group_compaction(logstor_group&, std::function<future<>(group_compaction_state&)>, scheduling_group);
    future<> do_compaction(logstor_group&, compaction_batch_limits, abort_source&);
    future<> do_split_compaction(logstor_group&, mutation_writer::classify_by_token_group, split_target_group, abort_source&);

    group_compaction_state& get_group_state(logstor_group&);
    group_compaction_state* find_group_state(logstor_group&) noexcept;

    // Disables compaction of the group until the returned reenabler is destroyed.
    compaction_reenabler hold_compaction_disabled(logstor_group&, group_compaction_state&);

    // Makes one attempt to write the records of the buffer to a new segment of the group and to
    // make the index point at the records there.
    // If it fails, the index is not changed, the buffer keeps its records and the guards of its
    // source segments, and the caller can call it again.
    future<> try_write_separator_buffer(separator_buffer&, logstor_group&);
};

} // namespace replica::logstor
