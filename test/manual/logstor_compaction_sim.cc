/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// A simulator of logstor compaction.
//
// It drives the engine's own segment selection over a modeled segment pool, so that the effect of a
// parameter - the free-segment target, the batch cap, the disk size, the workload - can be measured
// in write amplification without running a cluster.
//
// What is the real thing, linked from replica/logstor:
//
//   - segment_descriptor, segment_set and its log_heap free-space histogram, so that victims are
//     ordered exactly as they are in the engine, the bucketing of the histogram included;
//   - select_compaction_batch(), and with it the efficiency score and the batch extension tolerance;
//   - top_compaction_candidates, which ranks the groups;
//   - make_compaction_limits(), compaction_space_floor() and compaction_space_pressure(), so that the
//     batch cap, the parallelism and the space floor are derived per disk as they are in the engine;
//   - compaction_rate_controller, which paces compaction and asks for its CPU, and with it the
//     utilization threshold, the reclaimable backlog and the shares demand - run rather than
//     reimplemented, so that the simulated dynamics are the controller's own. The free-segment
//     target the engine used to hold, a relay on the level, is reimplemented here as --controller
//     relay, since the engine no longer has it and it is the baseline every controller is
//     measured against;
//   - the ondisk:: sizes and alignments, so that what a segment holds and what it wastes are real.
//
// What is modeled here, because the engine's version of it is IO or future bound: the primary index
// (a key to location map), the compaction job, the driver that keeps jobs in flight, the segment
// pool, and the write path.
//
// The write path is deliberately abstracted. In the engine a user record lands in a shared mixed
// active segment and the separator then copies it into a full segment of its compaction group; here
// it goes straight into an open segment of its group, as if the separator were instantaneous. That
// leaves out the mixed segments and the separator buffers, which cost space and one more copy of
// every user byte, but not the part compaction sees: what the group's segments hold, how they are
// laid out, and how they age. The device therefore writes one copy more per user byte than the
// device write amplification reported below.
//
// Without --write-rate the simulation has no clock. Compaction runs whenever the policy asks for it
// and is taken to keep up, so what is measured is the steady state the policy produces - the free
// level the relay's watermarks hold, or the population the utilization threshold leaves - and
// nothing about the dynamics. --free-band pins the relay's free level, which is how configurations
// that reclaim at different rates are compared at the same U_eff.
//
// With --write-rate the run has a clock. The workload is what time passes for: a user record
// advances it by its own share of the write rate, compaction spends a bandwidth (--copy-bandwidth)
// rather than being instantaneous, and the write path waits for a segment instead of failing, so a
// run that cannot keep up reports the stall. That is what makes a controller measurable at all -
// how smoothly it paces compaction, what the shares it asks for do, and what a step in the write
// rate (--write-rate-step) costs. --shares-authority decides whether compaction's bandwidth follows
// the shares: 0 is the uncontended shard, where shares buy nothing and the only thing that can pace
// compaction is the controller itself.
//
// Examples:
//
//   logstor_compaction_sim --utilization 0.75 --trigger-threshold 0.1
//   logstor_compaction_sim --sweep trigger-threshold=0.03,0.05,0.08,0.1,0.15,0.2
//   logstor_compaction_sim --free-band 1 --sweep utilization=0.75,0.85 --sweep batch-cap=8,16,32
//   logstor_compaction_sim --write-rate 100M --controller threshold --trace threshold.csv
//   logstor_compaction_sim --write-rate 100M --controller threshold --sweep utilization=0.5,0.7,0.85
//   logstor_compaction_sim --write-rate 100M --sweep controller=relay,threshold
//   logstor_compaction_sim --self-test

#include <seastar/core/align.hh>
#include <seastar/core/app-template.hh>
#include <seastar/core/thread.hh>
#include <seastar/util/defer.hh>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <deque>
#include <fstream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <set>
#include <tuple>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "replica/logstor/compaction.hh"
#include "replica/logstor/compaction_policy.hh"
#include "replica/logstor/compaction_rate_controller.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/ondisk.hh"
#include "replica/logstor/segment_manager.hh"
#include "replica/logstor/types.hh"
#include "replica/logstor/write_buffer.hh"
#include "utils/div_ceil.hh"

using namespace replica::logstor;
using namespace seastar;

// The size of the index entry that the GC fields would be added to (design/logstor_gc_rc.md 8.1).
static_assert(sizeof(replica::logstor::primary_index_entry) == 64);

namespace {

// The fixed part of a record header as the simulator models it: the engine's fixed fields, and the
// length of the one partition key component, which the key's representation holds ahead of the
// key_size bytes of the key itself.
constexpr size_t record_header_fixed_size = ondisk::record_header_fixed_size + sizeof(uint16_t);

// ---------------------------------------------------------------------------
// Parameters
// ---------------------------------------------------------------------------

enum class workload_kind {
    uniform,
    zipf,
    hot_cold,
    // Every key in turn, which is a time series when the writes carry a TTL.
    sequential,
    // A hot window of --hot-key-fraction of the keys that slides by --churn-rate keys per operation:
    // --hot-write-fraction of the operations write a key in the window, the rest operate on a cold
    // key outside it. A key that leaves the window is deleted with --delete-fraction, which is how
    // busy keys die (sessions, queues); a cold operation deletes with --cold-delete-fraction.
    churn,
};

// The garbage collection of tombstones and expired records that the run models, see the GC section
// of compaction_sim. `none` keeps every record forever, which is what the engine does today.
enum class gc_kind {
    none,
    // The reclaim frontier with horizons (design/logstor_gc.md 7.3, 7.4).
    frontier,
    // The frontier that ignores the segments with no dead data record (logstor_gc.md Chapter 6).
    effective_frontier,
    // The copy count (design/logstor_gc_rc.md), with its rewrite task in four forms: on demand
    // only; with the age condition on any dead bytes, as designed; with the age condition on dead
    // tombstone and dead expired bytes only; and as designed with the cheapest segment first.
    count_demand,
    count_age,
    count_age_gc,
    count_cheapest,
};

enum class value_size_kind {
    fixed,
    uniform,
    lognormal,
};

// What decides when compaction runs. `threshold` is the engine's policy: a segment is a candidate
// while its utilization is under --utilization-threshold, compaction runs while any group holds
// such a batch, and with a clock the engine's own compaction_rate_controller paces it - to the
// allocation rate plus a drain of the backlog - and asks for its CPU. `relay` is the free-segment
// target the engine used to hold - on below the target, off above the stop watermark - kept as the
// baseline every controller is measured against.
enum class controller_kind {
    relay,
    threshold,
};

// Which prefix of the candidate segments a job takes. `efficiency` is the implemented rule and runs
// the engine's own select_compaction_batch(); the other two are simulator-local reimplementations of
// alternative rules, and exist to size what the implemented one buys.
enum class strategy_kind {
    efficiency,
    absolute,
    random_victim,
};

// The free-segment target the engine used to drive automatic compaction with, as a relay: on once
// the available segments drop below `low`, off once they are back at `high`. The engine replaced it
// with a threshold on the utilization of a segment and a rate controller; it is kept here as the
// baseline every controller is measured against. `target_fraction` is the fraction of the disk the
// target is, floored and capped as the engine's was; 0 disables it.
struct relay_watermarks {
    uint64_t low;
    uint64_t high;
};

relay_watermarks make_relay_watermarks(uint64_t segment_count, double target_fraction) noexcept {
    if (!std::isfinite(target_fraction) || target_fraction <= 0) {
        return {0, 0};
    }
    const auto fraction = std::min(target_fraction, 1.0);
    const auto by_fraction = static_cast<uint64_t>(std::ceil(segment_count * fraction));
    const auto min_target = std::min<uint64_t>(2 * min_segments_per_compaction, std::max<uint64_t>(1, segment_count / 8));
    const auto low = std::min(segment_count, std::max(by_fraction, min_target));
    // Relative hysteresis, a quarter of the target.
    const auto high = std::min(segment_count, low + std::max<uint64_t>(1, low / 4));
    return {low, high};
}

bool relay_wants_compaction(bool running, uint64_t available_segments, relay_watermarks watermarks) noexcept {
    return available_segments < (running ? watermarks.high : watermarks.low);
}

// The shares ramp that went with the relay: 0 at the stop watermark, saturating at half the target,
// linear in between. What a contended shard's compaction bandwidth followed under the relay.
double relay_shares_pressure(uint64_t available_segments, relay_watermarks watermarks) noexcept {
    if (available_segments >= watermarks.high) {
        return 0;
    }
    const auto saturation_point = watermarks.low / 2;
    if (available_segments <= saturation_point) {
        return 1;
    }
    return double(watermarks.high - available_segments) / double(watermarks.high - saturation_point);
}

struct sim_params {
    uint64_t disk_size = 128 * 1024 * 1024;
    uint64_t segment_size = default_segment_size;
    uint64_t file_size = default_file_size;
    size_t groups = 1;
    // How unevenly the keys are spread over the groups: 0 spreads them evenly, higher values give
    // the earlier groups proportionally more, as a shard carrying tablets of unequal size would.
    double group_skew = 0;

    // Live bytes as a fraction of the segment pool.
    double utilization = 0.75;
    double trigger_threshold = 0.05;
    // Replaces the hysteresis band with a fixed number of segments, so that configurations which
    // reclaim at different rates are still compared at the same free level, and therefore at the
    // same U_eff. 0 keeps the band make_relay_watermarks() derives.
    uint64_t free_band = 0;
    // The bound the derived cap is clamped to, max_segments_per_compaction in the engine.
    size_t batch_cap = max_segments_per_compaction;
    // Replaces the parallelism make_compaction_limits() derives. 0 keeps the derived one.
    size_t parallelism = 0;
    double extension_tolerance = compaction_batch_extension_tolerance;
    strategy_kind strategy = strategy_kind::efficiency;
    // Report the mixed segment the write path allocates for every group segment to the rate
    // controller as well, as the engine did before it counted only the segments compaction has to
    // reclaim. The mixed segments themselves are not modeled - the separator frees them without
    // compaction, so they cost the controller nothing but the double count - which is what this
    // knob reproduces, so that its effect on the controller can be measured.
    bool mixed_allocations = false;
    // Compaction jobs one group may run at once. The engine serializes them per group, so a shard
    // whose garbage sits in few groups has to spend its parallelism on groups that hold little.
    // Above 1 a job's inputs are reserved out of the candidate set when it starts, which is what
    // would let two jobs of one group pick disjoint batches.
    size_t max_jobs_per_group = 1;
    // The least reclamation efficiency - segments reclaimed per segment-worth of data copied - a
    // batch must have to be started while another job is already running. The best candidate is
    // always admitted, so this bounds the marginal write amplification parallelism may buy at,
    // rather than being able to stall compaction. 0 admits everything, which is what runs today.
    double marginal_admission_efficiency = 0;
    // The same gate expressed relative to the best candidate of the current ranking rather than as
    // an absolute efficiency, so that it adapts to what the disk can offer instead of stalling
    // compaction on a full disk where no batch clears an absolute floor. This is the gate the engine
    // runs; 0 admits everything, which is what it did before it had one.
    double marginal_admission_ratio = compaction_marginal_admission_ratio;

    // --- dynamics ---
    // User data bytes per second. 0 leaves the simulator without a clock, which measures the steady
    // state a policy produces: compaction runs whenever the policy asks for it and is taken to keep
    // up. Above 0 the run has a clock and compaction has a bandwidth, which is what a controller
    // that paces it over time can be measured with at all.
    uint64_t write_rate = 0;
    // Device bytes per second - reads plus writes - that compaction may spend. 0 derives it from the
    // write rate, generously enough that compaction can keep up at utilizations up to 0.75, so that
    // what limits it is the controller rather than the device.
    uint64_t copy_bandwidth = 0;
    controller_kind controller = controller_kind::relay;
    // How much of that bandwidth follows the shares curve. 0 is the uncontended shard, where a
    // scheduling group's shares buy nothing because nothing else wants the CPU - which is the case
    // the throttle exists for. 1 is full contention, where the shares curve is the whole actuator.
    double shares_authority = 0;
    // Multiply the write rate by this half way through the measured run. The step response is what
    // says whether the loop is damped.
    double write_rate_step = 1;
    // The threshold policy's one parameter: logstor_compaction_utilization_threshold. A fixed threshold
    // caps the utilization a disk can run at, so the engine relaxes it with space pressure, and so
    // does the simulator - what a run at a high utilization measures is what that relaxation costs.
    double utilization_threshold = 0.5;
    // The space floor as a fraction of the disk: logstor_compaction_space_floor. 1/32 and not the
    // engine's default of 0.03, so that the results do not change from the measurements taken before
    // the option existed.
    double space_floor = 1.0 / 32;
    // Where on the free level the threshold applies and where it has fallen to its minimum, as
    // fractions of the disk, 0 for the engine's defaults - an anchor at twice the space floor and a
    // ceiling a segment above it - and the minimum, the database default. The ceiling is the
    // stiffness: one just above the anchor holds the free level there, which is what the relay did,
    // made continuous, and a minimum at the threshold is a constant threshold.
    double threshold_anchor = 0;
    double threshold_ceiling = 0;
    double min_utilization_threshold = 0.1;
    // The fewest candidates a job is run on while there is no space pressure, 0 for the engine's
    // effective_min_batch(). Under the threshold policy candidates arrive one at a time, so without
    // a floor a job is two or three segments.
    size_t min_batch = 0;
    // The rate controller's time constants, 0 for the ones the engine ships: how long the backlog
    // under the threshold is drained over, and how fast the shares demand climbs and decays.
    double drain_time = 0;
    double shares_rise_time = 0;
    double shares_decay_time = 0;
    // Where to write the run's time series, one row per controller period.
    std::string trace_path;

    workload_kind workload = workload_kind::uniform;
    double zipf_theta = 0.99;
    double hot_key_fraction = 0.1;
    double hot_write_fraction = 0.9;

    value_size_kind value_size_dist = value_size_kind::fixed;
    uint64_t value_size = 1024;
    uint64_t value_size_min = 256;
    uint64_t value_size_max = 4096;
    double value_size_sigma = 1.0;
    uint64_t key_size = 16;

    // --- garbage collection ---
    gc_kind gc = gc_kind::none;
    // The lag that Gate 1 adds, in disk turnovers: user bytes written in one grace period over the
    // segment pool. A run with garbage collection needs a clock.
    double gc_grace_turnovers = 3;
    // Bytes per second that the rewrite task may write, as a fraction of the write rate.
    double gc_rewrite_bandwidth = 0.1;
    // The age condition of the count's rewrite task, as a multiple of the grace period.
    double gc_rewrite_age = 1;
    // How often the sweep runs and the frontier takes a snapshot, as a fraction of the grace period.
    double gc_sweep_period = 0.02;
    // The run length of a GC run in grace periods: warm-up and measured. 0 keeps --writes.
    double gc_warmup_lags = 2;
    double gc_run_lags = 0;
    // Fraction of the user operations that delete their key. For hot-cold, the operations on cold
    // keys use --cold-delete-fraction when it is not negative.
    double delete_fraction = 0;
    double cold_delete_fraction = -1;
    // Fraction of the user writes that carry a TTL, and the TTL in disk turnovers.
    double ttl_fraction = 0;
    double ttl_turnovers = 0.5;
    // Fraction of the deletes that a late write follows: a write of the key with a timestamp below
    // the delete, after a delay in disk turnovers.
    double late_write_fraction = 0;
    double late_write_delay = 0.5;
    // Restart the node every this many grace periods, 0 for never: the frontier loses its snapshot
    // ring, and the count rebuilds its counts, which here are exact already.
    double restart_every_lags = 0;
    // Delete this fraction of the cold keys (of all keys, without hot-cold) at once when the measured
    // run starts: the one-shot case, where the forced rewrite is what it costs to drop a known set.
    double delete_burst_fraction = 0;
    double churn_rate = 0.01;

    // User record writes to simulate, 0 to derive from the dataset size, and the fraction of them
    // that is warm-up. Measurement covers the rest.
    uint64_t writes = 0;
    double warmup = 0.5;
    uint32_t seed = 1;
};

// ---------------------------------------------------------------------------
// Parameter registry: the one place that names, parses and prints a parameter, so that the command
// line, --sweep and the report of a run all speak the same names.
// ---------------------------------------------------------------------------

uint64_t parse_size(const std::string& s) {
    size_t consumed = 0;
    const auto value = std::stod(s, &consumed);
    const auto suffix = std::string_view(s).substr(consumed);
    double multiplier = 1;
    if (suffix == "k" || suffix == "K" || suffix == "KiB") {
        multiplier = 1024;
    } else if (suffix == "m" || suffix == "M" || suffix == "MiB") {
        multiplier = 1024 * 1024;
    } else if (suffix == "g" || suffix == "G" || suffix == "GiB") {
        multiplier = 1024 * 1024 * 1024;
    } else if (!suffix.empty()) {
        throw std::invalid_argument(fmt::format("unknown size suffix '{}'", suffix));
    }
    return static_cast<uint64_t>(value * multiplier);
}

bool parse_bool(const std::string& s) {
    if (s == "1" || s == "true" || s == "yes" || s == "on") {
        return true;
    }
    if (s == "0" || s == "false" || s == "no" || s == "off") {
        return false;
    }
    throw std::invalid_argument(fmt::format("'{}' is not a boolean", s));
}

template <typename Enum, size_t N>
Enum parse_enum(const std::string& name, const std::pair<std::string_view, Enum> (&values)[N]) {
    for (const auto& [n, v] : values) {
        if (n == name) {
            return v;
        }
    }
    throw std::invalid_argument(fmt::format("unknown value '{}', expected one of {}", name,
            values | std::views::transform([] (const auto& v) { return v.first; })));
}

template <typename Enum, size_t N>
std::string_view enum_name(Enum value, const std::pair<std::string_view, Enum> (&values)[N]) {
    for (const auto& [n, v] : values) {
        if (v == value) {
            return n;
        }
    }
    return "?";
}

constexpr std::pair<std::string_view, workload_kind> workload_names[] = {
    {"uniform", workload_kind::uniform},
    {"zipf", workload_kind::zipf},
    {"hot-cold", workload_kind::hot_cold},
    {"sequential", workload_kind::sequential},
    {"churn", workload_kind::churn},
};

constexpr std::pair<std::string_view, gc_kind> gc_names[] = {
    {"none", gc_kind::none},
    {"f0", gc_kind::frontier},
    {"f1", gc_kind::effective_frontier},
    {"c0", gc_kind::count_demand},
    {"c1", gc_kind::count_age},
    {"c2", gc_kind::count_age_gc},
    {"c3", gc_kind::count_cheapest},
};

constexpr std::pair<std::string_view, value_size_kind> value_size_names[] = {
    {"fixed", value_size_kind::fixed},
    {"uniform", value_size_kind::uniform},
    {"lognormal", value_size_kind::lognormal},
};

constexpr std::pair<std::string_view, controller_kind> controller_names[] = {
    {"relay", controller_kind::relay},
    {"threshold", controller_kind::threshold},
};

constexpr std::pair<std::string_view, strategy_kind> strategy_names[] = {
    {"efficiency", strategy_kind::efficiency},
    {"absolute", strategy_kind::absolute},
    {"random", strategy_kind::random_victim},
};

struct param_desc {
    const char* name;
    const char* description;
    void (*set)(sim_params&, const std::string&);
    std::string (*get)(const sim_params&);
};

const std::vector<param_desc>& all_params() {
    static const std::vector<param_desc> params = {
        {"disk-size", "size of the logstor disk, with an optional K/M/G suffix",
            [] (sim_params& p, const std::string& v) { p.disk_size = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.disk_size); }},
        {"segment-size", "segment size",
            [] (sim_params& p, const std::string& v) { p.segment_size = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.segment_size); }},
        {"file-size", "size of the files the segments are cut from",
            [] (sim_params& p, const std::string& v) { p.file_size = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.file_size); }},
        {"groups", "compaction groups on the shard",
            [] (sim_params& p, const std::string& v) { p.groups = std::stoul(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.groups); }},
        {"group-skew", "how unevenly the keys are spread over the groups, 0 for evenly",
            [] (sim_params& p, const std::string& v) { p.group_skew = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.group_skew); }},
        {"utilization", "live bytes as a fraction of the segment pool",
            [] (sim_params& p, const std::string& v) { p.utilization = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.utilization); }},
        {"trigger-threshold", "free-segment target, as a fraction of the disk",
            [] (sim_params& p, const std::string& v) { p.trigger_threshold = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.trigger_threshold); }},
        {"free-band", "pin the hysteresis band to this many segments, 0 for the derived one",
            [] (sim_params& p, const std::string& v) { p.free_band = std::stoull(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.free_band); }},
        {"batch-cap", "the bound the derived cap is clamped to, max_segments_per_compaction in the engine",
            [] (sim_params& p, const std::string& v) { p.batch_cap = std::stoul(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.batch_cap); }},
        {"parallelism", "compaction jobs in flight, 0 for the derived one",
            [] (sim_params& p, const std::string& v) { p.parallelism = std::stoul(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.parallelism); }},
        {"extension-tolerance", "how much efficiency a batch may give up in exchange for being larger",
            [] (sim_params& p, const std::string& v) { p.extension_tolerance = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.extension_tolerance); }},
        {"strategy", "candidate scoring rule: efficiency, absolute or random",
            [] (sim_params& p, const std::string& v) { p.strategy = parse_enum<strategy_kind>(v, strategy_names); },
            [] (const sim_params& p) { return std::string(enum_name(p.strategy, strategy_names)); }},
        {"marginal-admission-ratio", "least efficiency, relative to the best candidate, a batch needs to run alongside another job",
            [] (sim_params& p, const std::string& v) { p.marginal_admission_ratio = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.marginal_admission_ratio); }},
        {"jobs-per-group", "compaction jobs one group may run at once",
            [] (sim_params& p, const std::string& v) { p.max_jobs_per_group = std::stoul(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.max_jobs_per_group); }},
        {"marginal-admission-efficiency", "least efficiency a batch needs to run alongside another job",
            [] (sim_params& p, const std::string& v) { p.marginal_admission_efficiency = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.marginal_admission_efficiency); }},
        {"mixed-allocations", "report the write path's mixed segments to the rate controller too, as the engine once did",
            [] (sim_params& p, const std::string& v) { p.mixed_allocations = parse_bool(v); },
            [] (const sim_params& p) { return fmt::format("{}", int(p.mixed_allocations)); }},
        {"workload", "key distribution: uniform, zipf or hot-cold",
            [] (sim_params& p, const std::string& v) { p.workload = parse_enum<workload_kind>(v, workload_names); },
            [] (const sim_params& p) { return std::string(enum_name(p.workload, workload_names)); }},
        {"zipf-theta", "zipf skew",
            [] (sim_params& p, const std::string& v) { p.zipf_theta = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.zipf_theta); }},
        {"hot-key-fraction", "fraction of the keys that are hot",
            [] (sim_params& p, const std::string& v) { p.hot_key_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.hot_key_fraction); }},
        {"hot-write-fraction", "fraction of the writes that go to the hot keys",
            [] (sim_params& p, const std::string& v) { p.hot_write_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.hot_write_fraction); }},
        {"value-size-dist", "record value size distribution: fixed, uniform or lognormal",
            [] (sim_params& p, const std::string& v) { p.value_size_dist = parse_enum<value_size_kind>(v, value_size_names); },
            [] (const sim_params& p) { return std::string(enum_name(p.value_size_dist, value_size_names)); }},
        {"value-size", "record value size, the median of the lognormal distribution",
            [] (sim_params& p, const std::string& v) { p.value_size = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.value_size); }},
        {"value-size-min", "smallest record value",
            [] (sim_params& p, const std::string& v) { p.value_size_min = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.value_size_min); }},
        {"value-size-max", "largest record value",
            [] (sim_params& p, const std::string& v) { p.value_size_max = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.value_size_max); }},
        {"value-size-sigma", "sigma of the lognormal value size distribution",
            [] (sim_params& p, const std::string& v) { p.value_size_sigma = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.value_size_sigma); }},
        {"key-size", "partition key size",
            [] (sim_params& p, const std::string& v) { p.key_size = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.key_size); }},
        {"writes", "user record writes to simulate, 0 to derive from the dataset size",
            [] (sim_params& p, const std::string& v) { p.writes = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.writes); }},
        {"warmup", "fraction of the writes that is warm-up",
            [] (sim_params& p, const std::string& v) { p.warmup = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.warmup); }},
        {"write-rate", "user data bytes per second, 0 to run without a clock",
            [] (sim_params& p, const std::string& v) { p.write_rate = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.write_rate); }},
        {"copy-bandwidth", "device bytes per second compaction may spend, 0 to derive from the write rate",
            [] (sim_params& p, const std::string& v) { p.copy_bandwidth = parse_size(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.copy_bandwidth); }},
        {"controller", "what decides when compaction runs: threshold (the engine's) or relay (the old target)",
            [] (sim_params& p, const std::string& v) { p.controller = parse_enum(v, controller_names); },
            [] (const sim_params& p) { return std::string(enum_name(p.controller, controller_names)); }},
        {"shares-authority", "how much of the compaction bandwidth follows the shares curve, 0 for an uncontended shard",
            [] (sim_params& p, const std::string& v) { p.shares_authority = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.shares_authority); }},
        {"write-rate-step", "multiply the write rate by this half way through the measured run",
            [] (sim_params& p, const std::string& v) { p.write_rate_step = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.write_rate_step); }},
        {"utilization-threshold", "a segment is compacted once less than this of it is live, under --controller threshold",
            [] (sim_params& p, const std::string& v) { p.utilization_threshold = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.utilization_threshold); }},
        {"space-floor", "fraction of the disk that compaction keeps free for itself, under --controller threshold",
            [] (sim_params& p, const std::string& v) { p.space_floor = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.space_floor); }},
        {"threshold-anchor", "fraction of the disk free at which the threshold applies as configured, 0 for twice the space floor",
            [] (sim_params& p, const std::string& v) { p.threshold_anchor = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.threshold_anchor); }},
        {"threshold-ceiling", "fraction of the disk free at and above which the threshold is at its minimum, 0 for a segment above the anchor",
            [] (sim_params& p, const std::string& v) { p.threshold_ceiling = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.threshold_ceiling); }},
        {"min-utilization-threshold", "the threshold at the ceiling and above, at or above --utilization-threshold for a constant threshold",
            [] (sim_params& p, const std::string& v) { p.min_utilization_threshold = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.min_utilization_threshold); }},
        {"min-batch", "fewest candidate segments a job is run on under no space pressure, 0 for the engine's",
            [] (sim_params& p, const std::string& v) { p.min_batch = std::stoul(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.min_batch); }},
        {"drain-time", "seconds the rate controller drains the backlog under the threshold over, 0 for the shipped one",
            [] (sim_params& p, const std::string& v) { p.drain_time = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.drain_time); }},
        {"shares-rise-time", "seconds the shares demand takes to climb its range when starved, 0 for the shipped one",
            [] (sim_params& p, const std::string& v) { p.shares_rise_time = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.shares_rise_time); }},
        {"shares-decay-time", "the shares demand's decay time constant in seconds, 0 for the shipped one",
            [] (sim_params& p, const std::string& v) { p.shares_decay_time = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.shares_decay_time); }},
        {"trace", "write the run's time series to this file, one row per controller period",
            [] (sim_params& p, const std::string& v) { p.trace_path = v; },
            [] (const sim_params& p) { return p.trace_path; }},
        {"gc", "garbage collection: none, f0 (frontier), f1 (effective frontier), c0..c3 (copy count)",
            [] (sim_params& p, const std::string& v) { p.gc = parse_enum(v, gc_names); },
            [] (const sim_params& p) { return std::string(enum_name(p.gc, gc_names)); }},
        {"gc-grace-turnovers", "the grace period in disk turnovers",
            [] (sim_params& p, const std::string& v) { p.gc_grace_turnovers = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.gc_grace_turnovers); }},
        {"gc-rewrite-bandwidth", "write bandwidth of the GC rewrite task, as a fraction of the write rate",
            [] (sim_params& p, const std::string& v) { p.gc_rewrite_bandwidth = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.gc_rewrite_bandwidth); }},
        {"gc-rewrite-age", "the age condition of the count's rewrite task, in grace periods",
            [] (sim_params& p, const std::string& v) { p.gc_rewrite_age = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.gc_rewrite_age); }},
        {"gc-sweep-period", "sweep and snapshot period, in grace periods",
            [] (sim_params& p, const std::string& v) { p.gc_sweep_period = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.gc_sweep_period); }},
        {"gc-warmup-lags", "warm-up of a GC run, in grace periods",
            [] (sim_params& p, const std::string& v) { p.gc_warmup_lags = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.gc_warmup_lags); }},
        {"gc-run-lags", "measured part of a GC run, in grace periods, 0 to use --writes",
            [] (sim_params& p, const std::string& v) { p.gc_run_lags = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.gc_run_lags); }},
        {"delete-fraction", "fraction of the user operations that are deletes",
            [] (sim_params& p, const std::string& v) { p.delete_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.delete_fraction); }},
        {"cold-delete-fraction", "fraction of the operations on cold keys that are deletes, negative for --delete-fraction",
            [] (sim_params& p, const std::string& v) { p.cold_delete_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.cold_delete_fraction); }},
        {"ttl-fraction", "fraction of the user writes that carry a TTL",
            [] (sim_params& p, const std::string& v) { p.ttl_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.ttl_fraction); }},
        {"ttl-turnovers", "the TTL in disk turnovers",
            [] (sim_params& p, const std::string& v) { p.ttl_turnovers = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.ttl_turnovers); }},
        {"late-write-fraction", "fraction of the deletes that a late write with an older timestamp follows",
            [] (sim_params& p, const std::string& v) { p.late_write_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.late_write_fraction); }},
        {"late-write-delay", "delay of a late write after its delete, in disk turnovers",
            [] (sim_params& p, const std::string& v) { p.late_write_delay = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.late_write_delay); }},
        {"restart-every-lags", "restart every this many grace periods, 0 for never",
            [] (sim_params& p, const std::string& v) { p.restart_every_lags = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.restart_every_lags); }},
        {"churn-rate", "keys the hot window of the churn workload slides by per operation",
            [] (sim_params& p, const std::string& v) { p.churn_rate = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.churn_rate); }},
        {"delete-burst-fraction", "delete this fraction of the cold keys at once when the measured run starts",
            [] (sim_params& p, const std::string& v) { p.delete_burst_fraction = std::stod(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.delete_burst_fraction); }},
        {"seed", "random seed",
            [] (sim_params& p, const std::string& v) { p.seed = std::stoul(v); },
            [] (const sim_params& p) { return fmt::format("{}", p.seed); }},
    };
    return params;
}

const param_desc& find_param(const std::string& name) {
    const auto& params = all_params();
    const auto it = std::ranges::find(params, name, &param_desc::name);
    if (it == params.end()) {
        throw std::invalid_argument(fmt::format("unknown parameter '{}'", name));
    }
    return *it;
}

// ---------------------------------------------------------------------------
// The modeled disk
// ---------------------------------------------------------------------------

constexpr uint32_t no_segment = std::numeric_limits<uint32_t>::max();

// Where the index says the record of a key is. A slot rather than an offset: the two identify a
// record equally well, and the slot is what a scan of a segment iterates.
struct sim_location {
    uint32_t segment = no_segment;
    uint32_t slot = 0;

    bool operator==(const sim_location&) const noexcept = default;
    explicit operator bool() const noexcept { return segment != no_segment; }
};

// The kind of a record, as the write path classifies it (design/logstor_gc_rc.md 7.1). A data record
// is one whose kind is not `deletion`.
enum class record_kind : uint8_t {
    plain,
    expiring,
    deletion,
};

constexpr bool is_data(record_kind k) noexcept {
    return k != record_kind::deletion;
}

// A record as the scan of a segment sees it: every record ever written to that segment, live or
// dead, in write order.
struct sim_record {
    uint32_t key;
    uint32_t frame_size;
    record_kind kind = record_kind::plain;
};

// A record in a compaction output buffer, which is not on disk yet. `src` is where the record still
// is while the buffer holds a copy of it: the index update at flush time checks it, so that a record
// the workload overwrote in the meantime is not moved, which is what update_record_location()
// returning false leaves behind.
struct sim_buffered_record {
    uint32_t key;
    uint32_t frame_size;
    sim_location src;
    record_kind kind = record_kind::plain;
};

// Mirrors chunk_builder's space accounting without holding any bytes: a record takes the same
// frame header and 8 byte alignment, the buffer the same chunk headers, and sealing it the same 4K
// padding, so that what a segment ends up holding and what it wastes are what the engine produces.
class sim_write_buffer {
    uint64_t _buffer_size;
    uint64_t _offset;
    uint64_t _record_bytes = 0;
    std::vector<sim_buffered_record> _records;

    // Every segment a group owns is a full segment, whatever wrote it.
    static constexpr size_t chunk_headers_size = ondisk::chunk_header_size(segment_kind::full);

public:
    explicit sim_write_buffer(uint64_t buffer_size)
        : _buffer_size(buffer_size)
        , _offset(chunk_headers_size) {
    }

    void reset() noexcept {
        _offset = chunk_headers_size;
        _record_bytes = 0;
        _records.clear();
    }

    bool can_fit(uint64_t record_size) const noexcept {
        const auto aligned = align_up(ondisk::record_frame_header_size + record_size, size_t(ondisk::record_alignment));
        return aligned <= _buffer_size - _offset;
    }

    // Appends a record whose header and value take `record_size` bytes, and returns its frame size:
    // what record_location::size holds and what the segment descriptor accounts for.
    uint32_t append(uint32_t key, uint64_t record_size, sim_location src, record_kind kind = record_kind::plain) {
        const auto frame_size = static_cast<uint32_t>(ondisk::record_frame_header_size + record_size);
        _offset += align_up(uint64_t(frame_size), uint64_t(ondisk::record_alignment));
        _record_bytes += frame_size;
        _records.push_back(sim_buffered_record{.key = key, .frame_size = frame_size, .src = src, .kind = kind});
        return frame_size;
    }

    bool has_data() const noexcept { return _offset > chunk_headers_size; }

    uint64_t chunk_size() const noexcept {
        return align_up(_offset, uint64_t(ondisk::block_alignment));
    }

    uint64_t record_bytes() const noexcept { return _record_bytes; }
    size_t record_count() const noexcept { return _records.size(); }
    const std::vector<sim_buffered_record>& records() const noexcept { return _records; }
};

struct sim_segment {
    std::vector<sim_record> records;
};

// A compaction group: the segments it owns, in the engine's own segment_set, and the segment the
// write path is filling for it, which belongs to the group only once it is sealed.
class sim_group {
public:
    sim_group(uint64_t segment_size, shard_segment_totals* shard_stats)
        : segments(segment_size, shard_stats)
        , open_buffer(segment_size) {
    }

    segment_set segments;
    sim_write_buffer open_buffer;
    uint32_t open_segment = no_segment;
    size_t jobs_in_flight = 0;
};

// The batch one compaction job reads, in ascending utilization order.
struct sim_batch {
    std::vector<uint32_t> segments;
    compaction_candidate_score score;
};

// A group ranked by the batch it would run, which is what top_compaction_candidates orders.
struct sim_candidate {
    sim_group* group = nullptr;
    compaction_candidate_score score;
};

// One compaction job in flight. It is stepped one input segment at a time, which is the granularity
// the engine reads inputs at, so that the output segments a job holds before it frees its inputs are
// held for as much of the run as they are in the engine.
struct sim_job {
    sim_group* group = nullptr;
    std::vector<uint32_t> inputs;
    size_t next_input = 0;
    compaction_candidate_score score;
    sim_write_buffer output;
    // Output segments this job sealed, so that what it actually reclaimed - which is what the rate
    // controller is paced by - is known rather than estimated.
    size_t outputs = 0;
    // True when the job was charged when it started, as compaction_driver::start_job() keeps it.
    bool charged = false;

    sim_job(sim_group& g, std::vector<uint32_t> in, compaction_candidate_score s, uint64_t segment_size)
        : group(&g)
        , inputs(std::move(in))
        , score(s)
        , output(segment_size) {
    }
};

// Which write a segment was taken for. Mirrors write_source in segment_manager.cc; the simulator has
// no separator stage of its own, so a user write takes a segment the way the separator's flush does.
enum class write_source {
    user_write,
    compaction,
};

struct sim_stats {
    uint64_t user_records = 0;
    uint64_t user_data_bytes = 0;
    uint64_t user_bytes_written = 0;

    uint64_t compaction_bytes_written = 0;
    uint64_t compaction_data_bytes = 0;
    uint64_t compaction_bytes_read = 0;

    uint64_t compaction_jobs = 0;
    uint64_t compaction_segments_in = 0;
    uint64_t compaction_segments_out = 0;
    uint64_t compaction_segments_reclaimed = 0;
    uint64_t compaction_records_rewritten = 0;
    uint64_t compaction_records_skipped = 0;
    uint64_t segments_allocated = 0;
    uint64_t segments_freed = 0;
    uint64_t empty_candidate_scans = 0;
    uint64_t batches_refused = 0;

    double victim_utilization_sum = 0;
    uint64_t victim_segments = 0;

    // Executed batches by input count, and by the efficiency they ran at - the observed marginal
    // write amplification, which is the reciprocal of it.
    std::vector<uint64_t> batch_size_hist;
    std::array<uint64_t, 8> efficiency_hist{};

    // Sampled once per controller period, which is the resolution the dynamics are measured at.
    // Only a timed run has them. The level is the free segments a user write can take, which is
    // fewer than the free segments by what the pool keeps back for compaction.
    uint64_t tick_samples = 0;
    double level_sum = 0;
    double level_sq_sum = 0;
    uint64_t level_min = std::numeric_limits<uint64_t>::max();
    uint64_t level_max = 0;
    double pressure_sum = 0;
    double pressure_sq_sum = 0;
    double commanded_rate_sum = 0;
    uint64_t throttled_ticks = 0;
    // Virtual seconds the measured window covered, and how many of them the write path spent
    // waiting for a segment compaction had not freed yet.
    double elapsed = 0;
    double stall_seconds = 0;

    // Sampled once per user record write.
    uint64_t samples = 0;
    uint64_t free_segments_sum = 0;
    uint64_t free_segments_min = std::numeric_limits<uint64_t>::max();
    uint64_t free_segments_max = 0;
    double live_bytes_sum = 0;

    // The distribution of the segments by utilization, which is what says how much space there is to
    // reclaim and how cheaply, and what the segments a group owns hold. Sampled rarely, since these
    // are shapes rather than rates, and cost a walk over the groups.
    uint64_t utilization_samples = 0;
    utilization_histogram utilization{};
    uint64_t sealed_segments_sum = 0;
    double sealed_live_bytes_sum = 0;

    // --- garbage collection ---
    uint64_t user_deletes = 0;
    uint64_t user_expiring_writes = 0;
    uint64_t late_writes = 0;
    uint64_t losers = 0;
    uint64_t drops_tombstone = 0;
    uint64_t drops_expired = 0;
    uint64_t drops_in_compaction = 0;
    uint64_t dropped_bytes = 0;
    // A drop while another data record of the key was scannable: a resurrection at the next
    // restart. The oracle is the exact count of scannable data records per key.
    uint64_t nr_violations = 0;
    // A copier's tombstone that found no entry and was inserted again (property A).
    uint64_t tombstones_reinserted = 0;
    uint64_t internal_errors = 0;
    // The rewrite task.
    uint64_t gc_bytes_written = 0;
    uint64_t gc_data_bytes = 0;
    uint64_t gc_bytes_read = 0;
    uint64_t gc_segments_rewritten = 0;
    uint64_t gc_segments_sealed = 0;
    // M2: one lookup per data record of a freed segment, and the freed segments that no path read.
    uint64_t m2_lookups = 0;
    uint64_t m2_unread_segments = 0;
    // Seconds from Gate 1 to the drop, and from the drop to the invalidation of the dropped
    // record's segment (the lost-write window).
    std::vector<double> drop_latency;
    std::vector<double> lost_write_window;
    // Sampled at each sweep.
    uint64_t gc_samples = 0;
    double pending_sum = 0;
    uint64_t pending_max = 0;
    double pending_bytes_sum = 0;
    double vacant_sum = 0;
    uint64_t vacant_max = 0;
    double entries_sum = 0;
    uint64_t copies_max = 0;
    // Entries still blocked, and drops whose segment is still in use, at the end of the run: their
    // ages are in the samples above as lower bounds.
    uint64_t censored_latency = 0;
    uint64_t censored_windows = 0;
    // The burst: seconds from the burst to its last drop, and what was still blocked at the end.
    double last_drop_time = 0;
    uint64_t blocked_at_end = 0;
    double burst_time = 0;
    // The most keys at one time whose count does not fit in b bits, for b = 4, 8, 12, 16.
    std::array<uint64_t, 4> copies_over_max{};
};

// The upper bounds of the efficiency histogram buckets, in segments reclaimed per segment-worth of
// data copied. The last bucket takes everything above the last bound.
constexpr double efficiency_bucket_bounds[] = {0.125, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0};

struct sim_result {
    sim_params params;
    sim_stats stats;
    uint64_t segment_count = 0;
    size_t batch_cap = 0;
    size_t parallelism = 0;
    relay_watermarks watermarks{};
    uint64_t space_floor = 0;
    utilization_threshold_curve curve{};
    uint64_t keys = 0;
    uint64_t writes = 0;
    bool out_of_space = false;
    double gc_grace_seconds = 0;

    double wa_gc() const noexcept {
        return stats.user_data_bytes ? double(stats.compaction_data_bytes) / double(stats.user_data_bytes) : 0;
    }
    // Every byte the disk takes for a user byte, less the mixed segment pass, which is not modeled.
    double device_wa() const noexcept {
        const auto written = stats.user_bytes_written + stats.compaction_bytes_written;
        return stats.user_data_bytes ? double(written) / double(stats.user_data_bytes) : 0;
    }
    double read_per_user_byte() const noexcept {
        return stats.user_data_bytes ? double(stats.compaction_bytes_read) / double(stats.user_data_bytes) : 0;
    }

    // --- garbage collection ---
    bool gc() const noexcept { return params.gc != gc_kind::none; }
    double per_user_byte(uint64_t v) const noexcept {
        return stats.user_data_bytes ? double(v) / double(stats.user_data_bytes) : 0;
    }
    // Forced rewrite: what the rewrite task wrote per user byte.
    double wa_forced() const noexcept { return per_user_byte(stats.gc_bytes_written); }
    // Percentile of a sample, in grace periods.
    double in_lags(const std::vector<double>& v, double q) const {
        if (v.empty() || gc_grace_seconds <= 0) {
            return std::numeric_limits<double>::quiet_NaN();
        }
        auto sorted = v;
        std::ranges::sort(sorted);
        const auto i = std::min(sorted.size() - 1, size_t(q * double(sorted.size() - 1) + 0.5));
        return sorted[i] / gc_grace_seconds;
    }
    uint64_t drops() const noexcept { return stats.drops_tombstone + stats.drops_expired; }
    double wa_total() const noexcept { return wa_gc() + wa_forced(); }
    // Grace periods from the burst to its last drop.
    double burst_drain_lags() const noexcept {
        return gc_grace_seconds > 0 && stats.last_drop_time > stats.burst_time
                ? (stats.last_drop_time - stats.burst_time) / gc_grace_seconds : std::numeric_limits<double>::quiet_NaN();
    }
    double m2_lookups_per_user_record() const noexcept {
        return stats.user_records ? double(stats.m2_lookups) / double(stats.user_records) : 0;
    }
    // The fraction of the freed segments that no path read, and what reading them costs per user byte.
    double m2_unread_fraction() const noexcept {
        return stats.segments_freed ? double(stats.m2_unread_segments) / double(stats.segments_freed) : 0;
    }
    double m2_read_per_user_byte() const noexcept {
        return per_user_byte(stats.m2_unread_segments * params.segment_size);
    }
    double gc_mean(double sum) const noexcept {
        return stats.gc_samples ? sum / double(stats.gc_samples) : 0;
    }
    double mean_victim_utilization() const noexcept {
        return stats.victim_segments ? stats.victim_utilization_sum / double(stats.victim_segments) : 0;
    }
    double mean_free_fraction() const noexcept {
        return stats.samples ? double(stats.free_segments_sum) / double(stats.samples) / double(segment_count) : 0;
    }
    double mean_utilization() const noexcept {
        return stats.samples
                ? stats.live_bytes_sum / double(stats.samples) / double(segment_count * params.segment_size)
                : 0;
    }
    // The utilization the occupied segments are packed to, which is what sets write amplification.
    double effective_utilization() const noexcept {
        const auto free = mean_free_fraction();
        return free < 1 ? mean_utilization() / (1 - free) : 0;
    }
    bool timed() const noexcept { return params.write_rate != 0; }
    double mean_level() const noexcept {
        return stats.tick_samples ? stats.level_sum / double(stats.tick_samples) : 0;
    }
    // The spread of the free-segment level about its mean, which is what "smooth" means here: the
    // relay's is a quarter of the target by construction, a controller that pins the level has none.
    double level_stddev() const noexcept {
        if (stats.tick_samples < 2) {
            return 0;
        }
        const auto mean = mean_level();
        return std::sqrt(std::max(0.0, stats.level_sq_sum / double(stats.tick_samples) - mean * mean));
    }
    double mean_pressure() const noexcept {
        return stats.tick_samples ? stats.pressure_sum / double(stats.tick_samples) : 0;
    }
    double pressure_stddev() const noexcept {
        if (stats.tick_samples < 2) {
            return 0;
        }
        const auto mean = mean_pressure();
        return std::sqrt(std::max(0.0, stats.pressure_sq_sum / double(stats.tick_samples) - mean * mean));
    }
    double mean_commanded_rate() const noexcept {
        return stats.tick_samples ? stats.commanded_rate_sum / double(stats.tick_samples) : 0;
    }
    double reclaim_rate() const noexcept {
        return stats.elapsed > 0 ? double(stats.compaction_segments_reclaimed) / stats.elapsed : 0;
    }
    double throttled_fraction() const noexcept {
        return stats.tick_samples ? double(stats.throttled_ticks) / double(stats.tick_samples) : 0;
    }

    double segments_per_job() const noexcept {
        return stats.compaction_jobs ? double(stats.compaction_segments_in) / double(stats.compaction_jobs) : 0;
    }
    // The segments a group owns, which are the ones compaction can pick from. The rest of what the
    // disk holds is the open segment each group is filling, which is not a candidate until it is
    // sealed and is on average half empty.
    double mean_sealed_segments() const noexcept {
        return stats.utilization_samples
                ? double(stats.sealed_segments_sum) / double(stats.utilization_samples) : 0;
    }
    double mean_open_segments() const noexcept {
        return std::max(0.0, double(segment_count) * (1 - mean_free_fraction()) - mean_sealed_segments());
    }
    // The utilization of the segments compaction picks from, which is what its cost is set by. It is
    // above the utilization of the disk by whatever the open segments are holding back.
    double sealed_utilization() const noexcept {
        const auto sealed = mean_sealed_segments();
        return sealed > 0 && stats.utilization_samples
                ? stats.sealed_live_bytes_sum / double(stats.utilization_samples) / (sealed * double(params.segment_size))
                : 0;
    }
};

class out_of_space_error : public std::runtime_error {
public:
    out_of_space_error() : std::runtime_error("the disk ran out of segments") {}
};

// How many turns the driver is given per controller period. The controller decides once a period,
// but the work a period's worth of bandwidth buys has to be spread over it: spend it all at the
// tick and the free level moves in steps of a period's reclaim, which is a sampling artifact that
// would be read as the controller's own ripple.
constexpr int drive_steps_per_period = 16;

// How long the write path may wait for a segment before the run is called out of space. It is a
// stall either way; this only decides whether the run continues to report one.
constexpr double max_stall_seconds = 60;

// What the copy bandwidth defaults to, as a multiple of the write rate. Steady state at U = 0.75
// has compaction reading about three user bytes and writing about two for every user byte, so this
// leaves it able to keep up with room to spare - which is the point, since what is under test is
// the controller rather than the device.
constexpr double default_copy_bandwidth_ratio = 8;

// One row of a timed run's time series.
struct trace_row {
    double time;
    double level;
    double pressure;
    double commanded_rate;
    double reclaim_rate;
    double allocation_rate;
    double credit;
    double threshold;
    double backlog;
    double write_rate;
    size_t jobs;
};

// ---------------------------------------------------------------------------
// The simulator
// ---------------------------------------------------------------------------

class compaction_sim {
    sim_params _p;
    uint64_t _segment_count;
    relay_watermarks _watermarks;
    // compaction_space_floor() for this disk: what the threshold policy derives its limits from and
    // where its space pressure starts.
    uint64_t _space_floor;
    // The threshold as a function of the free level, from the parameters.
    utilization_threshold_curve _curve;
    size_t _batch_cap;
    size_t _parallelism;

    std::vector<segment_descriptor> _descs;
    std::vector<sim_segment> _segments;
    std::deque<uint32_t> _free_segments;
    // The shard-wide statistics every group's set accounts into, which the controller reads its
    // backlog off. Declared ahead of the groups so that it outlives the sets accounting into it.
    shard_segment_totals _shard_stats;
    std::vector<std::unique_ptr<sim_group>> _groups;

    // The primary index: where the record of a key is, or nothing while the key has none.
    std::vector<sim_location> _index;
    // The value size of a key, drawn once, so that overwriting a key does not change how much of the
    // disk the dataset takes and the measurement runs at a fixed utilization.
    std::vector<uint32_t> _key_value_size;
    std::vector<uint32_t> _key_group;

    std::vector<sim_job> _jobs;
    // The selection rule of one ranking. As in compaction_driver::run(), the jobs of a ranking select
    // by the rule the ranking used.
    struct selection_limits {
        size_t min_batch;
        double threshold;

        bool operator==(const selection_limits&) const noexcept = default;
    };
    std::vector<sim_candidate> _pending_candidates;
    // The limits of the ranking that produced _pending_candidates.
    selection_limits _pending_limits{};
    bool _in_compaction_poll = false;
    // Whether the last ranking left a group out for being busy, so that an empty ranking is known to
    // be that rather than a disk with nothing to reclaim - see find_top_compaction_candidates().
    bool _ranking_skipped_busy_group = false;
    // Set when the admission floor turned a candidate away, cleared when a job finishes: until then
    // the answer cannot change, and re-ranking every group on every allocation is what would
    // dominate the run.
    bool _admission_blocked = false;
    // While set, the driver waits for this much credit, see start_jobs().
    std::optional<size_t> _credit_needed;
    // What the relative admission gate measures a candidate against: the best candidate of the last
    // ranking that copies data.
    std::optional<compaction_candidate_score> _admission_bar;

    uint64_t _live_bytes = 0;
    sim_stats _stats;

    // --- the clock ---
    // Virtual seconds since the run started, and the rates the run is driven at. All of it is dead
    // weight without a write rate, where compaction is taken to keep up and nothing has a duration.
    double _now = 0;
    double _write_rate = 0;
    double _copy_bandwidth = 0;
    // Device bytes compaction may still spend, accrued over time at the bandwidth above.
    double _copy_budget = 0;
    double _last_drive = 0;
    double _next_tick = 0;
    double _measure_start = 0;
    bool _measuring = false;
    // The engine's own controller, which is what a timed run is here to measure.
    compaction_rate_controller _rate_controller{compaction_rate_controller::tuning{
        .drain_time = _p.drain_time > 0 ? _p.drain_time : compaction_backlog_drain_time,
        .shares_rise_time = _p.shares_rise_time > 0 ? _p.shares_rise_time : compaction_shares_rise_time,
        .shares_decay_time = _p.shares_decay_time > 0 ? _p.shares_decay_time : compaction_shares_decay_time,
    }};
    // Whether the relay's driver fiber is running, which is the state relay_wants_compaction() takes
    // and which only a timed run has to remember across polls.
    bool _relay_running = false;
    // What the controller is told at the end of the period it covers.
    uint64_t _tick_allocated = 0;
    uint64_t _tick_reclaimed = 0;
    // The rates that the trace shows and that the controller does not keep: the allocation rate of
    // the last period, and the reclaim rate smoothed as the controller smooths the unspent rate.
    double _trace_allocation_rate = 0;
    double _trace_reclaim_rate = 0;
    bool _tick_candidates_empty = false;
    bool _tick_throttled = false;
    std::vector<trace_row> _trace;

    std::mt19937 _rng;
    std::vector<double> _zipf_cdf;
    uint32_t _next_sequential_key = 0;
    uint32_t _window_base = 0;

    // --- garbage collection ---
    //
    // The index entry of a key, beyond its location: whether the entry exists (a vacant entry
    // exists and has no location), the timestamp and kind of its record, the time that Gate 1
    // compares with the frontier's clamp and re-clamp in it, and the time without them.
    std::vector<uint8_t> _entry;
    std::vector<uint64_t> _key_ts;
    std::vector<record_kind> _key_kind;
    std::vector<double> _key_gc_time;
    std::vector<double> _key_gate_time;
    // The number of scannable data records of each key. The simulator has no orphan and no
    // erased range, so this is both the count of the design (M1 when a data record reaches a
    // segment, M2 when its segment is freed) and the exact oracle that every drop is checked with.
    std::vector<uint32_t> _copies;
    uint64_t _next_ts = 0;
    uint64_t _vacant = 0;
    uint64_t _entries = 0;

    // Per segment: the sequence, when it was allocated, whether a path read it before its free, and
    // its dead records: any, data, and not plain.
    std::vector<uint64_t> _seq;
    std::vector<double> _alloc_time;
    std::vector<uint8_t> _read;
    std::vector<uint8_t> _in_job;
    std::vector<uint32_t> _dead_any;
    std::vector<uint32_t> _dead_data;
    std::vector<uint32_t> _dead_gc;
    // The times at which records of the segment were dropped, for the lost-write window.
    std::vector<std::vector<double>> _drop_times;
    uint64_t _next_seq = 1;
    // In-use segments, and the in-use segments with dead records of each sort, by sequence.
    std::set<std::pair<uint64_t, uint32_t>> _in_use;
    std::set<std::pair<uint64_t, uint32_t>> _dirty_any;
    std::set<std::pair<uint64_t, uint32_t>> _dirty_data;
    std::set<std::pair<uint64_t, uint32_t>> _dirty_gc;

    // The frontier's snapshot ring: (t, H_t), H_t the highest sequence allocated at t.
    std::deque<std::pair<double, uint64_t>> _snapshots;

    double _grace = 0;
    double _next_sweep = 0;
    double _next_restart = 0;
    double _gc_budget = 0;
    double _last_gc_poll = 0;
    bool _in_gc_task = false;
    // What the last sweep found: entries past Gate 1 that could not drop, and the oldest frontier
    // gc_time among them.
    uint64_t _blocked = 0;
    double _oldest_blocked_gc_time = std::numeric_limits<double>::infinity();
    // Writes that arrive late, with a timestamp below their key's delete: (time, key, timestamp).
    std::deque<std::tuple<double, uint32_t, uint64_t>> _late_writes;
    // The rewrite task's output buffer of each group.
    std::vector<sim_write_buffer> _gc_out;

public:
    explicit compaction_sim(sim_params p)
        : _p(std::move(p))
        , _segment_count((_p.disk_size / _p.file_size) * (_p.file_size / _p.segment_size))
        , _watermarks(make_relay_watermarks(_segment_count, _p.trigger_threshold))
        , _space_floor(compaction_space_floor(_segment_count, _p.space_floor))
        , _curve(make_utilization_threshold_curve(_segment_count, _space_floor, _p.utilization_threshold,
                _p.threshold_anchor, _p.threshold_ceiling, _p.min_utilization_threshold))
        , _rng(_p.seed) {
        // segment_descriptor_hist indexes a fixed-size bucket array without checking its bounds, so
        // a segment larger than the histogram's maximum computes an out of range bucket for a fully
        // free segment. The segment manager rejects such a configuration; without the same check
        // here such a segment size silently corrupts memory.
        if (_p.segment_size > segment_descriptor_hist_options.max_size) {
            throw std::invalid_argument(fmt::format("a segment of {} is above the {} the free-space"
                    " histogram is built for", _p.segment_size, segment_descriptor_hist_options.max_size));
        }
        if (_p.file_size < _p.segment_size || _p.disk_size < _p.file_size) {
            throw std::invalid_argument("the disk holds whole files and a file holds whole segments");
        }
        if (_segment_count < 4 * min_segments_per_compaction) {
            throw std::invalid_argument(fmt::format("a disk of {} segments is too small to compact", _segment_count));
        }
        if (_p.groups == 0) {
            throw std::invalid_argument("a shard has at least one compaction group");
        }
        if (_p.max_jobs_per_group == 0) {
            throw std::invalid_argument("a group runs at least one compaction job at a time");
        }
        if (threshold_policy()) {
            if (!(_p.utilization_threshold >= 0 && _p.utilization_threshold < 1)) {
                throw std::invalid_argument("the utilization threshold is a ratio in [0, 1)");
            }
            if (_p.strategy != strategy_kind::efficiency) {
                throw std::invalid_argument("the threshold policy runs the engine's own selection rule");
            }
        }
        if (_p.free_band > 0) {
            _watermarks.high = std::min(_segment_count, _watermarks.low + _p.free_band);
        }
        // What the jobs in flight may hold: the engine's space floor under the threshold
        // policy, the free-segment target under the relay, which derived its limits from it.
        const auto budget = threshold_policy()
                ? _space_floor
                : std::max<uint64_t>(_watermarks.low, min_segments_per_compaction);
        const auto limits = make_compaction_limits(budget);
        _parallelism = _p.parallelism != 0 ? _p.parallelism : limits.auto_parallelism;
        // The batch cap follows the parallelism through the relation make_compaction_limits()
        // derives both from, so that overriding the parallelism to study one of them still spends
        // the budget on concurrency first and gives the rest to the batch. The simulator applies
        // the relation itself, because the largest batch of the engine is a constant, and
        // --batch-cap replaces it.
        _batch_cap = std::clamp<uint64_t>(budget / _parallelism, min_segments_per_compaction,
                std::max<uint64_t>(_p.batch_cap, min_segments_per_compaction));

        _descs.resize(_segment_count);
        _segments.resize(_segment_count);
        for (uint64_t i = 0; i < _segment_count; ++i) {
            _descs[i].reset(_p.segment_size);
            _free_segments.push_back(static_cast<uint32_t>(i));
        }
        _groups.reserve(_p.groups);
        for (size_t i = 0; i < _p.groups; ++i) {
            _groups.push_back(std::make_unique<sim_group>(_p.segment_size, &_shard_stats));
        }
        _stats.batch_size_hist.resize(_batch_cap + 1);
        build_dataset();
        init_gc();
    }

    sim_result run() {
        sim_result result{
            .params = _p,
            .segment_count = _segment_count,
            .batch_cap = _batch_cap,
            .parallelism = _parallelism,
            .watermarks = _watermarks,
            .space_floor = _space_floor,
            .curve = _curve,
            .keys = _index.size(),
        };

        const auto writes = _p.writes != 0 ? _p.writes : 4 * _index.size();
        const auto warmup = static_cast<uint64_t>(double(writes) * std::clamp(_p.warmup, 0.0, 0.99));
        result.writes = writes;

        try {
            // The dataset is written through once before the clock starts, so that the first
            // measured period does not have a disk-sized backlog of allocation in it.
            populate();
            start_clock();
            run_writes(warmup);
            check_invariants();
            reset_stats();
            _measuring = true;
            _measure_start = _now;
            delete_burst();
            const auto measured = writes - warmup;
            if (_p.write_rate_step != 1 && timed()) {
                // Half the measured run at the configured write rate and half at the stepped one:
                // what the loop does at the step is the response the damping is read off.
                run_writes(measured / 2);
                _write_rate = double(_p.write_rate) * _p.write_rate_step;
                run_writes(measured - measured / 2);
            } else {
                run_writes(measured);
            }
            check_invariants();
        } catch (const out_of_space_error&) {
            result.out_of_space = true;
        }

        _stats.elapsed = _now - _measure_start;
        finish_gc_stats();
        result.stats = _stats;
        result.gc_grace_seconds = _grace;
        result.params = _p;
        write_trace();
        return result;
    }

    // Nothing before this point has a duration: the dataset is written through at whatever rate the
    // model can, and only then does the run acquire a clock, a bandwidth and a controller.
    void start_clock() {
        if (_p.write_rate == 0) {
            return;
        }
        _write_rate = double(_p.write_rate);
        _copy_bandwidth = _p.copy_bandwidth != 0
                ? double(_p.copy_bandwidth)
                : double(_p.write_rate) * default_copy_bandwidth_ratio;
        _next_tick = _now + controller_period();
        _last_drive = _now;
        start_gc_clock();
    }

private:
    // --- the clock ---

    bool timed() const noexcept { return _write_rate > 0; }
    bool threshold_policy() const noexcept { return _p.controller == controller_kind::threshold; }
    bool paced() const noexcept { return timed() && threshold_policy(); }

    // The utilization threshold selection applies now. Under the threshold policy that is the
    // controller's, relaxed by space pressure, or the same computed directly for a run without a
    // clock; the relay has none, every segment is a candidate.
    size_t current_min_batch() const noexcept {
        if (!threshold_policy()) {
            return 1;
        }
        const auto pressure = timed()
                ? _rate_controller.space_pressure()
                : compaction_space_pressure(available_segments(write_source::user_write), _curve);
        if (pressure > 0) {
            return 1;
        }
        return _p.min_batch != 0 ? _p.min_batch : effective_min_batch(0);
    }

    double current_threshold() const noexcept {
        if (!threshold_policy()) {
            return 1;
        }
        if (timed()) {
            return _rate_controller.utilization_threshold();
        }
        return effective_utilization_threshold(available_segments(write_source::user_write), _curve);
    }

    selection_limits current_limits() const noexcept {
        return selection_limits{.min_batch = current_min_batch(), .threshold = current_threshold()};
    }

    // What the shares controller would be asking for, as a fraction of its range: the rate
    // controller's demand under the threshold policy, the level ramp under the relay.
    double shares_fraction() const noexcept {
        if (threshold_policy()) {
            return _rate_controller.shares_demand();
        }
        return relay_shares_pressure(available_segments(write_source::user_write), _watermarks);
    }

    static double controller_period() noexcept {
        return std::chrono::duration<double>(compaction_rate_control_period).count();
    }

    // What the device gives compaction now. With no shares authority it is the whole bandwidth
    // whatever the shares, which is the uncontended shard the throttle exists for: a scheduling
    // group's shares buy nothing when nothing else wants the CPU. With authority it follows the
    // shares instead, so that what the controller asks for is what buys compaction its bandwidth.
    double compaction_bandwidth() const noexcept {
        if (_p.shares_authority <= 0) {
            return _copy_bandwidth;
        }
        return _copy_bandwidth * (1 - _p.shares_authority + _p.shares_authority * shares_fraction());
    }

    // Moves the clock, ticking the controller on its period and giving the driver a turn several
    // times within one, so that a period's worth of bandwidth is spent over the period.
    void advance(double dt) {
        if (!timed()) {
            return;
        }
        _now += dt;
        while (_now >= _next_tick) {
            controller_tick();
        }
        if (_now - _last_drive >= controller_period() / drive_steps_per_period) {
            poll_compaction();
        }
    }

    void controller_tick() {
        const auto period = controller_period();
        _next_tick += period;
        const auto allocated = _tick_allocated * (_p.mixed_allocations ? 2 : 1);
        _trace_allocation_rate = double(allocated) / period;
        _trace_reclaim_rate += (1 - std::exp(-period / compaction_rate_measurement_time))
                * (double(_tick_reclaimed) / period - _trace_reclaim_rate);
        if (threshold_policy()) {
            _rate_controller.tick({
                .available_segments = available_segments(write_source::user_write),
                .curve = _curve,
                .utilization = _shard_stats.stats().utilization,
                .segments_allocated = allocated,
                .burst_cap = double(_batch_cap),
                .dt = period,
                .candidates_empty = _tick_candidates_empty,
                .throttled = _tick_throttled,
            });
        }
        if (_measuring) {
            sample_tick();
        }
        _tick_allocated = 0;
        _tick_reclaimed = 0;
        _tick_candidates_empty = false;
        _tick_throttled = false;
    }

    void sample_tick() {
        const auto available = available_segments(write_source::user_write);
        const auto level = double(available);
        const auto pressure = shares_fraction();
        ++_stats.tick_samples;
        _stats.level_sum += level;
        _stats.level_sq_sum += level * level;
        _stats.level_min = std::min(_stats.level_min, available);
        _stats.level_max = std::max(_stats.level_max, available);
        _stats.pressure_sum += pressure;
        _stats.pressure_sq_sum += pressure * pressure;
        _stats.commanded_rate_sum += _rate_controller.rate();
        if (_tick_throttled) {
            ++_stats.throttled_ticks;
        }
        if (!_p.trace_path.empty()) {
            _trace.push_back(trace_row{
                .time = _now,
                .level = level,
                .pressure = pressure,
                .commanded_rate = _rate_controller.rate(),
                .reclaim_rate = _trace_reclaim_rate,
                .allocation_rate = _trace_allocation_rate,
                .credit = _rate_controller.credit(),
                .threshold = _rate_controller.utilization_threshold(),
                .backlog = _rate_controller.backlog().reclaimable_segments,
                .write_rate = _write_rate,
                .jobs = _jobs.size(),
            });
        }
    }

    void write_trace() const {
        if (_p.trace_path.empty() || _trace.empty()) {
            return;
        }
        std::ofstream out(_p.trace_path);
        if (!out) {
            throw std::runtime_error(fmt::format("cannot write the trace to '{}'", _p.trace_path));
        }
        out << "time,free_segments,space_floor,shares,commanded_rate,reclaim_rate,allocation_rate,"
               "credit,threshold,backlog,write_rate,jobs\n";
        for (const auto& row : _trace) {
            out << fmt::format("{:.3f},{},{},{:.4f},{:.3f},{:.3f},{:.3f},{:.3f},{:.4f},{:.1f},{:.0f},{}\n",
                    row.time, uint64_t(row.level), _space_floor, row.pressure, row.commanded_rate,
                    row.reclaim_rate, row.allocation_rate, row.credit, row.threshold, row.backlog,
                    row.write_rate, row.jobs);
        }
    }

    // --- the segment pool ---

    uint64_t available_segments(write_source src) const noexcept {
        const auto free = _free_segments.size();
        if (src == write_source::compaction) {
            return free;
        }
        // Everything but compaction leaves the pool a segment per concurrent compaction job, which
        // is what segment_pool's compaction reserve keeps back.
        return free > max_compaction_parallelism ? free - max_compaction_parallelism : 0;
    }

    uint32_t allocate_segment(write_source src) {
        // allocate_segment() schedules automatic compaction before it reuses a freed segment, and
        // that is what makes compaction run at all once the disk has been written through.
        poll_compaction();
        if (available_segments(src) == 0) {
            wait_for_segment(src);
        }
        const auto id = _free_segments.front();
        _free_segments.pop_front();
        _segments[id].records.clear();
        _descs[id].reset(_p.segment_size);
        on_segment_allocated(id);
        ++_stats.segments_allocated;
        if (src != write_source::compaction) {
            ++_tick_allocated;
        }
        return id;
    }

    // The write path waits for a segment rather than failing, which is what the engine does, so a
    // run that stalls reports how long it stalled for instead of ending. There is nothing to wait
    // for without a clock, and nothing to wait with inside a compaction poll: a job that is itself
    // allocating an output segment is not going to be freed by waiting for it.
    void wait_for_segment(write_source src) {
        if (!timed() || _in_compaction_poll) {
            throw out_of_space_error();
        }
        const auto step = controller_period() / drive_steps_per_period;
        const auto deadline = _now + max_stall_seconds;
        const auto started = _now;
        while (available_segments(src) == 0) {
            if (_now >= deadline) {
                _stats.stall_seconds += _now - started;
                throw out_of_space_error();
            }
            advance(step);
        }
        _stats.stall_seconds += _now - started;
    }

    void free_segment(uint32_t id) {
        const auto& desc = _descs[id];
        if (desc.record_bytes(_p.segment_size) != 0) {
            throw std::logic_error(fmt::format("freeing segment {} that has {} bytes of data",
                    id, desc.record_bytes(_p.segment_size)));
        }
        if (desc.ref_count != 0) {
            throw std::logic_error(fmt::format("freeing segment {} that is still referenced", id));
        }
        on_segment_freed(id);
        _segments[id].records.clear();
        _free_segments.push_back(id);
        ++_stats.segments_freed;
    }

    uint32_t desc_to_id(const segment_descriptor& desc) const noexcept {
        return static_cast<uint32_t>(&desc - _descs.data());
    }

    // --- the index, mirroring what primary_index and the segment manager account on a record ---

    void free_record(sim_location loc) noexcept {
        const auto frame_size = _segments[loc.segment].records[loc.slot].frame_size;
        mark_dead(loc.segment, _segments[loc.segment].records[loc.slot].kind);
        auto& desc = _descs[loc.segment];
        desc.on_free(frame_size);
        _live_bytes -= frame_size;
        if (desc.owner) {
            desc.owner->update_segment(desc, frame_size);
        }
    }

    sim_location add_record(uint32_t seg_id, uint32_t key, uint32_t frame_size, record_kind kind = record_kind::plain) {
        auto& seg = _segments[seg_id];
        seg.records.push_back(sim_record{.key = key, .frame_size = frame_size, .kind = kind});
        count_copy(key, kind);
        _descs[seg_id].on_write(frame_size);
        _live_bytes += frame_size;
        return sim_location{.segment = seg_id, .slot = static_cast<uint32_t>(seg.records.size() - 1)};
    }

    // --- the write path ---

    uint64_t record_size(uint32_t key) const noexcept {
        return record_header_fixed_size + _p.key_size + _key_value_size[key];
    }

    sim_group& group_of(uint32_t key) noexcept {
        return *_groups[_key_group[key]];
    }

    // A user record goes straight into the open segment of its group, which stands for the separator
    // having already copied it out of the mixed active segment. The record is indexed where it
    // lands, so an overwrite of it while the segment is still open kills it there, exactly as an
    // overwrite of a record the separator has already written out does.
    void write_record(uint32_t key) {
        _next_ts += 2;
        write_record(key, record_kind::plain, _next_ts, 0);
    }

    // Writes a record of `kind` with timestamp `ts`. A live record with a higher timestamp makes the
    // new record a loser: it is on disk and dead. A vacant entry, or no entry, takes any record.
    // `expiry` is the expiry of an expiring record.
    void write_record(uint32_t key, record_kind kind, uint64_t ts, double expiry) {
        auto& g = group_of(key);
        const auto size = kind == record_kind::deletion ? record_header_fixed_size + _p.key_size : record_size(key);
        if (g.open_segment != no_segment && !g.open_buffer.can_fit(size)) {
            seal_open_segment(g);
        }
        if (g.open_segment == no_segment) {
            g.open_segment = allocate_segment(write_source::user_write);
            g.open_buffer.reset();
        }
        const auto frame_size = g.open_buffer.append(key, size, sim_location{}, kind);
        const auto old = _index[key];
        if (old && _key_ts[key] > ts) {
            append_dead_record(g.open_segment, key, frame_size, kind);
            ++_stats.losers;
            reclamp(key);
        } else {
            if (old) {
                free_record(old);
            }
            set_entry(key, add_record(g.open_segment, key, frame_size, kind), kind, ts,
                    kind == record_kind::deletion ? _now : kind == record_kind::expiring ? expiry : 0);
        }

        ++_stats.user_records;
        _stats.user_data_bytes += frame_size;
        sample();
        if (timed()) {
            // The record's own share of the clock. Every duration in the run is derived from this:
            // the workload is what time passes for.
            advance(double(frame_size) / _write_rate);
        }
    }

    // A segment joins its group once it is sealed, which is what makes it a compaction candidate.
    void seal_open_segment(sim_group& g) {
        _stats.user_bytes_written += g.open_buffer.chunk_size();
        g.segments.add_segment(_descs[g.open_segment]);
        g.open_segment = no_segment;
        g.open_buffer.reset();
    }

    // --- compaction ---

    // Scores every prefix of `candidates` the way select_compaction_batch() does, so that a strategy
    // other than the implemented one can pick a different prefix of the same candidates.
    std::vector<compaction_candidate_score> score_prefixes(std::span<const segment_descriptor* const> candidates) const {
        std::vector<compaction_candidate_score> scores;
        scores.reserve(candidates.size());
        uint64_t live_bytes = 0;
        for (size_t i = 0; i < candidates.size(); ++i) {
            live_bytes += candidates[i]->record_bytes(_p.segment_size);
            scores.push_back(compaction_candidate_score{
                .n_in = i + 1,
                .n_out = div_ceil(live_bytes, _p.segment_size),
                .live_bytes = live_bytes,
            });
        }
        return scores;
    }

    std::optional<sim_batch> select_batch(sim_group& g, const selection_limits& limits) {
        switch (_p.strategy) {
        case strategy_kind::efficiency:
            return select_batch_efficiency(g, limits);
        case strategy_kind::absolute:
            return select_batch_absolute(g);
        case strategy_kind::random_victim:
            return select_batch_random(g);
        }
        return std::nullopt;
    }

    // The implemented rule, run by the engine's own code.
    std::optional<sim_batch> select_batch_efficiency(sim_group& g, const selection_limits& limits) {
        auto batch = select_compaction_batch(g.segments, _p.segment_size, compaction_batch_limits{
            .batch_cap = _batch_cap,
            .min_batch = limits.min_batch,
            .utilization_threshold = limits.threshold,
            .extension_tolerance = _p.extension_tolerance,
        });
        if (!batch) {
            return std::nullopt;
        }
        return make_batch(batch->segments, batch->score);
    }

    // The rule the efficiency score replaced: rank by the segments a batch reclaims first, so that
    // it keeps growing into fuller segments for one more reclaimed segment however much that costs.
    std::optional<sim_batch> select_batch_absolute(sim_group& g) {
        std::vector<const segment_descriptor*> candidates;
        candidates.reserve(_batch_cap);
        for (const auto& desc : g.segments.by_free_space()) {
            if (candidates.size() >= _batch_cap) {
                break;
            }
            candidates.push_back(&desc);
        }
        const auto scores = score_prefixes(candidates);
        size_t best = 0;
        for (size_t i = 0; i < scores.size(); ++i) {
            if (scores[i].reclaimed() == 0) {
                continue;
            }
            // Segments reclaimed first, then reclaimed per live byte, which is what operator< ranked
            // by before it became the efficiency score.
            const auto better = best == 0
                    || scores[best - 1].reclaimed() < scores[i].reclaimed()
                    || (scores[best - 1].reclaimed() == scores[i].reclaimed()
                            && !scores[i].efficiency_at_least(scores[best - 1], 1.0));
            if (better) {
                best = i + 1;
            }
        }
        if (best == 0) {
            return std::nullopt;
        }
        return make_batch(std::span(candidates).first(best), scores[best - 1]);
    }

    // The textbook baseline: victims picked at random rather than by utilization, which is what the
    // free-space histogram buys over.
    std::optional<sim_batch> select_batch_random(sim_group& g) {
        const auto count = std::min<size_t>(_batch_cap, g.segments.segment_count());
        if (count == 0) {
            return std::nullopt;
        }
        // Sampled by position, which picks the segments that sampling the set itself would.
        std::vector<size_t> positions(g.segments.segment_count());
        std::iota(positions.begin(), positions.end(), size_t(0));
        std::vector<size_t> picked;
        picked.reserve(count);
        std::sample(positions.begin(), positions.end(), std::back_inserter(picked), count, _rng);
        std::vector<const segment_descriptor*> candidates;
        candidates.reserve(count);
        for (const auto i : picked) {
            candidates.push_back(&g.segments.segment_at(i));
        }
        const auto scores = score_prefixes(candidates);
        for (size_t i = 0; i < scores.size(); ++i) {
            if (scores[i].reclaimed() > 0) {
                return make_batch(std::span(candidates).first(i + 1), scores[i]);
            }
        }
        return std::nullopt;
    }

    sim_batch make_batch(std::span<const segment_descriptor* const> candidates, compaction_candidate_score score) const {
        std::vector<uint32_t> ids;
        ids.reserve(candidates.size());
        for (const auto* desc : candidates) {
            ids.push_back(desc_to_id(*desc));
        }
        return sim_batch{.segments = std::move(ids), .score = score};
    }

    // Ranks the groups by the batch each would run, as find_top_compaction_candidates does, with the
    // same top-k helper.
    std::vector<sim_candidate> rank_candidates(size_t max_candidates, const selection_limits& limits) {
        top_compaction_candidates<sim_candidate> best(max_candidates);
        _ranking_skipped_busy_group = false;
        for (const auto& g : _groups) {
            if (g->jobs_in_flight >= _p.max_jobs_per_group) {
                _ranking_skipped_busy_group = true;
                continue;
            }
            if (auto batch = select_batch(*g, limits)) {
                best.push(sim_candidate{.group = g.get(), .score = batch->score});
            }
        }
        return std::move(best).take_sorted();
    }

    void poll_compaction() {
        // A compaction job allocates its output segments and allocate_segment() polls; the guard is
        // what keeps that from recursing, rather than any decision of the engine's.
        if (_in_compaction_poll) {
            return;
        }
        _in_compaction_poll = true;
        auto guard = defer([this] () noexcept { _in_compaction_poll = false; });

        if (timed()) {
            poll_timed();
        } else {
            poll_untimed();
        }
    }

    // Without a clock compaction has no duration: it runs to the stop watermark the moment the free
    // level asks for it. So what it measures is the steady state a policy produces, and nothing
    // about the dynamics.
    void poll_untimed() {
        // Under the threshold policy compaction runs while any group holds a batch under the
        // threshold; without a clock that means every such batch is compacted the moment it appears,
        // which is the population the policy leaves and the write amplification it costs, without
        // the pacing. Under the relay `running` is the state of the driver's fiber, not of the jobs
        // it has in flight: once started it runs to the stop watermark, rather than stopping the
        // moment the free level is back at the target.
        bool running = false;
        while (threshold_policy()
                || relay_wants_compaction(running, available_segments(write_source::user_write), _watermarks)) {
            running = true;
            start_jobs();
            if (_jobs.empty()) {
                // No group holds a batch with a net gain, so the disk is out of reclaimable space
                // rather than merely between batches.
                ++_stats.empty_candidate_scans;
                break;
            }
            step_jobs();
        }
    }

    // With a clock compaction spends a bandwidth, and what it may start is the controller's
    // decision: the relay's watermarks, or the rate controller's credit.
    void poll_timed() {
        const auto dt = _now - _last_drive;
        _last_drive = _now;
        const auto bandwidth = compaction_bandwidth();
        // Bandwidth that was not spent is not banked indefinitely: a device that was idle does not
        // owe the next period a burst of what it did not do in the last ones.
        _copy_budget = std::min(_copy_budget + bandwidth * dt, bandwidth * controller_period());

        if (!threshold_policy()) {
            _relay_running = relay_wants_compaction(_relay_running,
                    available_segments(write_source::user_write), _watermarks);
        }

        while (_copy_budget > 0) {
            start_jobs();
            if (_jobs.empty()) {
                break;
            }
            step_jobs();
        }
    }

    void start_jobs() {
        if (_admission_blocked && !_jobs.empty()) {
            return;
        }
        // The relay's fiber is either running or it is not; while it is not, nothing is submitted,
        // though what it already has in flight runs to completion.
        if (timed() && !threshold_policy() && !_relay_running) {
            return;
        }
        _admission_blocked = false;
        // As in compaction_driver::run(), a driver that waits for credit sleeps until the bucket
        // holds what its candidate needs, and then ranks again if the limits changed.
        if (_credit_needed) {
            if (!_rate_controller.can_afford(*_credit_needed)) {
                _tick_throttled = true;
                return;
            }
            _credit_needed.reset();
            if (current_limits() != _pending_limits) {
                _pending_candidates.clear();
            }
        }
        while (_jobs.size() < _parallelism) {
            if (_pending_candidates.empty()) {
                _pending_limits = current_limits();
                _pending_candidates = rank_candidates(_parallelism, _pending_limits);
                if (_pending_candidates.empty()) {
                    // No group holds a batch under the threshold with a net gain, which the
                    // controller has to know: it is not a state more CPU could change. Unless the
                    // groups that might are busy, which is compaction working.
                    if (!_ranking_skipped_busy_group) {
                        _tick_candidates_empty = true;
                    }
                    return;
                }
                _admission_bar.reset();
            }
            const auto candidate = _pending_candidates.back();
            _pending_candidates.pop_back();
            // The candidates come best first, so the first one that copies data sets the bar, as in
            // compaction_driver::run().
            if (!_admission_bar && candidate.score.live_bytes != 0) {
                _admission_bar = candidate.score;
            }
            auto& g = *candidate.group;
            if (g.jobs_in_flight >= _p.max_jobs_per_group) {
                continue;
            }
            // do_compaction() discards the batch the ranking chose and selects again under the limits
            // of the ranking, so a candidate that has been queued for a while runs the batch its
            // group holds now.
            auto batch = select_batch(g, _pending_limits);
            if (!batch) {
                continue;
            }
            // A job beyond the first buys throughput at the marginal write amplification of the
            // batch it runs, which is not bounded by anything today. The candidates are ranked best
            // first, so once one falls under the floor no later one clears it either. As in
            // compaction_driver::run(), a job in flight that reclaims better also sets the bar.
            auto bar = _admission_bar;
            for (const auto& job : _jobs) {
                if (job.score.live_bytes != 0 && (!bar || *bar < job.score)) {
                    bar = job.score;
                }
            }
            const auto refused = !_jobs.empty()
                    && ((_p.marginal_admission_efficiency > 0
                                && batch->score.efficiency(_p.segment_size) < _p.marginal_admission_efficiency)
                        || (_p.marginal_admission_ratio > 0 && bar
                                && !batch->score.efficiency_at_least(*bar, _p.marginal_admission_ratio)));
            if (refused) {
                ++_stats.batches_refused;
                // Nothing changes until a job finishes, so keep the candidate and stop looking
                // rather than re-ranking every group on the next allocation.
                _pending_candidates.push_back(candidate);
                _admission_blocked = true;
                return;
            }
            // The throttle paces what is submitted, a batch of fully dead segments included: what
            // such a batch costs is not the copying but the job. At the space floor the controller
            // has the throttle off altogether.
            if (paced() && !_rate_controller.can_afford(batch->score.reclaimed())) {
                _tick_throttled = true;
                // Nothing changes until the bucket fills, and the candidate is still the best one.
                _pending_candidates.push_back(candidate);
                _credit_needed = batch->score.reclaimed();
                return;
            }
            // At the space floor the throttle is off, so the job is not charged.
            const auto charged = paced() && !_rate_controller.bypassed();
            if (charged) {
                _rate_controller.charge_job(double(batch->score.reclaimed()));
            }

            // The engine reads the inputs of a job in segment id order.
            std::ranges::sort(batch->segments);
            ++g.jobs_in_flight;
            _jobs.emplace_back(g, std::move(batch->segments), batch->score, _p.segment_size);
            _jobs.back().charged = charged;
            account_batch(_jobs.back());
            for (const auto id : _jobs.back().inputs) {
                _in_job[id] = 1;
                // Two jobs of one group can only pick disjoint batches if a job's inputs leave the
                // candidate set when it starts. With one job per group the engine has no such need,
                // and the inputs stay in the set until the job frees them.
                if (_p.max_jobs_per_group > 1) {
                    g.segments.remove_segment(_descs[id]);
                }
            }
        }
    }

    void account_batch(const sim_job& job) {
        ++_stats.compaction_jobs;
        _stats.compaction_segments_in += job.inputs.size();
        _stats.compaction_segments_reclaimed += job.score.reclaimed();
        if (job.inputs.size() < _stats.batch_size_hist.size()) {
            ++_stats.batch_size_hist[job.inputs.size()];
        }
        const auto efficiency = job.score.efficiency(_p.segment_size);
        size_t bucket = 0;
        while (bucket < std::size(efficiency_bucket_bounds) && efficiency >= efficiency_bucket_bounds[bucket]) {
            ++bucket;
        }
        ++_stats.efficiency_hist[bucket];
        for (const auto id : job.inputs) {
            _stats.victim_utilization_sum +=
                    double(_descs[id].record_bytes(_p.segment_size)) / double(_p.segment_size);
            ++_stats.victim_segments;
        }
    }

    void step_jobs() {
        for (size_t i = 0; i < _jobs.size();) {
            step_job(_jobs[i]);
            if (_jobs[i].next_input == _jobs[i].inputs.size()) {
                finish_job(_jobs[i]);
                _jobs.erase(_jobs.begin() + i);
            } else {
                ++i;
            }
        }
    }

    // Scans one input segment, which is what the engine reads at a time, copying the records that
    // are still live into the output buffer.
    void step_job(sim_job& job) {
        const auto seg_id = job.inputs[job.next_input++];
        if (_descs[seg_id].record_bytes(_p.segment_size) == 0) {
            // A segment with nothing live in it is not read at all, which is what the nonempty
            // filter in do_compaction() leaves out.
            return;
        }
        _stats.compaction_bytes_read += _p.segment_size;
        _copy_budget -= double(_p.segment_size);
        _read[seg_id] = 1;

        const auto purge_before = frontier_purge_before();
        const auto& records = _segments[seg_id].records;
        for (uint32_t slot = 0; slot < records.size(); ++slot) {
            const auto loc = sim_location{.segment = seg_id, .slot = slot};
            if (_index[records[slot].key] != loc) {
                ++_stats.compaction_records_skipped;
                continue;
            }
            if (droppable(records[slot].key, purge_before)) {
                drop(records[slot].key);
                ++_stats.drops_in_compaction;
                continue;
            }
            const auto size = uint64_t(records[slot].frame_size) - ondisk::record_frame_header_size;
            if (!job.output.can_fit(size)) {
                flush_output(job);
            }
            job.output.append(records[slot].key, size, loc, records[slot].kind);
        }
    }

    // Writes what the job's buffer holds into a fresh segment of its group and moves the index onto
    // it, counting the segment as one of the job's outputs.
    void flush_output(sim_job& job) {
        if (!job.output.has_data()) {
            return;
        }
        _copy_budget -= double(job.output.chunk_size());
        _stats.compaction_bytes_written += job.output.chunk_size();
        _stats.compaction_data_bytes += job.output.record_bytes();
        write_out(*job.group, job.output);
        ++job.outputs;
        ++_stats.compaction_segments_out;
    }

    // Writes what a copier's buffer holds into a fresh segment of group `g` and moves the index onto
    // it. A record whose source is no longer live is written out but not indexed: a loser, dead the
    // moment it lands, and counted (M1) when it is a data record.
    void write_out(sim_group& g, sim_write_buffer& buf) {
        const auto seg_id = allocate_segment(write_source::compaction);
        for (const auto& rec : buf.records()) {
            if (_index[rec.key] != rec.src) {
                ++_stats.compaction_records_skipped;
                if (gc_enabled() && !_entry[rec.key]) {
                    // Property A: the source was dropped while the copy was in the buffer. A tombstone
                    // is inserted again. A data record can only be the copy of an expired record: the
                    // count keeps a vacant entry for it, so finding none is an error there; the
                    // frontier inserts it again, as it does a tombstone.
                    if (rec.kind == record_kind::deletion) {
                        ++_stats.tombstones_reinserted;
                    } else if (count_gc()) {
                        ++_stats.internal_errors;
                    }
                    set_entry(rec.key, add_record(seg_id, rec.key, rec.frame_size, rec.kind), rec.kind,
                            _key_ts[rec.key], _key_gate_time[rec.key]);
                    continue;
                }
                append_dead_record(seg_id, rec.key, rec.frame_size, rec.kind);
                reclamp(rec.key);
                continue;
            }
            free_record(rec.src);
            _index[rec.key] = add_record(seg_id, rec.key, rec.frame_size, rec.kind);
            ++_stats.compaction_records_rewritten;
        }
        g.segments.add_segment(_descs[seg_id]);
        buf.reset();
    }

    void finish_job(sim_job& job) {
        auto& g = *job.group;
        // compaction_buffer::close() flushes whatever is left as a partly filled segment, which is
        // the output residual every job leaves behind.
        flush_output(job);
        size_t freed = 0;
        for (const auto id : job.inputs) {
            _in_job[id] = 0;
            if (_p.max_jobs_per_group == 1) {
                g.segments.remove_segment(_descs[id]);
            }
            if (_descs[id].ref_count == 0) {
                free_segment(id);
                ++freed;
            }
        }
        settle_credit(job, freed);
        --g.jobs_in_flight;
        _admission_blocked = false;
    }

    // A job is charged what its batch was estimated to reclaim when it starts, since that is all
    // that is known then; what it actually reclaimed settles the difference, so that the credit
    // stays denominated in segments the disk really got back. As in compaction_driver::start_job(),
    // a job settles only if it was charged.
    void settle_credit(const sim_job& job, size_t freed) {
        const auto actual = double(freed) - double(job.outputs);
        if (job.charged) {
            _rate_controller.settle_job(double(job.score.reclaimed()), actual);
        }
        if (actual > 0) {
            _tick_reclaimed += static_cast<uint64_t>(actual);
        }
    }

    // --- garbage collection ---
    //
    // The model of design/logstor_gc_rc.md (the copy count) and design/logstor_gc.md (the frontier)
    // over the simulated disk. Freeing a segment stands for its invalidation: the zero of its first
    // block is taken as instant. A record that a scan would find is a record in a segment that is in
    // use. The engine's separator and its mixed segments are not modeled.

    bool gc_enabled() const noexcept { return _p.gc != gc_kind::none; }
    bool frontier_gc() const noexcept {
        return _p.gc == gc_kind::frontier || _p.gc == gc_kind::effective_frontier;
    }
    bool count_gc() const noexcept { return gc_enabled() && !frontier_gc(); }

    void init_gc() {
        const auto keys = _index.size();
        _entry.assign(keys, 0);
        _key_ts.assign(keys, 0);
        _key_kind.assign(keys, record_kind::plain);
        _key_gc_time.assign(keys, 0);
        _key_gate_time.assign(keys, 0);
        _copies.assign(keys, 0);
        _seq.assign(_segment_count, 0);
        _alloc_time.assign(_segment_count, 0);
        _read.assign(_segment_count, 0);
        _in_job.assign(_segment_count, 0);
        _dead_any.assign(_segment_count, 0);
        _dead_data.assign(_segment_count, 0);
        _dead_gc.assign(_segment_count, 0);
        _drop_times.assign(_segment_count, {});
        for (size_t i = 0; i < _p.groups; ++i) {
            _gc_out.emplace_back(_p.segment_size);
        }
        if (_p.write_rate == 0) {
            if (gc_enabled()) {
                throw std::invalid_argument("garbage collection needs a clock, set --write-rate");
            }
            return;
        }
        const auto pool = double(_segment_count * _p.segment_size);
        _grace = _p.gc_grace_turnovers * pool / double(_p.write_rate);
        if (_p.gc_run_lags > 0) {
            double frames = 0;
            for (uint32_t k = 0; k < keys; ++k) {
                frames += double(ondisk::record_frame_header_size + record_size(k));
            }
            const auto lags = _p.gc_warmup_lags + _p.gc_run_lags;
            _p.writes = static_cast<uint64_t>(lags * _grace * double(_p.write_rate) / (frames / double(keys)));
            _p.warmup = _p.gc_warmup_lags / lags;
        }
    }

    void start_gc_clock() {
        if (!gc_enabled()) {
            return;
        }
        _next_sweep = _now + sweep_period();
        _next_restart = _p.restart_every_lags > 0 ? _now + _p.restart_every_lags * _grace
                                                  : std::numeric_limits<double>::infinity();
        _last_gc_poll = _now;
    }

    double sweep_period() const noexcept { return _grace * _p.gc_sweep_period; }

    void on_segment_allocated(uint32_t id) {
        _seq[id] = _next_seq++;
        _alloc_time[id] = _now;
        _read[id] = 0;
        _in_job[id] = 0;
        _dead_any[id] = 0;
        _dead_data[id] = 0;
        _dead_gc[id] = 0;
        _drop_times[id].clear();
        _in_use.emplace(_seq[id], id);
    }

    // The invalidation of a freed segment: M2 for each data record that it holds, and the end of
    // the lost-write window of the records that were dropped in it.
    void on_segment_freed(uint32_t id) {
        for (const auto& rec : _segments[id].records) {
            if (!is_data(rec.kind)) {
                continue;
            }
            ++_stats.m2_lookups;
            auto& c = _copies[rec.key];
            if (c == 0) {
                ++_stats.internal_errors;
                continue;
            }
            --c;
            if (c == 0 && _entry[rec.key] && !_index[rec.key]) {
                // A vacant entry whose count reached 0 is removed (rule E1).
                _entry[rec.key] = 0;
                --_vacant;
                --_entries;
            }
        }
        if (!_read[id]) {
            ++_stats.m2_unread_segments;
        }
        if (_measuring) {
            for (const auto t : _drop_times[id]) {
                _stats.lost_write_window.push_back(_now - t);
            }
        }
        const auto key = std::pair(_seq[id], id);
        _in_use.erase(key);
        _dirty_any.erase(key);
        _dirty_data.erase(key);
        _dirty_gc.erase(key);
    }

    void mark_dead(uint32_t seg, record_kind kind) {
        const auto key = std::pair(_seq[seg], seg);
        if (_dead_any[seg]++ == 0) {
            _dirty_any.insert(key);
        }
        if (is_data(kind) && _dead_data[seg]++ == 0) {
            _dirty_data.insert(key);
        }
        if (kind != record_kind::plain && _dead_gc[seg]++ == 0) {
            _dirty_gc.insert(key);
        }
    }

    // M1: a data record of `key` reached the disk.
    void count_copy(uint32_t key, record_kind kind) {
        if (!is_data(kind)) {
            return;
        }
        const auto c = ++_copies[key];
        _stats.copies_max = std::max<uint64_t>(_stats.copies_max, c);
    }

    // A record that is on disk and was never live: a loser.
    void append_dead_record(uint32_t seg_id, uint32_t key, uint32_t frame_size, record_kind kind) {
        _segments[seg_id].records.push_back(sim_record{.key = key, .frame_size = frame_size, .kind = kind});
        count_copy(key, kind);
        mark_dead(seg_id, kind);
    }

    // The frontier's re-clamp: a record of the key lost to a live tombstone or expiring record.
    void reclamp(uint32_t key) {
        if (frontier_gc() && _index[key] && _key_kind[key] != record_kind::plain) {
            _key_gc_time[key] = std::max(_key_gc_time[key], _now);
        }
    }

    void set_entry(uint32_t key, sim_location loc, record_kind kind, uint64_t ts, double gate_time) {
        if (!_entry[key]) {
            _entry[key] = 1;
            ++_entries;
        } else if (!_index[key]) {
            --_vacant;
        }
        _index[key] = loc;
        _key_ts[key] = ts;
        _key_kind[key] = kind;
        _key_gate_time[key] = gate_time;
        // The frontier clamps gc_time up to the time of the insert.
        _key_gc_time[key] = std::max(gate_time, _now);
    }

    // The frontier: one below the lowest sequence of the segments that can hold what the drop must
    // not leave scannable, every segment in use for the plain frontier, and the segments with a
    // dead data record for the effective one.
    uint64_t frontier() const noexcept {
        const auto& set = _p.gc == gc_kind::frontier ? _in_use : _dirty_data;
        return set.empty() ? _next_seq - 1 : set.begin()->first - 1;
    }

    // The frontier's purge bound: a gc_time below it passes the drop rule. It is the latest
    // `t - grace` of a snapshot whose horizon the frontier passed.
    double frontier_purge_before() const noexcept {
        if (!frontier_gc()) {
            return 0;
        }
        const auto f = frontier();
        const auto it = std::partition_point(_snapshots.begin(), _snapshots.end(),
                [f] (const auto& s) { return s.second <= f; });
        if (it == _snapshots.begin()) {
            return -std::numeric_limits<double>::infinity();
        }
        return std::prev(it)->first - _grace;
    }

    // A live tombstone or a live expired record.
    bool gc_candidate(uint32_t key) const noexcept {
        if (!_index[key]) {
            return false;
        }
        const auto k = _key_kind[key];
        return k == record_kind::deletion || (k == record_kind::expiring && _key_gate_time[key] <= _now);
    }

    bool past_gate1(uint32_t key) const noexcept {
        return _key_gate_time[key] < _now - _grace;
    }

    // dead(K): the count less the live record when that is a data record.
    uint32_t dead_copies(uint32_t key) const noexcept {
        return _copies[key] - (_index[key] && is_data(_key_kind[key]) ? 1 : 0);
    }

    bool droppable(uint32_t key, double purge_before) const noexcept {
        if (!gc_enabled() || !gc_candidate(key)) {
            return false;
        }
        if (frontier_gc()) {
            return _key_gc_time[key] < purge_before;
        }
        return past_gate1(key) && dead_copies(key) == 0;
    }

    // Drops the live tombstone or expired record of `key`. The count removes the entry of a
    // tombstone, and vacates the entry of an expired record, which is still counted. The frontier
    // removes the entry. The oracle counts a drop while another data record of the key is scannable.
    void drop(uint32_t key) {
        const auto loc = _index[key];
        const auto kind = _key_kind[key];
        if (dead_copies(key) != 0) {
            ++_stats.nr_violations;
        }
        if (_measuring) {
            _stats.drop_latency.push_back(_now - (_key_gate_time[key] + _grace));
            _stats.last_drop_time = _now;
        }
        _drop_times[loc.segment].push_back(_now);
        _stats.dropped_bytes += _segments[loc.segment].records[loc.slot].frame_size;
        free_record(loc);
        _index[key] = sim_location{};
        if (count_gc() && _copies[key] > 0) {
            ++_vacant;
        } else {
            _entry[key] = 0;
            --_entries;
        }
        if (kind == record_kind::deletion) {
            ++_stats.drops_tombstone;
        } else {
            ++_stats.drops_expired;
        }
    }

    // --- the user operations ---

    void user_op() {
        while (!_late_writes.empty() && std::get<0>(_late_writes.front()) <= _now) {
            const auto [t, key, ts] = _late_writes.front();
            _late_writes.pop_front();
            ++_stats.late_writes;
            write_record(key, record_kind::plain, ts, 0);
        }
        std::uniform_real_distribution<double> unit(0.0, 1.0);
        const auto keys = static_cast<uint32_t>(_index.size());
        uint32_t key;
        bool cold;
        double delete_fraction;
        if (_p.workload == workload_kind::churn) {
            if (unit(_rng) < _p.churn_rate) {
                // The oldest key of the window leaves it.
                const auto leaving = _window_base;
                _window_base = (_window_base + 1) % keys;
                if (unit(_rng) < _p.delete_fraction) {
                    _next_ts += 2;
                    ++_stats.user_deletes;
                    write_record(leaving, record_kind::deletion, _next_ts, 0);
                    gc_poll();
                    return;
                }
            }
            cold = unit(_rng) >= _p.hot_write_fraction;
            key = cold ? (_window_base + hot_keys() + std::uniform_int_distribution<uint32_t>(0, keys - hot_keys() - 1)(_rng)) % keys
                       : next_key();
            delete_fraction = cold ? std::max(0.0, _p.cold_delete_fraction) : 0;
        } else {
            key = next_key();
            cold = _p.workload == workload_kind::hot_cold && key >= hot_keys();
            delete_fraction = cold && _p.cold_delete_fraction >= 0 ? _p.cold_delete_fraction : _p.delete_fraction;
        }
        _next_ts += 2;
        const auto turnover = double(_segment_count * _p.segment_size) / _write_rate;
        if (delete_fraction > 0 && unit(_rng) < delete_fraction) {
            ++_stats.user_deletes;
            write_record(key, record_kind::deletion, _next_ts, 0);
            if (_p.late_write_fraction > 0 && unit(_rng) < _p.late_write_fraction) {
                _late_writes.emplace_back(_now + _p.late_write_delay * turnover, key, _next_ts - 1);
            }
        } else if (_p.ttl_fraction > 0 && unit(_rng) < _p.ttl_fraction) {
            ++_stats.user_expiring_writes;
            write_record(key, record_kind::expiring, _next_ts, _now + _p.ttl_turnovers * turnover);
        } else {
            write_record(key, record_kind::plain, _next_ts, 0);
        }
        gc_poll();
    }

    // --- the sweep, the snapshots, the restarts and the rewrite task ---

    void gc_poll() {
        if (!gc_enabled() || !timed()) {
            return;
        }
        while (_now >= _next_sweep) {
            gc_sweep();
            _next_sweep += sweep_period();
        }
        if (_now >= _next_restart) {
            // A restart: the counts are rebuilt by recovery's scan, which here gives what they are
            // already, and the frontier starts with an empty snapshot ring.
            _snapshots.clear();
            _next_restart += _p.restart_every_lags * _grace;
        }
        const auto bandwidth = _p.gc_rewrite_bandwidth * _write_rate;
        _gc_budget = std::min(_gc_budget + bandwidth * (_now - _last_gc_poll), bandwidth * controller_period());
        _last_gc_poll = _now;
        if (_gc_budget > 0) {
            run_gc_task();
        }
    }

    void gc_sweep() {
        _snapshots.emplace_back(_now, _next_seq - 1);
        while (_snapshots.size() > 4096) {
            _snapshots.pop_front();
        }
        const auto purge_before = frontier_purge_before();
        uint64_t blocked = 0;
        uint64_t blocked_bytes = 0;
        double oldest = std::numeric_limits<double>::infinity();
        std::array<uint64_t, 4> over{};
        static constexpr std::array<uint32_t, 4> limits = {(1u << 4) - 2, (1u << 8) - 2, (1u << 12) - 2, (1u << 16) - 2};
        for (uint32_t key = 0; key < _index.size(); ++key) {
            if ((key & 0xffff) == 0) {
                seastar::thread::maybe_yield();
            }
            for (size_t b = 0; b < limits.size(); ++b) {
                if (_copies[key] > limits[b]) {
                    ++over[b];
                }
            }
            if (!gc_candidate(key)) {
                continue;
            }
            if (droppable(key, purge_before)) {
                drop(key);
                continue;
            }
            if (past_gate1(key)) {
                ++blocked;
                blocked_bytes += _segments[_index[key].segment].records[_index[key].slot].frame_size;
                oldest = std::min(oldest, _key_gc_time[key]);
            }
        }
        _blocked = blocked;
        _oldest_blocked_gc_time = oldest;
        if (_measuring) {
            ++_stats.gc_samples;
            _stats.pending_sum += double(blocked);
            _stats.pending_max = std::max(_stats.pending_max, blocked);
            _stats.pending_bytes_sum += double(blocked_bytes);
            _stats.vacant_sum += double(_vacant);
            _stats.vacant_max = std::max(_stats.vacant_max, _vacant);
            _stats.entries_sum += double(_entries);
            for (size_t b = 0; b < over.size(); ++b) {
                _stats.copies_over_max[b] = std::max(_stats.copies_over_max[b], over[b]);
            }
        }
    }

    sim_group* group_of_segment(uint32_t id) noexcept {
        for (auto& g : _groups) {
            if (_descs[id].owner == &g->segments) {
                return g.get();
            }
        }
        return nullptr;
    }

    // The group whose open segment `id` is, if any.
    sim_group* open_group_of_segment(uint32_t id) noexcept {
        for (auto& g : _groups) {
            if (g->open_segment == id) {
                return g.get();
            }
        }
        return nullptr;
    }

    // Takes segment `id` for the rewrite task if it can be taken now. An open segment is sealed
    // first, which is what the separator request does in the engine. A segment that a compaction
    // job reads will be freed by that job.
    bool take_for_rewrite(uint32_t id, std::vector<uint32_t>& batch) {
        if (_in_job[id]) {
            return false;
        }
        if (auto* g = open_group_of_segment(id)) {
            seal_open_segment(*g);
            ++_stats.gc_segments_sealed;
        }
        if (!group_of_segment(id)) {
            return false;
        }
        batch.push_back(id);
        return true;
    }

    static constexpr size_t gc_batch = 8;

    std::vector<uint32_t> pick_gc_batch() {
        std::vector<uint32_t> batch;
        if (frontier_gc()) {
            // The frontier must pass the horizon of the first snapshot that the oldest blocked
            // record needs: the first snapshot with `t - grace` above its gc_time.
            if (_blocked == 0) {
                return batch;
            }
            const auto needed = _oldest_blocked_gc_time;
            const auto it = std::ranges::find_if(_snapshots, [&] (const auto& s) { return s.first - _grace > needed; });
            if (it == _snapshots.end()) {
                return batch;
            }
            const auto horizon = it->second;
            const auto& set = _p.gc == gc_kind::frontier ? _in_use : _dirty_data;
            for (auto i = set.begin(); i != set.end() && i->first <= horizon && batch.size() < gc_batch;) {
                const auto id = i->second;
                ++i;
                take_for_rewrite(id, batch);
            }
            return batch;
        }
        // The count: on demand, every segment with dead bytes, lowest sequence first; else, under the
        // age condition, the old segments with dead bytes, or with dead tombstone or expired bytes.
        const auto demand = _blocked > 0 || _vacant > 0;
        const auto age_limit = _now - _p.gc_rewrite_age * _grace;
        const bool age_condition = _p.gc != gc_kind::count_demand;
        const auto& aged_set = _p.gc == gc_kind::count_age_gc ? _dirty_gc : _dirty_any;
        const auto& set = demand ? _dirty_any : aged_set;
        if (!demand && !age_condition) {
            return batch;
        }
        auto eligible = [&] (uint32_t id) { return demand || _alloc_time[id] < age_limit; };
        if (_p.gc == gc_kind::count_cheapest) {
            // The cheapest first: the lowest live fraction among the first candidates in order.
            std::vector<std::pair<uint64_t, uint32_t>> cands;
            size_t scanned = 0;
            for (auto i = set.begin(); i != set.end() && scanned < 512 && eligible(i->second); ++i, ++scanned) {
                if (!_in_job[i->second]) {
                    cands.emplace_back(_descs[i->second].record_bytes(_p.segment_size), i->second);
                }
            }
            std::ranges::sort(cands);
            for (const auto& [live, id] : cands) {
                if (batch.size() == gc_batch) {
                    break;
                }
                take_for_rewrite(id, batch);
            }
            return batch;
        }
        for (auto i = set.begin(); i != set.end() && batch.size() < gc_batch && eligible(i->second);) {
            const auto id = i->second;
            ++i;
            take_for_rewrite(id, batch);
        }
        return batch;
    }

    void run_gc_task() {
        if (_in_gc_task) {
            return;
        }
        _in_gc_task = true;
        auto reset = defer([this] () noexcept { _in_gc_task = false; });
        while (_gc_budget > 0) {
            auto batch = pick_gc_batch();
            if (batch.empty()) {
                break;
            }
            rewrite(batch);
        }
    }

    // A compaction of the batch, outside the utilization threshold: the live records go to new
    // segments of their groups, a droppable record is dropped, and the inputs are freed.
    void rewrite(const std::vector<uint32_t>& batch) {
        std::vector<sim_group*> groups;
        for (const auto id : batch) {
            auto* g = group_of_segment(id);
            g->segments.remove_segment(_descs[id]);
            _in_job[id] = 1;
            groups.push_back(g);
        }
        const auto purge_before = frontier_purge_before();
        for (size_t i = 0; i < batch.size(); ++i) {
            const auto id = batch[i];
            auto& g = *groups[i];
            auto& out = _gc_out[std::ranges::find_if(_groups, [&] (const auto& p) { return p.get() == &g; }) - _groups.begin()];
            if (_descs[id].record_bytes(_p.segment_size) == 0) {
                continue;
            }
            _read[id] = 1;
            _stats.gc_bytes_read += _p.segment_size;
            const auto& records = _segments[id].records;
            for (uint32_t slot = 0; slot < records.size(); ++slot) {
                const auto loc = sim_location{.segment = id, .slot = slot};
                if (_index[records[slot].key] != loc) {
                    continue;
                }
                if (droppable(records[slot].key, purge_before)) {
                    drop(records[slot].key);
                    ++_stats.drops_in_compaction;
                    continue;
                }
                const auto size = uint64_t(records[slot].frame_size) - ondisk::record_frame_header_size;
                if (!out.can_fit(size)) {
                    flush_gc_output(g, out);
                }
                out.append(records[slot].key, size, loc, records[slot].kind);
            }
        }
        for (size_t i = 0; i < _groups.size(); ++i) {
            flush_gc_output(*_groups[i], _gc_out[i]);
        }
        for (const auto id : batch) {
            _in_job[id] = 0;
            free_segment(id);
            ++_stats.gc_segments_rewritten;
        }
    }

    void flush_gc_output(sim_group& g, sim_write_buffer& out) {
        if (!out.has_data()) {
            return;
        }
        _gc_budget -= double(out.chunk_size());
        _stats.gc_bytes_written += out.chunk_size();
        _stats.gc_data_bytes += out.record_bytes();
        write_out(g, out);
    }

    void delete_burst() {
        if (!gc_enabled() || _p.delete_burst_fraction <= 0) {
            return;
        }
        _stats.burst_time = _now;
        const auto keys = static_cast<uint32_t>(_index.size());
        const auto first = _p.workload == workload_kind::hot_cold ? hot_keys() : 0;
        std::uniform_real_distribution<double> unit(0.0, 1.0);
        for (uint32_t key = first; key < keys; ++key) {
            if (unit(_rng) < _p.delete_burst_fraction) {
                _next_ts += 2;
                ++_stats.user_deletes;
                write_record(key, record_kind::deletion, _next_ts, 0);
                maybe_yield();
            }
        }
    }

    // Adds what is still waiting at the end of the run to the latency samples, as lower bounds.
    void finish_gc_stats() {
        if (!gc_enabled()) {
            return;
        }
        for (uint32_t key = 0; key < _index.size(); ++key) {
            if (gc_candidate(key) && past_gate1(key)) {
                ++_stats.blocked_at_end;
                if (_key_gate_time[key] + _grace >= _measure_start) {
                    _stats.drop_latency.push_back(_now - (_key_gate_time[key] + _grace));
                    ++_stats.censored_latency;
                }
            }
        }
        for (const auto& [seq, id] : _in_use) {
            for (const auto t : _drop_times[id]) {
                if (t >= _measure_start) {
                    _stats.lost_write_window.push_back(_now - t);
                    ++_stats.censored_windows;
                }
            }
        }
    }

    // Checks the counts against a recount of the scannable data records of each key.
    void check_gc_invariants() const {
        std::vector<uint32_t> recount(_index.size(), 0);
        for (const auto& [seq, id] : _in_use) {
            for (const auto& rec : _segments[id].records) {
                if (is_data(rec.kind)) {
                    ++recount[rec.key];
                }
            }
        }
        for (uint32_t key = 0; key < _index.size(); ++key) {
            if (recount[key] != _copies[key]) {
                throw std::logic_error(fmt::format("key {}: count {} but {} scannable data records", key, _copies[key], recount[key]));
            }
            if (_index[key] && !_entry[key]) {
                throw std::logic_error(fmt::format("key {} has a location and no entry", key));
            }
        }
    }

    // --- the workload ---

    void build_dataset() {
        const auto pool_bytes = _segment_count * _p.segment_size;
        const auto target_live = static_cast<uint64_t>(double(pool_bytes) * _p.utilization);
        if (target_live == 0) {
            throw std::invalid_argument("the dataset is empty, raise --utilization");
        }
        // A record has to leave room for the headers of the chunk it is written into, and the
        // engine only takes one that fits a segment of either kind.
        const auto max_value = chunk_layout::max_record_size_any_kind(_p.segment_size)
                - record_header_fixed_size - _p.key_size;

        std::vector<double> group_cdf(_p.groups);
        double weight_sum = 0;
        for (size_t i = 0; i < _p.groups; ++i) {
            weight_sum += std::pow(double(i + 1), -_p.group_skew);
            group_cdf[i] = weight_sum;
        }
        for (auto& c : group_cdf) {
            c /= weight_sum;
        }

        std::uniform_real_distribution<double> unit(0.0, 1.0);
        uint64_t live = 0;
        while (live < target_live) {
            uint64_t value_size = _p.value_size;
            switch (_p.value_size_dist) {
            case value_size_kind::fixed:
                break;
            case value_size_kind::uniform:
                value_size = std::uniform_int_distribution<uint64_t>(_p.value_size_min, _p.value_size_max)(_rng);
                break;
            case value_size_kind::lognormal:
                value_size = static_cast<uint64_t>(
                        std::lognormal_distribution<double>(std::log(double(_p.value_size)), _p.value_size_sigma)(_rng));
                break;
            }
            value_size = std::clamp<uint64_t>(value_size, 1, max_value);
            _key_value_size.push_back(static_cast<uint32_t>(value_size));

            const auto u = unit(_rng);
            const auto group = std::ranges::lower_bound(group_cdf, u) - group_cdf.begin();
            _key_group.push_back(static_cast<uint32_t>(std::min<size_t>(group, _p.groups - 1)));

            live += ondisk::record_frame_header_size + record_header_fixed_size + _p.key_size + value_size;
        }
        _index.resize(_key_value_size.size());

        if (_p.workload == workload_kind::zipf) {
            _zipf_cdf.resize(_index.size());
            double sum = 0;
            for (size_t i = 0; i < _index.size(); ++i) {
                sum += 1.0 / std::pow(double(i + 1), _p.zipf_theta);
                _zipf_cdf[i] = sum;
            }
            for (auto& c : _zipf_cdf) {
                c /= sum;
            }
        }
    }

    uint32_t next_key() {
        const auto keys = static_cast<uint32_t>(_index.size());
        switch (_p.workload) {
        case workload_kind::uniform:
            return std::uniform_int_distribution<uint32_t>(0, keys - 1)(_rng);
        case workload_kind::zipf: {
            const auto u = std::uniform_real_distribution<double>(0.0, 1.0)(_rng);
            const auto it = std::ranges::lower_bound(_zipf_cdf, u);
            return static_cast<uint32_t>(std::min<size_t>(it - _zipf_cdf.begin(), keys - 1));
        }
        case workload_kind::hot_cold: {
            const auto hot = hot_keys();
            const auto u = std::uniform_real_distribution<double>(0.0, 1.0)(_rng);
            return u < _p.hot_write_fraction
                    ? std::uniform_int_distribution<uint32_t>(0, hot - 1)(_rng)
                    : std::uniform_int_distribution<uint32_t>(hot, keys - 1)(_rng);
        }
        case workload_kind::sequential:
            return _next_sequential_key++ % keys;
        case workload_kind::churn:
            return (_window_base + std::uniform_int_distribution<uint32_t>(0, hot_keys() - 1)(_rng)) % keys;
        }
        return 0;
    }

    uint32_t hot_keys() const noexcept {
        const auto keys = static_cast<uint32_t>(_index.size());
        return std::clamp<uint32_t>(static_cast<uint32_t>(keys * _p.hot_key_fraction), 1, keys - 1);
    }

    // Writes every key once, in a random order, so that the keys of a group are not laid out in the
    // segments in key order.
    void populate() {
        std::vector<uint32_t> keys(_index.size());
        std::iota(keys.begin(), keys.end(), 0u);
        std::ranges::shuffle(keys, _rng);
        for (const auto key : keys) {
            write_record(key);
            maybe_yield();
        }
    }

    void run_writes(uint64_t count) {
        for (uint64_t i = 0; i < count; ++i) {
            user_op();
            maybe_yield();
        }
    }

    // The simulation is a long stretch of computation with no IO in it, so it has to give the
    // reactor a turn now and then to keep it from reporting a stall.
    void maybe_yield() {
        if ((_stats.user_records & 0xffff) == 0) {
            seastar::thread::maybe_yield();
        }
    }

    void sample() {
        const auto free = _free_segments.size();
        ++_stats.samples;
        _stats.free_segments_sum += free;
        _stats.free_segments_min = std::min(_stats.free_segments_min, free);
        _stats.free_segments_max = std::max(_stats.free_segments_max, free);
        _stats.live_bytes_sum += double(_live_bytes);

        static constexpr uint64_t utilization_sample_period = 1024;
        if (_stats.samples % utilization_sample_period == 0) {
            ++_stats.utilization_samples;
            for (const auto& g : _groups) {
                const auto& stats = g->segments.stats();
                _stats.sealed_segments_sum += stats.segment_count;
                _stats.sealed_live_bytes_sum += double(stats.live_record_bytes);
                for (size_t i = 0; i < utilization_bucket_count; ++i) {
                    _stats.utilization[i] += stats.utilization[i];
                }
            }
        }
    }

    void reset_stats() {
        const auto batch_hist_size = _stats.batch_size_hist.size();
        _stats = sim_stats{};
        _stats.batch_size_hist.resize(batch_hist_size);
    }

    // Every accounting path the simulator shares with the engine has to leave these equal. Checking
    // the maintained segment statistics against the segments themselves is the engine's own check.
    void check_invariants() const {
        uint64_t live = 0;
        for (uint64_t i = 0; i < _segment_count; ++i) {
            live += _descs[i].record_bytes(_p.segment_size);
        }
        if (live != _live_bytes) {
            throw std::logic_error(fmt::format("live bytes {} do not match the segment descriptors {}",
                    _live_bytes, live));
        }

        uint64_t indexed = 0;
        for (const auto loc : _index) {
            if (loc) {
                indexed += _segments[loc.segment].records[loc.slot].frame_size;
            }
        }
        if (indexed != _live_bytes) {
            throw std::logic_error(fmt::format("live bytes {} do not match the index {}", _live_bytes, indexed));
        }

        for (const auto& g : _groups) {
            const auto recomputed = g->segments.recompute_stats_for_test();
            const auto& maintained = g->segments.stats();
            if (recomputed.segment_count != maintained.segment_count
                    || recomputed.live_record_bytes != maintained.live_record_bytes
                    || recomputed.utilization != maintained.utilization) {
                throw std::logic_error("the maintained segment statistics do not match the segments");
            }
        }
        check_gc_invariants();
    }
};

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

std::string format_bytes(uint64_t bytes) {
    static constexpr const char* units[] = {"B", "KiB", "MiB", "GiB", "TiB"};
    double value = double(bytes);
    size_t unit = 0;
    while (value >= 1024 && unit + 1 < std::size(units)) {
        value /= 1024;
        ++unit;
    }
    return fmt::format("{:.6g} {}", value, units[unit]);
}

void print_report(const sim_result& r) {
    const auto& p = r.params;
    const auto& s = r.stats;

    fmt::print("Configuration\n");
    fmt::print("  disk           {} in {} segments of {}\n",
            format_bytes(p.disk_size), r.segment_count, format_bytes(p.segment_size));
    fmt::print("  groups         {}{}\n", p.groups,
            p.group_skew != 0 ? fmt::format(", skew {}", p.group_skew) : "");
    if (p.controller == controller_kind::threshold) {
        fmt::print("  policy         utilization threshold {:.3g} at {} free, 1 at the space floor of {}, {}\n",
                p.utilization_threshold, r.curve.anchor, r.space_floor,
                r.curve.min_threshold < r.curve.threshold
                        ? fmt::format("{:.3g} at {}", r.curve.min_threshold, r.curve.ceiling) : "constant above the anchor");
    } else {
        fmt::print("  policy         relay on a free target of {:.4g}% -> low {} high {}{}\n", p.trigger_threshold * 100,
                r.watermarks.low, r.watermarks.high, p.free_band ? " (band pinned)" : "");
    }
    fmt::print("  compaction     batch cap {}, parallelism {}, tolerance {}, strategy {}\n",
            r.batch_cap, r.parallelism, p.extension_tolerance, enum_name(p.strategy, strategy_names));
    if (p.max_jobs_per_group > 1 || p.marginal_admission_efficiency > 0 || p.marginal_admission_ratio > 0) {
        fmt::print("                 {} jobs per group, marginal admission efficiency {}, ratio {}\n",
                p.max_jobs_per_group, p.marginal_admission_efficiency, p.marginal_admission_ratio);
    }
    fmt::print("  workload       {}, {} keys, values {} ~{}\n",
            enum_name(p.workload, workload_names), r.keys,
            enum_name(p.value_size_dist, value_size_names), format_bytes(p.value_size));
    fmt::print("  writes         {}, {:.0f}% warm-up, seed {}\n", r.writes, p.warmup * 100, p.seed);
    if (r.timed()) {
        fmt::print("  dynamics       {}/s written, {}/s to compaction{}, controller {}{}\n",
                format_bytes(p.write_rate),
                format_bytes(p.copy_bandwidth != 0
                        ? p.copy_bandwidth
                        : uint64_t(double(p.write_rate) * default_copy_bandwidth_ratio)),
                p.shares_authority > 0 ? fmt::format(" at shares authority {}", p.shares_authority) : "",
                enum_name(p.controller, controller_names),
                fmt::format("{}{}",
                        p.write_rate_step != 1 ? fmt::format(", write rate x{} half way", p.write_rate_step) : "",
                        p.mixed_allocations ? ", mixed allocations counted" : ""));
    } else {
        fmt::print("  dynamics       none: no clock, compaction is taken to keep up\n");
    }

    if (r.out_of_space) {
        fmt::print("\n  *** the disk ran out of segments: compaction could not hold the free-segment"
                   " target while the write path needed a segment ***\n");
        if (s.user_records == 0) {
            return;
        }
    }

    fmt::print("\nSpace\n");
    fmt::print("  mean utilization U            {:.4f}\n", r.mean_utilization());
    fmt::print("  mean free segments            {:.1f} ({:.3f}% of the disk), min {} max {}\n",
            r.mean_free_fraction() * double(r.segment_count), r.mean_free_fraction() * 100,
            s.free_segments_min, s.free_segments_max);
    fmt::print("  effective utilization U_eff   {:.4f}\n", r.effective_utilization());
    fmt::print("  segments a group owns         {:.1f}, holding {:.4f} of themselves\n",
            r.mean_sealed_segments(), r.sealed_utilization());
    fmt::print("  open segments                 {:.1f} ({:.3f}% of the disk), one per group\n",
            r.mean_open_segments(), r.mean_open_segments() / double(r.segment_count) * 100);

    if (r.timed()) {
        fmt::print("\nDynamics over {:.0f}s\n", s.elapsed);
        fmt::print("  free segments      mean {:.1f}, sd {:.1f} ({:.2f}% of the disk), min {} max {}\n",
                r.mean_level(), r.level_stddev(),
                r.level_stddev() / double(r.segment_count) * 100,
                s.level_min, s.level_max);
        fmt::print("  shares             mean {:.3f}, sd {:.3f} of the range between the minimum and the maximum\n",
                r.mean_pressure(), r.pressure_stddev());
        fmt::print("  reclaim rate       {:.2f} segments/s delivered, {:.2f} commanded\n",
                r.reclaim_rate(), r.mean_commanded_rate());
        fmt::print("  periods throttled  {:.1f}%\n", r.throttled_fraction() * 100);
        if (s.stall_seconds > 0) {
            fmt::print("  write path stalled {:.2f}s waiting for a segment\n", s.stall_seconds);
        }
        if (!p.trace_path.empty()) {
            fmt::print("  time series        {}\n", p.trace_path);
        }
    }

    fmt::print("\nWrite amplification\n");
    fmt::print("  WA_gc      compaction data / user data     {:.3f}\n", r.wa_gc());
    fmt::print("  device WA  bytes written / user data       {:.3f}\n", r.device_wa());
    fmt::print("  read/user  compaction read / user data     {:.3f}\n", r.read_per_user_byte());
    fmt::print("  random victim baseline U_eff/(1-U_eff)     {:.3f}\n",
            r.effective_utilization() < 1 ? r.effective_utilization() / (1 - r.effective_utilization()) : 0);
    fmt::print("  (the mixed segment pass the separator feeds from is not modeled, so the device\n"
               "   writes one more copy of every user byte than the device WA above)\n");

    fmt::print("\nCompaction\n");
    fmt::print("  jobs {}, segments in {}, out {}, reclaimed {}\n",
            s.compaction_jobs, s.compaction_segments_in, s.compaction_segments_out, s.compaction_segments_reclaimed);
    fmt::print("  segments per job {:.2f}, mean victim utilization {:.3f}\n",
            r.segments_per_job(), r.mean_victim_utilization());
    fmt::print("  records rewritten {}, skipped {}\n", s.compaction_records_rewritten, s.compaction_records_skipped);
    if (s.empty_candidate_scans) {
        fmt::print("  scans that found no candidate with a net gain: {}\n", s.empty_candidate_scans);
    }
    if (s.batches_refused) {
        fmt::print("  batches refused a second job slot by the admission floor: {}\n", s.batches_refused);
    }

    fmt::print("\n  executed batch size\n");
    for (size_t i = 0; i < s.batch_size_hist.size(); ++i) {
        if (s.batch_size_hist[i]) {
            fmt::print("    {:3} segments  {:8} jobs\n", i, s.batch_size_hist[i]);
        }
    }
    fmt::print("\n  executed batch efficiency (segments reclaimed per segment copied, 1/marginal WA)\n");
    for (size_t i = 0; i < s.efficiency_hist.size(); ++i) {
        if (!s.efficiency_hist[i]) {
            continue;
        }
        const auto lo = i == 0 ? 0.0 : efficiency_bucket_bounds[i - 1];
        if (i == s.efficiency_hist.size() - 1) {
            fmt::print("    >= {:<9.4g} {:8} jobs\n", lo, s.efficiency_hist[i]);
        } else {
            fmt::print("    {:.4g} - {:<6.4g} {:8} jobs\n", lo, efficiency_bucket_bounds[i], s.efficiency_hist[i]);
        }
    }

    if (s.utilization_samples) {
        fmt::print("\n  segments by utilization, averaged over the run\n");
        for (size_t i = 0; i < utilization_bucket_count; ++i) {
            const auto count = double(s.utilization[i]) / double(s.utilization_samples);
            if (count < 0.05) {
                continue;
            }
            fmt::print("    {:.2f} - {:.2f}  {:8.1f} segments\n",
                    double(i) / utilization_bucket_count, double(i + 1) / utilization_bucket_count, count);
        }
    }

    fmt::print("\nBytes\n");
    fmt::print("  user data   {}\n", format_bytes(s.user_data_bytes));
    fmt::print("  user writes {}\n", format_bytes(s.user_bytes_written));
    fmt::print("  compaction  {} written, {} read\n",
            format_bytes(s.compaction_bytes_written), format_bytes(s.compaction_bytes_read));
    fmt::print("  segments allocated {}, freed {}\n", s.segments_allocated, s.segments_freed);

    if (!r.gc()) {
        return;
    }
    fmt::print("\nGarbage collection: {}, grace {:.3g} turnovers ({:.1f} s), rewrite bandwidth {} of the write rate\n",
            enum_name(p.gc, gc_names), p.gc_grace_turnovers, r.gc_grace_seconds, p.gc_rewrite_bandwidth);
    fmt::print("  operations   {} deletes, {} expiring writes, {} late writes, {} losers\n",
            s.user_deletes, s.user_expiring_writes, s.late_writes, s.losers);
    fmt::print("  drops        {} tombstones, {} expired ({} in compaction or the task), {} reclaimed\n",
            s.drops_tombstone, s.drops_expired, s.drops_in_compaction, format_bytes(s.dropped_bytes));
    fmt::print("  safety       {} drops with another scannable data record, {} reinserted tombstones, {} internal errors\n",
            s.nr_violations, s.tombstones_reinserted, s.internal_errors);
    fmt::print("  latency      after Gate 1, in grace periods: p50 {:.3g}, p99 {:.3g}, max {:.3g} ({} still blocked at the end, counted as lower bounds)\n",
            r.in_lags(s.drop_latency, 0.5), r.in_lags(s.drop_latency, 0.99), r.in_lags(s.drop_latency, 1), s.censored_latency);
    if (p.delete_burst_fraction > 0) {
        fmt::print("  burst        last drop {:.3g} grace periods after the burst, {} still blocked at the end\n",
                r.burst_drain_lags(), s.blocked_at_end);
    }
    fmt::print("  lost-write   window, in grace periods: p50 {:.3g}, p99 {:.3g}, max {:.3g}\n",
            r.in_lags(s.lost_write_window, 0.5), r.in_lags(s.lost_write_window, 0.99), r.in_lags(s.lost_write_window, 1));
    fmt::print("  rewrite task {} written ({:.4g} per user byte), {} read, {} segments, {} sealed early\n",
            format_bytes(s.gc_bytes_written), r.wa_forced(), format_bytes(s.gc_bytes_read),
            s.gc_segments_rewritten, s.gc_segments_sealed);
    fmt::print("  waiting      past Gate 1: mean {:.1f} max {} entries, {} mean; vacant mean {:.1f} max {}; entries mean {:.0f}\n",
            r.gc_mean(s.pending_sum), s.pending_max, format_bytes(uint64_t(r.gc_mean(s.pending_bytes_sum))),
            r.gc_mean(s.vacant_sum), s.vacant_max, r.gc_mean(s.entries_sum));
    fmt::print("  copies       max {}; most keys over 4/8/12/16 bits at once: {} {} {} {}\n", s.copies_max,
            s.copies_over_max[0], s.copies_over_max[1], s.copies_over_max[2], s.copies_over_max[3]);
    fmt::print("  M2           {:.3g} lookups per user record; {:.3g} of the freed segments unread, {:.3g} read bytes per user byte\n",
            r.m2_lookups_per_user_record(), r.m2_unread_fraction(), r.m2_read_per_user_byte());
}

// The columns of the sweep table, which are what runs are compared by.
struct sweep_column {
    const char* name;
    double (*value)(const sim_result&);
};

constexpr sweep_column sweep_columns[] = {
    {"U", [] (const sim_result& r) { return r.mean_utilization(); }},
    {"U_eff", [] (const sim_result& r) { return r.effective_utilization(); }},
    {"U_sealed", [] (const sim_result& r) { return r.sealed_utilization(); }},
    {"free%", [] (const sim_result& r) { return r.mean_free_fraction() * 100; }},
    {"WA_gc", [] (const sim_result& r) { return r.wa_gc(); }},
    {"dev WA", [] (const sim_result& r) { return r.device_wa(); }},
    {"read/user", [] (const sim_result& r) { return r.read_per_user_byte(); }},
    {"victim u", [] (const sim_result& r) { return r.mean_victim_utilization(); }},
    {"seg/job", [] (const sim_result& r) { return r.segments_per_job(); }},
    {"jobs", [] (const sim_result& r) { return double(r.stats.compaction_jobs); }},
};

// What a timed run adds: the spread of the free-segment level and of the shares the level maps to,
// which is what a controller is judged on, plus the stall it did not prevent.
constexpr sweep_column dynamics_columns[] = {
    {"level", [] (const sim_result& r) { return r.mean_level(); }},
    {"level sd", [] (const sim_result& r) { return r.level_stddev(); }},
    {"level min", [] (const sim_result& r) { return double(r.stats.level_min); }},
    {"level max", [] (const sim_result& r) { return double(r.stats.level_max); }},
    {"shares", [] (const sim_result& r) { return r.mean_pressure(); }},
    {"shares sd", [] (const sim_result& r) { return r.pressure_stddev(); }},
    {"stall s", [] (const sim_result& r) { return r.stats.stall_seconds; }},
};

// What a run with garbage collection adds.
const sweep_column gc_columns[] = {
    {"WA_forced", [] (const sim_result& r) { return r.wa_forced(); }},
    {"WA_total", [] (const sim_result& r) { return r.wa_total(); }},
    {"gc read", [] (const sim_result& r) { return r.per_user_byte(r.stats.gc_bytes_read); }},
    {"drops", [] (const sim_result& r) { return double(r.drops()); }},
    {"lat p50", [] (const sim_result& r) { return r.in_lags(r.stats.drop_latency, 0.5); }},
    {"lat p99", [] (const sim_result& r) { return r.in_lags(r.stats.drop_latency, 0.99); }},
    {"lat max", [] (const sim_result& r) { return r.in_lags(r.stats.drop_latency, 1); }},
    {"lww p99", [] (const sim_result& r) { return r.in_lags(r.stats.lost_write_window, 0.99); }},
    {"lww max", [] (const sim_result& r) { return r.in_lags(r.stats.lost_write_window, 1); }},
    {"pending", [] (const sim_result& r) { return r.gc_mean(r.stats.pending_sum); }},
    {"vacant", [] (const sim_result& r) { return r.gc_mean(r.stats.vacant_sum); }},
    {"entries", [] (const sim_result& r) { return r.gc_mean(r.stats.entries_sum); }},
    {"copies max", [] (const sim_result& r) { return double(r.stats.copies_max); }},
    {"over8b", [] (const sim_result& r) { return double(r.stats.copies_over_max[1]); }},
    {"m2/rec", [] (const sim_result& r) { return r.m2_lookups_per_user_record(); }},
    {"phi", [] (const sim_result& r) { return r.m2_unread_fraction(); }},
    {"m2 read", [] (const sim_result& r) { return r.m2_read_per_user_byte(); }},
    {"blocked end", [] (const sim_result& r) { return double(r.stats.blocked_at_end); }},
    {"burst lags", [] (const sim_result& r) { return r.burst_drain_lags(); }},
    {"censored", [] (const sim_result& r) { return double(r.stats.censored_latency); }},
    {"NR viol", [] (const sim_result& r) { return double(r.stats.nr_violations); }},
    {"int err", [] (const sim_result& r) { return double(r.stats.internal_errors); }},
};

void print_sweep_table(const std::vector<std::string>& swept, const std::vector<sim_result>& results, bool csv) {
    // A run without a clock has no dynamics to report, so the columns only appear where they mean
    // something.
    const auto timed = !results.empty() && results.front().timed();
    const auto columns = [&] {
        std::vector<sweep_column> all(std::begin(sweep_columns), std::end(sweep_columns));
        if (timed) {
            all.insert(all.end(), std::begin(dynamics_columns), std::end(dynamics_columns));
        }
        if (std::ranges::any_of(results, [] (const sim_result& r) { return r.gc(); })) {
            all.insert(all.end(), std::begin(gc_columns), std::end(gc_columns));
        }
        return all;
    }();

    std::vector<std::string> header(swept);
    for (const auto& c : columns) {
        header.emplace_back(c.name);
    }

    std::vector<std::vector<std::string>> rows;
    for (const auto& r : results) {
        std::vector<std::string> row;
        for (const auto& name : swept) {
            row.push_back(find_param(name).get(r.params));
        }
        for (const auto& c : columns) {
            row.push_back(r.out_of_space ? "-" : fmt::format("{:.4g}", c.value(r)));
        }
        rows.push_back(std::move(row));
    }

    if (csv) {
        fmt::print("{}\n", fmt::join(header, ","));
        for (const auto& row : rows) {
            fmt::print("{}\n", fmt::join(row, ","));
        }
        return;
    }

    std::vector<size_t> width;
    for (size_t i = 0; i < header.size(); ++i) {
        size_t w = header[i].size();
        for (const auto& row : rows) {
            w = std::max(w, row[i].size());
        }
        width.push_back(w);
    }
    auto print_row = [&] (const std::vector<std::string>& row) {
        for (size_t i = 0; i < row.size(); ++i) {
            fmt::print("{}{:>{}}", i ? "  " : "", row[i], width[i]);
        }
        fmt::print("\n");
    };
    print_row(header);
    for (const auto& row : rows) {
        print_row(row);
    }
}

// ---------------------------------------------------------------------------
// Self test
// ---------------------------------------------------------------------------

// Runs a few short simulations and checks what the model has to satisfy however it is parameterized:
// the accounting invariants, which check_invariants() makes on every run, and the steady-state
// identity that compaction reads what goes into the segments it compacts.
int self_test() {
    struct case_desc {
        const char* name;
        sim_params params;
    };

    auto base = [] {
        sim_params p;
        p.disk_size = 64 * 1024 * 1024;
        p.writes = 400000;
        return p;
    };

    std::vector<case_desc> cases;
    cases.push_back({"uniform, one group", base()});
    {
        auto p = base();
        p.groups = 8;
        p.workload = workload_kind::zipf;
        cases.push_back({"zipf, eight groups", p});
    }
    {
        auto p = base();
        p.value_size_dist = value_size_kind::lognormal;
        p.workload = workload_kind::hot_cold;
        cases.push_back({"hot-cold, lognormal values", p});
    }
    {
        auto p = base();
        p.free_band = 1;
        p.strategy = strategy_kind::absolute;
        p.batch_cap = 8;
        cases.push_back({"absolute rule, pinned free level", p});
    }
    {
        auto p = base();
        p.groups = 32;
        p.group_skew = 1.5;
        p.max_jobs_per_group = 4;
        cases.push_back({"four jobs per group, skewed groups", p});
    }
    {
        auto p = base();
        p.groups = 32;
        p.group_skew = 1.5;
        p.marginal_admission_efficiency = 1.0;
        cases.push_back({"marginal admission floor, skewed groups", p});
    }
    {
        auto p = base();
        p.write_rate = 2 * 1024 * 1024;
        cases.push_back({"timed, the trigger's relay", p});
    }
    {
        auto p = base();
        p.controller = controller_kind::threshold;
        cases.push_back({"the threshold policy, no clock", p});
    }
    {
        // At the base utilization the threshold's ceiling has been passed and the level sits in the
        // pressure band, and after the step the device cannot keep up under any controller; the step
        // response is measured where the threshold holds unrelaxed and the device has room.
        auto p = base();
        p.utilization = 0.6;
        p.write_rate = 2 * 1024 * 1024;
        p.controller = controller_kind::threshold;
        p.write_rate_step = 2;
        cases.push_back({"timed, the threshold controller through a step", p});
    }
    {
        auto p = base();
        p.write_rate = 2 * 1024 * 1024;
        p.controller = controller_kind::threshold;
        p.shares_authority = 1;
        cases.push_back({"timed, the threshold controller on a contended shard", p});
    }

    bool failed = false;
    for (const auto& c : cases) {
        try {
            const auto r = compaction_sim(c.params).run();
            if (r.out_of_space) {
                fmt::print("FAIL {}: ran out of space\n", c.name);
                failed = true;
                continue;
            }
            if (r.stats.compaction_jobs == 0) {
                fmt::print("FAIL {}: compaction never ran\n", c.name);
                failed = true;
                continue;
            }
            // In steady state every byte written into a group's segments is eventually read by
            // compaction, and the segments it reads are read whole, so the read side also carries
            // the dead space they hold. The identity is therefore approximate.
            const auto written = double(r.stats.compaction_data_bytes + r.stats.user_data_bytes);
            const auto read = double(r.stats.compaction_bytes_read);
            const auto ratio = written > 0 ? read / written : 0;
            if (ratio < 0.7 || ratio > 1.6) {
                fmt::print("FAIL {}: compaction read {:.3f} of what went into the segments,"
                           " expected the two to be within half of each other\n", c.name, ratio);
                failed = true;
                continue;
            }
            // A timed relay run has to hold the free level near the target, or the clock is driving
            // something other than the controller under test; a timed threshold run has no target,
            // but it must not have starved the write path.
            if (r.timed() && c.params.controller == controller_kind::relay
                    && (r.mean_level() < double(r.watermarks.low) / 2
                        || r.mean_level() > 2 * double(r.watermarks.low))) {
                fmt::print("FAIL {}: the free level settled at {:.1f} against a target of {}\n",
                        c.name, r.mean_level(), r.watermarks.low);
                failed = true;
                continue;
            }
            if (r.timed() && r.stats.stall_seconds > 0) {
                fmt::print("FAIL {}: the write path stalled for {:.2f}s\n", c.name, r.stats.stall_seconds);
                failed = true;
                continue;
            }
            if (r.timed()) {
                fmt::print("ok   {}: WA_gc {:.3f}, U_eff {:.4f}, level {:.1f} sd {:.1f}, shares {:.3f} sd {:.3f}\n",
                        c.name, r.wa_gc(), r.effective_utilization(), r.mean_level(),
                        r.level_stddev(), r.mean_pressure(), r.pressure_stddev());
                continue;
            }
            fmt::print("ok   {}: WA_gc {:.3f}, U_eff {:.4f}, read/write {:.3f}\n",
                    c.name, r.wa_gc(), r.effective_utilization(), ratio);
        } catch (const std::exception& e) {
            fmt::print("FAIL {}: {}\n", c.name, e.what());
            failed = true;
        }
    }
    fmt::print("{}\n", failed ? "self test FAILED" : "self test passed");
    return failed ? 1 : 0;
}

// ---------------------------------------------------------------------------
// Sweeps
// ---------------------------------------------------------------------------

struct sweep_axis {
    std::string name;
    std::vector<std::string> values;
};

sweep_axis parse_sweep(const std::string& spec) {
    const auto eq = spec.find('=');
    if (eq == std::string::npos) {
        throw std::invalid_argument(fmt::format("a sweep is 'parameter=value,value,...', got '{}'", spec));
    }
    sweep_axis axis{.name = spec.substr(0, eq)};
    find_param(axis.name);
    std::string_view values(spec);
    values.remove_prefix(eq + 1);
    while (!values.empty()) {
        const auto comma = values.find(',');
        axis.values.emplace_back(values.substr(0, comma));
        if (comma == std::string_view::npos) {
            break;
        }
        values.remove_prefix(comma + 1);
    }
    if (axis.values.empty()) {
        throw std::invalid_argument(fmt::format("the sweep of '{}' has no values", axis.name));
    }
    return axis;
}

std::vector<sim_params> expand_sweeps(const sim_params& base, const std::vector<sweep_axis>& axes) {
    std::vector<sim_params> configs{base};
    for (const auto& axis : axes) {
        const auto& param = find_param(axis.name);
        std::vector<sim_params> expanded;
        expanded.reserve(configs.size() * axis.values.size());
        for (const auto& config : configs) {
            for (const auto& value : axis.values) {
                auto p = config;
                param.set(p, value);
                expanded.push_back(std::move(p));
            }
        }
        configs = std::move(expanded);
    }
    return configs;
}

} // namespace

int main(int argc, char** argv) {
    app_template::config app_cfg;
    app_cfg.name = "logstor_compaction_sim";
    app_cfg.description = "simulates logstor compaction over a modeled segment pool";
    app_template app(std::move(app_cfg));

    auto add = app.add_options();
    for (const auto& param : all_params()) {
        add(param.name, boost::program_options::value<std::string>(), param.description);
    }
    add("sweep", boost::program_options::value<std::vector<std::string>>()->composing(),
            "run every combination of 'parameter=value,value,...', may be repeated");
    add("csv", "print the sweep table as csv");
    add("self-test", "check the model's invariants over a few short runs and exit");

    return app.run(argc, argv, [&app] {
        return async([&app] {
            const auto& opts = app.configuration();
            if (opts.contains("self-test")) {
                return self_test();
            }

            sim_params base;
            for (const auto& param : all_params()) {
                if (opts.contains(param.name)) {
                    param.set(base, opts[param.name].as<std::string>());
                }
            }

            std::vector<sweep_axis> axes;
            if (opts.contains("sweep")) {
                for (const auto& spec : opts["sweep"].as<std::vector<std::string>>()) {
                    axes.push_back(parse_sweep(spec));
                }
            }

            const auto configs = expand_sweeps(base, axes);
            if (configs.size() == 1) {
                print_report(compaction_sim(configs.front()).run());
                return 0;
            }

            std::vector<sim_result> results;
            results.reserve(configs.size());
            for (size_t i = 0; i < configs.size(); ++i) {
                fmt::print(stderr, "\rrunning {} of {} ...", i + 1, configs.size());
                results.push_back(compaction_sim(configs[i]).run());
            }
            fmt::print(stderr, "\r                              \r");

            std::vector<std::string> swept;
            for (const auto& axis : axes) {
                swept.push_back(axis.name);
            }
            print_sweep_table(swept, results, opts.contains("csv"));
            return 0;
        });
    });
}
