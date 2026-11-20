/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

// The completions that logstor gives its write buffers. They update the index once the records are
// in a segment.

#include <cstddef>
#include <exception>
#include <optional>
#include <utility>
#include <variant>

#include <seastar/core/future.hh>

#include "mutation/timestamp.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/segment_types.hh"
#include "replica/logstor/types.hh"
#include "replica/logstor/write_admission.hh"

namespace replica::logstor {

class segment_manager;
struct record_stream_stats;

// The stored record that a write replaces, for a write that found a record of its key with its own
// timestamp and compared the content of the two.
struct index_replacement {
    index_entry stored;
    // The sequence of the segment of `stored` at the time of the comparison.
    segment_sequence stored_segment_seq;
    const segment_manager* segments;
};

enum class index_insert_result {
    // The index holds the record of the write.
    installed,
    // The index holds a record of the key with a higher timestamp.
    superseded,
    // The index holds another record of the key with the same timestamp, and nothing changed.
    tied,
    // The index does not hold the record of `index_insert::replaces` any more, and nothing changed.
    stale,
};

struct index_insert_outcome {
    index_insert_result result;
    // The location of the record of the write.
    record_location location;
    // Keeps `location` readable when `result` is tied, and is empty for the other results.
    std::optional<index_read_guard> guard;
};

// Installs a user write in the index once its record is in a segment, and then resolves `done`
// with the outcome.
// The separator gets the records of a chunk only after on_written() of each of them, so the
// location is still valid in on_written(). A caller must not install the location later, because
// the separator can copy the record and free its segment.
//
// `pending` and `replaces` point to state of the caller, which must keep the state until `done`
// resolves.
struct index_insert {
    primary_index* index;
    primary_index_key key;
    api::timestamp_type timestamp;
    // The pending frame of the write in the write admission, or nullptr. on_written() destroys the
    // frame, unless the result is tied or stale, because the write then appends again.
    std::optional<write_admission::pending_frame>* pending = nullptr;
    // The record that the write replaces, or nullptr for a write that inserts by its timestamp.
    const index_replacement* replaces = nullptr;
    promise<index_insert_outcome> done;

    void on_written(record_location location) noexcept;
    void on_failed(std::exception_ptr ex) noexcept;

private:
    index_insert_outcome install(record_location location);
};

// Points the index entry of a rewritten record at its new location, unless a newer write replaced
// the entry first. `relocated` counts the entries that move, when it is set.
struct index_relocation {
    primary_index* index;
    primary_index_key key;
    record_location old_location;
    size_t* relocated = nullptr;

    void on_written(record_location new_location) noexcept;
    // The entry keeps the old location, where the record still is.
    void on_failed(std::exception_ptr) noexcept {}
};

// Inserts a streamed record into the index once the record is in a segment, and counts it in
// `stats`. The record replaces a stored record with the same timestamp.
// When the insert fails, on_written() stores the error in `*error`, unless `*error` holds an
// earlier error.
struct stream_insert {
    primary_index* index;
    primary_index_key key;
    api::timestamp_type timestamp;
    record_stream_stats* stats;
    std::exception_ptr* error;

    void on_written(record_location location) noexcept;
    // The write of the segment reports the failure to the sink.
    void on_failed(std::exception_ptr) noexcept {}
};

// The completion of a record of a full segment, which compaction, the separator or a record stream
// sink writes.
class full_segment_completion {
    std::variant<index_relocation, stream_insert> _update;

public:
    full_segment_completion(index_relocation relocation) noexcept : _update(std::move(relocation)) {}
    full_segment_completion(stream_insert insert) noexcept : _update(std::move(insert)) {}

    void on_written(record_location location) noexcept {
        std::visit([&] (auto& u) { u.on_written(location); }, _update);
    }
    void on_failed(std::exception_ptr ex) noexcept {
        std::visit([&] (auto& u) { u.on_failed(std::move(ex)); }, _update);
    }
};

}
