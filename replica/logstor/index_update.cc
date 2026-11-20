/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/index_update.hh"

#include "replica/logstor/index.hh"
#include "replica/logstor/record_stream.hh"
#include "replica/logstor/segment_manager.hh"

namespace replica::logstor {

index_insert_outcome index_insert::install(record_location location) {
    const index_entry entry{
        .location = location,
        .timestamp = timestamp,
    };
    if (replaces) {
        // During the append, compaction can move the stored record and free its segment, and the
        // segment can get a record of another write at the same location with the same timestamp.
        // So an index value equal to `stored` does not show that the stored record did not change,
        // but a segment that was not used again does.
        const auto& stored = replaces->stored;
        const bool installed = replaces->segments->segment_seq(stored.location.segment) == replaces->stored_segment_seq
                && index->replace_if(key, stored, entry);
        return {.result = installed ? index_insert_result::installed : index_insert_result::stale, .location = location};
    }

    switch (index->insert(key, entry).result) {
    case primary_index::insert_result::inserted:
        return {.result = index_insert_result::installed, .location = location};
    case primary_index::insert_result::superseded:
        return {.result = index_insert_result::superseded, .location = location};
    case primary_index::insert_result::tied:
        break;
    }
    // The separator copies each record of the chunk, also one that the index does not hold. It
    // waits for the guards of the index before it frees the segment of the chunk. So a guard that
    // exists before the separator gets the chunk keeps the location readable.
    return {.result = index_insert_result::tied, .location = location, .guard = std::move(index->find_guarded(key)->guard)};
}

void index_insert::on_written(record_location location) noexcept {
    try {
        auto outcome = install(location);
        if (pending && (outcome.result == index_insert_result::installed || outcome.result == index_insert_result::superseded)) {
            pending->reset();
        }
        done.set_value(std::move(outcome));
    } catch (...) {
        done.set_exception(std::current_exception());
    }
}

void index_insert::on_failed(std::exception_ptr ex) noexcept {
    done.set_exception(std::move(ex));
}

void index_relocation::on_written(record_location new_location) noexcept {
    if (index->update_record_location(key, old_location, new_location) && relocated) {
        ++*relocated;
    }
}

void stream_insert::on_written(record_location location) noexcept {
    ++stats->records_received;
    try {
        const index_entry entry{.location = location, .timestamp = timestamp};
        const auto outcome = index->insert(key, entry);
        if (outcome.result == primary_index::insert_result::tied) {
            // Known limit: a streamed record replaces a stored record with the same timestamp, and
            // does not merge with it. See SCYLLADB-6194.
            index->replace_if(key, *outcome.previous_entry, entry);
        } else if (!outcome.inserted()) {
            ++stats->records_superseded;
        }
    } catch (...) {
        if (!*error) {
            *error = std::current_exception();
        }
    }
}

}
