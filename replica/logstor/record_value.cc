/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/record_value.hh"

#include <algorithm>
#include <optional>
#include <stdexcept>

#include <boost/variant/apply_visitor.hpp>
#include <boost/variant/static_visitor.hpp>
#include <fmt/format.h>
#include <seastar/core/on_internal_error.hh>
#include <seastar/util/log.hh>

#include "mutation/converting_mutation_partition_applier.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "mutation/mutation_partition_serializer.hh"
#include "mutation/mutation_partition_view.hh"
#include "partition_builder.hh"
#include "replica/logstor/column_mapping_registry.hh"
#include "replica/logstor/single_row_partition.hh"
#include "schema/schema.hh"
#include "serializer_impl.hh"
#include "idl/mutation.dist.hh"
#include "idl/mutation.dist.impl.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

namespace {

// The record value is the partition that the record holds, encoded as a canonical_mutation
// without the data that the record_header already carries (the partition key and the schema
// version) and without the table id and the column mapping, which the schema table of the chunk
// holds. The rest is the IDL-serialized mutation_partition, as mutation_partition_serializer writes
// it.
// A reader ignores the bytes of a value after the mutation_partition, so that a later release can
// add data there that an earlier release does not read.
//
// Both overloads write the same bytes: the first encodes a partition from memory, the second
// copies one that is already encoded.
template <typename Output>
void write_record_value(Output& out, const schema& s, const mutation_partition& p) {
    mutation_partition_serializer(s, p).write(ser::writer_of_mutation_partition<Output>(out));
}

template <typename Output>
void write_record_value(Output& out, const ser::mutation_partition_view& p) {
    ser::serialize(out, p);
}

template <typename Input>
ser::mutation_partition_view read_record_value(Input& in) {
    return ser::deserialize(in, std::type_identity<ser::mutation_partition_view>{});
}

// Returns the serialized partition of a frozen mutation.
ser::mutation_partition_view frozen_partition(const frozen_mutation& m) {
    auto in = ser::as_input_stream(m.representation());
    return ser::deserialize(in, std::type_identity<ser::mutation_view>{}).partition();
}

// record_classifier collects the row markers, the cells and the tombstones of a partition, and
// gives the timestamp and the GC info of the record that stores the partition. The two forms of a
// mutation use the same classifier, so that they give the same result.
//
// The timestamp is the maximum of the row marker timestamps and the partition tombstone timestamp.
// A converged partition that repair produces can hold both a live row marker and a newer partition
// tombstone, and with the maximum the record wins against the versions that it replaces.
//
// The classifier gives `deletion` or `expiring` only if it can show that all the data of the
// partition is of that kind, and `plain` in each other case. A wrong `plain` only keeps a record
// whose data is all deleted or expired, but with a wrong `deletion` or `expiring`, code handles
// data that a read must return as deleted or expired. The rules are:
// - A partition is `deletion` if it has a partition tombstone, and no row marker or cell has a
//   higher timestamp than the tombstone, so that the tombstone covers all of them.
// - A partition is `expiring` if it has no partition tombstone, and each row marker and each cell
//   is live with a TTL.
// - A partition is `plain` if it has a row marker or a cell that is live without a TTL, or one
//   that is dead and that no partition tombstone covers.
// - A partition is `plain` if it has data that the classifier does not classify: a row tombstone,
//   a range tombstone, a static cell, a counter cell or a collection.
// - A partition is `plain` if one of its times does not fit in a record_gc_info (see
//   record_gc_info::can_store()).
class record_classifier {
public:
    // The caller must add the partition tombstone before the row markers and the cells.
    void add_partition_tombstone(tombstone t) noexcept {
        if (t) {
            _partition_tombstone = t;
            _record_timestamp = std::max(_record_timestamp, t.timestamp);
        }
    }

    // Adds a row marker that is live without a TTL, or dead.
    void add_marker(api::timestamp_type ts) noexcept {
        _record_timestamp = std::max(_record_timestamp, ts);
        add_data(ts);
    }

    void add_expiring_marker(api::timestamp_type ts, gc_clock::duration ttl, gc_clock::time_point expiry) noexcept {
        _record_timestamp = std::max(_record_timestamp, ts);
        add_expiring_data(ts, ttl, expiry);
    }

    // Adds a cell that is live without a TTL, or dead.
    void add_cell(api::timestamp_type ts) noexcept {
        add_data(ts);
    }

    void add_expiring_cell(api::timestamp_type ts, gc_clock::duration ttl, gc_clock::time_point expiry) noexcept {
        add_expiring_data(ts, ttl, expiry);
    }

    // Adds data that the classifier does not classify, which makes the record `plain`.
    void add_unclassified() noexcept {
        _has_unclassified = true;
    }

    // Returns true if the kind is `plain` whatever the caller adds next. The caller can then
    // leave out the cells and the data that the classifier does not classify. The caller must
    // still add each row marker, because the timestamp needs all of them.
    bool is_plain() const noexcept {
        if (_has_unclassified) {
            return true;
        }
        if (_partition_tombstone) {
            // A tombstone covers data of the same timestamp.
            return _data_timestamp > _partition_tombstone.timestamp;
        }
        return _has_not_expiring;
    }

    // Throws std::runtime_error if the partition has no row marker and no partition tombstone.
    record_classification result() const {
        if (_record_timestamp == api::missing_timestamp) {
            throw std::runtime_error("logstor mutation has no row marker or partition tombstone timestamp");
        }
        return record_classification{
            .timestamp = _record_timestamp,
            .gc_info = gc_info(),
        };
    }

private:
    tombstone _partition_tombstone;
    api::timestamp_type _record_timestamp = api::missing_timestamp;
    // The highest timestamp of the row markers and the cells.
    api::timestamp_type _data_timestamp = api::missing_timestamp;
    bool _has_expiring = false;
    // True if a row marker or a cell is live without a TTL, or dead.
    bool _has_not_expiring = false;
    bool _has_unclassified = false;
    // The latest expiry and the latest write time (the expiry less the TTL) of the row markers and
    // the cells that are live with a TTL.
    gc_clock::time_point _expiry = gc_clock::time_point::min();
    gc_clock::time_point _write_time = gc_clock::time_point::min();

    void add_data(api::timestamp_type ts) noexcept {
        _data_timestamp = std::max(_data_timestamp, ts);
        _has_not_expiring = true;
    }

    void add_expiring_data(api::timestamp_type ts, gc_clock::duration ttl, gc_clock::time_point expiry) noexcept {
        _data_timestamp = std::max(_data_timestamp, ts);
        _has_expiring = true;
        _expiry = std::max(_expiry, expiry);
        _write_time = std::max(_write_time, expiry - ttl);
    }

    record_gc_info gc_info() const {
        if (is_plain()) {
            return record_gc_info::plain();
        }
        if (_partition_tombstone) {
            if (record_gc_info::can_store(_partition_tombstone.deletion_time)) {
                return record_gc_info::deletion(_partition_tombstone.deletion_time);
            }
            return record_gc_info::plain();
        }
        if (_has_expiring && record_gc_info::can_store(_write_time) && record_gc_info::can_store(_expiry)) {
            return record_gc_info::expiring(_write_time, _expiry);
        }
        return record_gc_info::plain();
    }
};

// Adds a serialized row marker to `classifier`. Follows read_row_marker() in
// mutation/mutation_partition_view.cc.
void add_marker(record_classifier& classifier,
        boost::variant<ser::live_marker_view, ser::expiring_marker_view, ser::dead_marker_view,
                ser::no_marker_view, ser::unknown_variant_type> marker) {
    struct visitor : boost::static_visitor<> {
        record_classifier& classifier;

        explicit visitor(record_classifier& classifier) noexcept : classifier(classifier) {}

        void operator()(ser::live_marker_view& v) const {
            classifier.add_marker(v.created_at());
        }
        void operator()(ser::expiring_marker_view& v) const {
            auto [live_marker, ttl, expiry] = v.read_all();
            classifier.add_expiring_marker(live_marker.created_at(), ttl, expiry);
        }
        void operator()(ser::dead_marker_view& v) const {
            classifier.add_marker(v.tomb().timestamp());
        }
        void operator()(ser::no_marker_view&) const {
        }
        void operator()(ser::unknown_variant_type&) const {
            throw std::runtime_error("logstor: record has a row marker of an unknown type");
        }
    };
    boost::apply_visitor(visitor(classifier), marker);
}

using serialized_atomic_cell = boost::variant<ser::live_cell_view, ser::expiring_cell_view, ser::dead_cell_view,
        ser::counter_cell_view, ser::unknown_variant_type>;

// Adds a serialized cell to `classifier`.
void add_cell(record_classifier& classifier,
        boost::variant<serialized_atomic_cell, ser::collection_cell_view, ser::unknown_variant_type> cell) {
    struct visitor : boost::static_visitor<> {
        record_classifier& classifier;

        explicit visitor(record_classifier& classifier) noexcept : classifier(classifier) {}

        void operator()(serialized_atomic_cell& v) const {
            boost::apply_visitor(*this, v);
        }
        void operator()(ser::live_cell_view& v) const {
            classifier.add_cell(v.created_at());
        }
        void operator()(ser::expiring_cell_view& v) const {
            auto [ttl, expiry, live_cell] = v.read_all();
            classifier.add_expiring_cell(live_cell.created_at(), ttl, expiry);
        }
        void operator()(ser::dead_cell_view& v) const {
            classifier.add_cell(v.tomb().timestamp());
        }
        void operator()(ser::counter_cell_view&) const {
            classifier.add_unclassified();
        }
        void operator()(ser::collection_cell_view&) const {
            classifier.add_unclassified();
        }
        void operator()(ser::unknown_variant_type&) const {
            classifier.add_unclassified();
        }
    };
    boost::apply_visitor(visitor(classifier), cell);
}

// Returns the column mapping that converts a record written under another schema version than `s`.
// The registry has the mapping of the version of each live record, so a missing mapping is an
// internal error.
// Throws std::runtime_error if the version of the record belongs to another table than `s`. The
// record header does not hold the table, so only this check finds a record of another table.
const column_mapping& mapping_for_conversion(const column_mapping_registry& mappings, const record_header& h, const schema& s) {
    const auto* entry = mappings.find(h.schema_version);
    if (!entry) [[unlikely]] {
        on_internal_error(logstor_logger, fmt::format("Record read for table {} ({}.{}) has schema version {}, which has no column mapping",
                s.id(), s.ks_name(), s.cf_name(), h.schema_version));
    }
    if (entry->table != s.id()) [[unlikely]] {
        throw std::runtime_error(fmt::format("Record of table {} decoded with the schema of table {} ({}.{})",
                entry->table, s.id(), s.ks_name(), s.cf_name()));
    }
    return entry->mapping;
}

} // anonymous namespace

record_classification classify_record(const mutation& m) {
    const auto& s = *m.schema();
    const auto& partition = m.partition();

    record_classifier classifier;
    classifier.add_partition_tombstone(partition.partition_tombstone());

    for (const auto& row_entry : partition.clustered_rows()) {
        // mutation_partition_serializer does not write dummy rows, so the frozen overload has no
        // dummy rows to skip.
        if (row_entry.dummy()) {
            continue;
        }
        const auto& row = row_entry.row();
        if (const auto& marker = row.marker(); !marker.is_missing()) {
            if (marker.is_live() && marker.is_expiring()) {
                classifier.add_expiring_marker(marker.timestamp(), marker.ttl(), marker.expiry());
            } else {
                classifier.add_marker(marker.timestamp());
            }
        }
        if (classifier.is_plain()) {
            continue;
        }
        if (row.deleted_at()) {
            classifier.add_unclassified();
            continue;
        }
        row.cells().for_each_cell_until([&] (column_id id, atomic_cell_or_collection_view cell) {
            const auto& column = s.regular_column_at(id);
            if (!column.is_atomic() || column.is_counter()) {
                classifier.add_unclassified();
                return stop_iteration::yes;
            }
            const auto atomic_cell = cell.as_atomic_cell(column);
            if (atomic_cell.is_live_and_has_ttl()) {
                classifier.add_expiring_cell(atomic_cell.timestamp(), atomic_cell.ttl(), atomic_cell.expiry());
            } else {
                classifier.add_cell(atomic_cell.timestamp());
            }
            return stop_iteration(classifier.is_plain());
        });
    }

    if (!classifier.is_plain() && (!partition.static_row().empty() || !partition.row_tombstones().empty())) {
        classifier.add_unclassified();
    }
    return classifier.result();
}

record_classification classify_record(const frozen_mutation& m) {
    auto partition = frozen_partition(m);

    record_classifier classifier;
    classifier.add_partition_tombstone(partition.tomb());

    for (auto&& row : partition.rows()) {
        add_marker(classifier, row.marker());
        if (classifier.is_plain()) {
            continue;
        }
        if (tombstone(row.deleted_at()) || tombstone(row.shadowable_deleted_at())) {
            classifier.add_unclassified();
            continue;
        }
        for (auto&& column : row.cells().columns()) {
            add_cell(classifier, column.c());
            if (classifier.is_plain()) {
                break;
            }
        }
    }

    if (!classifier.is_plain() && (!partition.static_row().columns().empty() || !partition.range_tombstones().empty())) {
        classifier.add_unclassified();
    }
    return classifier.result();
}

record_value encode_record_value(const mutation& m) {
    bytes_ostream out;
    write_record_value(out, *m.schema(), m.partition());
    return record_value(std::move(out));
}

record_value encode_record_value(const frozen_mutation& m) {
    bytes_ostream out;
    write_record_value(out, frozen_partition(m));
    return record_value(std::move(out));
}

single_row_partition decode_record_value(const record_value& v, const schema& s, const record_header& h, const column_mapping_registry& mappings) {
    auto in = ser::as_input_stream(v.representation());
    auto partition_view = mutation_partition_view::from_view(read_record_value(in));

    // Decode into a mutation_partition, then move the row out of it.
    mutation_partition p(s);
    if (h.schema_version == s.version()) {
        partition_builder b(s, p);
        partition_view.accept(s, b);
    } else {
        const auto& mapping = mapping_for_conversion(mappings, h, s);
        converting_mutation_partition_applier applier(mapping, s, p);
        partition_view.accept(mapping, applier);
    }
    return to_single_row_partition(std::move(p), s, h.key.key());
}

} // namespace replica::logstor
