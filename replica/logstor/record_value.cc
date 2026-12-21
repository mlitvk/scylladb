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
// without the data that the record_header already carries (the table id, the partition key and the
// schema version) and without the column mapping, which the schema table of the chunk holds. The
// rest is the IDL-serialized mutation_partition, as mutation_partition_serializer writes it.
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

static bool has_drop_of(const schema& s, const bytes& name) {
    if (const auto* def = s.get_column_definition(name)) {
        return def->dropped_at() != api::missing_timestamp;
    }
    return s.dropped_columns().contains(sstring(to_string_view(name)));
}

// Applies a record of another schema version to a partition of the schema `s`, as
// converting_mutation_partition_applier does, and checks each cell that the conversion loses, as
// conversion_loses_readable_cell() defines it.
// The drop of the column in `s` decides what happens to such a cell:
// - At a hidden cell, which is newer than the drop, the applier drops the cell and marks the
//   partition incomplete, because a later schema version that adds the column again can read it.
// - At an unknown cell, whose column has no drop in `s`, the applier throws, because the record is
//   of a newer schema version than `s`. A tablet stream from a node that already has the newer
//   version can write such a record.
class record_partition_applier final : public mutation_partition_view_virtual_visitor {
    converting_mutation_partition_applier _applier;
    const column_mapping& _mapping;
    const schema& _schema;
    table_schema_version _record_version;
    bool _incomplete = false;

    // Checks a cell of `column` whose timestamp is `timestamp`.
    void check_cell(const column_mapping_entry& column, api::timestamp_type timestamp) {
        if (!conversion_loses_readable_cell(_schema, column.name(), *column.type(), timestamp)) {
            return;
        }
        if (!has_drop_of(_schema, column.name())) {
            throw std::runtime_error(fmt::format("logstor: the current schema of {}.{} has no column {} of type {}, which a record of "
                    "schema version {} has", _schema.ks_name(), _schema.cf_name(), to_string_view(column.name()), column.type()->name(),
                    _record_version));
        }
        _incomplete = true;
    }

    // Fails at a cell of a non-frozen collection, because a logstor table has no such column.
    [[noreturn]] void on_collection_cell(const column_mapping_entry& column) {
        on_internal_error(logstor_logger, fmt::format("logstor: a record of {}.{} of schema version {} has a non-atomic cell in the column {}",
                _schema.ks_name(), _schema.cf_name(), _record_version, to_string_view(column.name())));
    }

public:
    record_partition_applier(const column_mapping& mapping, table_schema_version record_version, const schema& s, mutation_partition& p)
        : _applier(mapping, s, p)
        , _mapping(mapping)
        , _schema(s)
        , _record_version(record_version)
    { }

    bool incomplete() const noexcept {
        return _incomplete;
    }

    void accept_partition_tombstone(tombstone t) override {
        _applier.accept_partition_tombstone(t);
    }

    void accept_static_cell(column_id id, atomic_cell cell) override {
        check_cell(_mapping.static_column_at(id), cell.timestamp());
        _applier.accept_static_cell(id, std::move(cell));
    }

    void accept_static_cell(column_id id, collection_mutation) override {
        on_collection_cell(_mapping.static_column_at(id));
    }

    stop_iteration accept_row_tombstone(range_tombstone rt) override {
        _applier.accept_row_tombstone(rt);
        return stop_iteration::no;
    }

    stop_iteration accept_row(position_in_partition_view key, row_tombstone deleted_at, row_marker rm, is_dummy dummy,
            is_continuous continuous) override {
        _applier.accept_row(key, deleted_at, rm, dummy, continuous);
        return stop_iteration::no;
    }

    void accept_row_cell(column_id id, atomic_cell cell) override {
        check_cell(_mapping.regular_column_at(id), cell.timestamp());
        _applier.accept_row_cell(id, std::move(cell));
    }

    void accept_row_cell(column_id id, collection_mutation) override {
        on_collection_cell(_mapping.regular_column_at(id));
    }
};

// Returns the serialized partition of a frozen mutation.
ser::mutation_partition_view frozen_partition(const frozen_mutation& m) {
    auto in = ser::as_input_stream(m.representation());
    return ser::deserialize(in, std::type_identity<ser::mutation_view>{}).partition();
}

// Returns the timestamp of a serialized row marker, or nullopt if the row has no marker. Follows
// read_row_marker() in mutation/mutation_partition_view.cc, but reads only the timestamp.
std::optional<api::timestamp_type> marker_timestamp(
        boost::variant<ser::live_marker_view, ser::expiring_marker_view, ser::dead_marker_view,
                ser::no_marker_view, ser::unknown_variant_type> marker) {
    struct visitor : boost::static_visitor<std::optional<api::timestamp_type>> {
        std::optional<api::timestamp_type> operator()(ser::live_marker_view& v) const {
            return v.created_at();
        }
        std::optional<api::timestamp_type> operator()(ser::expiring_marker_view& v) const {
            return v.lm().created_at();
        }
        std::optional<api::timestamp_type> operator()(ser::dead_marker_view& v) const {
            return v.tomb().timestamp();
        }
        std::optional<api::timestamp_type> operator()(ser::no_marker_view&) const {
            return std::nullopt;
        }
        std::optional<api::timestamp_type> operator()(ser::unknown_variant_type&) const {
            throw std::runtime_error("logstor: record has a row marker of an unknown type");
        }
    };
    return boost::apply_visitor(visitor(), marker);
}

// Returns the column mapping that converts a record written under another schema version than `s`.
// The registry has the mapping of the version of each live record, so a missing mapping is an
// internal error.
const column_mapping& mapping_for_conversion(const column_mapping_registry& mappings, const record_header& h, const schema& s) {
    const auto* entry = mappings.find(h.table, h.schema_version);
    if (!entry) [[unlikely]] {
        on_internal_error(logstor_logger, fmt::format("Record of table {} ({}.{}) has schema version {}, which has no column mapping for the table",
                h.table, s.ks_name(), s.cf_name(), h.schema_version));
    }
    return entry->mapping;
}

// Returns true if a regular column of `s` has a drop time. A column gets the drop time of the dropped
// column of the same name, so only a column that `s` added again after a drop has one.
bool has_readded_column(const schema& s) {
    return !s.dropped_columns().empty() && std::ranges::any_of(s.regular_columns(), [] (const column_definition& def) {
        return def.dropped_at() != api::missing_timestamp;
    });
}

// Removes from `cells` each cell that is not newer than the drop of its column in `s`, as a
// conversion to another schema version removes it.
// A column that `s` added again after a drop keeps the time of the drop, and a write under `s` can
// still give such a column an older cell, for example a write with USING TIMESTAMP. Without the
// removal, the decode of the record under its own version would return the cell, but the decode
// under an older version and the upgrade of the result would not, so the cache and the disk would
// give different partitions.
// A logstor table has no non-frozen collections, so each cell is atomic.
void remove_cells_covered_by_drop(const schema& s, row& cells) {
    row kept;
    row::cell_appender appender(kept, s, column_kind::regular_column);
    cells.for_each_cell([&] (column_id id, atomic_cell_or_collection_view cell) {
        const auto& def = s.regular_column_at(id);
        if (cell.as_atomic_cell(def).timestamp() > def.dropped_at()) {
            appender.set_with_append_hint(id, cell);
        }
    });
    appender.finish();
    cells = std::move(kept);
}

} // anonymous namespace

api::timestamp_type record_timestamp(const mutation& m) {
    const auto& partition = m.partition();

    api::timestamp_type ts = api::missing_timestamp;

    for (const auto& row_entry : partition.clustered_rows()) {
        // mutation_partition_serializer does not write dummy rows, so the frozen overload has no
        // dummy rows to skip.
        if (row_entry.dummy()) {
            continue;
        }
        if (!row_entry.row().marker().is_missing()) {
            ts = std::max(ts, row_entry.row().marker().timestamp());
        }
    }

    if (const auto partition_tombstone = partition.partition_tombstone(); partition_tombstone) {
        ts = std::max(ts, partition_tombstone.timestamp);
    }

    if (ts == api::missing_timestamp) {
        throw std::runtime_error("logstor mutation has no row marker or partition tombstone timestamp");
    }
    return ts;
}

api::timestamp_type record_timestamp(const frozen_mutation& m) {
    auto partition = frozen_partition(m);

    api::timestamp_type ts = api::missing_timestamp;

    for (auto row : partition.rows()) {
        if (auto marker_ts = marker_timestamp(row.marker())) {
            ts = std::max(ts, *marker_ts);
        }
    }

    if (const auto partition_tombstone = tombstone(partition.tomb()); partition_tombstone) {
        ts = std::max(ts, partition_tombstone.timestamp);
    }

    if (ts == api::missing_timestamp) {
        throw std::runtime_error("logstor mutation has no row marker or partition tombstone timestamp");
    }
    return ts;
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

decoded_record_value decode_record_value(const record_value& v, const schema& s, const record_header& h, const column_mapping_registry& mappings) {
    if (s.id() != h.table) {
        throw std::runtime_error(format("logstor: record of table {} decoded with the schema of table {} ({}.{})",
                h.table, s.id(), s.ks_name(), s.cf_name()));
    }

    auto in = ser::as_input_stream(v.representation());
    auto partition_view = mutation_partition_view::from_view(read_record_value(in));

    // Decode into a mutation_partition, then move the row out of it.
    mutation_partition p(s);
    auto incomplete = is_incomplete::no;
    if (h.schema_version == s.version()) {
        partition_builder b(s, p);
        partition_view.accept(s, b);
        if (has_readded_column(s)) [[unlikely]] {
            for (auto& entry : p.mutable_clustered_rows()) {
                remove_cells_covered_by_drop(s, entry.row().cells());
            }
        }
    } else {
        const auto& mapping = mapping_for_conversion(mappings, h, s);
        record_partition_applier applier(mapping, h.schema_version, s, p);
        partition_view.accept(mapping, applier);
        incomplete = is_incomplete(applier.incomplete());
    }
    return decoded_record_value{
        .partition = to_single_row_partition(std::move(p), s, h.key.key()),
        .incomplete = incomplete,
    };
}

} // namespace replica::logstor
