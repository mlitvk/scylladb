/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/single_row_partition.hh"
#include <seastar/core/format.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/util/log.hh>
#include "keys/keys.hh"
#include "mutation/mutation.hh"
#include "mutation/mutation_partition.hh"
#include "query/query-request.hh"
#include "schema/schema.hh"

namespace replica::logstor {

extern seastar::logger logstor_logger;

void check_partition_shape(const mutation_partition& p, const schema& s, const partition_key& key) {
    if (!p.row_tombstones().empty()) [[unlikely]] {
        on_internal_error(logstor_logger, format("logstor: partition of {} has range tombstones", key.with_schema(s)));
    }
    if (!p.static_row().empty()) [[unlikely]] {
        on_internal_error(logstor_logger, format("logstor: partition of {} has a static row", key.with_schema(s)));
    }
    const auto& rows = p.clustered_rows();
    if (!rows.empty()) {
        auto it = rows.begin();
        if (it->dummy()) [[unlikely]] {
            on_internal_error(logstor_logger, format("logstor: partition of {} has a dummy row", key.with_schema(s)));
        }
        if (std::next(it) != rows.end()) [[unlikely]] {
            on_internal_error(logstor_logger, format("logstor: partition of {} has more than one row", key.with_schema(s)));
        }
    }
}

single_row_partition to_single_row_partition(mutation_partition&& p, const schema& s, const partition_key& key) {
    check_partition_shape(p, s, key);
    single_row_partition partition{.partition_tombstone = p.partition_tombstone()};
    auto& rows = p.mutable_clustered_rows();
    if (!rows.empty()) {
        // Moved out of its entry, which stays in the tree with the key and goes with the partition:
        // what mutation::consume() does with a row.
        partition.row.emplace(std::move(rows.begin()->row()));
    }
    return partition;
}

column_filter::column_filter(const schema& s, const query::partition_slice& slice) {
    const auto& requested = slice.regular_columns;
    // To narrow a row costs more per kept cell than to copy the whole row, so it pays only when the
    // read drops most of the cells. A read that asks for half of the columns or more keeps all
    // cells. A column named twice counts twice: to keep all cells is always correct.
    if (2 * requested.size() >= s.regular_columns_count()) {
        return;
    }
    _ids = std::span<const column_id>(requested.data(), requested.size());
}

bool single_row_partition::can_narrow(const column_filter& columns) const {
    if (!row || columns.selects_all()) {
        return false;
    }
    auto t = row->deleted_at().tomb();
    t.apply(partition_tombstone);
    // An expiring marker is not live at time_point::max(), so the row keeps all cells: the querier
    // decides liveness at the time of the query, which is not known here.
    return row->marker().is_live(t, gc_clock::time_point::max());
}

single_row_partition single_row_partition::copy(const schema& s, const column_filter& columns) const {
    if (!can_narrow(columns)) {
        return copy(s);
    }
    ::row cells;
    for (const column_id id : columns.ids()) {
        const auto cell = row->cells().find_cell(id);
        // The slice can name a column twice.
        if (cell && !cells.find_cell(id)) {
            cells.append_cell(s, column_kind::regular_column, id, cell->copy(*s.regular_column_at(id).type));
        }
    }
    single_row_partition partition{.partition_tombstone = partition_tombstone};
    partition.row.emplace(row_tombstone(row->deleted_at()), row_marker(row->marker()), std::move(cells));
    return partition;
}

mutation to_mutation(schema_ptr s, dht::decorated_key dk, single_row_partition&& partition) {
    mutation m(std::move(s), std::move(dk));
    m.partition().apply(partition.partition_tombstone);
    if (partition.row) {
        auto& dr = m.partition().clustered_row(*m.schema(), clustering_key::make_empty());
        dr.apply(*m.schema(), std::move(*partition.row));
    }
    return m;
}

} // namespace replica::logstor
