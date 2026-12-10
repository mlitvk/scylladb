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
#include "mutation/mutation_partition_view.hh"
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

single_row_partition to_single_row_partition(const mutation_partition& p, const schema& s, const partition_key& key) {
    check_partition_shape(p, s, key);
    single_row_partition partition{.partition_tombstone = p.partition_tombstone()};
    const auto& rows = p.clustered_rows();
    if (!rows.empty()) {
        partition.row.emplace(s, rows.begin()->row());
    }
    return partition;
}

namespace {

// Builds a single_row_partition from the parts that a serialized partition gives, in the order that
// the partition holds them, and checks the shape that check_partition_shape() checks.
class single_row_partition_builder final : public mutation_partition_view_virtual_visitor {
    const schema& _schema;
    const partition_key& _key;
    single_row_partition& _partition;
    std::optional<::row::cell_appender> _row_cells;

    [[noreturn]] void reject(std::string_view what) const {
        on_internal_error(logstor_logger, fmt::format("logstor: partition of {} has {}", _key.with_schema(_schema), what));
    }

public:
    single_row_partition_builder(const schema& s, const partition_key& key, single_row_partition& partition)
        : _schema(s)
        , _key(key)
        , _partition(partition) {
    }

    void accept_partition_tombstone(tombstone t) override {
        _partition.partition_tombstone.apply(t);
    }

    void accept_static_cell(column_id, atomic_cell) override {
        reject("a static row");
    }

    void accept_static_cell(column_id, collection_mutation) override {
        reject("a static row");
    }

    stop_iteration accept_row_tombstone(range_tombstone) override {
        reject("range tombstones");
    }

    stop_iteration accept_row(position_in_partition_view, row_tombstone deleted_at, row_marker marker, is_dummy dummy, is_continuous) override {
        if (dummy) {
            reject("a dummy row");
        }
        if (_partition.row) {
            reject("more than one row");
        }
        auto& row = _partition.row.emplace();
        row.apply(marker);
        row.apply(deleted_at);
        _row_cells.emplace(row.cells(), _schema, column_kind::regular_column);
        return stop_iteration::no;
    }

    void accept_row_cell(column_id id, atomic_cell cell) override {
        _row_cells->set_with_append_hint(id, std::move(cell));
    }

    void accept_row_cell(column_id id, collection_mutation cell) override {
        _row_cells->set_with_append_hint(id, std::move(cell));
    }

    void accept_end_of_partition() override {
        if (_row_cells) {
            _row_cells->finish();
        }
    }
};

}

single_row_partition to_single_row_partition(const mutation_partition_view& p, const schema& s, const partition_key& key) {
    single_row_partition partition;
    single_row_partition_builder builder(s, key, partition);
    p.accept(s.get_column_mapping(), builder);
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
