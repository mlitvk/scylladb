/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <optional>
#include <seastar/util/bool_class.hh>
#include "dht/decorated_key.hh"
#include "mutation/mutation_partition.hh"
#include "mutation/tombstone.hh"
#include "schema/schema_fwd.hh"

class mutation;
class abstract_type;

namespace replica::logstor {

// Returns true if a conversion to the schema `to` loses a cell that a later schema version can
// read. The cell is of the column `name` of the type `type`, and `newest_timestamp` is the newest
// timestamp in the cell.
// The conversion loses a cell when `to` does not have the column of the cell, or has it with a type
// that cannot read the cell. A cell that is not newer than a drop of its column in `to` does not
// count.
bool conversion_loses_readable_cell(const schema& to, const bytes& name, const abstract_type& type, api::timestamp_type newest_timestamp);

// The value is `yes` for a partition that does not have a cell of its record, which a later schema
// version can read.
// An incomplete partition is right only while the table has the schema of the decode, because an
// upgrade to a later version does not add the lost cell again.
using is_incomplete = seastar::bool_class<struct is_incomplete_tag>;

// A logstor partition as the cache holds it, and as a reader pushes it into its buffer as fragments
// out of the cache or the record decoder. A logstor table has no clustering columns, so its
// partition is at most one row, with no range tombstones and no static row: the row is absent when
// the partition is only a tombstone, and there is never more than one. The row is held without its
// clustering key, which is always the empty one; a reader adds it when it pushes the row. The
// partition key is not in it either; whoever holds a single_row_partition holds the key beside it.
struct single_row_partition {
    tombstone partition_tombstone;
    std::optional<deletable_row> row;

    // A copy, in the current allocator. The row needs the schema `s` of the partition to copy its
    // cells.
    single_row_partition copy(const schema& s) const {
        single_row_partition partition{.partition_tombstone = partition_tombstone};
        if (row) {
            partition.row.emplace(s, *row);
        }
        return partition;
    }

    // A copy under the schema `to`, in the current allocator, of a partition of the schema `from`.
    // The copy does not have the cells of the columns that `to` does not have.
    single_row_partition upgraded_copy(const schema& from, const schema& to) const {
        single_row_partition partition{.partition_tombstone = partition_tombstone};
        if (row) {
            partition.row.emplace(to, from, *row);
        }
        return partition;
    }

    // Returns true if upgraded_copy() from the schema `from` to the schema `to` loses a cell that a
    // later schema version can read, as conversion_loses_readable_cell() defines it.
    bool upgrade_loses_readable_cells(const schema& from, const schema& to) const;
};

// A cached partition together with its key, as a read of the cache hands it out. The index entry
// has only the hash of the key, so a point read compares this key with its own.
struct keyed_single_row_partition {
    dht::decorated_key key;
    single_row_partition partition;
};

// What a logstor schema guarantees of a partition, checked rather than fallen back from, since a
// reader built on single_row_partition has nothing to fall back to: no range tombstones, no static
// row, and at most one row, which the record decoder never makes a dummy of. An internal error
// otherwise, naming the partition by `key`.
void check_partition_shape(const mutation_partition&, const schema&, const partition_key& key);

// The partition of a consumed mutation_partition of the schema `s`, whose key is `key`: the row is
// moved out of it, no cell is copied.
single_row_partition to_single_row_partition(mutation_partition&&, const schema& s, const partition_key& key);

// The mutation that a single_row_partition describes.
mutation to_mutation(schema_ptr, dht::decorated_key, single_row_partition&&);

} // namespace replica::logstor
