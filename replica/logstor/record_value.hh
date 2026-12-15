/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "replica/logstor/single_row_partition.hh"
#include "replica/logstor/types.hh"
#include "schema/schema_fwd.hh"

class frozen_mutation;
class mutation;

namespace replica::logstor {

class column_mapping_registry;

// The functions that know what the bytes of a record_value mean. Everything else in logstor
// treats a value as bytes, so changing the encoding is a change to this file alone.
//
// The value holds the partition of the mutation and nothing the record_header already
// carries, which is why decoding takes the header: the key, the table and the schema version of
// the record come from it. The layout of the value is described in replica/logstor/record_value.cc,
// next to the encoder.

// Returns the timestamp of the record that stores m: the maximum of the row marker timestamps and
// the partition tombstone timestamp. Throws if m has neither. The two overloads must give the same
// result.
//
// A converged partition produced by repair may carry both a live row marker and a newer partition
// tombstone. The maximum makes the record win against, and not be later resurrected by, the
// versions it supersedes.
api::timestamp_type record_timestamp(const mutation& m);
api::timestamp_type record_timestamp(const frozen_mutation& m);

// Encodes the partition of m as the value of a record whose header is built from m. The two
// overloads give the same bytes.
record_value encode_record_value(const mutation& m);
record_value encode_record_value(const frozen_mutation& m);

// The partition that decode_record_value() returns.
struct decoded_record_value {
    single_row_partition partition;
    // The flag is true if the decode loses a cell of the record that a later schema version can
    // read, as conversion_loses_readable_cell() defines it, of a column that the schema of the decode
    // dropped.
    // An incomplete partition is right for a read under the schema of the decode. It must not go
    // into the cache, because a later schema version of the table can read the lost cell.
    bool incomplete = false;
};

// Decodes the value of a record with header h as a partition of the schema s. If the record has
// another schema version than s, `mappings` gives the column mapping of the record's version.
// Throws std::runtime_error at a cell of a column that `s` does not have, or has with a type that
// cannot read the cell, if `s` has no drop of the column, as the sstable reader does. Such a cell is
// in a record of a newer schema version than `s`, which a tablet stream from a node that has the
// newer version can write.
decoded_record_value decode_record_value(const record_value& v, const schema& s, const record_header& h,
        const column_mapping_registry& mappings);

} // namespace replica::logstor
