/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <cstdint>
#include <limits>
#include <fmt/format.h>
#include "dht/decorated_key.hh"
#include "gc_clock.hh"
#include "replica/logstor/key_utils.hh"
#include "replica/logstor/segment_types.hh"
#include "bytes_ostream.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"

namespace replica::logstor {

struct primary_index_key {
    // A raw_token, since the index only holds key tokens: dht::token's kind would pad the key by 8 bytes.
    dht::raw_token _token;
    key_hash _hash;

    primary_index_key() = default;

    primary_index_key(dht::raw_token token, key_hash hash)
        : _token(token)
        , _hash(std::move(hash)) {}

    explicit primary_index_key(const dht::decorated_key& dk);

    dht::token token() const noexcept {
        return dht::token(_token);
    }

    dht::raw_token raw_token() const noexcept { return _token; }

    const key_hash& hash() const noexcept {
        return _hash;
    }

    bool operator==(const primary_index_key& other) const noexcept = default;
    auto operator<=>(const primary_index_key& other) const noexcept = default;
};

struct index_entry {
    record_location location;
    api::timestamp_type timestamp;

    bool operator==(const index_entry& other) const noexcept = default;
};

// record_kind is the kind of the data that a record holds. With the kind and the times of a
// record_gc_info, code can find a record whose data is all deleted or expired without a decode of
// the record value.
// The record frame stores the value of the kind (see ondisk::record_kind_mask), so a change to a
// value is a change to the on-disk format.
enum class record_kind : uint8_t {
    // The record holds data that does not expire, or data that this code does not classify.
    plain = 0,
    // The record holds only data that expires: each row marker and each cell has a TTL.
    expiring = 1,
    // The record holds a partition tombstone that covers all the other data of the record.
    deletion = 2,
};

// record_gc_info holds the kind of a record and the times that the kind has:
// - A `plain` record has no times.
// - An `expiring` record has `expiry()`, the time at which all its data is expired, and
//   `deletion_time()`, the latest write time of that data, which is the expiry less the TTL.
// - A `deletion` record has `deletion_time()`, the deletion time of its partition tombstone.
// A time that the kind does not have is the epoch.
//
// The record header stores each time in whole seconds as a signed 32-bit number, so a
// record_gc_info holds only times that can_store() accepts.
// The class has no default constructor, so that each code path that builds a record header names
// the kind of the record.
class record_gc_info {
    record_kind _kind;
    int32_t _deletion_time;
    int32_t _expiry;

    record_gc_info(record_kind kind, int32_t deletion_time, int32_t expiry) noexcept
        : _kind(kind)
        , _deletion_time(deletion_time)
        , _expiry(expiry)
    {}

public:
    // Returns true if the record header can store `t`.
    static bool can_store(gc_clock::time_point t) noexcept {
        const auto seconds = t.time_since_epoch().count();
        return seconds >= std::numeric_limits<int32_t>::min() && seconds <= std::numeric_limits<int32_t>::max();
    }

    static record_gc_info plain() noexcept {
        return record_gc_info(record_kind::plain, 0, 0);
    }

    // Throws std::runtime_error if can_store() does not accept `deletion_time` or `expiry`.
    static record_gc_info expiring(gc_clock::time_point deletion_time, gc_clock::time_point expiry) {
        return record_gc_info(record_kind::expiring, gc_clock::as_int32(deletion_time), gc_clock::as_int32(expiry));
    }

    // Throws std::runtime_error if can_store() does not accept `deletion_time`.
    static record_gc_info deletion(gc_clock::time_point deletion_time) {
        return record_gc_info(record_kind::deletion, gc_clock::as_int32(deletion_time), 0);
    }

    record_kind kind() const noexcept { return _kind; }

    gc_clock::time_point deletion_time() const noexcept {
        return gc_clock::time_point(gc_clock::duration(_deletion_time));
    }

    gc_clock::time_point expiry() const noexcept {
        return gc_clock::time_point(gc_clock::duration(_expiry));
    }

    bool operator==(const record_gc_info& other) const noexcept = default;
};

struct record_header {
    dht::decorated_key key;
    api::timestamp_type timestamp;
    table_schema_version schema_version;
    record_gc_info gc_info;

    // The key as the primary index knows it. Compaction and recovery derive it from the header,
    // since a record carries the partition key itself and never its hash.
    primary_index_key index_key() const {
        return primary_index_key(key);
    }

    bool operator==(const record_header& other) const noexcept {
        return key.token() == other.key.token()
            && key.key().representation() == other.key.key().representation()
            && timestamp == other.timestamp
            && schema_version == other.schema_version
            && gc_info == other.gc_info;
    }
};

// The value of a record: the partition it holds, encoded. The bytes are opaque everywhere but in
// replica/logstor/record_value.hh, where the two functions that encode and decode them live.
class record_value {
    bytes_ostream _data;

public:
    record_value() = default;
    explicit record_value(bytes_ostream data) noexcept
        : _data(std::move(data))
    { }
    // A copy of the value's bytes, as read from a record on disk.
    explicit record_value(bytes_view data) {
        _data.write(data);
    }

    size_t size() const noexcept { return _data.size(); }
    const bytes_ostream& representation() const noexcept { return _data; }

    bool operator==(const record_value& other) const noexcept { return _data == other._data; }
};

struct log_record {
    record_header header;
    record_value value;
};

// Holds views of the serialized parts of a record frame. The views point into the buffer of the
// frame. A copy of the record writes the parts as they are, so that the copy keeps the fields of the
// frame header that the sizes do not give, such as the flags.
struct log_record_bytes_view {
    bytes_view frame_header;
    bytes_view header;
    bytes_view value;
};

class space_accounting_subscriber {
public:
    virtual ~space_accounting_subscriber() = default;
    virtual void on_add_record(record_location location) noexcept = 0;
    virtual void on_free_record(record_location location) noexcept = 0;
    virtual void on_move_record(record_location from, record_location to) noexcept = 0;
};

}

// Format specialization declarations and implementations
template <>
struct fmt::formatter<replica::logstor::primary_index_key> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const replica::logstor::primary_index_key& key, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{{token: {}, key_hash: {:016x}{:016x}}}", key.token(), key.hash().high64, key.hash().low64);
    }
};
