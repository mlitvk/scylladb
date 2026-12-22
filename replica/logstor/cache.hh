/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include "db/cache_tracker.hh"
#include "dht/token.hh"
#include "mutation/mutation.hh"
#include "replica/logstor/single_row_partition.hh"
#include "replica/logstor/types.hh"
#include "utils/double-decker.hh"
#include "utils/lru.hh"
#include "utils/logalloc.hh"
#include <compare>
#include <optional>
#include <type_traits>

namespace replica::logstor {

class cache_tracker;

// LSA compaction moves a cached entry with a constructor that must not throw.
static_assert(std::is_nothrow_move_constructible_v<single_row_partition>);

// The cached_partition_entry class holds the cached partition of one key, as a
// single_row_partition. The cache admits a single_row_partition, so the shape comes with the type.
//
// An entry is an element of the table_cache of its index. It lives in the LSA region of the shared
// cache tracker, and it is in the LRU of that tracker. When the tracker needs memory, it calls
// on_evicted(), which erases the entry from its table.
//
// The entry does not store its token. The table keeps the entries of one token together, under
// that token.
class cached_partition_entry final : public evictable {
    schema_ptr _schema;
    partition_key _key;
    single_row_partition _partition;
    key_hash _hash;
#ifdef SEASTAR_DEBUG
    // The timestamp of the record that `_partition` is the decode of.
    api::timestamp_type _record_timestamp;
#endif
    // The table keeps the entries of one token in one array, and these flags mark the first and
    // the last entry of the array, and an array that has unused space after its last entry.
    bool _head : 1 = false;
    bool _tail : 1 = false;
    bool _train : 1 = false;

public:
    // Makes an entry with a copy of `partition`.
    // The caller must construct the entry inside the LSA region of the cache.
    cached_partition_entry(schema_ptr schema, const partition_key& key, const single_row_partition& partition, key_hash hash,
            api::timestamp_type record_timestamp);

    cached_partition_entry(cached_partition_entry&& other) noexcept
            : evictable(std::move(other))
            , _schema(std::move(other._schema))
            , _key(std::move(other._key))
            , _partition(std::move(other._partition))
            , _hash(other._hash)
#ifdef SEASTAR_DEBUG
            , _record_timestamp(other._record_timestamp)
#endif
            , _head(other._head)
            , _tail(other._tail)
            , _train(other._train)
    {
    }

    cached_partition_entry(const cached_partition_entry&) = delete;
    cached_partition_entry& operator=(const cached_partition_entry&) = delete;
    cached_partition_entry& operator=(cached_partition_entry&&) = delete;

    const schema_ptr& schema() const noexcept {
        return _schema;
    }

    const partition_key& key() const noexcept {
        return _key;
    }

    const single_row_partition& partition() const noexcept {
        return _partition;
    }

#ifdef SEASTAR_DEBUG
    api::timestamp_type record_timestamp() const noexcept {
        return _record_timestamp;
    }
#endif

    bool is_head() const noexcept { return _head; }
    void set_head(bool v) noexcept { _head = v; }
    bool is_tail() const noexcept { return _tail; }
    void set_tail(bool v) noexcept { _tail = v; }
    bool with_train() const noexcept { return _train; }
    void set_train(bool v) noexcept { _train = v; }

    // Orders the entries of one token by key hash, which is the order of the index inside a token.
    struct hash_compare {
        std::strong_ordering operator()(const cached_partition_entry& a, const cached_partition_entry& b) const noexcept {
            return a._hash <=> b._hash;
        }
        std::strong_ordering operator()(const primary_index_key& key, const cached_partition_entry& e) const noexcept {
            return key.hash() <=> e._hash;
        }
        std::strong_ordering operator()(const cached_partition_entry& e, const primary_index_key& key) const noexcept {
            return e._hash <=> key.hash();
        }
    };

    // Converts the cached row to `schema` and makes `schema` the schema of the entry. Call it inside
    // with_allocator() for the cache region, because the new row is allocated in that region.
    void upgrade(schema_ptr schema);

    // Erases the entry from its table, which destroys the entry. The LRU calls it under memory
    // pressure, with the allocator of the cache region as the current allocator.
    void on_evicted() noexcept override;
};

// The cache_tracker class holds what the cache tables of a shard share: the LSA region and the LRU
// of the shared tracker, and the allocating sections of the reads and of the populates.
class cache_tracker {
    ::cache_tracker& _shared_tracker;
    // Used by the read path to lock the LSA region without changing the current allocator
    logalloc::allocating_section _read_section;
    // Used by cache admission to reserve/retry LSA allocations under pressure.
    logalloc::allocating_section _populate_section;

public:
    explicit cache_tracker(::cache_tracker& shared_tracker);

private:
    logalloc::region& region() noexcept {
        return _shared_tracker.region();
    }

    allocation_strategy& allocator() noexcept {
        return _shared_tracker.allocator();
    }

    lru& get_lru() noexcept {
        return _shared_tracker.get_lru();
    }

    friend class table_cache;
};

// The table_cache class holds the cached partitions of one primary index, in index key order: by
// token, and then by key hash. The index owns the table and calls it with the index key of each
// operation.
//
// The table is in the LSA region of the shared tracker, so its memory counts as cache memory.
// An LRU evict can erase any cached partition inside any allocation on the shard, and LSA can then
// also move the others, so no iterator into the table is valid across an allocation.
class table_cache {
public:
    // The outer tree has one array of entries for each token that has a cached partition.
    using partitions_type = double_decker<int64_t, cached_partition_entry, dht::raw_token_less_comparator,
            cached_partition_entry::hash_compare, 16, bplus::key_search::linear>;

    // The cached partitions of one token are one LSA object. A populate moves all of them to a
    // new object, and LSA refuses an object above `logalloc::max_managed_object_size`. Two keys
    // with one token are rare, so a low limit costs no hits and keeps the moves short.
    static constexpr size_t max_partitions_per_token = 8;

    explicit table_cache(cache_tracker& tracker);

    // Evicts all the cached partitions of the table.
    ~table_cache();

    // Returns a copy of the cached partition of `key` under `target_schema`, with its key. Returns
    // nullopt only if the table holds no partition of `key`. Never yields.
    // At a hit, touches the LRU, counts a hit, and upgrades the entry to `target_schema` in place.
    // Does not count a miss.
    std::optional<keyed_single_row_partition> read(const primary_index_key& key, const schema& target_schema);

    // Counts the miss of a read that found no cached partition for a key that the index has.
    void count_miss() noexcept;

    // Returns the cached partition of `key` as a mutation under `target_schema`, or nullopt.
    // Does not touch the LRU, count a hit or a miss, or upgrade the entry.
    std::optional<mutation> peek(const primary_index_key& key, schema_ptr target_schema);

    // Admits a copy of `partition`, of the key `pk` under `schema`, as the cached partition of
    // `key`. `record_timestamp` is the timestamp of the record that `partition` is the decode of.
    // Admits nothing if the table has a partition of `key`, or if the token of `key` has
    // `max_partitions_per_token` cached partitions.
    void populate(const primary_index_key& key, const schema_ptr& schema, const partition_key& pk, const single_row_partition& partition,
            api::timestamp_type record_timestamp);

    void evict(const primary_index_key& key) noexcept;

    // Evicts the cached partitions of the keys from `first` to the key before `end`, in index key
    // order, or to the end of the table if `end` is nullopt.
    void evict_range(const primary_index_key& first, const std::optional<primary_index_key>& end) noexcept;

    // Evicts all the cached partitions of the table, with a yield between pages. The table is
    // empty when the future resolves, so a populate that runs during a yield makes the drain longer.
    future<> drain();

#ifdef SEASTAR_DEBUG
    // Returns the timestamp of the record of the cached partition of `key`, or nullopt.
    std::optional<api::timestamp_type> record_timestamp(const primary_index_key& key);
#endif

private:
    cache_tracker& _tracker;
    partitions_type _partitions;

    // The number of partitions that drain() evicts between two yields, which limits the time of
    // one run without a yield.
    static constexpr size_t drain_page_size = 1024;

    // Takes an entry that the table erases out of the LRU, and counts the removal.
    void dispose(cached_partition_entry* e) noexcept;
};

} // namespace replica::logstor
