/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/cache.hh"
#include "replica/logstor/cache.hh"
#include <seastar/coroutine/maybe_yield.hh>
#include "db/cache_tracker.hh"

namespace replica::logstor {

// cached_partition_entry

cached_partition_entry::cached_partition_entry(schema_ptr schema, const partition_key& key, const single_row_partition& partition, key_hash hash,
        [[maybe_unused]] api::timestamp_type record_timestamp)
        : _schema(std::move(schema))
        , _key(key)
        , _partition(partition.copy(*_schema))
        , _hash(hash)
#ifdef SEASTAR_DEBUG
        , _record_timestamp(record_timestamp)
#endif
{
}

void cached_partition_entry::upgrade(schema_ptr schema) {
    if (_schema == schema) {
        return;
    }
    if (auto& row = _partition.row) {
        // Built beside the old row and swapped in, so that a failed allocation leaves the entry as
        // it was.
        std::optional<deletable_row> upgraded(std::in_place, *schema, *_schema, *row);
        row = std::move(upgraded);
    }
    _schema = std::move(schema);
}

void cached_partition_entry::on_evicted() noexcept {
    if (auto* ct = get_current_cache_tracker()) {
        ct->on_partition_eviction();
    }
    // The entry is an element of the array of its token, and the array is an element of the tree
    // of its table. So the address of the entry gives its position in the table, and the entry
    // needs no pointer to the table.
    table_cache::partitions_type::iterator it(this);
    it.erase(dht::raw_token_less_comparator{});
}

// cache_tracker

cache_tracker::cache_tracker(::cache_tracker& shared_tracker)
    : _shared_tracker(shared_tracker)
    , _read_section(abstract_formatter([] (fmt::context& ctx) {
        fmt::format_to(ctx.out(), "logstor_cache.read");
    }))
    , _populate_section(abstract_formatter([] (fmt::context& ctx) {
        fmt::format_to(ctx.out(), "logstor_cache.populate");
    })) {
}

// table_cache

table_cache::table_cache(cache_tracker& tracker)
    : _tracker(tracker)
    , _partitions(dht::raw_token_less_comparator{}) {
}

table_cache::~table_cache() {
    with_allocator(_tracker.allocator(), [this] {
        _partitions.clear_and_dispose([this] (cached_partition_entry* e) noexcept { dispose(e); });
    });
}

std::optional<keyed_single_row_partition> table_cache::read(const primary_index_key& key, const schema& target_schema) {
    if (_partitions.empty()) {
        return std::nullopt;
    }
    // The partition is built inside the section and returned out of it by value: an allocation
    // failure re-runs the section's function from the start, and nothing outside it has been
    // touched by then. The function seeks the key at each run, because the allocation of a run
    // that failed can evict or move the entry.
    auto cached = _tracker._read_section(_tracker.region(), [&] () -> std::optional<keyed_single_row_partition> {
        auto it = _partitions.find(key, cached_partition_entry::hash_compare{});
        if (it == _partitions.end()) {
            return std::nullopt;
        }
        auto& e = *it;
        _tracker.get_lru().touch(e);
        if (e.schema().get() != &target_schema) {
            with_allocator(_tracker.allocator(), [&] {
                e.upgrade(target_schema.shared_from_this());
            });
        }
        return keyed_single_row_partition{dht::decorated_key(key.token(), e.key()), e.partition().copy(*e.schema())};
    });

    if (cached) {
        _tracker._shared_tracker.on_partition_hit();
    }
    return cached;
}

void table_cache::count_miss() noexcept {
    _tracker._shared_tracker.on_partition_miss();
}

std::optional<mutation> table_cache::peek(const primary_index_key& key, schema_ptr target_schema) {
    if (_partitions.empty()) {
        return std::nullopt;
    }
    auto cached_mut = _tracker._read_section(_tracker.region(), [&] () -> std::optional<mutation> {
        auto it = _partitions.find(key, cached_partition_entry::hash_compare{});
        if (it == _partitions.end()) {
            return std::nullopt;
        }
        const auto& e = *it;
        dht::decorated_key dk(key.token(), e.key());
        return to_mutation(e.schema(), std::move(dk), e.partition().copy(*e.schema()));
    });

    if (cached_mut && cached_mut->schema() != target_schema) {
        cached_mut->upgrade(target_schema);
    }

    return cached_mut;
}

void table_cache::populate(const primary_index_key& key, const schema_ptr& schema, const partition_key& pk, const single_row_partition& partition,
        api::timestamp_type record_timestamp) {
    _tracker._populate_section(_tracker.region(), [&] {
        with_allocator(_tracker.allocator(), [&] {
            const cached_partition_entry::hash_compare cmp;
            partitions_type::bound_hint hint;
            auto pos = _partitions.lower_bound(key, cmp, hint);
            if (hint.match) {
                _tracker._shared_tracker.on_miss_already_populated();
                return;
            }
            if (hint.key_match) {
                // The token has an array. An array has at least one entry, and its last entry has
                // the tail flag.
                size_t count = 1;
                const primary_index_key first_of_token(key.raw_token(), key_hash::min());
                for (auto i = _partitions.lower_bound(first_of_token, cmp); !i->is_tail(); ++i) {
                    ++count;
                }
                if (count >= max_partitions_per_token) {
                    _tracker._shared_tracker.on_mispopulate();
                    return;
                }
            }
            auto e = _partitions.emplace_before(pos, key.raw_token().value, hint, schema, pk, partition, key.hash(), record_timestamp);
            _tracker.get_lru().add(*e);
            _tracker._shared_tracker.on_partition_insert();
        });
    });
}

void table_cache::evict(const primary_index_key& key) noexcept {
    if (_partitions.empty()) {
        return;
    }
    // An evict frees and never allocates, so LSA does not compact the region under it, and the
    // iterator stays valid with no lock of the region.
    with_allocator(_tracker.allocator(), [&] {
        auto it = _partitions.find(key, cached_partition_entry::hash_compare{});
        if (it != _partitions.end()) {
            it.erase_and_dispose(dht::raw_token_less_comparator{}, [this] (cached_partition_entry* e) noexcept { dispose(e); });
        }
    });
}

void table_cache::evict_range(const primary_index_key& first, const std::optional<primary_index_key>& end) noexcept {
    if (_partitions.empty()) {
        return;
    }
    with_allocator(_tracker.allocator(), [&] {
        const cached_partition_entry::hash_compare cmp;
        auto range_begin = _partitions.lower_bound(first, cmp);
        auto range_end = end ? _partitions.lower_bound(*end, cmp) : _partitions.end();
        _partitions.erase_and_dispose(range_begin, range_end, [this] (cached_partition_entry* e) noexcept { dispose(e); });
    });
}

future<> table_cache::drain() {
    while (!_partitions.empty()) {
        // Each page starts at the first entry again, because an LRU evict or a populate can
        // change the table during the yield.
        with_allocator(_tracker.allocator(), [this] {
            auto page_end = _partitions.begin();
            for (size_t count = 0; count < drain_page_size && page_end != _partitions.end(); ++count) {
                ++page_end;
            }
            _partitions.erase_and_dispose(_partitions.begin(), page_end, [this] (cached_partition_entry* e) noexcept { dispose(e); });
        });
        co_await coroutine::maybe_yield();
    }
}

#ifdef SEASTAR_DEBUG
std::optional<api::timestamp_type> table_cache::record_timestamp(const primary_index_key& key) {
    auto it = _partitions.find(key, cached_partition_entry::hash_compare{});
    if (it == _partitions.end()) {
        return std::nullopt;
    }
    return it->record_timestamp();
}
#endif

void table_cache::dispose(cached_partition_entry* e) noexcept {
    _tracker.get_lru().remove(*e);
    _tracker._shared_tracker.on_partition_remove();
}

} // namespace replica::logstor
