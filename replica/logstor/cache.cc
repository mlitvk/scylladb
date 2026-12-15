/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "replica/logstor/cache.hh"
#include "db/cache_tracker.hh"
#include "replica/logstor/index.hh"
#include "utils/assert.hh"

namespace replica::logstor {

// cached_partition_entry

cached_partition_entry::cached_partition_entry(schema_ptr schema, const partition_key& key, const single_row_partition& partition,
        is_incomplete incomplete, cached_entry_slot& slot)
        : _schema(std::move(schema))
        , _key(key)
        , _partition(partition.copy(*_schema))
        , _slot_link(entangled::make_paired_with(slot._entry_link))
        , _incomplete(incomplete) {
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
    // Destroy and free this object using the LSA allocator that allocated it.
    current_allocator().destroy(this);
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

void cache_tracker::evict(const primary_index_entry& pie) noexcept {
    if (!pie._cached_entry) {
        return;
    }

    with_allocator(allocator(), [&] {
        auto& e = *pie._cached_entry;
        get_lru().remove(e);
        current_allocator().destroy(&e);
        _shared_tracker.on_partition_remove();
    });
}

std::optional<keyed_single_row_partition> cache_tracker::read_partition(const primary_index_entry& pie, dht::token token, const schema_ptr& table_schema,
        const schema& target_schema) {
    // The partition is built inside the section and returned out of it by value: an allocation
    // failure re-runs the section's function from the start, and nothing outside it has been
    // touched by then.
    auto cached = _read_section(region(), [&] () -> std::optional<keyed_single_row_partition> {
        if (!pie._cached_entry) {
            return std::nullopt;
        }
        auto& e = *pie._cached_entry;
        get_lru().touch(e);
        // The entry keeps its partition only under the current schema of the table, and a read under
        // another version gets an upgraded copy. An upgrade of the entry to an older version would
        // remove the columns that only the newer version has, and later reads would not get them.
        if (e.schema()->version() != table_schema->version()) {
            // The entry must not lose a cell that a later schema version can read, because a later
            // version can add the column of the cell again. So the cache evicts the entry, and the
            // next miss decodes the record again under `table_schema`, in these cases:
            // - At an incomplete entry, the decode of its record lost such a cell, and `table_schema`
            //   can be the version that adds the column again.
            // - At an entry whose upgrade to `table_schema` loses such a cell, the upgrade would make
            //   the entry incomplete.
            // The cache does not check which columns `table_schema` adds again, because a schema
            // change is rare and the miss costs one read of the record.
            if (e.incomplete() || e.partition().upgrade_loses_readable_cells(*e.schema(), *table_schema)) {
                evict(pie);
                return std::nullopt;
            }
            with_allocator(allocator(), [&] {
                e.upgrade(table_schema);
            });
        }
        dht::decorated_key key(token, e.key());
        if (target_schema.version() == e.schema()->version()) {
            return keyed_single_row_partition{std::move(key), e.partition().copy(*e.schema())};
        } else {
            return keyed_single_row_partition{std::move(key), e.partition().upgraded_copy(*e.schema(), target_schema)};
        }
    });

    if (cached) {
        _shared_tracker.on_partition_hit();
    } else {
        _shared_tracker.on_partition_miss();
    }

    return cached;
}

std::optional<mutation> cache_tracker::peek(const primary_index_entry& pie, dht::token token, schema_ptr target_schema) {
    auto cached_mut = _read_section(region(), [&] () -> std::optional<mutation> {
        if (!pie._cached_entry) {
            return std::nullopt;
        }
        const auto& e = *pie._cached_entry;
        dht::decorated_key dk(token, e.key());
        return to_mutation(e.schema(), std::move(dk), e.partition().copy(*e.schema()));
    });

    if (cached_mut && cached_mut->schema() != target_schema) {
        cached_mut->upgrade(target_schema);
    }

    return cached_mut;
}

void cache_tracker::populate(const primary_index_entry& pie, const schema_ptr& schema, const partition_key& key,
        const single_row_partition& partition, is_incomplete incomplete) {
    _populate_section(region(), [&] {
        with_allocator(allocator(), [&] {
            if (pie._cached_entry) {
                _shared_tracker.on_miss_already_populated();
                return;
            }
            auto* e = current_allocator().construct<cached_partition_entry>(schema, key, partition, incomplete, pie._cached_entry);
            get_lru().add(*e);
            _shared_tracker.on_partition_insert();
        });
    });
}

} // namespace replica::logstor
