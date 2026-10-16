/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

// Forward declarations of the logstor types that replica::database, replica::table and
// replica::compaction_group refer to. Those headers are included nearly everywhere, so they
// declare logstor rather than include it, and only the files that use logstor include it.
// The header also holds the defaults of the logstor options that db::config gives.

namespace replica::logstor {

class logstor;
class primary_index;
class logstor_group;
class segment_manager;
class compaction_manager;
class segment_set;
class table_catalog;
struct write_target;
class record_stream_source;
class record_stream_sink;

// The default of the logstor_critical_disk_utilization_level option. A shard also uses this level
// when the configured level is not in (0, 1] at start.
inline constexpr double default_critical_disk_utilization_level = 0.9;

// The default of the logstor_tablet_migration_utilization_level option. It is below
// default_critical_disk_utilization_level, so that a shard stops taking tablets before it rejects
// writes.
inline constexpr double default_tablet_migration_utilization_level = 0.85;

} // namespace replica::logstor
