/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/cluster_config_listener.hh"
#include "db/cluster_config_registry.hh"
#include "replica/logstor/cluster_options.hh"

namespace replica::logstor {

using namespace db::cluster_config_registry;

cluster_config_listener::cluster_config_listener(db::cluster_config_manager& ccm, cluster_options& options) {
    // Registers a callback that sets `source` to the effective value of the option, which is the
    // stored value or the default. `convert` reads the value as the type of the option.
    auto listen = [&] (std::string_view name, auto& source, auto convert) {
        _registrations.push_back(ccm.register_config_callback(seastar::sstring(name),
                [&source, convert] (const option& opt, const db::cluster_config_manager::lookup_context&, std::optional<seastar::sstring> value) {
            source.set(convert(opt, value));
            return seastar::make_ready_future<>();
        }));
    };
    listen(option_name::logstor_critical_disk_utilization_level, options.critical_disk_utilization_level, to_floating_point);
    listen(option_name::logstor_critical_memory_utilization_level, options.critical_memory_utilization_level, to_floating_point);
    listen(option_name::logstor_compaction_space_floor, options.compaction_space_floor, to_floating_point);
    listen(option_name::logstor_compaction_utilization_threshold, options.compaction_utilization_threshold, to_floating_point);
    listen(option_name::logstor_compaction_min_utilization_threshold, options.compaction_min_utilization_threshold, to_floating_point);
    listen(option_name::logstor_compaction_max_shares, options.compaction_max_shares, to_integer);
}

seastar::future<> cluster_config_listener::stop() {
    for (auto& registration : _registrations) {
        co_await registration.stop();
    }
}

}
