/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/cluster_config_listener.hh"
#include "db/cluster_config_registry.hh"
#include "replica/database.hh"

namespace replica::logstor {

using namespace db::cluster_config_registry;

cluster_config_listener::cluster_config_listener(db::cluster_config_manager& ccm, database& db) {
    // Registers `apply`, which gets the effective value of the option: the stored value, or the default.
    auto listen = [&] (std::string_view name, void (database::*apply)(double)) {
        _registrations.push_back(ccm.register_config_callback(seastar::sstring(name),
                [&db, apply] (const option& opt, const db::cluster_config_manager::lookup_context&, std::optional<seastar::sstring> value) {
            (db.*apply)(to_floating_point(opt, value));
            return seastar::make_ready_future<>();
        }));
    };
    listen(option_name::logstor_critical_disk_utilization_level, &database::set_logstor_critical_disk_utilization_level);
    listen(option_name::logstor_critical_memory_utilization_level, &database::set_logstor_critical_memory_utilization_level);
}

seastar::future<> cluster_config_listener::stop() {
    for (auto& registration : _registrations) {
        co_await registration.stop();
    }
}

}
