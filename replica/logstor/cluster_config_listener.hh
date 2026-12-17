/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <vector>

#include <seastar/core/future.hh>

#include "db/cluster_config_manager.hh"

namespace replica {
class database;
}

namespace replica::logstor {

// Gives the database of this shard the logstor levels of cluster config, once cluster config
// delivers them at the start, and again whenever they change. Until the first delivery, the
// database has the defaults of the levels.
class cluster_config_listener {
    std::vector<db::cluster_config_manager::config_callback_registration> _registrations;

public:
    cluster_config_listener(db::cluster_config_manager& ccm, database& db);
    // Stops listening, and waits for a callback in flight.
    seastar::future<> stop();
};

}
