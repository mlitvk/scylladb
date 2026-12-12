/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>

#include <seastar/core/future.hh>

namespace replica::logstor {

// Holds the manifest of the logstor store of one shard.
// The file manager writes the manifest at the creation of the store. At each recovery, the file
// manager checks the manifest against the configuration and the constants of the code, because a
// recovery with another geometry or alignment than the store reads every segment at a wrong position.
// manifest.cc gives the layout of the file.
struct store_manifest {
    // The store gets a random store id at its creation, and the id is never zero.
    uint64_t store_id;
    // The format version of the store, which also gives the layout of the manifest file.
    uint8_t version;
    uint64_t file_size;
    uint64_t segment_size;
    uint32_t block_alignment;
    uint32_t record_alignment;

    bool operator==(const store_manifest&) const noexcept = default;
};

// Returns the manifest of a new store with the geometry of `file_size` and `segment_size`, the format
// version and the alignments of this code, and a new random store id.
store_manifest make_store_manifest(uint64_t file_size, uint64_t segment_size);

// Reads the manifest file at `path`. Returns nullopt if the file does not exist.
// Throws std::runtime_error if the file is corrupt, or if it has a format version that this code does
// not read.
// The caller must check the geometry and the alignments of the returned manifest.
seastar::future<std::optional<store_manifest>> read_store_manifest(std::filesystem::path path);

// Writes `manifest` to a temporary file, and renames the temporary file to `path`.
// The file is durable when the returned future resolves. A crash leaves either the whole new file at
// `path` or what `path` held before the write, which is a manifest or no file.
// The name of the temporary file is `path` with .tmp after it, as file_name::tmp() makes it.
seastar::future<> write_store_manifest(std::filesystem::path path, store_manifest manifest);

}
