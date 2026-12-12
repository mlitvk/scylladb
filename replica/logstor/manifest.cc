/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "replica/logstor/manifest.hh"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <string>

#include <fmt/format.h>

#include <seastar/core/byteorder.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/simple-stream.hh>
#include <seastar/coroutine/as_future.hh>

#include "replica/logstor/ondisk.hh"
#include "serializer_impl.hh"
#include "utils/crc.hh"
#include "utils/UUID.hh"

namespace replica::logstor {

namespace {

// The bytes of the value, from the most significant byte, spell "LGSM", as the bytes of
// ondisk::chunk_header_magic spell "LGSB".
constexpr uint32_t manifest_magic = 0x4c47534d;

// The manifest file, 16 bytes a row, little-endian:
//
//       0                   4    5              8                                       16
//       +-------------------+----+--------------+---------------------------------------+
//    0  |       magic       |ver |   reserved   |                store_id               |
//       +-------------------+----+--------------+-------------------+-------------------+
//   16  |               file_size               |    segment_size   |  block_alignment  |
//       +-------------------+-------------------+-------------------+-------------------+
//   32  |  record_alignment |                          reserved                         |
//       +-------------------+-----------------------------------------------------------+
//   48  |                          reserved                         |        crc        |
//       +-----------------------------------------------------------+-------------------+
//
// `ver` is the format version of the store, which also gives the layout of the manifest.
// The writer sets the reserved bytes to zero, and a reader ignores them, so that a later release can
// add a field that an earlier release skips.
// `crc` covers bytes 0 to 59, the reserved bytes as they are on disk too.
// A test checks the exact bytes of the file.
struct manifest_file : ondisk::fixed_layout {
    uint32_t magic;
    uint8_t version;
    std::array<char, 3> reserved_after_version;
    uint64_t store_id;
    uint64_t file_size;
    uint32_t segment_size;
    uint32_t block_alignment;
    uint32_t record_alignment;
    std::array<char, 24> reserved;
    uint32_t crc;
};

constexpr size_t manifest_file_size = ondisk::fixed_size<manifest_file>;
constexpr size_t crc_size = ondisk::field<uint32_t>::size;
// The reader checks the version before the size, so every layout of the manifest must keep the
// version in its first `version_end` bytes.
constexpr size_t version_end = ondisk::field<uint32_t>::size + ondisk::field<uint8_t>::size;

static_assert(manifest_file_size == 64, "The manifest must keep the layout of the diagram");

uint32_t calculate_crc(const char* data) {
    utils::crc32 crc;
    crc.process(reinterpret_cast<const uint8_t*>(data), manifest_file_size - crc_size);
    return crc.get();
}

store_manifest parse_manifest(const std::string& path, const char* data, size_t size) {
    if (size < version_end) {
        throw std::runtime_error(fmt::format("Corrupt logstor manifest {}: size {}", path, size));
    }
    seastar::simple_memory_input_stream in(data, size);
    if (const auto magic = ser::serializer<uint32_t>::read(in); magic != manifest_magic) {
        throw std::runtime_error(fmt::format("Corrupt logstor manifest {}: magic {:#x}", path, magic));
    }
    // A file of another format version can have another layout, size and CRC, so the reader checks
    // the version before them.
    if (const auto version = ser::serializer<uint8_t>::read(in); !ondisk::can_read_version(version)) {
        throw std::runtime_error(fmt::format("Logstor manifest {} has format version {}, and this release reads versions {} to {}",
                path, version, ondisk::min_read_version, ondisk::current_version));
    }
    if (size != manifest_file_size) {
        throw std::runtime_error(fmt::format("Corrupt logstor manifest {}: size {}, expected {}", path, size, manifest_file_size));
    }
    seastar::simple_memory_input_stream file_in(data, size);
    const auto file = ser::serializer<manifest_file>::read(file_in);
    if (const auto expected = calculate_crc(data); file.crc != expected) {
        throw std::runtime_error(fmt::format("Corrupt logstor manifest {}: crc {:#x}, expected {:#x}", path, file.crc, expected));
    }
    return store_manifest{
        .store_id = file.store_id,
        .version = file.version,
        .file_size = file.file_size,
        .segment_size = file.segment_size,
        .block_alignment = file.block_alignment,
        .record_alignment = file.record_alignment,
    };
}

} // anonymous namespace

store_manifest make_store_manifest(uint64_t file_size, uint64_t segment_size) {
    uint64_t store_id = 0;
    while (store_id == 0) {
        const auto uuid = utils::make_random_uuid();
        store_id = uuid.get_most_significant_bits() ^ uuid.get_least_significant_bits();
    }
    return store_manifest{
        .store_id = store_id,
        .version = ondisk::current_version,
        .file_size = file_size,
        .segment_size = segment_size,
        .block_alignment = static_cast<uint32_t>(ondisk::block_alignment),
        .record_alignment = static_cast<uint32_t>(ondisk::record_alignment),
    };
}

seastar::future<std::optional<store_manifest>> read_store_manifest(std::filesystem::path path) {
    const auto path_str = path.string();
    if (!co_await seastar::file_exists(path_str)) {
        co_return std::nullopt;
    }
    co_return co_await seastar::with_file(seastar::open_file_dma(path_str, seastar::open_flags::ro), [&path_str] (seastar::file& f) -> seastar::future<store_manifest> {
        const auto size = co_await f.size();
        // A manifest of any layout fits in one block, so a larger file is corrupt, and the read takes
        // at most one block.
        const auto read_size = std::min<uint64_t>(size, ondisk::block_alignment);
        const auto buf = co_await f.dma_read_bulk<char>(0, read_size);
        if (size > read_size || buf.size() != read_size) {
            throw std::runtime_error(fmt::format("Corrupt logstor manifest {}: size {}", path_str, size));
        }
        co_return parse_manifest(path_str, buf.get(), buf.size());
    });
}

seastar::future<> write_store_manifest(std::filesystem::path path, store_manifest manifest) {
    std::array<char, manifest_file_size> bytes;
    seastar::simple_memory_output_stream bytes_out(bytes.data(), bytes.size());
    ser::serializer<manifest_file>::write(bytes_out, manifest_file{
        .magic = manifest_magic,
        .version = manifest.version,
        .reserved_after_version = {},
        .store_id = manifest.store_id,
        .file_size = manifest.file_size,
        .segment_size = static_cast<uint32_t>(manifest.segment_size),
        .block_alignment = manifest.block_alignment,
        .record_alignment = manifest.record_alignment,
        .reserved = {},
        .crc = 0,
    });
    seastar::write_le<uint32_t>(bytes.data() + manifest_file_size - crc_size, calculate_crc(bytes.data()));

    // The flush before the rename makes sure that a crash leaves either the whole manifest at `path`
    // or what `path` held before. The output stream closes the file.
    const auto tmp_path = path.string() + ".tmp";
    auto out = co_await seastar::make_file_output_stream(
            co_await seastar::open_file_dma(tmp_path, seastar::open_flags::wo | seastar::open_flags::create | seastar::open_flags::truncate));
    auto written = co_await seastar::coroutine::as_future([&] () -> seastar::future<> {
        co_await out.write(bytes.data(), bytes.size());
        co_await out.flush();
    }());
    auto closed = co_await seastar::coroutine::as_future(out.close());
    if (written.failed()) {
        // The error of the write is the cause, so the function reports it and drops the error of the
        // close.
        closed.ignore_ready_future();
    }
    co_await std::move(written);
    co_await std::move(closed);

    co_await seastar::rename_file(tmp_path, path.string());
    co_await seastar::sync_directory(path.parent_path().string());
}

}
