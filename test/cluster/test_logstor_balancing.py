#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

# Tests for the sizes the tablet balancer sees for logstor tables. A logstor tablet reports the live
# record bytes of the segments its group owns, and not the space of those segments: the dead records
# stay in the segments until compaction reclaims them, so the space follows the churn of the shard,
# not the data of the tablet.

import asyncio
import logging
import struct
import time
from collections import defaultdict

import pytest
from cassandra import ConsistencyLevel
from cassandra.murmur3 import murmur3

from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas, get_tablet_count, get_tablet_replica
from test.pylib.util import wait_for
from test.cluster.util import get_topology_coordinator, new_test_keyspace

logger = logging.getLogger(__name__)

segment_size = 128 * 1024

cmdline = ['--logger-log-level', 'load_balancer=debug', '--logger-log-level', 'logstor=debug',
           '--logger-log-level', 'raft_topology=debug', '--smp', '1']
cfg = {
    'tablet_load_stats_refresh_interval_in_seconds': 1,
    # The default clamps every tablet of a test to 51 MiB, so they would all look the same size.
    'minimal_tablet_size_for_balancing': 1024,
    'enable_keyspace_column_family_metrics': True,
}


async def get_metric(manager: ScyllaClusterManager, server, name: str, labels: dict | None = None) -> int:
    metrics = await manager.metrics.query(server.ip_addr)
    return int(metrics.get(name, labels or {}) or 0)


async def owned_live_bytes(manager: ScyllaClusterManager, servers) -> list[int]:
    """The live record bytes of the segments the groups of each node own, as the engine counts them.
    Compaction frees the old records of a segment before the group takes the new segment, so read
    again until all the live records of each node are in segments its groups own."""
    async def settled() -> list[int] | None:
        owned = [await get_metric(manager, s, 'scylla_logstor_sm_owned_segments_live_record_bytes') for s in servers]
        live = [await get_metric(manager, s, 'scylla_logstor_sm_live_record_bytes') for s in servers]
        logger.info(f"owned live record bytes: {owned}, live record bytes: {live}")
        if owned == live:
            return owned
    return await wait_for(settled, time.time() + 60)


async def segments_in_use(manager: ScyllaClusterManager, server) -> int:
    return await get_metric(manager, server, 'scylla_logstor_sm_segments_in_use')


def token_of(pk: int) -> int:
    return murmur3(struct.pack('>i', pk))


async def keys_by_tablet(manager: ScyllaClusterManager, server, ks: str, table: str, keys_per_tablet: int):
    """Returns the tablets of the table as (last_token, host) pairs, each with keys_per_tablet integer
    keys whose token the tablet owns"""
    tablets = await get_all_tablet_replicas(manager, server, ks, table)
    last_tokens = sorted(t.last_token for t in tablets)
    keys = defaultdict(list)
    pk = 0
    while any(len(keys[t]) < keys_per_tablet for t in last_tokens):
        token = token_of(pk)
        tablet_last_token = next(t for t in last_tokens if t >= token)
        if len(keys[tablet_last_token]) < keys_per_tablet:
            keys[tablet_last_token].append(pk)
        pk += 1
    return [(t.last_token, t.replicas[0][0], keys[t.last_token]) for t in tablets]


async def write(cql, ks: str, keys: list[int], value: str, consistency_level: int | None = None):
    insert = cql.prepare(f"INSERT INTO {ks}.test (pk, v) VALUES (?, ?)")
    insert.consistency_level = consistency_level
    await asyncio.gather(*[cql.run_async(insert, [pk, value]) for pk in keys])


async def flush_and_refresh(manager: ScyllaClusterManager, servers):
    """Moves the records of all the nodes into the segments of their groups, which is where a tablet
    size counts them, and waits for the coordinator to read the load stats after that"""
    for s in servers:
        await manager.api.flush_all_keyspaces(s.ip_addr)
    coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
    log = await manager.server_open_log(coordinator.server_id)
    mark = await log.mark()
    # The refreshes run one at a time. The first one logged after the mark may have read the sizes
    # during a flush; the second one started after the first ended, so after all the flushes.
    for _ in range(2):
        mark, _ = await log.wait_for('Refreshed table load stats for all DC', from_mark=mark, timeout=60)


async def placement(manager: ScyllaClusterManager, server, ks: str):
    return sorted((t.last_token, t.replicas) for t in await get_all_tablet_replicas(manager, server, ks, 'test'))


# The topology coordinator logs this line when it rolls a migration back.
rollback_log = 'Will set tablet .* stage to cleanup_target'


def refusal_reason(host, shard: int) -> str:
    """Returns the reason that the topology coordinator gives when it rolls back a migration into
    a shard that refuses logstor tablets"""
    return f'logstor refuses tablets on {host} shard {shard}'


async def set_migration_level(manager: ScyllaClusterManager, servers, level: float, shards: int = 1, resource: str = 'disk'):
    """Changes the tablet migration level of `resource`, which is 'disk' or 'memory', on the running
    nodes, which have `shards` shards each, and waits until each shard uses the new level. The new
    level must differ from the level in effect.
    A node applies the change some time after the statement, and a stream that starts before that
    meets the old level."""
    option = f'logstor_tablet_migration_{resource}_utilization_level'
    cql = manager.get_cql()
    for s in servers:
        log = await manager.server_open_log(s.server_id)
        mark = await log.mark()
        await cql.run_async(f"ALTER NODE {await manager.get_host_id(s.server_id)} WITH {option} = {level}")
        async def level_in_use() -> bool | None:
            updates = await log.grep(f'Updating the tablet migration {resource} utilization level to', from_mark=mark)
            return True if len(updates) == shards else None
        await wait_for(level_in_use, time.time() + 60)


async def test_tablet_split_trigger_by_size(manager: ScyllaClusterManager):
    """
    Test that a logstor table automatically splits and merges tablets as the size of its data
    crosses the thresholds set by --target-tablet-size-in-bytes.

    The size of a logstor tablet is the live record bytes of its segments. A tablet splits above
    twice the target, 600KB: writing 7 keys with ~100KB values gives ~700KB of live records, which
    triggers an automatic split. After the split, all data must remain readable.

    A tablet merges below half the target, 150KB: deleting 6 of the keys replaces their values with
    small tombstones, which leaves ~100KB of live records, so the tablets merge back. The segments
    of the deleted values stay in place until compaction reclaims them, so the merge shows that the
    size follows the live records and not the space of the segments.
    """
    cmdline = [
        '--logger-log-level', 'logstor=debug',
        '--logger-log-level', 'load_balancer=debug',
        '--target-tablet-size-in-bytes', '300000',
        '--smp=1',
    ]
    cfg = {
        'tablet_load_stats_refresh_interval_in_seconds': 1,
    }
    servers = [await manager.server_add(cmdline=cmdline, config=cfg)]
    cql = manager.get_cql()

    s0_log = await manager.server_open_log(servers[0].server_id)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 1}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction can free the segments of the deleted values, and the test checks that
        # the merge comes from the live records alone, so it is off.
        await manager.api.disable_autocompaction(servers[0].ip_addr, ks, "test")

        assert await get_tablet_count(manager, servers[0], ks, 'test') == 1

        s0_mark = await s0_log.mark()

        # Write 7 keys with ~100KB values, ~700KB of live records.
        # This exceeds twice the 300KB target and should trigger a split.
        key_count = 7
        value = 'x' * (100 * 1024)
        for i in range(key_count):
            await cql.run_async(f"INSERT INTO {ks}.test (pk, v) VALUES ({i}, '{value}')")

        # Flush to assign segments to compaction groups so their size is
        # visible to tablet load stats.
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")

        await s0_log.wait_for('Detected tablet split for table', from_mark=s0_mark, timeout=60)

        # Verify all data is accessible after the split
        for i in range(key_count):
            rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk = {i}")
            assert len(rows) == 1, f"Key {i} not found after tablet split"
            assert rows[0].v == value, f"Wrong value for key {i} after tablet split"

        # Delete all keys but one, which leaves ~100KB of live records, below half the target, so the
        # two tablets merge back into one.
        s0_mark = await s0_log.mark()
        for i in range(1, key_count):
            await cql.run_async(f"DELETE FROM {ks}.test WHERE pk = {i}")
        await manager.api.keyspace_flush(servers[0].ip_addr, ks, "test")
        await s0_log.wait_for('Detected tablet merge for table', from_mark=s0_mark, timeout=60)
        assert await get_tablet_count(manager, servers[0], ks, 'test') == 1

        # The merge came from the live records alone: no segment was compacted.
        metrics = await manager.metrics.query(servers[0].ip_addr)
        assert (metrics.get("scylla_logstor_sm_compaction_segments_in") or 0) == 0

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert [(r.pk, r.v) for r in rows] == [(0, value)]


async def test_balance_by_live_bytes(manager: ScyllaClusterManager):
    """
    Two nodes hold the same number of tablets, and churn fills half or more of the segments of both
    pools, but one node holds three times the live data of the other. A third node joins, and the
    balancer must spread the live data over the three nodes. If the balancer saw the occupied segments
    instead, the two first nodes would look almost the same and it would move tablets mostly by count,
    which leaves the most loaded node with at least twice the live data of the least loaded one.
    """
    value_size = 60 * 1024
    value = 'x' * value_size
    heavy_keys_per_tablet = 12
    light_keys_per_tablet = 4
    # The capacity of a node is its free space plus its pool, not the raw disk.
    balancing_cfg = cfg | {'force_effective_capacity_to_raw_disk_capacity': False}

    servers = await manager.servers_add(2, cmdline=cmdline, config=balancing_cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 8}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction can free the overwritten segments as fast as the churn fills them, so
        # it is off.
        for s in servers:
            await manager.api.disable_autocompaction(s.ip_addr, ks, "test")

        heavy_host = await manager.get_host_id(servers[0].server_id)
        tablets = await keys_by_tablet(manager, servers[0], ks, 'test', heavy_keys_per_tablet)
        assert sum(1 for _, host, _ in tablets if host == heavy_host) == 4, f"expected 4 tablets on each node, got {tablets}"
        keys_on = defaultdict(list)
        for _, host, keys in tablets:
            keys_on[host] += keys if host == heavy_host else keys[:light_keys_per_tablet]
        all_keys = [pk for keys in keys_on.values() for pk in keys]

        await write(cql, ks, all_keys, value)

        # Overwrite the data until most of the segments of both pools are in use, while their live data
        # is not the same: the heavy node holds about 24 segments of live records and the light node
        # about 8, out of 64. Automatic compaction is off, so a node whose pool is full blocks its
        # writes, and a flush on that node waits for a segment that nothing frees. With the
        # compaction reserve of 16 segments, the pool is full at 48 segments in use.
        #
        # The heavy node fills about three times as fast as the light node, so each round overwrites
        # only the keys of the nodes that are not full enough yet. An overwrite of all the keys of the
        # heavy node takes about 25 segments and can fill its pool, so each round overwrites at most
        # `keys_per_round` keys of each node. Such a round takes about 7 segments, so the last round
        # of a node ends below 40 and leaves room for the flush that follows.
        keys_per_round = 12
        keys_of_server = [keys_on[await manager.get_host_id(s.server_id)] for s in servers]
        async def pools_full() -> bool:
            in_use = [await segments_in_use(manager, s) for s in servers]
            logger.info(f"segments in use: {in_use}")
            if all(n >= 32 for n in in_use):
                return True
            await write(cql, ks, [pk for n, keys in zip(in_use, keys_of_server) if n < 32 for pk in keys[:keys_per_round]], value)
        await wait_for(pools_full, time.time() + 120)

        await flush_and_refresh(manager, servers)
        live_before = await owned_live_bytes(manager, servers)
        logger.info(f"live bytes before balancing: {live_before}")

        servers.append(await manager.server_add(cmdline=cmdline, config=balancing_cfg, property_file={'dc': 'dc1', 'rack': 'r1'}))
        await manager.api.disable_autocompaction(servers[-1].ip_addr, ks, "test")
        await flush_and_refresh(manager, servers)
        await manager.enable_tablet_balancing()
        await manager.api.quiesce_topology(servers[0].ip_addr)
        await asyncio.gather(*[read_barrier(manager.api, s.ip_addr) for s in servers])

        live_after = await owned_live_bytes(manager, servers)
        logger.info(f"live bytes after balancing: {live_after}")
        assert sum(live_after) == sum(live_before), f"expected the live data to be unchanged by the moves, {live_before} -> {live_after}"
        assert min(live_after) > 0 and max(live_after) / min(live_after) < 2, f"expected the live data to be spread over the nodes, got {live_after}"

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert sorted(r.pk for r in rows) == sorted(all_keys)
        assert all(r.v == value for r in rows)


async def test_churn_does_not_move_tablets(manager: ScyllaClusterManager):
    """
    The tablets of two nodes hold the same data and are balanced. The keys of one tablet are then
    overwritten many times, which adds dead records to the segments its group owns, but leaves its
    live data the same. The balancer must not move any tablet: the churn says nothing about the data
    of the tablet.
    """
    value = 'x' * (30 * 1024)
    keys_per_tablet = 4

    servers = await manager.servers_add(2, cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 8}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        tablets = await keys_by_tablet(manager, servers[0], ks, 'test', keys_per_tablet)
        await write(cql, ks, [pk for _, _, keys in tablets for pk in keys], value)
        await flush_and_refresh(manager, servers)

        await manager.enable_tablet_balancing()
        await manager.api.quiesce_topology(servers[0].ip_addr)
        before = await placement(manager, servers[0], ks)

        # Balancing is off during the churn: until the separator moves an overwrite into the segments
        # of its group, the tablet does not count it, so the sizes the balancer sees lag behind.
        await manager.disable_tablet_balancing()
        churned_keys = tablets[0][2]
        for _ in range(40):
            await write(cql, ks, churned_keys, value)
        await flush_and_refresh(manager, servers)

        await manager.enable_tablet_balancing()
        await manager.api.quiesce_topology(servers[0].ip_addr)
        after = await placement(manager, servers[0], ks)
        assert after == before, f"expected no tablet to move after the churn, placement {before} -> {after}"


async def test_tablet_sizes_reach_coordinator(manager: ScyllaClusterManager):
    """
    The tablet sizes the coordinator reads are the live record bytes of the table: overwrites and
    compaction change the space the table takes, but not its size. The capacity of the node covers
    the logstor files, of which the tablet sizes are only the live part. On a development disk the
    free space alone is much larger than the files, so the capacity check cannot tell the files
    were added.
    """
    key_count = 20
    value = 'x' * 2000

    servers = await manager.servers_add(1, cmdline=cmdline, config=cfg | {'force_effective_capacity_to_raw_disk_capacity': False})
    server = servers[0]
    cql = manager.get_cql()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        # Automatic compaction can free the overwritten segments before the test checks that the space
        # grew, so it is off. The test runs compaction through the API.
        await manager.api.disable_autocompaction(servers[0].ip_addr, ks, "test")
        table_id = await manager.get_table_id(ks, 'test')
        labels = {'ks': ks, 'cf': 'test'}

        async def tablet_sizes() -> int:
            rows = await cql.run_async(f"SELECT * FROM system.tablet_sizes WHERE table_id = {table_id}")
            assert all(not r.missing_replicas for r in rows), f"expected every tablet to report its size, got {rows}"
            return sum(size for r in rows for size in r.replicas.values())

        await write(cql, ks, list(range(key_count)), value)
        await flush_and_refresh(manager, servers)

        size = await tablet_sizes()
        live_record_bytes = await get_metric(manager, server, 'scylla_column_family_logstor_live_record_bytes', labels)
        live_disk_space = await get_metric(manager, server, 'scylla_column_family_live_disk_space', labels)
        logger.info(f"after writes: tablet sizes={size} live_record_bytes={live_record_bytes} live_disk_space={live_disk_space}")
        assert size == live_record_bytes, f"expected the tablet sizes to be the live record bytes {live_record_bytes}, got {size}"
        assert size < live_disk_space

        for _ in range(3):
            await write(cql, ks, list(range(key_count)), value)
        await flush_and_refresh(manager, servers)
        assert await tablet_sizes() == size
        live_disk_space_after_overwrites = await get_metric(manager, server, 'scylla_column_family_live_disk_space', labels)
        assert live_disk_space_after_overwrites > live_disk_space

        async def compacted() -> bool:
            if await get_metric(manager, server, 'scylla_column_family_live_disk_space', labels) < live_disk_space_after_overwrites:
                return True
            await manager.api.logstor_compaction(server.ip_addr)
        await wait_for(compacted, time.time() + 60)

        # Compaction can still run. It frees the old records of a segment before the group takes the
        # new segment, and a refresh between the two reads less than the size, so refresh again.
        async def size_unchanged() -> bool | None:
            await flush_and_refresh(manager, servers)
            if await tablet_sizes() == size:
                return True
        await wait_for(size_unchanged, time.time() + 60)

        host_id = await manager.get_host_id(server.server_id)
        rows = await cql.run_async(f"SELECT * FROM system.load_per_node WHERE node = {host_id}")
        assert len(rows) == 1
        load = rows[0]
        disk_usage = await get_metric(manager, server, 'scylla_logstor_sm_disk_usage')
        logger.info(f"load_per_node: effective_capacity={load.effective_capacity} storage_load={load.storage_load} "
                    f"storage_utilization={load.storage_utilization} logstor disk_usage={disk_usage}")
        assert load.effective_capacity >= disk_usage
        assert load.storage_load == size
        assert 0 <= load.storage_utilization < 1


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_pool_critical_rolls_back_migration(manager: ScyllaClusterManager):
    """
    The live records of a node take more of its usable logstor capacity than
    logstor_tablet_migration_disk_utilization_level. A logstor tablet moved into it must be refused, and
    the topology coordinator must roll the migration back rather than retry it, because the node
    reports the shard as critical. The coordinator must not roll back the migration of an
    sstable tablet into the same node when its streaming stage fails once, because the pool of a
    shard says nothing about the disk. Once the level is raised, the logstor move succeeds.
    """
    value = 'x' * (60 * 1024)
    # 25 keys of 60KB in each of the two tablets of the target node take about 3MB of its 6MB
    # usable capacity, above the level of 0.25. The tablet to move holds a few keys, so it has records to
    # stream: a tablet with no live record streams nothing, and nothing would be refused.
    keys_per_tablet = 25
    keys_to_move = 4
    stream_cmdline = cmdline + ['--logger-log-level', 'stream_blob=debug']

    servers = await manager.servers_add(2, cmdline=stream_cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()
    await set_migration_level(manager, servers, 0.25)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")
        await cql.run_async(f"CREATE TABLE {ks}.sst (pk int PRIMARY KEY, v text)")

        source_host = await manager.get_host_id(servers[0].server_id)
        target_host = await manager.get_host_id(servers[1].server_id)
        tablets = await keys_by_tablet(manager, servers[0], ks, 'test', keys_per_tablet)
        assert sorted(host for _, host, _ in tablets) == sorted([source_host] * 2 + [target_host] * 2), f"expected 2 tablets on each node, got {tablets}"
        moved_token, _, moved_keys = next(t for t in tablets if t[1] == source_host)
        moved_keys = moved_keys[:keys_to_move]
        await write(cql, ks, [pk for _, host, keys in tablets if host == target_host for pk in keys] + moved_keys, value)
        await flush_and_refresh(manager, servers)

        target_log = await manager.server_open_log(servers[1].server_id)
        target_mark = await target_log.mark()
        coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        coordinator_mark = await coordinator_log.mark()

        try:
            await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', source_host, 0, target_host, 0, moved_token)
        except Exception as e:
            logger.info(f"move_tablet failed: {e}")
        await target_log.wait_for('rejected streamed logstor records', from_mark=target_mark, timeout=60)
        await coordinator_log.wait_for(f'{rollback_log}: .*{refusal_reason(target_host, 0)}', from_mark=coordinator_mark, timeout=60)
        await manager.api.quiesce_topology(servers[0].ip_addr)
        assert await get_tablet_replica(manager, servers[0], ks, 'test', moved_token) == (source_host, 0)

        # The injection makes the coordinator handle the streaming stage of the next migration one
        # time as if the stream failed, before the stream starts. The coordinator rolls back at this
        # point only when the target does not take the tablet, so here it must start the stream.
        sst_token = next(t for t in await get_all_tablet_replicas(manager, servers[0], ks, 'sst') if t.replicas[0][0] == source_host).last_token
        coordinator_mark = await coordinator_log.mark()
        await manager.api.enable_injection(coordinator.ip_addr, 'stream_tablet_fail', one_shot=True)
        await manager.api.move_tablet(servers[0].ip_addr, ks, 'sst', source_host, 0, target_host, 0, sst_token)
        assert await get_tablet_replica(manager, servers[0], ks, 'sst', sst_token) == (target_host, 0)
        rollbacks = await coordinator_log.grep(rollback_log, from_mark=coordinator_mark)
        assert rollbacks == [], f"the sstable migration was rolled back: {[line for line, _ in rollbacks]}"

        await set_migration_level(manager, servers, 0.85)
        await flush_and_refresh(manager, servers)
        await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', source_host, 0, target_host, 0, moved_token)
        assert await get_tablet_replica(manager, servers[0], ks, 'test', moved_token) == (target_host, 0)

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk IN ({', '.join(map(str, moved_keys))})")
        assert sorted(r.pk for r in rows) == sorted(moved_keys)
        assert all(r.v == value for r in rows)


async def test_migration_memory_level_rolls_back_migration(manager: ScyllaClusterManager):
    """
    The logstor memory of a node is under logstor_tablet_migration_memory_utilization_level, and the
    index entries of one tablet take it above the level. The node must refuse the stream of that
    tablet when its memory passes the level, which is during the stream, and the topology
    coordinator must roll the migration back rather than retry it, because the node reports that the
    shard refuses tablets. The cleanup of the refused tablet must free the memory again. Once the
    level is raised, the move succeeds.
    """
    key_count = 20000
    memory_metric = 'scylla_memory_logstor_bytes'

    servers = await manager.servers_add(2, cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    source, target = servers
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 2}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        source_host = await manager.get_host_id(source.server_id)
        target_host = await manager.get_host_id(target.server_id)
        tablets = await keys_by_tablet(manager, source, ks, 'test', key_count)
        assert sorted(host for _, host, _ in tablets) == sorted([source_host, target_host]), f"expected 1 tablet on each node, got {tablets}"
        moved_token, _, moved_keys = next(t for t in tablets if t[1] == source_host)

        async def move(from_host, to_host):
            await manager.api.move_tablet(source.ip_addr, ks, 'test', from_host, 0, to_host, 0, moved_token)

        # The first stream into a node makes the node allocate the buffers of its sinks, which count
        # in the logstor memory. The tablet moves to the target and back with a few keys, so that
        # the memory that the test reads below already has these buffers on both nodes.
        await write(cql, ks, moved_keys[:4], 'v')
        await move(source_host, target_host)
        await move(target_host, source_host)
        assert await get_tablet_replica(manager, source, ks, 'test', moved_token) == (source_host, 0)

        # The memory that the keys of the tablet take on the source is close to the memory that they
        # take on the target, so the test needs no size of an index entry.
        source_memory = await get_metric(manager, source, memory_metric)
        await write(cql, ks, moved_keys, 'v')
        await flush_and_refresh(manager, servers)
        tablet_memory = await get_metric(manager, source, memory_metric) - source_memory
        target_memory = await get_metric(manager, target, memory_metric)
        shard_memory = await get_metric(manager, target, 'scylla_memory_total_memory')
        # The target passes this limit after about half of the keys of the tablet.
        limit = target_memory + tablet_memory // 2
        logger.info(f"tablet memory {tablet_memory}, target memory {target_memory}, shard memory {shard_memory}, limit {limit}")
        assert tablet_memory > 1024 * 1024, f"the keys of the tablet take only {tablet_memory} bytes of memory"
        await set_migration_level(manager, [target], limit / shard_memory, resource='memory')

        target_log = await manager.server_open_log(target.server_id)
        target_mark = await target_log.mark()
        coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        coordinator_mark = await coordinator_log.mark()

        try:
            await move(source_host, target_host)
        except Exception as e:
            logger.info(f"move_tablet failed: {e}")
        await target_log.wait_for('rejected streamed logstor records: logstor memory at', from_mark=target_mark, timeout=60)
        await coordinator_log.wait_for(f'{rollback_log}: .*{refusal_reason(target_host, 0)}', from_mark=coordinator_mark, timeout=60)
        await manager.api.quiesce_topology(source.ip_addr)
        assert await get_tablet_replica(manager, source, ks, 'test', moved_token) == (source_host, 0)
        assert await get_metric(manager, target, 'scylla_logstor_sm_streams_refused') >= 1

        # The cleanup of the target erased the keys that the refused stream added, and measured the
        # memory again.
        async def memory_is_under_the_limit() -> bool | None:
            return True if await get_metric(manager, target, memory_metric) < limit else None
        await wait_for(memory_is_under_the_limit, time.time() + 60)

        await set_migration_level(manager, [target], 0.99, resource='memory')
        await move(source_host, target_host)
        assert await get_tablet_replica(manager, source, ks, 'test', moved_token) == (target_host, 0)

        rows = await cql.run_async(f"SELECT pk FROM {ks}.test")
        assert sorted(r.pk for r in rows) == sorted(moved_keys)


@pytest.mark.skip_mode(mode='release', reason='error injections are not supported in release mode')
async def test_pool_critical_of_another_shard_does_not_roll_back_migration(manager: ScyllaClusterManager):
    """
    The logstor pool of shard 0 of a node is critical, and shard 1 of the same node holds no
    records. The node reports only shard 0 as critical, so the topology coordinator must roll
    back a logstor migration into shard 0, and it must not roll back a logstor migration into
    shard 1 when its streaming stage fails once.
    """
    value = 'x' * (60 * 1024)
    # Each shard has a usable capacity of 6MB. 25 keys of 60KB in each of the two tablets of the
    # target node take about 3MB of shard 0, above the level of 0.25. The tablet to move holds a few
    # keys, so it has records to stream.
    keys_per_tablet = 25
    keys_to_move = 4
    # Both nodes have two shards, so that the tablets of the table are spread equally over the nodes.
    two_shard_cmdline = cmdline[:-2] + ['--smp', '2']
    assert cmdline[-2:] == ['--smp', '1']

    servers = await manager.servers_add(2, cmdline=two_shard_cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()
    await set_migration_level(manager, servers, 0.25, shards=2)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        source_host = await manager.get_host_id(servers[0].server_id)
        target_host = await manager.get_host_id(servers[1].server_id)
        tablets = await keys_by_tablet(manager, servers[0], ks, 'test', keys_per_tablet)
        assert sorted(host for _, host, _ in tablets) == sorted([source_host] * 2 + [target_host] * 2), f"expected 2 tablets on each node, got {tablets}"

        # Both tablets of the target node go to shard 0, while they hold no records.
        shard_of_tablet = {}
        for t in await get_all_tablet_replicas(manager, servers[0], ks, 'test'):
            host, shard = t.replicas[0]
            shard_of_tablet[t.last_token] = shard
            if host == target_host and shard != 0:
                await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', target_host, shard, target_host, 0, t.last_token)

        moved_token, _, moved_keys = next(t for t in tablets if t[1] == source_host)
        source_shard = shard_of_tablet[moved_token]
        moved_keys = moved_keys[:keys_to_move]
        await write(cql, ks, [pk for _, host, keys in tablets if host == target_host for pk in keys] + moved_keys, value)
        await flush_and_refresh(manager, servers)

        coordinator = await manager.find_server_by_host_id(servers, await get_topology_coordinator(manager))
        coordinator_log = await manager.server_open_log(coordinator.server_id)
        coordinator_mark = await coordinator_log.mark()

        # The roll-back with shard 0 in its reason shows that the coordinator has the report of the
        # node before the move into shard 1 starts.
        try:
            await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', source_host, source_shard, target_host, 0, moved_token)
        except Exception as e:
            logger.info(f"move_tablet failed: {e}")
        await coordinator_log.wait_for(f'{rollback_log}: .*{refusal_reason(target_host, 0)}', from_mark=coordinator_mark, timeout=60)
        await manager.api.quiesce_topology(servers[0].ip_addr)
        assert await get_tablet_replica(manager, servers[0], ks, 'test', moved_token) == (source_host, source_shard)

        # The injection makes the coordinator handle the streaming stage of the next migration one
        # time as if the stream failed, before the stream starts.
        coordinator_mark = await coordinator_log.mark()
        await manager.api.enable_injection(coordinator.ip_addr, 'stream_tablet_fail', one_shot=True)
        await manager.api.move_tablet(servers[0].ip_addr, ks, 'test', source_host, source_shard, target_host, 1, moved_token)
        assert await get_tablet_replica(manager, servers[0], ks, 'test', moved_token) == (target_host, 1)
        rollbacks = await coordinator_log.grep(rollback_log, from_mark=coordinator_mark)
        assert rollbacks == [], f"the migration into shard 1 was rolled back: {[line for line, _ in rollbacks]}"

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test WHERE pk IN ({', '.join(map(str, moved_keys))})")
        assert sorted(r.pk for r in rows) == sorted(moved_keys)
        assert all(r.v == value for r in rows)


async def test_decommission_fails_into_critical_pool(manager: ScyllaClusterManager):
    """
    The only node that can take the logstor tablets of a decommissioned node has a critical logstor
    pool. The shard refuses the streams, and the topology coordinator must roll the migrations back
    and fail the decommission with the reason, as it does for a node whose disk is full. The
    decommission must not wait for the pool. Once the level is raised, the decommission completes.
    """
    value = 'x' * (60 * 1024)
    # 25 keys of 60KB in each of the two tablets of the critical node take about 3MB of its 6MB usable
    # capacity, above the level of 0.25. Each tablet of the decommissioned node holds a few keys, so it
    # has records to stream: a tablet with no live record streams nothing, and nothing would be refused.
    critical_keys_per_tablet = 25
    leaving_keys_per_tablet = 4

    critical = await manager.server_add(cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    leaving = await manager.server_add(cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    servers = [critical, leaving]
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()
    await set_migration_level(manager, [critical], 0.25)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        critical_host = await manager.get_host_id(critical.server_id)
        leaving_host = await manager.get_host_id(leaving.server_id)
        tablets = await keys_by_tablet(manager, critical, ks, 'test', critical_keys_per_tablet)
        assert sorted(host for _, host, _ in tablets) == sorted([critical_host] * 2 + [leaving_host] * 2), f"expected 2 tablets on each node, got {tablets}"
        keys = [pk for _, host, tablet_keys in tablets for pk in (tablet_keys if host == critical_host else tablet_keys[:leaving_keys_per_tablet])]
        await write(cql, ks, keys, value)
        await flush_and_refresh(manager, servers)
        before = await placement(manager, critical, ks)

        await manager.decommission_node(leaving.server_id, expected_error=refusal_reason(critical_host, 0), timeout=120)
        await manager.api.quiesce_topology(critical.ip_addr)
        assert leaving.server_id in [s.server_id for s in await manager.running_servers()]
        assert await placement(manager, critical, ks) == before, "expected no logstor tablet to move into the critical node"

        await set_migration_level(manager, [critical], 0.85)
        await flush_and_refresh(manager, servers)
        await manager.decommission_node(leaving.server_id, timeout=120)
        assert all(replicas == [(critical_host, 0)] for _, replicas in await placement(manager, critical, ks))

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert sorted(r.pk for r in rows) == sorted(keys)
        assert all(r.v == value for r in rows)


async def test_removenode_fails_into_critical_pool(manager: ScyllaClusterManager):
    """
    The only node that can take the logstor replicas of a removed node has a critical logstor
    pool. The shard refuses the streams that rebuild the replicas, and the topology coordinator must
    roll the rebuilds back and fail the removenode with the reason. Once the level is raised, the
    removenode completes.
    """
    value = 'x' * (60 * 1024)
    # With a replication factor of 2 and two racks, each tablet has a replica on the node of rack r1
    # and a replica on one of the two nodes of rack r2. So the replicas of the removed node can be
    # rebuilt only on the other node of r2, which is the critical node.
    # 25 keys of 60KB in each of the two tablets of the critical node take about 3MB of its 6MB usable
    # capacity, above the level of 0.25. Each tablet of the removed node holds a few keys, so it has
    # records to stream.
    critical_keys_per_tablet = 25
    removed_keys_per_tablet = 4

    source = await manager.server_add(cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r1'})
    critical = await manager.server_add(cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r2'})
    removed = await manager.server_add(cmdline=cmdline, config=cfg, property_file={'dc': 'dc1', 'rack': 'r2'})
    live_servers = [source, critical]
    cql = manager.get_cql()
    await manager.disable_tablet_balancing()
    await set_migration_level(manager, [critical], 0.25)

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2} AND tablets = {'initial': 4}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.test (pk int PRIMARY KEY, v text) WITH storage_engine = 'logstor'")

        source_host = await manager.get_host_id(source.server_id)
        critical_host = await manager.get_host_id(critical.server_id)
        removed_host = await manager.get_host_id(removed.server_id)
        keys_of_tablet = {last_token: tablet_keys for last_token, _, tablet_keys in await keys_by_tablet(manager, source, ks, 'test', critical_keys_per_tablet)}
        r2_host_of_tablet = {t.last_token: next(host for host, _ in t.replicas if host != source_host)
                             for t in await get_all_tablet_replicas(manager, source, ks, 'test')}
        assert sorted(r2_host_of_tablet.values()) == sorted([critical_host] * 2 + [removed_host] * 2), f"expected 2 tablets on each node of r2, got {r2_host_of_tablet}"
        keys = [pk for last_token, host in r2_host_of_tablet.items()
                for pk in (keys_of_tablet[last_token] if host == critical_host else keys_of_tablet[last_token][:removed_keys_per_tablet])]
        await write(cql, ks, keys, value, ConsistencyLevel.ALL)
        await flush_and_refresh(manager, [source, critical, removed])
        before = await placement(manager, source, ks)

        await manager.server_stop_gracefully(removed.server_id)
        await manager.remove_node(source.server_id, removed.server_id, expected_error=refusal_reason(critical_host, 0), timeout=120)
        await manager.api.quiesce_topology(source.ip_addr)
        assert await placement(manager, source, ks) == before, "expected no replica to be rebuilt on the critical node"

        await set_migration_level(manager, [critical], 0.85)
        await flush_and_refresh(manager, live_servers)
        await manager.remove_node(source.server_id, removed.server_id, timeout=120)
        assert all(sorted(replicas) == sorted([(source_host, 0), (critical_host, 0)]) for _, replicas in await placement(manager, source, ks))

        rows = await cql.run_async(f"SELECT pk, v FROM {ks}.test")
        assert sorted(r.pk for r in rows) == sorted(keys)
        assert all(r.v == value for r in rows)
