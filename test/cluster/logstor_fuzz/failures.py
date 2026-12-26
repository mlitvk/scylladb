#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The injected failures of the logstor fuzz test, and the loop that injects them.

A failure is an error injection point of Scylla, which the loop enables on
one node for a while.  The kinds of failure:

  * ``delay``: a point of ``replica/logstor/injected_delay.hh`` that waits
    ``delay_ms`` (see docs/dev/logstor.md).  It changes the order of the steps
    that run at the same time, so it finds races;
  * ``error``: a point that throws, so a write, a compaction or a separator
    flush fails on that node;
  * ``pause``: a ``wait_for_message`` point.  The loop disables it before its
    60 s timeout, which releases the waiters;
  * ``fatal``: a point that can make the node stop serving (the disk error
    handler isolates it, or the node aborts).  The loop restarts the node at
    the end.

A failure keeps the invariant of the operations (see ``operations``): a fatal
failure takes the node lock, as a node operation does, so that at most one
node is down at a time.  The other failures take the node lock only to pick a
running node, and they do not lose an acknowledged write on a quorum: a
failed write on one replica is not acknowledged by it.

Each failure runs inside the disruption window ``failure`` (or ``node`` for a
fatal one), and the exception policy accepts the timeouts and the write
failures of the window.  The injections exist in debug and dev builds only.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Callable, Optional, Sequence

from test.cluster.logstor_fuzz.operations import (FAILURE_WINDOW, NODE_WINDOW, FuzzContext, NoRunningNode,
                                                  start_node)
from test.cluster.logstor_fuzz.results import FuzzFailure, HangError
from test.pylib.internal_types import ServerInfo

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Failure:
    name: str
    # The error injection point.
    injection: str
    kind: str
    weight: float
    # The time that the point stays enabled, in seconds.
    duration: tuple[float, float] = (5.0, 20.0)
    # The parameters of the injection, from a random stream.
    params: Callable[[random.Random], dict] = lambda rng: {}
    one_shot: bool = False

    @property
    def window(self) -> str:
        return NODE_WINDOW if self.kind == "fatal" else FAILURE_WINDOW


def _delay(low_ms: int, high_ms: int) -> Callable[[random.Random], dict]:
    return lambda rng: {"delay_ms": rng.randint(low_ms, high_ms)}


FAILURES: dict[str, Failure] = {f.name: f for f in (
    # Delays.  A delay on the write path slows the writes of the node, so it is short.
    Failure("delay_segment_write", "logstor_delay_segment_write", "delay", 3, params=_delay(5, 200)),
    Failure("delay_index_insert", "logstor_delay_index_insert", "delay", 3, params=_delay(5, 200)),
    Failure("delay_segment_read", "logstor_delay_segment_read", "delay", 3, params=_delay(5, 200)),
    Failure("delay_separator_flush", "logstor_delay_separator_flush", "delay", 3, params=_delay(50, 2000)),
    Failure("delay_compaction", "logstor_delay_compaction", "delay", 3, params=_delay(50, 2000)),
    Failure("delay_stream_snapshot", "logstor_delay_stream_snapshot", "delay", 2, params=_delay(500, 5000)),
    Failure("delay_stream_adopt", "logstor_delay_stream_adopt", "delay", 2, params=_delay(500, 5000)),
    # Errors.  A failed segment write retires its segment and fails the writes of its buffer on
    # this replica; the other replicas still make a quorum.
    Failure("fail_compaction_index_update", "logstor_compaction_fail_index_update", "error", 2, one_shot=True),
    Failure("fail_compaction_after_rewrite", "logstor_compaction_fail_after_rewrite", "error", 2, one_shot=True),
    Failure("fail_separator_flush", "fail_flush_separator_buffer", "error", 2, one_shot=True),
    # Pauses.  The point waits for a message for at most 60 s; the loop disables it before.
    # The paused compaction frees no segment, and a write that waits for a free
    # segment fails after 10 s (SCYLLADB-7113), so a pause ends after at most 8 s.
    Failure("pause_before_compaction_free", "logstor_compaction_wait_before_remove_segments", "pause", 2,
            duration=(2.0, 8.0)),
    # The writes of the node wait for the paused separator, and the space level of
    # their shard counts them in the meantime.  At the load of the profiles, a
    # shard reaches the critical level after about 20 s of a pause and rejects
    # writes (Dec 11 2026), so a pause ends after at most 10 s.
    Failure("pause_separator_buffer_allocated", "logstor_separator_buffer_allocated", "pause", 2,
            duration=(2.0, 10.0)),
    # Fatal.  The disk error handler isolates the node.
    Failure("segment_write_io_error", "logstor_segment_write_io_error", "fatal", 1, one_shot=True,
            duration=(2.0, 10.0)),
    # Each segment write of the node fails, and so does the write of a separator
    # flush, at which the separator aborts the node on purpose (see
    # ALLOWED_CRASH_PATTERNS).  So the loop restarts the node at the end, which
    # also checks that the recovery separates the records again.
    Failure("fail_segment_write", "logstor_fail_segment_write", "fatal", 2, duration=(1.0, 5.0)),
)}

# The node log lines that the failures cause and that the teardown scan must accept.
ALLOWED_LOG_PATTERNS = (
    r"by injection",
    r"Shutting down communications due to I/O errors",
    r"Disk error",
    r"storage_io_error",
)

# The node log lines of a crash that a failure causes on purpose.  The teardown
# scan accepts the core and the backtrace of a node whose log has such a line.
ALLOWED_CRASH_PATTERNS = (
    r"Separator .* failed: .*segment write failed by injection.*Aborting",
)


@dataclass(frozen=True)
class ScheduledFailure:
    index: int
    name: str
    pause_s: float


def make_failure_schedule(seed: int, names: Sequence[str], duration_s: float,
                          interval: tuple[float, float]) -> list[ScheduledFailure]:
    """Returns the failures of a run, with a pause before each one, as make_schedule() of nemesis does."""
    if not names:
        return []
    rng = random.Random(f"{seed}/failures/schedule")
    weights = [FAILURES[n].weight for n in names]
    schedule = []
    total = 0.0
    while True:
        pause = rng.uniform(*interval)
        total += pause
        if total >= duration_s:
            return schedule
        schedule.append(ScheduledFailure(len(schedule), rng.choices(names, weights)[0], round(pause, 3)))


def enabled_failures(ctx: FuzzContext) -> list[str]:
    """Returns the failures of the profile that no known issue disables."""
    names = []
    for name in ctx.profile.nemesis.failures:
        if name not in FAILURES:
            raise ValueError(f"unknown failure {name!r}; the failures are {sorted(FAILURES)}")
        if ctx.known.enabled(f"failure:{name}"):
            names.append(name)
    return names


async def _disable(ctx: FuzzContext, ip: str, injection: str) -> None:
    # The node can be gone (a decommission) or restarted (the injection is gone with it).
    try:
        await ctx.manager.api.disable_injection(ip, injection)
    except Exception as e:
        logger.info("Cannot disable %s on %s: %s", injection, ip, e)


async def start_failure(ctx: FuzzContext, failure: Failure, rng: random.Random, events) -> tuple[ServerInfo, float]:
    """Enables ``failure`` on a random running node, and returns the node and the time that the failure lasts.

    Raises NoRunningNode when no node runs.
    The caller must hold the node lock, so that no node operation stops the node meanwhile.
    """
    server = rng.choice(await ctx.servers())
    params = failure.params(rng)
    duration = rng.uniform(*failure.duration)
    if failure.kind == "fatal":
        # end_failure() settles the node again after its restart.
        ctx.unsettled.add(server.server_id)
    events.add("failure_start", failure=failure.name, node=server.ip_addr, params=params,
               duration_s=round(duration, 1))
    await ctx.manager.api.enable_injection(server.ip_addr, failure.injection, failure.one_shot, params)
    return server, duration


async def end_failure(ctx: FuzzContext, failure: Failure, server: ServerInfo, duration: float) -> None:
    """Waits ``duration``, then disables ``failure`` on ``server``, or restarts it after a fatal failure."""
    try:
        await asyncio.sleep(duration)
    finally:
        await _disable(ctx, server.ip_addr, failure.injection)
    if failure.kind == "fatal":
        # The node may have isolated itself; a kill and a start bring it back in any case.
        await ctx.manager.server_stop(server.server_id, convict=False)
        await start_node(ctx.manager, server, ctx.limits.node_start_s)
        await ctx.wait_healthy()
        ctx.unsettled.discard(server.server_id)


async def failure_task(ctx: FuzzContext, schedule: Sequence[ScheduledFailure], stop: asyncio.Event,
                       events) -> None:
    from test.cluster.logstor_fuzz.nemesis import _wait_or_stop, diagnostics

    for item in schedule:
        if await _wait_or_stop(stop, item.pause_s):
            return
        failure = FAILURES[item.name]
        rng = random.Random(f"{ctx.profile.seed}/failures/{item.index}")
        start = time.monotonic()
        # A node operation holds the node lock while its node is down.  A fatal
        # failure holds the lock to its end, as a node operation does.  Another
        # failure holds the lock only while it picks its node and enables the
        # point, so that it never picks a node that a node operation stopped.
        start_s = ctx.limits.op_s("quick")
        # The longest time that the point stays enabled, and then a quick request
        # (disable) or a restart of the node.
        end_s = failure.duration[1] + ctx.limits.op_s("node" if failure.kind == "fatal" else "quick")
        await ctx.node_lock.acquire()
        locked = True
        try:
            async with ctx.window(failure.window, f"failure:{failure.name}") as forget_activity:
                step, timeout = "start", start_s
                try:
                    try:
                        server, duration = await asyncio.wait_for(start_failure(ctx, failure, rng, events), start_s)
                    except NoRunningNode as e:
                        # The failure enabled nothing, so a failed request does not name it.
                        forget_activity()
                        events.add("failure_skip", index=item.index, failure=failure.name, reason=str(e))
                        continue
                    if failure.kind != "fatal":
                        ctx.node_lock.release()
                        locked = False
                    step, timeout = "finish", end_s
                    await asyncio.wait_for(end_failure(ctx, failure, server, duration), end_s)
                except asyncio.TimeoutError:
                    reason = f"failure {item.index} {failure.name} did not {step} in {timeout:.0f}s"
                    raise HangError(reason + await diagnostics(ctx, events, reason)) from None
                except HangError as e:
                    await diagnostics(ctx, events, f"failure {item.index} {failure.name}: {e.message}")
                    raise
                except Exception as e:
                    events.add("failure_error", index=item.index, failure=failure.name, error=repr(e))
                    stop.set()
                    raise FuzzFailure("op_error", f"failure {failure.name}: {type(e).__name__}: {e}") from e
        finally:
            if locked:
                ctx.node_lock.release()
        events.add("failure_end", index=item.index, failure=failure.name,
                   duration_s=round(time.monotonic() - start, 1))
