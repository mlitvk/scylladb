#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Tests of the failure signatures, the gating cases and the gating classifier of the logstor fuzz test.

The gating procedure decides from these whether a failure is new, so a wrong
signature or a wrong match would blame a branch for a known failure, or the
other way around.
"""

import pytest

from test.cluster.logstor_fuzz import gating
from test.cluster.logstor_fuzz.gating import base_signatures, case_of, classify, gating_plan, junit_failures
from test.cluster.logstor_fuzz.known_issues import KnownIssue, KnownIssues
from test.cluster.logstor_fuzz.results import RunResult, node_log_failure, signature


def test_signature_drops_the_variable_parts():
    a = ("test_1794660417078_wvzhr.t0: read returned seq 1234, which is older than a write acknowledged "
         "before the read: key=7 read=[10..20] floor=1240 pruned_below=0 history=[write:1240:ok[1..2], write:1241:pending[3..?]]")
    b = ("test_1794660999999_abcde.t0: read returned seq 99, which is older than a write acknowledged "
         "before the read: key=512 read=[30..40] floor=100 pruned_below=8 history=[write:100:ok[5..6]]")
    assert signature("violation", a) == signature("violation", b)
    assert signature("violation", a) != signature("final_check", a)
    log_a = "ERROR 2026-11-14 13:47:48,072 [shard 0:main] logstor - write failed on 127.31.255.2: /a/b/ls_0-1-Data.db"
    log_b = "ERROR 2026-11-15 01:02:03,004 [shard 1:main] logstor - write failed on 127.31.255.9: /c/d/ls_1-7-Data.db"
    assert signature("node_log", log_a) == signature("node_log", log_b)


def test_signature_drops_a_time_limit():
    # The limits of a debug run are larger, and a failure must have one signature in both modes.
    dev = signature("hang", "operation 14 kill_restart_node did not finish in 120s")
    debug = signature("hang", "operation 3 kill_restart_node did not finish in 360s")
    assert dev == debug == "hang: operation <n> kill_restart_node did not finish in <n>s"
    assert signature("hang", "a delay of 250ms") == "hang: a delay of <n>ms"


def test_full_store_hang_needs_queued_writes():
    # The reason of a remove_node hang of the restack check of Dec 9 2026, with the note of the diagnostics.
    full = ("operation 4 remove_node did not finish in 240s; writes wait in the queue of 127.7.255.2 shard 1 "
            "(12237 queued writes, 16 free segments)")
    assert KnownIssues().match(signature("hang", full)).id == "logstor-full-store-hang"
    assert KnownIssues().match(signature("hang", "operation 4 remove_node did not finish in 240s")) is None


def test_client_error_starts_with_the_replica_reason():
    from cassandra import ReadTimeout, WriteFailure
    from test.cluster.logstor_fuzz.params import WorkloadParams
    from test.cluster.logstor_fuzz.test_logstor_fuzz import primary_failure
    from test.cluster.logstor_fuzz.workload import LogstorWorkload, UnacceptedError
    from test.cluster.strong_consistency.outcomes import FailureContext, strict
    from test.cluster.strong_consistency.register_workload import DisruptionWindow

    wl = LogstorWorkload(ks="ks", table_name="t0", name="t0", seed=5, params=WorkloadParams(keys=3),
                         exception_policy=strict)
    wl.activities = [DisruptionWindow("op:remove_node", 100, 200),
                     DisruptionWindow("failure:delay_compaction", 150, 400),
                     DisruptionWindow("failure:pause_separator_buffer_allocated", 300, 400)]

    def unaccepted(cause, t_call_ns, t_return_ns):
        # A read that no exception policy accepts, as in the Dec 11 2026 runs.
        ctx = FailureContext(workload=wl, op="read", client_id=4, key=4770, t_call_ns=t_call_ns,
                             t_return_ns=t_return_ns)
        with pytest.raises(UnacceptedError) as info:
            wl._classify(cause, ctx)
        return info.value

    def failure_of(cause, t_call_ns, t_return_ns):
        failure = primary_failure([unaccepted(cause, t_call_ns, t_return_ns)])
        return failure, KnownIssues().match(signature(failure.kind, failure.message))

    full = WriteFailure('Error from server: code=1500 [Replica(s) failed to execute write] message="Critical disk '
                        'utilization: rejected write mutation: logstor store at 90% of its space Failed replicas: '
                        '55d38c87-30fa-439d-b2e1-ae559688a482 (CRITICAL_DISK_UTILIZATION)."')
    failure, issue = failure_of(full, 120, 130)
    assert failure.message.startswith("WriteFailure CRITICAL_DISK_UTILIZATION during op:remove_node: "
                                      "read by client 4 for pk=4770")
    assert issue.id == "logstor-shard-overfill-in-node-ops"
    failure, issue = failure_of(full, 190, 210)
    assert failure.message.startswith("WriteFailure CRITICAL_DISK_UTILIZATION "
                                      "during failure:delay_compaction,op:remove_node: ")
    # An injected failure can also take a shard over the level, so this is not the known issue.
    assert issue is None
    # A request that overlapped a failure that holds the writes of a node, but no remove_node.
    failure, issue = failure_of(full, 350, 360)
    assert failure.message.startswith("WriteFailure CRITICAL_DISK_UTILIZATION "
                                      "during failure:delay_compaction,failure:pause_separator_buffer_allocated: ")
    assert issue is None
    failure, issue = failure_of(full, 500, 510)
    assert failure.message.startswith("WriteFailure CRITICAL_DISK_UTILIZATION: read by client 4")
    assert issue is None
    failure, issue = failure_of(ReadTimeout("timed out"), 120, 130)
    assert failure.message.startswith("ReadTimeout during op:remove_node: read by client 4")
    assert issue is None


def test_window_records_the_activity():
    import asyncio
    from test.cluster.logstor_fuzz.operations import FuzzContext
    from test.cluster.logstor_fuzz.params import WorkloadParams, load_profile
    from test.cluster.logstor_fuzz.workload import LogstorWorkload

    wl = LogstorWorkload(ks="ks", table_name="t0", name="t0", seed=5, params=WorkloadParams(keys=3))
    ctx = FuzzContext(manager=None, profile=load_profile("operations"), workloads=[wl], known=KnownIssues())

    async def run():
        async with ctx.window("node", "op:remove_node"):
            pass
        # A skipped operation forgets its activity.
        async with ctx.window(None, "op:move_tablet") as forget_activity:
            forget_activity()

    asyncio.run(run())
    assert [w.name for w in wl.activities] == ["op:remove_node"]
    assert [w.name for w in wl.windows("node")] == ["node"]
    start_ns, end_ns = wl.activities[0].span_ns
    assert wl.activities_during(start_ns, end_ns) == ["op:remove_node"]
    assert wl.activities_during(end_ns + 1, end_ns + 2) == []


def test_node_log_failure_takes_the_first_error_line():
    text = ("Server 3: found 2 error(s) (log: /x/scylla-3.log)\n"
            "  ERROR 2026-11-14 13:47:48,072 [shard 0:main] logstor - first\n"
            "  ERROR 2026-11-14 13:47:49,072 [shard 0:main] logstor - second\n")
    assert node_log_failure(text).endswith("logstor - first")
    assert node_log_failure("assert 1 == 2") is None


TOLERATED = KnownIssue(id="rare", kind="bug", trackers=("SCYLLADB-1",), summary="s", disables=(),
                       remove_when="fixed", signatures=(r"^hang: no write of <table> was acknowledged",))


def test_tolerate_entry_and_its_validation():
    known = KnownIssues(issues=(TOLERATED,))
    assert known.match("hang: no write of <table> was acknowledged for <n>s").id == "rare"
    assert known.match("violation: other") is None
    # An unskipped issue does not count as known: the branch says that it fixes it.
    unskipped = KnownIssues(["rare"], issues=(TOLERATED,))
    assert unskipped.match("hang: no write of <table> was acknowledged for <n>s") is None
    assert unskipped.match("hang: no write of <table> was acknowledged for <n>s", included=True).id == "rare"
    with pytest.raises(ValueError, match="disables, signatures, or both"):
        KnownIssues(issues=(KnownIssue(id="x", kind="bug", trackers=("t",), summary="s", disables=(),
                                       remove_when="w"),))


def test_gating_cases(monkeypatch):
    assert gating_plan({}) == ([], [])
    cases, _ = gating_plan({"LOGSTOR_FUZZ_GATING": "full"})
    ids = [c.id for c in cases]
    assert len(ids) == len(set(ids))
    assert {c.mode for c in cases} == {"dev", "debug"}
    assert all(c.mode == "dev" for c in gating_plan({"LOGSTOR_FUZZ_GATING": "full"}, modes=["dev"])[0])
    explore = {"LOGSTOR_FUZZ_GATING": "quick", "LOGSTOR_FUZZ_GATING_EXPLORE": "3", "LOGSTOR_FUZZ_GATING_EXPLORE_SEED": "5"}
    # Each pytest worker must make the same cases.
    assert gating_plan(explore) == gating_plan(explore)
    assert len(gating_plan(explore)[0]) == len(gating_plan({"LOGSTOR_FUZZ_GATING": "quick"})[0]) + 3
    # An item of an unskipped issue that no profile does is uncovered.
    issue = KnownIssue(id="x", kind="missing-feature", trackers=("SCYLLADB-1",), summary="s",
                       disables=("op:remove_node", "op:no_such_op"), remove_when="fixed")
    monkeypatch.setattr(gating, "KnownIssues", lambda include: KnownIssues(include, issues=(issue,)))
    _, uncovered = gating_plan({"LOGSTOR_FUZZ_GATING": "quick", "LOGSTOR_FUZZ_INCLUDE_KNOWN": "x"})
    assert uncovered == ["op:no_such_op (x)"]
    only, _ = gating_plan({"LOGSTOR_FUZZ_GATING": "full", "LOGSTOR_FUZZ_GATING_ONLY": "operations-s3-dev"})
    assert [c.id for c in only] == ["operations-s3-dev"]
    # A case that is not in the plan, as on a rerun on the base.
    extra, _ = gating_plan({"LOGSTOR_FUZZ_GATING": "quick", "LOGSTOR_FUZZ_GATING_ONLY": "operations-s5-dev"})
    assert [(c.profile, c.mode) for c in extra] == [("operations", "dev")]
    with pytest.raises(ValueError, match="unknown cases"):
        gating_plan({"LOGSTOR_FUZZ_GATING": "full", "LOGSTOR_FUZZ_GATING_ONLY": "nope"})


def write_result(directory, case_id, kind=None, message=None):
    r = RunResult(run_id=f"test_gating[{case_id}].dev.1", case_id=case_id, profile="operations", seed=1, mode="dev")
    if kind:
        r.fail(kind, message)
    r.write(directory)


JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest">
<testcase classname="x" name="test_gating[operations-s1-dev].dev.1">
<error message="failed on teardown">Server 2: found 1 error(s) (log: /x/scylla-2.log)
  ERROR 2026-11-14 13:47:48,072 [shard 0:main] logstor - boom 17
</error></testcase>
<testcase classname="x" name="test_gating[operations-s2-dev].dev.1">
<failure message="AssertionError">Timeout before the result</failure></testcase>
</testsuite></testsuites>
"""


def test_classify(tmp_path):
    results = tmp_path / "results"
    write_result(results, "operations-s0-dev")
    write_result(results, "operations-s1-dev")
    write_result(results, "operations-s3-dev", "hang", "no write of t0 was acknowledged for 91s")
    write_result(results, "operations-s4-dev", "violation", "t1: read returned seq 5, which no write of this key has: key=3")
    write_result(results, "operations-s5-dev", "violation", "t0: read returned seq 8, which no write of this key has: key=9")
    junit = tmp_path / "junit.xml"
    junit.write_text(JUNIT)
    assert junit_failures(junit)["test_gating[operations-s1-dev].dev.1"][0][0] == "node_log"

    note = "result=fail\nsig=" + signature("node_log", "ERROR 2026-11-15 01:02:03,004 [shard 1:main] logstor - boom 99") + "\n"
    assert len(base_signatures(note)) == 1
    passed, groups = classify(results, [junit], note, KnownIssues(issues=(TOLERATED,)))
    assert [case_of(r) for r in passed] == ["operations-s0-dev"]
    found = sorted((g.classification, [case_of(r) for r in g.runs]) for g in groups)
    assert found == [
        ("known (rare)", ["operations-s3-dev"]),
        ("pre-existing", ["operations-s1-dev"]),
        # A test that ended before it wrote a result is still a failure.
        ("unclassified", ["operations-s2-dev"]),
        # The two violations have one signature, and nothing knows it.
        ("unclassified", ["operations-s4-dev", "operations-s5-dev"]),
    ]


def test_failure_schedule_and_filter():
    from test.cluster.logstor_fuzz.failures import FAILURES, enabled_failures, make_failure_schedule
    from test.cluster.logstor_fuzz.operations import FuzzContext
    from test.cluster.logstor_fuzz.params import load_profile
    profile = load_profile("failures", {"LOGSTOR_FUZZ_SEED": "3"})
    names = list(profile.nemesis.failures)
    assert set(names) <= set(FAILURES)
    schedule = make_failure_schedule(3, names, 300, (5, 25))
    assert schedule == make_failure_schedule(3, names, 300, (5, 25))
    assert sum(f.pause_s for f in schedule) < 300
    issue = KnownIssue(id="x", kind="bug", trackers=("SCYLLADB-1",), summary="s",
                       disables=("failure:fail_separator_flush",), remove_when="fixed")
    ctx = FuzzContext(manager=None, profile=profile, workloads=[], known=KnownIssues(issues=(issue,)))
    assert "fail_separator_flush" not in enabled_failures(ctx)
    assert "delay_compaction" in enabled_failures(ctx)
    # A fatal failure leaves the node lock to the node operations, and it runs in their window.
    assert FAILURES["segment_write_io_error"].window == "node"
    assert FAILURES["delay_compaction"].window == "failure"
