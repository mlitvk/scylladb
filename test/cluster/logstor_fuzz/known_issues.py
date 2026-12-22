#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""The known issues and the missing features that disable parts of the logstor fuzz test.

This module is the only place that turns off a part of the fuzz test, or
documents a failure of it, because of a bug or a missing feature.  Each entry
names the tracker (a Jira issue or a pull request), and the condition to remove
the entry.  When the fix lands, delete the entry.

An entry has two ways to act, and it must use at least one:

  * ``disables`` lists the items that the run does not do (a skip).  Use it
    for a failure that is frequent, or that ends the run early (a hang, a
    crash) and so hides the rest of the run.
  * ``signatures`` lists regexes that match the signature of a failure (see
    ``results.signature``).  A failure that matches still fails a run, so CI
    and a developer see it, but the gating procedure counts it as known and
    does not blame the branch under test (a tolerate).  Use it for a failure
    that is rare, when the run still checks everything else.

An item is a string ``<category>:<name>``:

  * ``op:<name>`` is a cluster operation of the nemesis;
  * ``failure:<name>`` is an injected failure;
  * ``workload:<name>`` is a workload option;
  * ``schema:<name>`` is a table schema option;
  * ``check:<name>`` is a step of the checks after the run;
  * ``profile:<name>`` is a whole profile.

The code asks :meth:`KnownIssues.enabled` before it runs an item, and it logs
the issue that disables the item.  ``LOGSTOR_FUZZ_INCLUDE_KNOWN`` runs the
disabled items anyway: ``all``, or a list of entry ids with commas.  This is
how to check a fix before its entry is deleted.

To list the entries with their trackers::

    python3 -m test.cluster.logstor_fuzz.known_issues
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Iterable, Optional

logger = logging.getLogger(__name__)

CATEGORIES = ("op", "failure", "workload", "schema", "check", "profile")
KINDS = ("bug", "missing-feature")


@dataclass(frozen=True)
class KnownIssue:
    # A short stable name, for the logs and for LOGSTOR_FUZZ_INCLUDE_KNOWN.
    id: str
    kind: str
    # The Jira issues and the pull requests that track the fix.
    trackers: tuple[str, ...]
    summary: str
    # The items that the issue disables.
    disables: tuple[str, ...]
    # The condition to delete the entry.
    remove_when: str
    # Regexes that match the signatures of the failures that the issue causes.
    signatures: tuple[str, ...] = ()

    @property
    def action(self) -> str:
        return "+".join(a for a, on in (("skip", self.disables), ("tolerate", self.signatures)) if on)


KNOWN_ISSUES: tuple[KnownIssue, ...] = (
    KnownIssue(
        id="logstor-full-store-hang",
        kind="bug",
        trackers=("SCYLLADB-6165", "SCYLLADB-7113", "SCYLLADB-7110"),
        summary="The space level of logstor rejects only the writes of clients, so the stream of a "
                "tablet migration or of a removenode rebuild can still fill a shard until only the "
                "segments reserved for compaction and the separator are free.  Then the writes of the shard wait for a "
                "segment for ever, and each waiting write holds a token metadata version, so the "
                "topology barriers and the node operation do not finish.  Found in remove_node "
                "operations in Dec 2026.",
        disables=(),
        signatures=(r"^hang: .*; writes wait in the queue of <ip> shard <n>",),
        remove_when="A write that waits for a segment fails after a time bound (SCYLLADB-7113), and "
                    "a tablet migration into a shard above its space level is refused (SCYLLADB-7110).",
    ),
    KnownIssue(
        id="logstor-shard-overfill-in-node-ops",
        kind="bug",
        trackers=("SCYLLADB-7110", "no ticket yet: the tablet scheduler fills one shard during a node removal"),
        summary="During a remove_node, the tablet scheduler rebuilds the tablets of the removed node "
                "onto one shard of its rack peer and moves them to the other shard at the same time, so "
                "one shard holds most of the tablets of the node for a while.  The streams do not check "
                "the logstor space level, so the shard goes over it, and a read whose read repair writes "
                "to that shard fails with CRITICAL_DISK_UTILIZATION.  Found in 4 of 46 runs in Dec 2026, "
                "before the load was planned in the units of the space level.",
        disables=(),
        # The signature matches only a request that overlapped a remove_node and
        # no injected failure, because a failure that holds the writes of a node
        # can also take a shard over the level.
        signatures=(r"^client_error: \w+ CRITICAL_DISK_UTILIZATION during (?:op:\w+,)*op:remove_node(?:,op:\w+)*: ",),
        remove_when="The tablet scheduler does not move or rebuild a logstor tablet into a shard above "
                    "its migration level (SCYLLADB-7110, with the balancer part).",
    ),
    KnownIssue(
        id="logstor-separator-flush-errors",
        kind="bug",
        trackers=("SCYLLADB-6608", "https://github.com/scylladb/scylladb/pull/33888"),
        summary="A failed separator flush or separator task leaves its records in their mixed "
                "segments until a restart, and the next flush of the group returns with no error, so "
                "a later tablet migration or merge can miss the records.  A failed segment write can "
                "be the write of a separator flush.",
        disables=("failure:fail_separator_flush", "failure:fail_segment_write"),
        remove_when="A failed separator flush is tried again until it succeeds, as a failed memtable "
                    "flush is (SCYLLADB-6608, PR 33888).",
    ),
    KnownIssue(
        id="logstor-partial-insert",
        kind="missing-feature",
        trackers=("no ticket yet: the logstor-cql plan (~/.claude/plans/logstor-cql.md)",),
        summary="An INSERT that sets only some columns replaces the whole row on a logstor table, so "
                "the other columns become null, which is not what the CQL layer and CDC expect.",
        disables=("workload:partial_writes",),
        remove_when="The CQL layer checks or completes a partial INSERT on a logstor table.",
    ),
)


def _validate(issues: Iterable[KnownIssue]) -> None:
    ids = set()
    for issue in issues:
        if issue.id in ids:
            raise ValueError(f"known issue {issue.id} is listed twice")
        ids.add(issue.id)
        if issue.kind not in KINDS:
            raise ValueError(f"known issue {issue.id}: kind {issue.kind!r} is not one of {KINDS}")
        if not issue.trackers or not issue.remove_when:
            raise ValueError(f"known issue {issue.id}: trackers and remove_when must not be empty")
        if not issue.disables and not issue.signatures:
            raise ValueError(f"known issue {issue.id}: it must have disables, signatures, or both")
        for item in issue.disables:
            check_item(item)
        for pattern in issue.signatures:
            re.compile(pattern)


def check_item(item: str) -> None:
    category, _, name = item.partition(":")
    if category not in CATEGORIES or not name:
        raise ValueError(f"item {item!r} is not '<category>:<name>' with a category of {CATEGORIES}")


class KnownIssues:
    """The known issues of one run, with the entries that the run includes anyway."""

    def __init__(self, include: Iterable[str] = (), issues: tuple[KnownIssue, ...] = KNOWN_ISSUES) -> None:
        _validate(issues)
        self.issues = issues
        include = set(include)
        if "all" in include:
            include = {i.id for i in issues}
        unknown = include - {i.id for i in issues}
        if unknown:
            raise ValueError(f"LOGSTOR_FUZZ_INCLUDE_KNOWN names unknown entries: {sorted(unknown)}")
        self.included = include

    def blocking(self, item: str) -> Optional[KnownIssue]:
        """Returns the known issue that disables ``item`` in this run, or None."""
        check_item(item)
        for issue in self.issues:
            if item in issue.disables and issue.id not in self.included:
                return issue
        return None

    def enabled(self, item: str) -> bool:
        """Returns True when no known issue disables ``item``, and logs the issue when one does."""
        issue = self.blocking(item)
        if issue is not None:
            logger.info("Skipping %s: known issue %s (%s)", item, issue.id, ", ".join(issue.trackers))
            return False
        return True

    def match(self, signature: str, included: bool = False) -> Optional[KnownIssue]:
        """Returns the known issue whose signatures match the signature of a failure, or None.

        With ``included`` False, the match skips the issues that this run
        includes, because a run includes an issue to check its fix.  With
        ``included`` True, the match looks only at those issues.
        """
        for issue in self.issues:
            if (issue.id in self.included) == included and any(re.search(p, signature) for p in issue.signatures):
                return issue
        return None

    def summary(self) -> str:
        lines = []
        for issue in self.issues:
            state = "INCLUDED" if issue.id in self.included else "disables"
            parts = [f"{state} {', '.join(issue.disables)}"] if issue.disables else []
            if issue.signatures:
                parts.append(f"tolerates {len(issue.signatures)} signature(s)")
            lines.append(f"{issue.id} [{issue.kind}, {', '.join(issue.trackers)}]: {'; '.join(parts)}")
        return "\n".join(lines)


_JIRA_KEY = re.compile(r"\b[A-Z][A-Z0-9]+-\d+\b")
_PULL_URL = re.compile(r"/pull/(\d+)")


def fixed_by(text: str, issues: tuple[KnownIssue, ...] = KNOWN_ISSUES) -> dict[str, str]:
    """Returns the known issues whose trackers ``text`` names, each with the tracker found.

    ``text`` is what a branch says about itself: its commit messages and its
    machete annotation.  A Jira key matches as a word.  A pull request matches
    as its URL, ``PR 123``, ``PR #123``, ``pull/123`` or ``#123``.
    """
    found = {}
    for issue in issues:
        for tracker in issue.trackers:
            if _JIRA_KEY.fullmatch(tracker):
                if re.search(rf"\b{re.escape(tracker)}\b", text):
                    found.setdefault(issue.id, tracker)
            elif m := _PULL_URL.search(tracker):
                n = m.group(1)
                if re.search(rf"(?:\bPR ?#?|pull/|#){n}\b", text):
                    found.setdefault(issue.id, tracker)
    return found


def main() -> None:
    _validate(KNOWN_ISSUES)
    for issue in KNOWN_ISSUES:
        print(f"{issue.id} ({issue.kind})")
        print(f"  trackers:    {', '.join(issue.trackers)}")
        print(f"  disables:    {', '.join(issue.disables)}")
        print(f"  action:      {issue.action}")
        if issue.signatures:
            print(f"  signatures:  {'; '.join(issue.signatures)}")
        print(f"  remove when: {issue.remove_when}")
        print(f"  summary:     {issue.summary}")
        print()


if __name__ == "__main__":
    main()
