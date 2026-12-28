"""The fix for an incident that a commit caused: undo that commit, if the sandbox proves it works.

No model writes code here. The finding names the commit; git makes the change; and the tasks that
failed run before and after it. A fix counts only when they fail without it and work with it.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from agent.schemas import Finding
from lab.faults.base import Category
from sandbox.runner import Execute, Job, Pipeline, Result, copy, docker, git, run

Status = Literal["verified", "not_fixed", "not_reproduced", "conflict", "no_code_fix", "not_tried"]
# Causes that a commit can have. For the others the fix is not in this repository.
BY_COMMIT = {
    Category.CODE_REGRESSION,
    Category.DEPENDENCY_BREAK,
    Category.ORCHESTRATION_MISCONFIG,
    Category.RESOURCE_EXHAUSTION,
}
RECENT = 20  # commits back that can be undone
_SHA = re.compile(r"@\s*([0-9a-f]{7,40})\b")


@dataclass(frozen=True)
class Fix:
    status: Status
    reason: str
    commit: str | None = None  # the full id of the commit to undo
    title: str | None = None
    patch: str | None = None
    before: str | None = None  # what the check printed without the fix, and with it
    after: str | None = None


def culprit(finding: Finding) -> str | None:
    """The commit the finding blames, from its location (path@commit)."""
    if finding.abstain or finding.category not in BY_COMMIT:
        return None
    found = _SHA.search(finding.location or "")
    return found[1] if found else None


def _undo(workspace: Path, sha: str) -> tuple[str, str, str] | str:
    """(full id, title, patch) after undoing the commit in the working copy, or why not."""
    known = git(workspace, "log", f"-{RECENT}", "--format=%H%x09%P%x09%s").stdout.splitlines()
    commits = [line.split("\t", 2) for line in known]
    match = [c for c in commits if c[0].startswith(sha)]
    if len(match) != 1:
        return f"{sha} is not one of the last {RECENT} commits"
    full, parents, title = match[0]
    if len(parents.split()) != 1:
        return f"{sha} is the first commit or a merge, which cannot simply be undone"
    if git(workspace, "revert", "--no-commit", full).returncode != 0:
        return f"later commits changed the same lines as {sha}, so undoing it needs a person"
    return full, title, git(workspace, "diff", "--cached").stdout


def propose(
    finding: Finding,
    pipeline: Pipeline,
    job: Job,
    folder: Path,
    execute: Execute = docker,
) -> Fix:
    sha = culprit(finding)
    if sha is None:
        return Fix("no_code_fix", "the finding does not blame a commit")

    def check(home: Path) -> Result:
        return run(home, pipeline, job, execute)

    with copy(pipeline, folder) as home:
        undone = _undo(home / "workspace", sha)
        if isinstance(undone, str):
            return Fix("conflict", undone, sha)
        after = check(home)
    commit, title, patch = undone
    details = {"commit": commit, "title": title, "patch": patch, "after": after.output}
    if not after.ok:
        return Fix("not_fixed", "the tasks still fail without that commit", **details)
    # In a new copy: the first check may have changed the warehouse.
    with copy(pipeline, folder) as home:
        before = check(home)
    details["before"] = before.output
    if before.ok:
        return Fix("not_reproduced", "the tasks work with that commit too", **details)
    return Fix("verified", "the tasks fail with that commit and work without it", **details)


def failed_tasks(failed: Sequence[str], skipped: Sequence[str]) -> list[str]:
    """What to run: the tasks that failed, or for a run that timed out, those it never reached."""
    return list(failed or skipped)
