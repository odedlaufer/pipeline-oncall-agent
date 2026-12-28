"""Undoes the approved commit in the pipeline's repository.

The new commit is made in a copy and compared with what was approved. The repository itself is only
moved forward to it, so whatever goes wrong before that leaves it as it was.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from actions.approval import Approval, NotApproved, patch_hash
from sandbox.runner import git

AUTHOR = ("-c", "user.name=on-call", "-c", "user.email=on-call@example.invalid")


class UndoError(RuntimeError):
    pass


def _git(repo: Path, *args: str) -> str:
    done = git(repo, *args)
    if done.returncode != 0:
        raise UndoError(f"git {args[0]} failed: {(done.stderr or done.stdout).strip()[-300:]}")
    return done.stdout.strip()


def _trailer(approval: Approval) -> str:
    return f"Incident: {approval.incident_id}"


def undone_before(repo: Path, approval: Approval) -> str | None:
    """The commit that already did this, when an earlier attempt was interrupted after it."""
    found = _git(
        repo, "log", "-20", "--format=%H", "--fixed-strings", f"--grep={_trailer(approval)}"
    )
    return found.splitlines()[0] if found else None


def undo(repo: Path, approval: Approval) -> str:
    """The id of the new commit."""
    if done := undone_before(repo, approval):
        return done
    if _git(repo, "status", "--porcelain"):
        raise UndoError("the pipeline's repository has changes that are not committed")
    branch = _git(repo, "symbolic-ref", "--short", "HEAD")
    with tempfile.TemporaryDirectory(prefix="undo-") as folder:
        copy = Path(folder) / "copy"
        _git(
            repo,
            "clone",
            "-q",
            "--no-hardlinks",
            "--branch",
            branch,
            str(repo.resolve()),
            str(copy),
        )
        title = _git(copy, "log", "-1", "--format=%s", approval.commit)
        if git(copy, *AUTHOR, "revert", "--no-commit", approval.commit).returncode != 0:
            raise UndoError("later commits changed the same lines; undo it by hand")
        if patch_hash(git(copy, "diff", "--cached").stdout) != approval.patch_hash:
            raise NotApproved("the code changed since the fix was approved; investigate it again")
        message = (
            f'Revert "{title}"\n\nThis undoes {approval.commit}, which broke the pipeline.\n'
            f"The failed tasks worked without it in the sandbox.\n\n{_trailer(approval)}\n"
            f"Approved-by: {approval.approver}\n"
        )
        _git(copy, *AUTHOR, "commit", "-q", "-m", message)
        _git(repo, "pull", "-q", "--ff-only", str(copy), branch)
    return _git(repo, "rev-parse", "HEAD")
