"""Approvals and the one change they allow (SAFE-3, SAFE-9)."""

import base64
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from actions import undo as undoing
from actions.approval import Approval, NotApproved, check_switch, key, sign, verify
from sandbox.runner import git

NOW = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
SECRET = b"s" * 32
ME = ("-c", "user.name=t", "-c", "user.email=t@t")


def commit(repo: Path, text: str, title: str) -> str:
    (repo / "a.sql").write_text(text)
    git(repo, "add", "-A")
    git(repo, *ME, "commit", "-q", "-m", title)
    return git(repo, "rev-parse", "HEAD").stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    path = tmp_path / "pipeline"
    path.mkdir()
    git(path, "init", "-q", "-b", "main")
    commit(path, "good\n", "base")
    return path


def approval(repo: Path, sha: str, patch: str | None = None) -> Approval:
    if patch is None:
        git(repo, "revert", "--no-commit", sha)
        patch = git(repo, "diff", "--cached").stdout
        git(repo, "reset", "-q", "--hard")
    return verify(sign("inc-1", sha, patch, "oded", NOW, SECRET), "inc-1", NOW, SECRET)


def test_an_approval_is_for_one_incident_and_one_hour() -> None:
    token = sign("inc-1", "abc", "patch", "oded", NOW, SECRET)
    assert verify(token, "inc-1", NOW + timedelta(minutes=59), SECRET).approver == "oded"
    with pytest.raises(NotApproved, match="expired"):
        verify(token, "inc-1", NOW + timedelta(hours=1), SECRET)
    with pytest.raises(NotApproved, match="not for inc-2"):
        verify(token, "inc-2", NOW, SECRET)


@pytest.mark.parametrize("token", ["", "x", "a.b.c", "..", "é.é"])
def test_what_is_no_approval(token: str) -> None:
    with pytest.raises(NotApproved):
        verify(token, "inc-1", NOW, SECRET)


def test_a_changed_or_forged_approval_is_refused() -> None:
    body, signature = sign("inc-1", "abc", "patch", "oded", NOW, SECRET).split(".")
    data = json.loads(base64.urlsafe_b64decode(body)) | {"commit": "other"}
    forged = base64.urlsafe_b64encode(json.dumps(data).encode()).decode()
    for token in (f"{forged}.{signature}", sign("inc-1", "abc", "patch", "x", NOW, b"y" * 32)):
        with pytest.raises(NotApproved, match="signature"):
            verify(token, "inc-1", NOW, SECRET)


def test_the_key_and_the_kill_switch() -> None:
    with pytest.raises(NotApproved, match="too short"):
        key({"ONCALL_APPROVAL_KEY": "short"})
    check_switch({})
    for value in ("off", "OFF", "0", "false", ""):
        with pytest.raises(NotApproved, match="switched off"):
            check_switch({"ONCALL_ACTIONS": value})


def test_undoes_once(repo: Path) -> None:
    sha = commit(repo, "bad\n", "feat: faster")
    approved = approval(repo, sha)
    new = undoing.undo(repo, approved)
    assert (repo / "a.sql").read_text() == "good\n" and undoing.undo(repo, approved) == new
    message = git(repo, "log", "-1", "--format=%an %B").stdout
    assert message.startswith('on-call Revert "feat: faster"') and "Approved-by: oded" in message


def test_leaves_the_repository_alone_when_something_is_off(repo: Path) -> None:
    sha = commit(repo, "bad\n", "feat: faster")
    approved = approval(repo, sha)
    with pytest.raises(NotApproved, match="changed since"):
        undoing.undo(repo, approval(repo, sha, "another patch"))
    (repo / "a.sql").write_text("work in progress\n")
    with pytest.raises(undoing.UndoError, match="not committed"):
        undoing.undo(repo, approved)
    assert (repo / "a.sql").read_text() == "work in progress\n"
    head = commit(repo, "worse\n", "feat: on top")
    with pytest.raises(undoing.UndoError, match="by hand"):
        undoing.undo(repo, approved)
    assert git(repo, "rev-parse", "HEAD").stdout.strip() == head
