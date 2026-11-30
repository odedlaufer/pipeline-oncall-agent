"""Lab C workspace: a git repository holding the pipeline code that the lab breaks and fixes.

Airflow runs the DAGs and the dbt project from here, so injected code faults are real commits
with real diffs, kept separate from this repository's history.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

from lab.lab_c.data import ROOT

TEMPLATE = Path(__file__).resolve().parent
WORKSPACE = Path(os.environ.get("LAB_C_WORKSPACE", ROOT / "workspace"))
TRACKED = ("dbt", "dags")
BOT = ("Lab C Bot", "lab-c-bot@example.invalid")
IGNORE = "target/\nlogs/\ndbt_packages/\n.user.yml\n__pycache__/\n"


def git(workspace: Path, *args: str, author: tuple[str, str] | None = None) -> str:
    """Run git in the workspace, ignoring global hooks and signing."""
    name, email = author or BOT
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": name,
        "GIT_AUTHOR_EMAIL": email,
        "GIT_COMMITTER_NAME": name,
        "GIT_COMMITTER_EMAIL": email,
    }
    result = subprocess.run(  # noqa: S603 - fixed git binary, internal arguments
        ["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],  # noqa: S607
        cwd=workspace,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def commit(workspace: Path, message: str, author: tuple[str, str] | None = None) -> str:
    git(workspace, "add", "-A")
    git(workspace, "commit", "-q", "-m", message, author=author)
    return git(workspace, "rev-parse", "HEAD")


def revert_commit(workspace: Path, sha: str) -> str:
    git(workspace, "revert", "--no-edit", sha)
    return git(workspace, "rev-parse", "HEAD")


def reset_workspace(workspace: Path = WORKSPACE, template: Path = TEMPLATE) -> str:
    """Recreate the workspace from the template with a single baseline commit."""
    shutil.rmtree(workspace, ignore_errors=True)
    workspace.mkdir(parents=True)
    skip = shutil.ignore_patterns("target", "logs", "dbt_packages", ".user.yml", "__pycache__")
    for name in TRACKED:
        shutil.copytree(template / name, workspace / name, ignore=skip)
    (workspace / ".gitignore").write_text(IGNORE)
    git(workspace, "init", "-q", "-b", "main")
    return commit(workspace, "baseline: Lab C pipeline")
