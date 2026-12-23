"""What git-mcp reads: a local git repository, with git run read-only and isolated.

git ignores the user's and the system's git config (no aliases, external diff tools or pagers),
runs no hooks and takes no optional locks. Commits and paths are validated before they reach git,
so neither can be passed as an option.
"""

from __future__ import annotations

import os
import re
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from mcp_servers.common.clock import Clock, utc_now
from mcp_servers.common.tools import Blocked
from mcp_servers.logs.backend import LINES_BUDGET
from mcp_servers.logs.logql import parse_time

MAX_COMMITS = 50
TIMEOUT_S = 15
_COMMIT = re.compile(r"^(HEAD(~\d{1,3}|\^{1,3})?|[0-9a-fA-F]{4,40})$")
_PATH = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_./-]{0,250}$")
_SEP, _REC = "\x1f", "\x1e"


class GitError(RuntimeError):
    pass


class Backend(Protocol):
    def recent_commits(self, path: str | None, since: str | None, limit: int) -> dict[str, Any]: ...
    def get_diff(self, commit: str, path: str | None) -> dict[str, Any]: ...
    def blame(self, file: str, line: int, context: int) -> dict[str, Any]: ...


def _path(value: str) -> str:
    if not _PATH.match(value) or ".." in value.split("/"):
        raise Blocked("paths are relative to the repository, without '..', e.g. dbt/models/x.sql")
    return value


@dataclass
class GitBackend:
    repo: Path
    now: Clock = utc_now

    def _git(self, *args: str) -> str:
        if not (self.repo / ".git").exists():
            raise GitError(f"not a git repository: {self.repo}")
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.repo),  # no ~/.gitconfig
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_OPTIONAL_LOCKS": "0",
            "GIT_TERMINAL_PROMPT": "0",
            "LC_ALL": "C",
        }
        cmd = ["git", "--no-pager", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false"]
        try:
            result = subprocess.run(  # noqa: S603 - fixed git binary, validated arguments
                [*cmd, *args],
                cwd=self.repo,
                env=env,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=TIMEOUT_S,
                check=False,
            )
        except subprocess.TimeoutExpired as e:
            raise TimeoutError(f"git stopped after {TIMEOUT_S} s") from e
        if result.returncode != 0:
            raise GitError(
                result.stderr.strip().splitlines()[-1] if result.stderr.strip() else "git failed"
            )
        return result.stdout

    def _commit(self, ref: str) -> str:
        if not _COMMIT.match(ref):
            raise Blocked("commit must be a SHA (4 to 40 hex characters), HEAD or HEAD~N")
        try:
            return self._git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}").strip()
        except GitError as e:
            if "not a git repository" in str(e):
                raise
            raise GitError(f"no such commit: {ref}") from e

    def recent_commits(self, path: str | None, since: str | None, limit: int) -> dict[str, Any]:
        now = self.now()
        start = parse_time(since, now, now - timedelta(days=7))
        args = [
            "log",
            f"--since={start.isoformat()}",
            f"-n{max(1, min(limit, MAX_COMMITS))}",
            "--date=iso-strict",
            f"--format={_REC}%H{_SEP}%an{_SEP}%ad{_SEP}%s",
            "--name-only",
            "--no-renames",
        ]
        if path:
            args += ["--", _path(path)]
        commits = []
        for record in self._git(*args).split(_REC)[1:]:
            head, _, files = record.partition("\n")
            sha, author, date, subject = head.split(_SEP, 3)
            commits.append(
                {
                    "commit": sha,
                    "author": author,
                    "date": date,
                    "subject": subject,
                    "files": [f for f in files.splitlines() if f],
                }
            )
        return {"since": start.isoformat(), "path": path, "commits": commits}

    def get_diff(self, commit: str, path: str | None) -> dict[str, Any]:
        sha = self._commit(commit)
        paths = ["--", _path(path)] if path else []
        meta = self._git(
            "show", "-s", "--date=iso-strict", f"--format=%H{_SEP}%an{_SEP}%ad{_SEP}%B", sha
        )
        full, author, date, message = meta.split(_SEP, 3)
        stat = self._git("show", "--format=", "--stat=200", "--no-renames", sha, *paths).strip()
        patch = self._git(
            "show",
            "--format=",
            "--patch",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--unified=3",
            sha,
            *paths,
        )
        # Whole files within the budget, in order; the rest are listed, never cut mid-hunk.
        files = [f"diff --git{chunk}" for chunk in patch.split("diff --git")[1:]]
        shown, omitted, used = [], [], 0
        for chunk in files:
            name = chunk.split("\n", 1)[0].split(" b/", 1)[-1]
            if used + len(chunk) <= LINES_BUDGET:
                shown.append(chunk)
                used += len(chunk)
            else:
                omitted.append(name)
        return {
            "commit": full,
            "author": author,
            "date": date,
            "message": message.strip(),
            "stat": stat,
            "patch": "".join(shown),
            "files_omitted": omitted,
        }

    def blame(self, file: str, line: int, context: int) -> dict[str, Any]:
        rel = _path(file)
        start, end = max(1, line - context), line + context
        try:
            out = self._git("blame", "--porcelain", "-w", "-L", f"{start},{end}", "HEAD", "--", rel)
        except GitError as e:
            if "has only" in str(e):  # the range runs past the end of the file
                out = self._git("blame", "--porcelain", "-w", "-L", f"{start},", "HEAD", "--", rel)
            else:
                raise
        commits: dict[str, dict[str, str]] = {}
        lines: list[dict[str, Any]] = []
        current = ""
        for row in out.splitlines():
            if row.startswith("\t"):
                info = commits[current]
                lines.append(
                    {
                        "line": int(info["_line"]),
                        "commit": current[:12],
                        "author": info.get("author", ""),
                        "date": datetime.fromtimestamp(
                            int(info.get("author-time", "0")), UTC
                        ).isoformat(timespec="seconds"),
                        "summary": info.get("summary", ""),
                        "text": row[1:],
                    }
                )
            elif re.match(r"^[0-9a-f]{40} \d+ \d+", row):
                current, _, final = row.split(" ")[:3]
                commits.setdefault(current, {})["_line"] = final
            elif current and " " in row:
                key, value = row.split(" ", 1)
                commits[current].setdefault(key, value)
        return {"file": rel, "line": line, "lines": [ln for ln in lines if ln["line"] <= end]}
