"""The sandbox (FR-SB1, FR-SB2, SAFE-7): one container per attempt, on a copy of the pipeline.

The container gets no network, no environment of ours, no privileges, a read-only system, and
limits on memory, processes and time. It sees a copy of the code and of the warehouse; the landing
files and the lab's code are mounted read-only. Nothing it does reaches the real pipeline.
"""

from __future__ import annotations

import contextlib
import json
import shutil
import subprocess
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

IMAGE = "oncall-airflow:3.4.1"  # the lab's own image, so the versions are the pipeline's
HOME = "/opt/oncall/data/lab_c"
TIMEOUT_S = 180
LIMITS = (
    "--network=none",
    "--memory=900m",
    "--memory-swap=900m",
    "--cpus=2",
    "--pids-limit=256",
    "--read-only",
    "--tmpfs=/tmp:size=256m",
    "--cap-drop=ALL",
    "--security-opt=no-new-privileges",
)
# HOME stays the image's own: Airflow is installed below it.
ENV = {
    "AIRFLOW_HOME": "/tmp/airflow",  # noqa: S108
    "PYTHONPATH": "/opt/oncall",
    "PYTHONDONTWRITEBYTECODE": "1",
    "LAB_C_DATA_DIR": HOME,
    "LAB_C_WAREHOUSE": f"{HOME}/warehouse.duckdb",
}


class SandboxError(RuntimeError):
    """The sandbox itself did not work, which says nothing about the fix."""


@dataclass(frozen=True)
class Pipeline:
    """The real files a sandbox copies or reads."""

    workspace: Path  # git repository with dags/ and dbt/
    warehouse: Path
    landing: Path
    code: Path = Path("lab")
    dag_file: str = "dags/lab_c_daily.py"


@dataclass(frozen=True)
class Job:
    dag_id: str
    tasks: Sequence[str]
    day: str
    run_id: str
    pools: Sequence[str] = ("default_pool",)


@dataclass(frozen=True)
class Result:
    ok: bool
    steps: list[dict[str, Any]] = field(default_factory=list)

    @property
    def output(self) -> str:
        """The end of what the failing step printed, or a line per step when all went well."""
        for step in self.steps:
            if not step["ok"]:
                return f"{step['name']} failed:\n{step['output']}"
        return "\n".join(f"{step['name']}: ok" for step in self.steps)


Execute = Callable[[list[str], float], str]


def docker(command: list[str], timeout_s: float) -> str:
    """Runs the container and returns its output; it is removed whatever happens."""
    name = f"oncall-sandbox-{uuid.uuid4().hex[:12]}"
    try:
        done = subprocess.run(  # noqa: S603 - fixed binary, arguments built here
            ["docker", "run", "--rm", f"--name={name}", *command],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except FileNotFoundError as e:
        raise SandboxError("docker is not installed") from e
    except subprocess.TimeoutExpired as e:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False)  # noqa: S603, S607
        raise SandboxError(f"the check took longer than {timeout_s:.0f} s") from e
    if done.returncode != 0:
        raise SandboxError(
            f"the container failed ({done.returncode}): {done.stderr.strip()[-500:]}"
        )
    return done.stdout


def git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed binary; hooks and signing are off
        ["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],  # noqa: S607
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )


@contextlib.contextmanager
def copy(pipeline: Pipeline, folder: Path) -> Iterator[Path]:
    """A copy of the pipeline in a new folder below folder, removed afterwards."""
    home = (folder / uuid.uuid4().hex[:12]).resolve()
    home.mkdir(parents=True)
    try:
        source = str(pipeline.workspace.resolve())
        cloned = git(home, "clone", "-q", "--no-hardlinks", source, "workspace")
        if cloned.returncode != 0:
            raise SandboxError(f"could not copy the code: {cloned.stderr.strip()[-300:]}")
        for file in (pipeline.warehouse, pipeline.warehouse.with_name("warehouse.duckdb.wal")):
            if file.exists():
                shutil.copy2(file, home / f"warehouse.duckdb{'.wal' * (file.suffix == '.wal')}")
        (home / "landing").mkdir()
        # The container's user is another one than ours.
        subprocess.run(["chmod", "-R", "a+rwX", str(home)], check=True)  # noqa: S603, S607
        yield home
    finally:
        shutil.rmtree(home, ignore_errors=True)


def run(home: Path, pipeline: Pipeline, job: Job, execute: Execute = docker) -> Result:
    """Checks the copy in home as it is now."""
    here = Path(__file__).resolve().parent
    mounts = [
        f"{home}:{HOME}:rw",
        f"{pipeline.landing.resolve()}:{HOME}/landing:ro",
        f"{pipeline.code.resolve()}:/opt/oncall/lab:ro",
        f"{here / 'check.py'}:/sandbox/check.py:ro",
    ]
    spec = asdict(job) | {"dag_file": f"{HOME}/workspace/{pipeline.dag_file}"}
    command = [
        *LIMITS,
        *(f"--volume={m}" for m in mounts),
        *(f"--env={k}={v}" for k, v in ENV.items()),
        "--entrypoint=python",
        IMAGE,
        "/sandbox/check.py",
        json.dumps(spec),
    ]
    output = execute(command, TIMEOUT_S)
    try:
        steps = json.loads(output.strip().splitlines()[-1])["steps"]
    except (IndexError, ValueError, KeyError, TypeError) as e:
        raise SandboxError(f"the check gave no result: {output.strip()[-500:]}") from e
    return Result(all(s["ok"] for s in steps), steps)
