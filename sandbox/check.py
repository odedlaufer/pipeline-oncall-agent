"""Runs inside the sandbox container: do the tasks that failed work with this code?

Only the standard library and Airflow are imported. It loads the DAG as Airflow does, checks that
every task could be scheduled, and then runs the tasks' own commands. The last line of the output
is the result as JSON.
"""

from __future__ import annotations

import json
import subprocess
import sys
from typing import Any

TAIL = 2500


def _step(name: str, ok: bool, output: str) -> dict[str, Any]:
    return {"name": name, "ok": ok, "output": output.strip()[-TAIL:]}


def _command(task: Any, day: str, run_id: str) -> str:
    """The task's command with the two values this pipeline's templates use."""
    command = str(task.bash_command)
    for name, value in (("ds", day), ("run_id", run_id)):
        command = command.replace("{{ " + name + " }}", value)
    if "{{" in command or "{%" in command:
        raise ValueError(f"the command of {task.task_id} has a template this check cannot fill")
    return command


def check(job: dict[str, Any]) -> list[dict[str, Any]]:
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=job["dag_file"])
    dag = bag.dags.get(job["dag_id"])
    if dag is None:
        problem = "\n".join(bag.import_errors.values()) or f"no DAG {job['dag_id']} in the file"
        return [_step("load the DAG", False, problem)]
    steps = [_step("load the DAG", True, "")]
    lost = [f"{t.task_id} wants pool {t.pool!r}" for t in dag.tasks if t.pool not in job["pools"]]
    if lost:
        text = f"{'; '.join(lost)}, which does not exist (there is: {', '.join(job['pools'])})"
        return [*steps, _step("find the pools", False, text)]
    steps.append(_step("find the pools", True, ""))
    for task in dag.topological_sort():
        if task.task_id not in job["tasks"]:
            continue
        done = subprocess.run(  # noqa: S603 - the pipeline's own command, in the sandbox
            ["/bin/bash", "-c", _command(task, job["day"], job["run_id"])],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        steps.append(_step(f"run {task.task_id}", done.returncode == 0, done.stdout))
        if done.returncode != 0:
            break
    return steps


if __name__ == "__main__":
    print("\n" + json.dumps({"steps": check(json.loads(sys.argv[1]))}))
