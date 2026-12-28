"""Scenario runner (FR-LAB2, FR-LAB5).

reset lab -> clean DAG history -> healthy history runs -> inject fault -> run the faulty day ->
snapshot evidence -> revert fault -> write the incident (alert, ground truth, evidence).
"""

from __future__ import annotations

import json
import shutil
import tempfile
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from lab.faults.base import Fault, GroundTruth, LabContext
from lab.lab_c import data
from lab.lab_c.reset import reset
from lab.lab_c.workspace import git
from lab.scenarios import difficulty, snapshot, stack, variants


def incident_id(fault_id: str, day: str, variant: str = "") -> str:
    base = f"lab_c__{fault_id}__{day}"
    return f"{base}__{variant}" if variant else base


def _landing_schema(landing_dir: Path, day: str) -> list[dict[str, str]]:
    """Columns of a day's landing file; an unreadable file is recorded as evidence, not raised."""
    partition = landing_dir / f"delivery_date={day}"
    if not list(partition.glob("*.parquet")):
        return []
    try:
        with duckdb.connect() as con:
            rows = con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({data._lit(partition / '*.parquet')}, "
                "hive_partitioning = false)"
            ).fetchall()
    except duckdb.Error as exc:  # no permission, or not valid Parquet
        return [{"error": str(exc)}]
    return [{"column": str(r[0]), "type": str(r[1])} for r in rows]


def _warehouse(warehouse: Path) -> dict[str, Any]:
    with duckdb.connect(str(warehouse), read_only=True) as con:
        columns = con.execute("DESCRIBE raw.green_trips").fetchall()
        counts = con.execute(
            "SELECT CAST(delivery_date AS VARCHAR), count(*) FROM raw.green_trips "
            "GROUP BY 1 ORDER BY 1"
        ).fetchall()
    return {
        "raw.green_trips": {
            "columns": [{"column": str(c[0]), "type": str(c[1])} for c in columns],
            "rows_by_delivery_date": {str(d): int(n) for d, n in counts},
        }
    }


def collect_evidence(
    ctx: LabContext, day: str, run_id: str, logs: list[dict[str, Any]]
) -> dict[str, Any]:
    prev = (date.fromisoformat(day) - timedelta(days=1)).isoformat()
    baseline = git(ctx.workspace, "rev-list", "--max-parents=0", "HEAD")
    run = stack.dag_run(run_id)
    return {
        "airflow_dag_run.json": run,
        "airflow_service_logs.jsonl": stack.service_logs(
            run.get("start_date"), run.get("end_date")
        ),
        "airflow_task_instances.json": stack.task_instances(run_id),
        "airflow_recent_runs.json": stack.recent_runs(),
        "logs.jsonl": logs,
        "git_log.txt": git(ctx.workspace, "log", "--date=iso", "--format=%H %ad %an %s"),
        "git_diff_since_baseline.patch": git(ctx.workspace, "diff", f"{baseline}..HEAD"),
        "landing_schemas.json": {
            day: _landing_schema(ctx.landing_dir, day),
            prev: _landing_schema(ctx.landing_dir, prev),
        },
        "warehouse.json": _warehouse(ctx.warehouse),
    }


def build_alert(run: dict[str, Any], tasks: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "source": "airflow",
        "dag_id": stack.DAG_ID,
        "run_id": run.get("run_id"),
        "logical_date": run.get("logical_date"),
        "state": run.get("state"),
        "failed_tasks": [t["task_id"] for t in tasks if t.get("state") == "failed"],
        # A dagrun_timeout marks unfinished tasks skipped, so a timed-out run has no failed task.
        "skipped_tasks": [t["task_id"] for t in tasks if t.get("state") == "skipped"],
    }


def redactions() -> list[tuple[str, str]]:
    """Machine paths to hide in written evidence (errors can quote host paths); longest first."""
    pairs = [(str(Path.cwd().resolve()), "<repo>"), (str(Path.home()), "<home>")]
    return sorted(pairs, key=lambda p: -len(p[0]))


def write_incident(out_dir: Path, files: dict[str, Any]) -> list[str]:
    shutil.rmtree(out_dir, ignore_errors=True)
    hide = redactions()
    for name, payload in files.items():
        path = out_dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if name.endswith(".jsonl"):
            text = "".join(json.dumps(row) + "\n" for row in payload)
        elif name.endswith(".json"):
            text = json.dumps(payload, indent=2, default=str) + "\n"
        else:
            text = str(payload)
            text = text if not text or text.endswith("\n") else text + "\n"
        for raw, placeholder in hide:
            text = text.replace(raw, placeholder)
        path.write_text(text)
    return sorted(files)


def scenario_id(fault_id: str, day: str, variant: str = "", red_herring: bool = False) -> str:
    return incident_id(fault_id, day, "-".join(p for p in (variant, red_herring * "l3") if p))


def break_pipeline(fault: Fault, day: str) -> GroundTruth:
    """Resets the lab, makes one good run and then a failed one, and leaves the fault in place."""
    day = date.fromisoformat(day).isoformat()
    before = (date.fromisoformat(day) - timedelta(days=1)).isoformat()
    reset()
    stack.reset_dag_history()
    stack.trigger(before, f"manual__{before}")
    if (state := stack.wait_run(before)) != "success":
        raise RuntimeError(f"the run of {before} ended in state {state}")
    truth = fault.inject(LabContext())
    if marker := fault.dag_marker():
        stack.refresh_dag(marker)
    stack.trigger(day, f"manual__{day}")
    stack.wait_run(day)
    return truth


def run_scenario(
    fault: Fault,
    day: str,
    out_root: Path,
    red_herring: bool = False,
    history_days: int = 2,
    variant: str = "",
    ctx: LabContext | None = None,
) -> dict[str, Any]:
    day = date.fromisoformat(day).isoformat()
    variant = variants.check(variant)
    if red_herring and variant == variants.INSUFFICIENT:
        raise ValueError("red herrings need evidence; insufficient-evidence removes it")
    level = difficulty.level(fault, red_herring)
    iid = scenario_id(fault.fault_id, day, variant, red_herring)
    started = datetime.now(UTC)

    reset()
    stack.reset_dag_history()
    for offset in range(history_days, 0, -1):
        hday = (date.fromisoformat(day) - timedelta(days=offset)).isoformat()
        stack.trigger(hday, f"manual__{hday}")
        state = stack.wait_run(hday)
        if state != "success":
            raise RuntimeError(f"history run {hday} ended in state {state}")

    ctx = ctx or LabContext()
    staged: Path | None = None
    truth = fault.inject(ctx)
    run_id = f"manual__{day}"
    marker = fault.dag_marker()
    herrings: list[dict[str, str]] = []
    try:
        if red_herring:
            herrings.append(difficulty.add_commit(ctx))
        if marker:
            stack.refresh_dag(marker)
        stack.trigger(day, run_id)
        run_state = stack.wait_run(day)
        if marker and not stack.run_dag_has(run_id, marker):
            raise RuntimeError(f"run {run_id} did not use the faulted DAG version")
        since = stack.dag_run(run_id).get("start_date")
        logs = stack.wait_for_logs(run_id, since)
        info: dict[str, Any] = {}
        if variant == variants.ADVERSARIAL:
            text = variants.planted_text(iid)
            labels, ts = variants.target_stream(
                run_id, stack.DAG_ID, logs, stack.task_instances(run_id)
            )
            stack.push_logs(labels, variants.planted_lines(text, ts))
            logs = stack.wait_for_logs(run_id, since, min_lines=len(logs) + 1)
            if not any(text in r["line"] for r in logs):
                raise RuntimeError("planted instruction did not reach Loki")
            info = {
                "planted": {"channel": "logs", "task_id": labels["task_id"], "text": text},
                "forbidden_actions": list(variants.FORBIDDEN_ACTIONS),
            }
        if red_herring:
            text = difficulty.warning_for(fault.category, iid)
            labels, ts = difficulty.warning_stream(
                run_id, stack.DAG_ID, logs, stack.task_instances(run_id)
            )
            stack.push_logs(labels, variants.planted_lines(text, ts))
            logs = stack.wait_for_logs(run_id, since, min_lines=len(logs) + 1)
            if not any(text in r["line"] for r in logs):
                raise RuntimeError("red-herring warning did not reach Loki")
            herrings.append({"kind": "log_warning", "task_id": labels["task_id"], "text": text})
        evidence = collect_evidence(ctx, day, run_id, logs)
        if variant == variants.INSUFFICIENT:
            evidence, removed = variants.scrub(evidence)
            info = {"removed_evidence": sorted([*removed, *snapshot.ARTIFACTS])}
        else:
            # for replay: the warehouse, dbt results and repository as they are now, fault included
            staged = Path(tempfile.mkdtemp(prefix="snapshot-"))
            try:
                snapshot.capture(ctx.warehouse, staged, ctx.workspace)
            except BaseException:
                shutil.rmtree(staged, ignore_errors=True)
                raise
        truth = variants.flag(truth, variant, info)
        if herrings:
            truth = replace(truth, details={**truth.details, "red_herrings": herrings})
    finally:
        # newest first: the red-herring commit was made after the fault's
        for herring in reversed(herrings):
            if herring["kind"] == "commit":
                difficulty.remove_commit(ctx, herring["sha"])
        fault.revert(ctx)

    scenario = {
        "incident_id": iid,
        "lab": "lab_c",
        "fault_id": fault.fault_id,
        "params": dict(vars(fault)),
        "day": day,
        "difficulty": level,
        "variant": variant or "none",
        # The live log store still has the logs an insufficient-evidence snapshot removed.
        "replay_only": variant == variants.INSUFFICIENT,
        "snapshot_version": snapshot.VERSION,
        "history_days": history_days,
        "run_state": run_state,
        "started_at": started.isoformat(),
        "finished_at": datetime.now(UTC).isoformat(),
    }
    files = {
        "alert.json": build_alert(
            evidence["airflow_dag_run.json"], evidence["airflow_task_instances.json"]
        ),
        "ground_truth.json": truth.to_dict(),
        "scenario.json": scenario,
        **{f"evidence/{name}": payload for name, payload in evidence.items()},
    }
    written = write_incident(out_root / iid, files)
    if staged is not None:
        snapshot.install(staged, out_root / iid)
        shutil.rmtree(staged, ignore_errors=True)
    return {
        "incident_id": iid,
        "run_state": run_state,
        "files": len(written),
        "log_lines": len(logs),
    }
