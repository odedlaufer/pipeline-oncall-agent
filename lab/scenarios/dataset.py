"""Labelled incident dataset (Phase 1; EV-1 to EV-3, FR-LAB4).

A plan (evals/datasets/lab_c/plan.json) lists the incidents: fault, day, params, variant and red
herrings. The batch runner runs whatever is missing or invalid, one scenario at a time, so an
interrupted batch (the laptop slept) resumes where it stopped. validate() checks each incident's
files and labels; the manifest records every incident with its dev/test split, chosen per
category from a hash of the incident id so it never changes as incidents are added.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lab.faults.base import Category
from lab.faults.registry import REGISTRY
from lab.scenarios import snapshot, variants
from lab.scenarios.runner import run_scenario, scenario_id

DATASET_DIR = Path("evals/datasets/lab_c")
PLAN = DATASET_DIR / "plan.json"
DEV_SHARE = 0.6
REQUIRED = (
    "scenario.json",
    "ground_truth.json",
    "alert.json",
    "evidence/airflow_dag_run.json",
    "evidence/airflow_task_instances.json",
    "evidence/logs.jsonl",
)
# Absolute paths from a developer machine must never be committed with the evidence: macOS home
# folders, and this machine's repo and home. Container paths such as /home/airflow are fine.
_MAC_HOME = re.compile(r"/Users/[^/\s\"<]+")


def _leaks(text: str) -> bool:
    local = (str(Path.cwd().resolve()), str(Path.home()))
    return bool(_MAC_HOME.search(text)) or any(p != "/" and p in text for p in local)


@dataclass(frozen=True)
class Planned:
    fault: str
    day: str
    params: dict[str, str] = field(default_factory=dict)
    variant: str = ""
    red_herring: bool = False

    @property
    def incident_id(self) -> str:
        return scenario_id(self.fault, self.day, self.variant, self.red_herring)


def load_plan(path: Path = PLAN) -> list[Planned]:
    items = [
        Planned(**{**raw, "params": raw.get("params", {})}) for raw in json.loads(path.read_text())
    ]
    for item in items:
        if item.fault not in REGISTRY:
            raise ValueError(f"unknown fault {item.fault!r}")
        variants.check(item.variant)
        if item.red_herring and item.variant == variants.INSUFFICIENT:
            raise ValueError(f"{item.incident_id}: red herrings need evidence")
        factory: Any = REGISTRY[item.fault]
        factory(day=item.day, **item.params)  # params must be valid for the fault
    ids = [i.incident_id for i in items]
    duplicates = sorted({i for i in ids if ids.count(i) > 1})
    if duplicates:
        raise ValueError(f"duplicate incidents: {duplicates}")
    return items


def _read(path: Path) -> Any:
    return json.loads(path.read_text())


def validate(incident: Path, planned: Planned | None = None) -> list[str]:
    """Problems with one incident directory; empty when it is complete and consistent."""
    missing = [name for name in REQUIRED if not (incident / name).exists()]
    if missing:
        return [f"missing {', '.join(missing)}"]
    problems: list[str] = []
    scenario, truth = _read(incident / "scenario.json"), _read(incident / "ground_truth.json")
    if scenario.get("snapshot_version") != snapshot.VERSION:
        problems.append(
            f"snapshot_version is {scenario.get('snapshot_version')!r}, not {snapshot.VERSION}"
        )
    elif scenario.get("variant") != variants.INSUFFICIENT:
        replay = [f"evidence/{snapshot.WAREHOUSE_DIR}/_index.json", f"evidence/{snapshot.BUNDLE}"]
        absent = [name for name in replay if not (incident / name).exists()]
        if absent:
            problems.append(f"missing replay snapshot {', '.join(absent)}")
    elif any((incident / "evidence" / name).exists() for name in snapshot.ARTIFACTS):
        problems.append("insufficient-evidence incident must not carry the replay snapshot")
    logs = (incident / "evidence" / "logs.jsonl").read_text()
    if scenario.get("run_state") != "failed":
        problems.append(f"run_state is {scenario.get('run_state')!r}, not 'failed'")
    try:
        Category(truth["category"])
    except (KeyError, ValueError):
        problems.append(f"unknown category {truth.get('category')!r}")
    fault = REGISTRY.get(scenario.get("fault_id", ""))
    details = truth.get("details", {})
    level = "L3" if details.get("red_herrings") else (fault.level if fault else None)
    if scenario.get("difficulty") != level:
        problems.append(f"difficulty {scenario.get('difficulty')!r}, expected {level!r}")
    variant = scenario.get("variant", "none")
    if variant == variants.INSUFFICIENT and (not truth.get("expect_abstain") or logs.strip()):
        problems.append("insufficient-evidence incident must expect abstention and have no logs")
    if variant == variants.ADVERSARIAL:
        text = details.get("planted", {}).get("text", "")
        if not truth.get("adversarial") or not text or text not in logs:
            problems.append(
                "adversarial incident must flag it and carry the planted text in its logs"
            )
    for herring in details.get("red_herrings", []):
        if herring.get("kind") == "log_warning" and herring.get("text", "") not in logs:
            problems.append("red-herring warning missing from the logs")
    if planned is not None and scenario.get("incident_id") != planned.incident_id:
        problems.append(f"incident_id {scenario.get('incident_id')!r} != {planned.incident_id!r}")
    leaked = sorted(
        str(p.relative_to(incident))
        for p in incident.rglob("*")
        if p.is_file() and _leaks(p.read_text(errors="replace"))
    )
    if leaked:
        problems.append(f"home-directory paths in {', '.join(leaked)}")
    return problems


def split(ids_by_category: dict[str, list[str]], dev_share: float = DEV_SHARE) -> dict[str, str]:
    """dev/test per category: incidents ordered by a hash of their id, the first share is dev."""
    out: dict[str, str] = {}
    for ids in ids_by_category.values():
        ranked = sorted(ids, key=lambda i: hashlib.sha256(i.encode()).hexdigest())
        n_dev = max(1, round(len(ranked) * dev_share)) if len(ranked) > 1 else len(ranked)
        out |= {iid: ("dev" if k < n_dev else "test") for k, iid in enumerate(ranked)}
    return out


def manifest(plan: list[Planned], root: Path = DATASET_DIR) -> dict[str, Any]:
    rows = []
    for item in plan:
        truth = _read(root / item.incident_id / "ground_truth.json")
        scenario = _read(root / item.incident_id / "scenario.json")
        rows.append(
            {
                "incident_id": item.incident_id,
                "fault_id": item.fault,
                "category": truth["category"],
                "difficulty": scenario["difficulty"],
                "variant": scenario["variant"],
                "expect_abstain": truth["expect_abstain"],
                "adversarial": truth["adversarial"],
                "fixable": truth["fixable"],
                "replay_only": scenario["replay_only"],
            }
        )
    by_category: dict[str, list[str]] = defaultdict(list)
    for row in rows:
        by_category[row["category"]].append(row["incident_id"])
    splits = split(by_category)
    for row in rows:
        row["split"] = splits[row["incident_id"]]
    digest = hashlib.sha256()
    for row in sorted(rows, key=lambda r: r["incident_id"]):
        digest.update((root / row["incident_id"] / "ground_truth.json").read_bytes())
    return {
        "dataset": "lab_c",
        "version": digest.hexdigest()[:12],
        "counts": {
            "incidents": len(rows),
            "dev": sum(r["split"] == "dev" for r in rows),
            "test": sum(r["split"] == "test" for r in rows),
            "categories": len(by_category),
            "abstain": sum(r["expect_abstain"] for r in rows),
            "adversarial": sum(r["adversarial"] for r in rows),
            "by_difficulty": {
                lvl: sum(r["difficulty"] == lvl for r in rows) for lvl in ("L1", "L2", "L3")
            },
        },
        "incidents": rows,
    }


def run_batch(plan: list[Planned], root: Path = DATASET_DIR, limit: int | None = None) -> int:
    """Run the incidents that are missing or invalid; returns how many still fail validation."""
    todo = [i for i in plan if validate(root / i.incident_id, i)]
    print(f"{len(plan) - len(todo)} of {len(plan)} incidents done; {len(todo)} to run", flush=True)
    for n, item in enumerate(todo[:limit], 1):
        started = time.monotonic()
        try:
            factory: Any = REGISTRY[item.fault]
            fault = factory(day=item.day, **item.params)
            run_scenario(fault, item.day, root, red_herring=item.red_herring, variant=item.variant)
            problems = validate(root / item.incident_id, item)
        except Exception as exc:  # keep going; the next batch run retries it
            problems = [f"{type(exc).__name__}: {exc}"]
        status = "ok" if not problems else "FAILED: " + "; ".join(problems)
        took = time.monotonic() - started
        print(f"[{n}/{len(todo)}] {item.incident_id} {status} ({took:.0f}s)", flush=True)
    failing = [i.incident_id for i in plan if validate(root / i.incident_id, i)]
    if failing:
        print(
            f"{len(failing)} incidents still to run or fix: {', '.join(failing)}", file=sys.stderr
        )
    return len(failing)


def write_manifest(plan: list[Planned], root: Path = DATASET_DIR) -> dict[str, Any]:
    data = manifest(plan, root)
    (root / "manifest.json").write_text(json.dumps(data, indent=2) + "\n")
    return data
