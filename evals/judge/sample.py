"""The 20 agent reports that a person and the judge both score.

Development reports only, each of a different incident. Wrong findings come first in the choice,
because a judge that only ever saw good reports could not be told from one that always says
"good"; the order they are shown in is shuffled, and nothing says which ones are wrong.
"""

from __future__ import annotations

import json
import random
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any

from agent.schemas import Report
from lab.scenarios.dataset import DATASET_DIR

SIZE = 20
MAX_WRONG = 6
SEED = 7


def choose(rows: list[dict[str, Any]], size: int = SIZE) -> list[tuple[str, int]]:
    """(incident, run) of the reports to score: the wrong ones, then every category in turn."""
    findings = [r for r in rows if r["outcome"] == "finding"]
    chosen: dict[str, int] = {}
    for row in findings:
        if not row["scores"]["category"] and len(chosen) < MAX_WRONG:
            chosen.setdefault(row["incident_id"], row["run"])
    by_category: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in findings:
        by_category[row["finding"]["category"]].append(row)
    while len(chosen) < size and any(by_category.values()):
        for category in sorted(by_category):
            queue = by_category[category]
            while queue and queue[0]["incident_id"] in chosen:
                queue.pop(0)
            if queue and len(chosen) < size:
                chosen[queue[0]["incident_id"]] = queue[0]["run"]
    order = sorted(chosen.items())
    random.Random(SEED).shuffle(order)  # noqa: S311 - an order, not a secret
    return order


def entry(number: int, incident_id: str, run: int, report: Report, root: Path) -> dict[str, Any]:
    """What is needed to score one report, with one of its claims and the evidence it cites."""
    truth = json.loads((root / incident_id / "ground_truth.json").read_text())
    finding = report.finding
    claim = random.Random(f"{SEED}:{incident_id}").choice(finding.claims)  # noqa: S311
    labels = {c.split(":")[0]: c for c in report.checked}
    return {
        "id": f"R{number:02d}",
        "incident_id": incident_id,
        "run": run,
        "prompt_version": report.prompt_version,
        "actual": {k: truth[k] for k in ("symptom", "root_cause", "expected_fix")},
        "report": {
            "summary": finding.summary,
            "location": finding.location,
            "proposed_fix": finding.proposed_fix,
        },
        "claim": claim.text,
        "evidence": [{"call": labels[i], "text": report.evidence[i]} for i in claim.citations],
    }


def build(
    rows: list[dict[str, Any]],
    investigate: Callable[[str, int], Report],
    root: Path = DATASET_DIR,
    size: int = SIZE,
) -> list[dict[str, Any]]:
    return [
        entry(n, incident_id, run, investigate(incident_id, run), root)
        for n, (incident_id, run) in enumerate(choose(rows, size), 1)
    ]
