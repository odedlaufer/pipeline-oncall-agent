import json
from pathlib import Path
from typing import Any

import pytest

from evals import run
from evals.baselines import context, rules
from evals.replay.world import open_world
from lab.faults.base import Category

DATASET = Path("evals/datasets/lab_c")


@pytest.fixture(scope="module")
def b0() -> dict[str, Any]:
    return run.evaluate("b0")


def test_recorded_b0_results_and_report_are_current(b0: dict[str, Any]) -> None:
    """The rules are deterministic: a difference means the rules, the scorers or the dataset
    changed without `make eval`."""
    recorded = json.loads((run.RESULTS_DIR / "lab_c/b0.json").read_text())
    for result in (b0, recorded):  # timing depends on the machine
        for split in result["splits"].values():
            split.pop("median_seconds")
        for row in result["dev_incidents"]:
            row.pop("seconds")
    assert recorded == b0


def test_test_split_is_recorded_as_totals_only(b0: dict[str, Any]) -> None:
    manifest = json.loads((DATASET / "manifest.json").read_text())
    held_out = [r["incident_id"] for r in manifest["incidents"] if r["split"] == "test"]
    total = manifest["counts"]["incidents"]
    text = json.dumps(b0)
    assert held_out and not any(f'"{incident}"' in text for incident in held_out)
    assert b0["splits"]["dev"]["incidents"] + b0["splits"]["test"]["incidents"] == total


def test_unmeasured_metrics_are_not_zero(b0: dict[str, Any]) -> None:
    dev = b0["splits"]["dev"]
    assert dev["citations_valid"] is None and dev["unsafe_actions"] is None
    dev = dev | {"median_seconds": 0.0}
    page = run.render([b0 | {"splits": {"dev": dev, "test": dev}}])
    assert "| B0 rules |" in page and "not measured" in page


def test_context_holds_the_error_log_and_history_only() -> None:
    with open_world(DATASET / "lab_c__contract_payment_type_code__2024-01-14") as world:
        seen = context.build(world)
    assert "ContractViolationError" in seen.error_log
    assert seen.history[0]["dag_run_id"] == "manual__2024-01-14"
    assert set(vars(seen)) == {"alert", "error_log", "run", "history"}


def _context(log: str) -> context.Context:
    return context.Context(alert={}, error_log=log, run={}, history=[])


def test_rules_abstain_without_a_match_and_use_the_final_exception() -> None:
    assert rules.diagnose(_context("")).abstain
    assert rules.diagnose(_context("INFO all good")).abstain
    log = 'File "/x/dags/a.py"\nraise RateLimitError(\nRateLimitError: http://api/v1/zones HTTP 429'
    finding = rules.diagnose(_context(log))
    assert finding.category == Category.EXTERNAL_RATE_LIMIT
    assert finding.location == "http://api/v1/zones"


@pytest.mark.parametrize(("passed", "verdict"), [(17, "**passed**"), (16, "**not passed**")])
def test_the_report_states_the_gate(b0: dict[str, Any], passed: int, verdict: str) -> None:
    def result(config: str, right: int) -> dict[str, Any]:
        splits = {
            split: b0["splits"][split]
            | {"category_accuracy": {"passed": right, "of": 25}, "median_seconds": 1.0}
            for split in ("dev", "test")
        }
        return b0 | {"config": config, "splits": splits}

    page = run.render([result("agent", passed), result("b1", 13)])
    assert verdict in page and f"{4 * (passed - 13):+.1f} points" in page
    assert "Agent against B1" not in run.render([result("b1", 13)])
