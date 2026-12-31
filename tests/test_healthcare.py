"""The incidents recorded from the healthcare project, replayed without a model."""

import asyncio
import json
from typing import Any

import pytest

from agent.schemas import Finding
from agent.tools import Toolbox, ToolResult
from evals import healthcare
from evals.replay.harness import replay
from evals.run import Answer
from evals.scorers import location_matches
from lab.faults.base import Category
from lab.scenarios.dataset import _leaks
from mcp_servers.common.platform import HEALTHCARE

ROOT = healthcare.INCIDENTS
NAMES = sorted(p.name for p in ROOT.iterdir())


def ask(name: str, *calls: tuple[str, dict[str, Any]]) -> list[ToolResult]:
    async def run() -> list[ToolResult]:
        async with Toolbox(opened.servers) as tools:
            return [await tools.call(tool, arguments) for tool, arguments in calls]

    with replay(ROOT / name) as opened:
        return asyncio.run(run())


@pytest.mark.parametrize("name", NAMES)
def test_only_the_dbt_step_fails_and_no_patient_is_identified(name: str) -> None:
    incident = ROOT / name
    assert json.loads((incident / "alert.json").read_text())["failed_tasks"] == ["cdm_build"]
    Category(json.loads((incident / "ground_truth.json").read_text())["category"])
    tables = json.loads((incident / "evidence/warehouse/_index.json").read_text())
    assert {t.split(".")[0] for t in tables} <= set(HEALTHCARE.schemas)
    assert "deid.person_map" not in tables
    texts = [
        p for p in incident.rglob("*") if p.is_file() and p.suffix not in (".parquet", ".bundle")
    ]
    assert not [p for p in texts if _leaks(p.read_text())]


def test_a_dbt_test_in_its_own_file_shows_as_failing_on_the_tables_it_reads() -> None:
    (result,) = ask(
        "healthcare__visit_ends_early", ("get_check_results", {"asset": "visit_occurrence"})
    )
    failing = {c["check"]: c["status"] for c in json.loads(result.body)["failing_now"]}
    assert failing["visit_ends_on_or_after_it_starts"] == "fail"


def test_the_evidence_shows_every_cause() -> None:
    (diffs,) = ask("healthcare__onset_only", ("recent_commits", {}))
    assert "simplify when a clinical record starts" in diffs.body
    (rows,) = ask(
        "healthcare__visit_ends_early",
        (
            "run_readonly_sql",
            {"sql": "SELECT count(*) AS n FROM deid.encounter WHERE end_at < start_at"},
        ),
    )
    assert json.loads(rows.body)["rows"] == [[1]]
    run = {"run_id": "manual__2026-12-30"}
    (log,) = ask("healthcare__vocabulary_grant_revoked", ("get_error_context", run))
    assert "permission denied for table concept" in log.body and "\x1b" not in log.body


def test_sql_cannot_reach_the_identified_schemas() -> None:
    (blocked,) = ask(NAMES[0], ("run_readonly_sql", {"sql": "SELECT * FROM raw_phi.patient"}))
    assert not blocked.ok and "raw_phi" in blocked.body


def test_the_location_of_a_healthcare_source() -> None:
    assert location_matches("deid.encounter", "source:deid.encounter")
    assert not location_matches("cdm.visit_occurrence", "source:deid.encounter")
    assert not location_matches("the landing files", "source:deid.encounter")


def test_the_location_of_a_permission() -> None:
    label = "external:postgres vocab.concept"
    assert location_matches("concept table", label) and location_matches("vocab.concept", label)
    assert not location_matches("external system", label)
    assert not location_matches("dbt/models/stage/concept.sql", label)


@pytest.mark.parametrize("name", NAMES)
def test_the_tables_of_the_last_good_run_are_still_there(name: str) -> None:
    tables = json.loads((ROOT / name / "evidence/warehouse/_index.json").read_text())
    assert "marts.researcher_readmissions_by_year" in tables


def test_the_page_lists_every_incident(monkeypatch: pytest.MonkeyPatch) -> None:
    finding = Finding(
        abstain=False,
        category=Category.CODE_REGRESSION,
        location="dbt/models/stage/clinical_events.sql",
        confidence=0.9,
        summary="A commit dropped the recorded date.",
        claims=[],
        proposed_fix="Revert it.",
    )
    monkeypatch.setattr(healthcare, "ask_agent", lambda *_: Answer(finding, 40.0, 100, []))
    page = healthcare.render(healthcare.evaluate(None, runs=2))
    assert page.count("2 of 2 | 2 of 2 | 0 |") == 1 and page.count("0 of 2 | 0 of 2 | 0 |") == 2
