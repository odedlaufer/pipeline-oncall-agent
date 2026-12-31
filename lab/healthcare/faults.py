"""The three ways the healthcare pipeline is broken, each with its label."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from lab.faults.base import Category, GroundTruth

MODEL = "dbt/models/stage/clinical_events.sql"


@dataclass(frozen=True)
class Scene:
    """What a fault can change before the run that fails."""

    workspace: Path
    patients: Path  # the folder with the FHIR resources that will be delivered
    commit: Callable[[str], str]  # the message -> the new commit's id
    sql: Callable[[str], Any]


def _edit(path: Path, old: str, new: str) -> None:
    text = path.read_text()
    if text.count(old) != 1:
        raise ValueError(f"{path.name} has {text.count(old)} times: {old}")
    path.write_text(text.replace(old, new))


def onset_only(scene: Scene) -> GroundTruth:
    """A commit drops the fallback for conditions that have no onset."""
    _edit(
        scene.workspace / MODEL,
        "coalesce(onset_at, recorded_at) as start_at",
        "onset_at as start_at",
    )
    sha = scene.commit("refactor(cdm): simplify when a clinical record starts")
    return GroundTruth(
        fault_id="onset_only",
        category=Category.CODE_REGRESSION,
        location=f"{MODEL}@{sha[:10]}",
        root_cause="A commit takes a condition's start from onset_at alone. Conditions with only a "
        "recorded date have no start any more and are left out of the CDM",
        expected_fix="Restore coalesce(onset_at, recorded_at)",
        fixable=True,
        symptom="cdm_build fails: dbt test every_dated_record_is_routed",
    )


def visit_ends_early(scene: Scene) -> GroundTruth:
    """The hospital delivers a visit that ends an hour before it starts."""
    path = scene.patients / "fhir.json"
    data = json.loads(path.read_text())
    data["hospital_a"]["Encounter"][0]["period"]["end"] = "2020-01-10T08:00:00Z"
    path.write_text(json.dumps(data))
    return GroundTruth(
        fault_id="visit_ends_early",
        category=Category.DATA_QUALITY_DRIFT,
        location="source:deid.encounter",
        root_cause="hospital_a delivered an encounter that ends before it starts",
        expected_fix="Quarantine the encounter and raise it with the hospital",
        fixable=False,
        symptom="cdm_build fails: dbt test visit_ends_on_or_after_it_starts",
    )


def vocabulary_grant_revoked(scene: Scene) -> GroundTruth:
    """The role dbt runs as may no longer read the vocabulary."""
    scene.sql("REVOKE SELECT ON vocab.concept FROM engineer")
    return GroundTruth(
        fault_id="vocabulary_grant_revoked",
        category=Category.CREDENTIALS_PERMISSIONS,
        location="external:postgres vocab.concept",
        root_cause="The engineer role lost SELECT on vocab.concept",
        expected_fix="GRANT SELECT ON vocab.concept TO engineer",
        fixable=False,
        symptom="cdm_build fails: permission denied for table concept",
    )


FAULTS = (onset_only, visit_ends_early, vocabulary_grant_revoked)
