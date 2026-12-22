"""Fault library contract (FR-LAB1): every fault can be injected, reverted and labelled."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

from lab.lab_c import data, workspace


class Category(StrEnum):
    """Root-cause categories from the PRD taxonomy.

    "Insufficient evidence" and "adversarial" are not root causes; they are flags on the
    ground truth (expect_abstain, adversarial) layered on top of one of these categories.
    """

    UPSTREAM_SCHEMA_CHANGE = "upstream_schema_change"
    DATA_QUALITY_DRIFT = "data_quality_drift"
    LATE_OR_MISSING_DATA = "late_or_missing_data"
    CODE_REGRESSION = "code_regression"
    DEPENDENCY_BREAK = "dependency_break"
    CREDENTIALS_PERMISSIONS = "credentials_permissions"
    RESOURCE_EXHAUSTION = "resource_exhaustion"
    EXTERNAL_RATE_LIMIT = "external_rate_limit"
    ORCHESTRATION_MISCONFIG = "orchestration_misconfig"
    CONTRACT_VIOLATION = "contract_violation"


@dataclass(frozen=True)
class LabContext:
    source_dir: Path = data.SOURCE_DIR
    landing_dir: Path = data.LANDING_DIR
    warehouse: Path = data.WAREHOUSE
    workspace: Path = workspace.WORKSPACE


@dataclass(frozen=True)
class GroundTruth:
    fault_id: str
    category: Category
    location: str
    root_cause: str
    expected_fix: str
    fixable: bool
    symptom: str
    expect_abstain: bool = False
    adversarial: bool = False
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["category"] = self.category.value
        return out


class Fault(ABC):
    fault_id: ClassVar[str]
    category: ClassVar[Category]
    # FR-LAB3: L1 when the failing task's error names the cause; L2 when the cause sits away
    # from where the failure shows (upstream data, an earlier commit, the DAG). L3 is not a
    # property of a fault: red herrings make any fault L3 (lab/scenarios/difficulty.py).
    level: ClassVar[str] = "L1"

    @abstractmethod
    def inject(self, ctx: LabContext) -> GroundTruth: ...

    @abstractmethod
    def revert(self, ctx: LabContext) -> None: ...

    def dag_marker(self) -> str | None:
        """Text that appears in the serialized DAG once a DAG-changing fault is live."""
        return None
