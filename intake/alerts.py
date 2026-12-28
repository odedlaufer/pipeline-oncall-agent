"""Alerts from any source, in one shape (FR-IN2).

What arrives is untrusted: ids are checked against a strict pattern, because they end up in API
paths, log queries and prompts, and unknown fields are dropped.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Any

from pydantic import AwareDatetime, BaseModel, Field, StringConstraints

Id = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.:+-]*$", max_length=250)]


class Alert(BaseModel):
    source: Id
    pipeline: Id
    run_id: Id
    logical_date: AwareDatetime
    state: Id = "failed"
    asset: Id | None = None
    failed_tasks: list[Id] = Field(default_factory=list, max_length=100)
    skipped_tasks: list[Id] = Field(default_factory=list, max_length=100)

    def for_agent(self) -> dict[str, Any]:
        """The alert as the agent reads it, the same shape as in the recorded incidents."""
        return {
            "source": self.source,
            "dag_id": self.pipeline,
            "run_id": self.run_id,
            "logical_date": self.logical_date.astimezone(UTC).isoformat(),
            "state": self.state,
            "failed_tasks": self.failed_tasks,
            "skipped_tasks": self.skipped_tasks,
        }


class AirflowAlert(BaseModel):
    """What infra/airflow/plugins/oncall_alerts.py sends."""

    dag_id: Id
    run_id: Id
    logical_date: datetime
    state: Id = "failed"

    def alert(self) -> Alert:
        date = self.logical_date
        return Alert(
            source="airflow",
            pipeline=self.dag_id,
            run_id=self.run_id,
            logical_date=date if date.tzinfo else date.replace(tzinfo=UTC),
            state=self.state,
        )


def parse(kind: str, payload: Any) -> Alert:
    """An alert from its JSON; ValueError (pydantic's ValidationError) when it is not valid."""
    if kind == "airflow":
        return AirflowAlert.model_validate(payload).alert()
    if kind == "generic":
        return Alert.model_validate(payload)
    raise ValueError(f"unknown kind of alert: {kind}")
