"""The structured finding every configuration returns: agent, single prompt and rules (FR-AG2)."""

from __future__ import annotations

from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from lab.faults.base import Category


class Claim(BaseModel):
    """One statement of the report and the ids of the tool calls that support it (FR-AG3)."""

    model_config = ConfigDict(extra="forbid")

    text: str = Field(min_length=1, max_length=1000)
    citations: list[str] = Field(default_factory=list)


class Finding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    abstain: bool = Field(description="True when the evidence does not support any one cause")
    category: Category | None = Field(default=None, description="Root-cause category")
    location: str | None = Field(
        default=None,
        max_length=500,
        description="Where the cause is: a file with its commit, a table, or an external system",
    )
    confidence: float = Field(ge=0, le=1)
    summary: str = Field(min_length=1, max_length=2000)
    claims: list[Claim] = Field(default_factory=list)
    proposed_fix: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def _category_unless_abstaining(self) -> Self:
        if not self.abstain and self.category is None:
            raise ValueError("a finding needs a category unless it abstains")
        return self


class Usage(BaseModel):
    """What an investigation has used, checked against its limits (SAFE-6)."""

    tool_calls: int = 0
    model_calls: int = 0
    tokens: int = 0
    seconds: float = 0
    max_prompt_tokens: int = 0


class Report(BaseModel):
    """The outcome of one investigation. An escalation keeps whatever was found so far."""

    status: Literal["finding", "abstained", "escalated"]
    reason: str | None = None  # why it abstained or escalated
    finding: Finding
    checked: list[str]  # every tool call as "id: tool(arguments)", with failures marked
    evidence: dict[str, str] = Field(default_factory=dict)  # what each call returned, by id
    hypotheses: list[dict[str, Any]]
    dropped_claims: int = 0  # claims without a valid citation, removed (FR-AG3)
    usage: Usage
    prompt_version: str
    models: dict[str, str]
