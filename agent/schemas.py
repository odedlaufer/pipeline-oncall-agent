"""The structured finding every configuration returns: agent, single prompt and rules (FR-AG2)."""

from __future__ import annotations

from typing import Self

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
