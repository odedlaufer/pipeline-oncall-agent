"""What the models are asked to return, and how it is read.

The schemas have no length limits: the model runner turns them into a grammar, and long limits
make that grammar huge. Everything is checked here instead. Only an invalid decision is repaired;
invalid notes along the way (triage, hypotheses, verdicts) are left out.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError

from agent.checks import CHECKS, NO_CHECK
from agent.prompts import CATEGORIES, INSUFFICIENT
from agent.schemas import Claim, Finding
from gateway.client import Reply
from lab.faults.base import Category

MAX_HYPOTHESES = 3

_TEXT = {"type": "string"}
_NUMBER = {"type": "number"}


def _object(**properties: Any) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }


def _choice(values: Collection[str]) -> dict[str, Any]:
    return {"type": "string", "enum": list(values)}


TRIAGE = _object(symptom=_TEXT, failed_asset=_TEXT)
HYPOTHESES = _object(
    hypotheses={
        "type": "array",
        "minItems": 1,
        "maxItems": MAX_HYPOTHESES,
        "items": _object(
            cause=_TEXT,
            category=_choice(CATEGORIES),
            location=_TEXT,
            confirms=_TEXT,
            refutes=_TEXT,
            confidence=_NUMBER,
            check=_choice([*CHECKS, NO_CHECK]),
            check_argument=_TEXT,
        ),
    }
)


def verdicts(ids: list[str]) -> dict[str, Any]:
    item = _object(
        id=_choice(ids),
        reason=_TEXT,
        verdict=_choice(["supports", "refutes", "unclear"]),
        confidence=_NUMBER,
    )
    return _object(verdicts={"type": "array", "minItems": 1, "maxItems": len(ids), "items": item})


def decision(ids: list[str], categories: Collection[str] = tuple(CATEGORIES)) -> dict[str, Any]:
    claim = _object(text=_TEXT, citations={"type": "array", "maxItems": 4, "items": _choice(ids)})
    return _object(
        summary=_TEXT,
        claims={"type": "array", "maxItems": 4, "items": claim},
        category=_choice([*categories, INSUFFICIENT]),
        location=_TEXT,
        confidence=_NUMBER,
        proposed_fix=_TEXT,
    )


class _Triage(BaseModel):
    symptom: str
    failed_asset: str


class _Hypothesis(BaseModel):
    cause: str = Field(min_length=1)
    category: Category
    location: str
    confirms: str
    refutes: str
    confidence: float = Field(ge=0, le=1)
    check: str
    check_argument: str


class _Hypotheses(BaseModel):
    hypotheses: list[_Hypothesis]


class _Verdict(BaseModel):
    id: str
    reason: str
    verdict: Literal["supports", "refutes", "unclear"]
    confidence: float = Field(ge=0, le=1)


class _Verdicts(BaseModel):
    verdicts: list[_Verdict]


class _Decision(BaseModel):
    summary: str = Field(min_length=1)
    claims: list[Claim]
    category: str
    location: str
    confidence: float = Field(ge=0, le=1)
    proposed_fix: str


def parse_triage(reply: Reply) -> tuple[str, str]:
    try:
        answer = _Triage.model_validate_json(reply.content)
    except ValidationError:
        return "", ""
    return answer.symptom.strip()[:600], answer.failed_asset.strip().strip("`\"'")[:200]


def parse_hypotheses(reply: Reply, first: int) -> list[dict[str, Any]]:
    try:
        found = _Hypotheses.model_validate_json(reply.content).hypotheses[:MAX_HYPOTHESES]
    except ValidationError:
        return []
    return [
        h.model_dump(mode="json")
        | {"id": f"H{n}", "verdict": None, "reason": None, "checked_by": None}
        for n, h in enumerate(found, first)
    ]


def new_only(known: list[dict[str, Any]], proposed: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The proposals that are not an earlier one again, with the same check."""

    def key(h: dict[str, Any]) -> tuple[str, str, str]:
        return h["category"], h["check"], h["check_argument"].strip()

    seen = {key(h) for h in known}
    return [h for h in proposed if key(h) not in seen]


def judge(
    hypotheses: list[dict[str, Any]], reply: Reply, failed: Collection[str] = ()
) -> list[dict[str, Any]]:
    """The hypotheses with their verdicts. One that was never judged is unclear and worth nothing;
    one refuted by a check that failed (failed: ids of failed calls) is unclear."""
    try:
        found = {v.id: v for v in _Verdicts.model_validate_json(reply.content).verdicts}
    except ValidationError:
        found = {}
    judged = []
    for h in hypotheses:
        if v := found.get(h["id"]):
            h = h | {"verdict": v.verdict, "reason": v.reason[:600], "confidence": v.confidence}
        elif not h["verdict"]:
            h = h | {"verdict": "unclear", "confidence": 0.0}
        if h["verdict"] == "refutes" and h["checked_by"] in failed:
            h = h | {"verdict": "unclear"}
        judged.append(h)
    return judged


def best(hypotheses: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The best-supported hypothesis, the first of equals; None when none of them stands."""
    standing = [h for h in hypotheses if h["verdict"] in ("supports", "unclear")]
    return max(standing, key=lambda h: (h["verdict"] == "supports", h["confidence"]), default=None)


def describe(h: dict[str, Any]) -> str:
    lines = [f"{h['id']} ({h['category']} at {h['location']}): {h['cause']}"]
    if h["verdict"]:
        reason = h["reason"] or "no reason given"
        lines.append(f"  judged: {h['verdict']}, confidence {h['confidence']}: {reason}")
    else:
        lines.append(f"  confirmed if: {h['confirms']}\n  refuted if: {h['refutes']}")
        if h["checked_by"]:
            lines.append(f"  its check: {h['checked_by']}")
    return "\n".join(lines)


def cited(claims: list[Claim], ids: Collection[str]) -> list[Claim]:
    """The claims with a real citation, without the citations of calls that were not made."""
    valid = [
        c.model_copy(update={"citations": [i for i in dict.fromkeys(c.citations) if i in ids]})
        for c in claims
    ]
    return [c for c in valid if c.citations]


def parse_decision(
    reply: Reply, ids: Collection[str], categories: Collection[str] = tuple(CATEGORIES)
) -> Finding:
    """The finding; ValueError or ValidationError says what the model has to correct."""
    if reply.finish_reason == "length":
        raise ValueError("the answer was cut because it is too long; be shorter")
    answer = _Decision.model_validate_json(reply.content)
    abstain = answer.category == INSUFFICIENT
    if not abstain and answer.category not in categories:
        raise ValueError(f"{answer.category!r} is not one of: {', '.join(categories)}")
    if not abstain and not cited(answer.claims, ids):
        raise ValueError(f"no claim cites a tool result; the ids are {', '.join(sorted(ids))}")
    return Finding(
        abstain=abstain,
        category=None if abstain else Category(answer.category),
        location=None if abstain else (answer.location.strip()[:500] or None),
        confidence=answer.confidence,
        summary=answer.summary[:2000],
        claims=answer.claims,
        proposed_fix=answer.proposed_fix.strip()[:2000] or None,
    )


def why_abstain(
    finding: Finding,
    hypotheses: list[dict[str, Any]],
    solid: Collection[str],
    min_confidence: float,
) -> str | None:
    """The reason to abstain (FR-AG4), or None when the finding stands."""
    if finding.abstain:
        return "the evidence does not support one cause"
    if finding.confidence < min_confidence:
        return f"confidence {finding.confidence} is below {min_confidence}"
    if hypotheses:
        top = best(hypotheses)
        if top is None:
            return "the evidence conflicts: every candidate was refuted when it was tested"
        if top["confidence"] < min_confidence:
            return f"the best candidate has confidence {top['confidence']}, below {min_confidence}"
    if not any(i in solid for c in finding.claims for i in c.citations):
        return "no claim rests on a result that shows a cause"
    return None


_KNOWN = re.compile(r"unknown asset .*?; known: (.+)")


def closest_asset(name: str, error: str) -> str | None:
    """The known asset that a name contains, e.g. the model in a dbt test's name. The lineage
    server lists the known assets when it refuses an unknown one."""
    found = _KNOWN.search(error)
    known = found[1].split(", ") if found else []
    inside = [a for a in known if a.rsplit(".", 1)[-1].lower() in name.lower()]
    return max(inside, key=lambda a: len(a.rsplit(".", 1)[-1]), default=None)


def partial(reason: str, hypotheses: list[dict[str, Any]]) -> Finding:
    """What an escalation can still say: the best candidate, as a candidate."""
    standing = [h for h in hypotheses if h["verdict"] != "refutes"]
    summary = f"Escalated: {reason}."
    if standing:
        best = max(standing, key=lambda h: float(h["confidence"]))
        summary += f" Not confirmed, but most likely so far: {best['cause']}"
    return Finding(abstain=True, confidence=0, summary=summary[:2000])


@dataclass(frozen=True)
class GoodRun:
    day: str
    started: str


_RUN = re.compile(r"^(\d{4}-\d{2}-\d{2}) success \(run .*, started (\S+)\)$", re.M)


def last_good_run(runs: str, before: str) -> GoodRun | None:
    """The newest successful run of an earlier day, from the shortened list_runs result."""
    good = [GoodRun(day, start) for day, start in _RUN.findall(runs) if day < before]
    return max(good, key=lambda r: r.day, default=None)


def commit_ids(commits: str) -> list[str]:
    return re.findall(r"^([0-9a-f]{10}) ", commits, re.M)
