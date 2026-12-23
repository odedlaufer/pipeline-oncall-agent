"""B0: keyword rules over the error log, mapped to categories. No LLM, no tools.

The rules are what an engineer would write from common error messages, tuned on the development
split only (EV-3). The first match wins, most specific first. With no match it abstains, so a run
that failed without any task error is out of its reach by design.
"""

from __future__ import annotations

import re

from agent.schemas import Finding
from evals.baselines.context import Context
from lab.faults.base import Category

RULES: tuple[tuple[Category, str], ...] = (
    (
        Category.CREDENTIALS_PERMISSIONS,
        r"Permission ?(?:Error|denied)|Access Denied|HTTP Error 40[13]\b|authentication failed",
    ),
    (Category.EXTERNAL_RATE_LIMIT, r"\b429\b|Too Many Requests|rate.?limit"),
    (
        Category.RESOURCE_EXHAUSTION,
        r"Out of Memory|MemoryError|bad allocation|Cannot allocate memory|"
        r"can't start new thread|No space left|return code (?:-9|137)\b",
    ),
    (Category.CONTRACT_VIOLATION, r"ContractViolation|data contract"),
    (
        Category.DEPENDENCY_BREAK,
        r"ModuleNotFoundError|ImportError|No matching distribution|"
        r"version of dbt is not supported|requires? (?:a )?(?:different )?version|"
        r"incompatible version",
    ),
    (
        Category.LATE_OR_MISSING_DATA,
        r"FileNotFoundError|No such file|no landing file|No files found",
    ),
    (
        Category.CODE_REGRESSION,
        r"Referenced column .+ not found|Compilation Error|SyntaxError|Parser Error",
    ),
    (
        Category.UPSTREAM_SCHEMA_CHANGE,
        r"does not have a column with name|schema mismatch|Mismatch Type",
    ),
    (Category.DATA_QUALITY_DRIFT, r"\bFAIL \d+ \w+"),
    (Category.ORCHESTRATION_MISCONFIG, r"non-existent pool|Broken DAG|DagNotFound"),
)
# The first thing in the matching lines that looks like a place, in this order.
PLACES: tuple[str, ...] = (
    r"https?://[^\s'\")]+",
    r"\S*/landing/delivery_date=[\d-]+",
    r"[\w./-]+\.(?:sql|ya?ml|py)\b(?!\", line)",
    r'(?<=[Tt]able ")\w+(?=")',
    r"(?<=contract )\w+",
    r"\bstg_\w+",
)


def _location(lines: list[str]) -> str | None:
    for line in lines:
        for place in PLACES:
            m = re.search(place, line)
            if m:
                return m.group(0)
    return None


def diagnose(context: Context) -> Finding:
    # Last line first: a traceback ends with the exception that names the problem.
    lines = context.error_log.splitlines()[::-1]
    for category, pattern in RULES:
        matching = [line for line in lines if re.search(pattern, line, re.I)]
        if matching:
            return Finding(
                abstain=False,
                category=category,
                location=_location(matching) or _location(lines),
                confidence=1.0,
                summary=f"The error log matches the {category.value} rule.",
            )
    return Finding(abstain=True, confidence=0.0, summary="No rule matches the error log.")
