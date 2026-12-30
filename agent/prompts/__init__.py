"""The agent's prompts, one Markdown file per step, and their version.

The version is a hash of every prompt, so a finding can always be traced to the text behind it
(FR-AG5). evals/prompt_sync.py mirrors them into Langfuse under that version.
"""

from __future__ import annotations

import hashlib
from collections.abc import Collection
from pathlib import Path

from agent import checks
from lab.faults.base import Category
from mcp_servers.common.output import UNTRUSTED_DATA_RULE

INSUFFICIENT = "insufficient_evidence"
# The PRD's incident taxonomy, with what tells neighbouring categories apart.
CATEGORIES: dict[str, str] = {
    Category.UPSTREAM_SCHEMA_CHANGE.value: "a source changed the name or type of a column",
    Category.DATA_QUALITY_DRIFT.value: "the delivered data itself has bad values (nulls, "
    "duplicates, out of range); not when a code change produced them",
    Category.LATE_OR_MISSING_DATA.value: "a source file was not delivered or a partition is empty",
    Category.CODE_REGRESSION.value: "a commit changed SQL or Python logic and broke the result, "
    "also when the symptom is bad values",
    Category.DEPENDENCY_BREAK.value: "a library or tool version changed or is incompatible, also "
    "when a commit changed the version",
    Category.CREDENTIALS_PERMISSIONS.value: "an expired token, a revoked grant or missing file "
    "permissions",
    Category.RESOURCE_EXHAUSTION.value: "out of memory, disk full or too many open files, also "
    "when a commit lowered the limit",
    Category.EXTERNAL_RATE_LIMIT.value: "an external API refuses calls because of a rate limit",
    Category.ORCHESTRATION_MISCONFIG.value: "wrong schedule, pool, dependency or concurrency in "
    "the DAG, also when a commit changed it",
    Category.CONTRACT_VIOLATION.value: "the data contract check rejected or quarantined the "
    "delivery because the producer broke an agreed rule",
}
_DIR = Path(__file__).parent
_FILES = {p.stem: p.read_text().strip() for p in sorted(_DIR.glob("*.md"))}


def categories(only: Collection[str] = tuple(CATEGORIES)) -> str:
    return "\n".join(f"- {name}: {CATEGORIES[name]}" for name in only)


def prompt(name: str, **values: str) -> str:
    return _FILES[name].format(**values)


def system() -> str:
    return prompt("system", untrusted_data_rule=UNTRUSTED_DATA_RULE)


def sources() -> dict[str, str]:
    """Every text that shapes a prompt, by name: all that version() covers."""
    return {
        **_FILES,
        "categories": categories(),
        "checks": checks.menu(),
        "untrusted-data-rule": UNTRUSTED_DATA_RULE,
    }


def version() -> str:
    text = "\n".join(f"{name}:{text}" for name, text in sources().items())
    return hashlib.sha256(text.encode()).hexdigest()[:12]
