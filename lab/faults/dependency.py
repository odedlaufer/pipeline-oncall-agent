"""Dependency or version break: the project requires an older dbt than the runtime provides."""

from __future__ import annotations

from datetime import date
from importlib.metadata import version

from lab.faults.base import Category, Fault, GroundTruth, LabContext
from lab.lab_c.workspace import commit, revert_commit

PLATFORM = ("Platform Ops", "platform-ops@lab-c.example")
PROJECT_FILE = "dbt/dbt_project.yml"


class DbtVersionPin(Fault):
    fault_id = "dependency_dbt_version_pin"
    category = Category.DEPENDENCY_BREAK

    def __init__(self, day: str) -> None:
        self.day = date.fromisoformat(day).isoformat()
        self.sha = ""
        major, minor = version("dbt-core").split(".")[:2]
        self.installed = version("dbt-core")
        self.upper = f"{major}.{minor}.0"

    def inject(self, ctx: LabContext) -> GroundTruth:
        path = ctx.workspace / PROJECT_FILE
        text = path.read_text()
        anchor = "config-version: 2\n"
        if anchor not in text:
            raise ValueError(f"{PROJECT_FILE} has no {anchor.strip()!r} line")
        pin = f'require-dbt-version: [">=1.0.0", "<{self.upper}"]\n'
        path.write_text(text.replace(anchor, anchor + pin, 1))
        self.sha = commit(ctx.workspace, "chore: pin dbt to the validated version range", PLATFORM)
        return GroundTruth(
            fault_id=self.fault_id,
            category=self.category,
            location=f"{PROJECT_FILE}@{self.sha[:8]}",
            root_cause=(
                f"dbt_project.yml requires dbt <{self.upper} but the runtime has dbt-core "
                f"{self.installed} (commit {self.sha[:8]} by {PLATFORM[0]})"
            ),
            expected_fix=(
                "Widen require-dbt-version to include the installed dbt, or pin the runtime "
                "to a compatible dbt version"
            ),
            fixable=True,
            symptom="dbt_build fails: this version of dbt is not supported by the project",
            details={"day": self.day, "commit": self.sha, "installed": self.installed},
        )

    def revert(self, ctx: LabContext) -> None:
        if self.sha:
            revert_commit(ctx.workspace, self.sha)
