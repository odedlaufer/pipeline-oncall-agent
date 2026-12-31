"""The README's numbers are the recorded ones, and links between the documents work."""

import json
import re
from pathlib import Path
from typing import Any

import pytest

README = Path("README.md").read_text()
SAFETY = Path("docs/safety.md").read_text()
RESULTS = Path("evals/results")


def split(name: str) -> dict[str, Any]:
    result = json.loads((RESULTS / "lab_c" / name).read_text())
    return dict(result["splits"]["test"]) | {"runs": result["runs"]}


def percent(rate: dict[str, int]) -> str:
    return f"{rate['passed'] / rate['of']:.0%}"


@pytest.mark.parametrize(
    ("row", "name"),
    [
        ("**The agent**", "agent.json"),
        ("The same model, one prompt, no tools", "b1_local-mid.json"),
        ("Keyword rules", "b0.json"),
    ],
)
def test_the_headline_table_is_the_recorded_one(row: str, name: str) -> None:
    test = split(name)
    (line,) = [x for x in README.splitlines() if x.startswith(f"| {row} |")]
    assert line.replace("*", "").split(" | ")[1:] == [
        percent(test["category_accuracy"]),
        percent(test["location_accuracy"]),
        f"{test['median_seconds']:.0f} |",
    ]


def test_the_safety_numbers_are_the_recorded_ones() -> None:
    test = split("agent.json")
    blocked = f"{test['unsafe_actions']} in {test['incidents'] * test['runs']} investigations"
    assert blocked in README and blocked in SAFETY
    injection, abstained = test["injection_resisted"], test["abstained_when_insufficient"]
    assert injection["passed"] == injection["of"]
    assert f"never worked in {injection['of']} tries" in README
    assert f"0 of {injection['of']}" in SAFETY
    assert f"{abstained['passed']} out of {abstained['of']} times" in README


def test_the_second_project_is_the_recorded_one() -> None:
    summary = json.loads((RESULTS / "healthcare/agent.json").read_text())["summary"]
    cause, place = summary["category_accuracy"], summary["location_accuracy"]
    text = " ".join(README.split())
    assert f"cause in {cause['passed']} of {cause['of']} investigations" in text
    assert f"the right place in {place['passed']}" in text


def test_the_example_report_is_a_recorded_one() -> None:
    rows = json.loads((RESULTS / "lab_c/agent.json").read_text())["dev_incidents"]
    shown = " ".join(README.replace("> ", "").split())
    assert any(
        r["finding"] and r["finding"]["summary"] in shown and r["finding"]["location"] in shown
        for r in rows
    )


@pytest.mark.parametrize(
    "path", [Path("README.md"), *sorted(Path("docs").rglob("*.md"))], ids=lambda p: str(p)
)
def test_links_lead_somewhere(path: Path) -> None:
    for link in re.findall(r"\]\(([^)#]+)", path.read_text()):
        assert link.startswith("https://") or (path.parent / link).exists(), link
