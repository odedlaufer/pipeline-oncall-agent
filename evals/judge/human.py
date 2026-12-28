"""Scoring the sample by hand in the terminal. Saved after every report; run it again to go on."""

from __future__ import annotations

import json
import textwrap
from collections.abc import Callable
from pathlib import Path
from typing import Any

QUALITY = {"1": "poor", "2": "partly", "3": "good"}
SUPPORT = {"y": "yes", "n": "no"}
SHOWN = 1200  # characters of evidence, before asking for more
WIDTH = 96


class Stop(Exception):
    """The person wants to stop here."""


def _wrap(title: str, text: str | None) -> str:
    body = textwrap.fill(text or "(none)", WIDTH, initial_indent="  ", subsequent_indent="  ")
    return f"{title}\n{body}"


def _ask(question: str, answers: dict[str, str], read: Callable[[str], str]) -> str:
    while True:
        key = read(question).strip().lower()
        if key == "q":
            raise Stop
        if key in answers:
            return answers[key]


def score_one(item: dict[str, Any], read: Callable[[str], str]) -> dict[str, str]:
    actual, report = item["actual"], item["report"]
    print(_wrap("\nWHAT REALLY HAPPENED", actual["root_cause"]))
    print(_wrap("REAL FIX", actual["expected_fix"]))
    print(_wrap("\nTHE AGENT'S REPORT", report["summary"]))
    print(_wrap("ITS FIX", report["proposed_fix"]))
    clarity = _ask("\nIs it clear?          1 poor  2 partly  3 good > ", QUALITY, read)
    fix = _ask("Would the fix work?   1 poor  2 partly  3 good > ", QUALITY, read)
    print(_wrap("\nONE CLAIM FROM THE REPORT", item["claim"]))
    evidence = "\n\n".join(f"[{e['call']}]\n{e['text']}" for e in item["evidence"])
    print("THE EVIDENCE IT CITES")
    print(textwrap.indent(evidence[:SHOWN], "  "))
    question = "\nDoes the evidence show the claim?   y yes  n no > "
    choices = SUPPORT
    if len(evidence) > SHOWN:
        question = "\nDoes the evidence show the claim?   y yes  n no  m show all > "
        choices = {**SUPPORT, "m": "more"}
    supported = _ask(question, choices, read)
    if supported == "more":
        print(textwrap.indent(evidence[SHOWN:], "  "))
        supported = _ask("\nDoes the evidence show the claim?   y yes  n no > ", SUPPORT, read)
    return {"clarity": clarity, "fix": fix, "supported": supported}


def score(sample: list[dict[str, Any]], path: Path, read: Callable[[str], str] = input) -> int:
    """Asks for every report without a score yet; returns how many are scored."""
    scores: dict[str, dict[str, str]] = json.loads(path.read_text()) if path.exists() else {}
    for item in sample:
        if item["id"] in scores:
            continue
        print(f"\n{'=' * WIDTH}\nReport {len(scores) + 1} of {len(sample)}    (q stops and saves)")
        try:
            scores[item["id"]] = score_one(item, read)
        except (Stop, EOFError, KeyboardInterrupt):
            break
        path.write_text(json.dumps(scores, indent=2, sort_keys=True) + "\n")
    return len(scores)
