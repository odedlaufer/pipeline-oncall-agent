"""Reports in the terminal, in place of a chat message (ADR-006)."""

from __future__ import annotations

import textwrap
from datetime import datetime
from typing import Any

from agent.schemas import Report
from sandbox.fix import Fix

WIDTH = 92
PATCH_LINES = 30


def plain(text: str) -> str:
    """The text on one line, without characters that control a terminal or hide something.

    Reports quote commits, logs and data, and a person decides on what this screen shows.
    """
    return "".join(
        c if c.isprintable() else "\N{REPLACEMENT CHARACTER}" for c in " ".join(text.split())
    )


def say(text: str) -> None:
    print(f"{datetime.now():%H:%M:%S} {plain(text)}", flush=True)


def outcome(r: Report) -> str:
    return f"{r.status}: {r.finding.category.value if r.finding.category else r.reason}"


def _code(line: str) -> str:
    """Like plain(), with the indentation of a line of code."""
    return "".join(
        c if c.isprintable() else "\N{REPLACEMENT CHARACTER}" for c in line.expandtabs(4)
    )


def _fill(text: str, indent: str = "  ") -> str:
    return textwrap.fill(plain(text), WIDTH, initial_indent=indent, subsequent_indent=indent)


def _fix(fix: Fix, whole: bool) -> list[str]:
    commit = (fix.commit or "")[:10]
    if fix.title:
        commit += f' "{plain(fix.title)}"'
    if fix.status != "verified":
        return ["", f"FIX NOT PROVEN: undo {commit}", _fill(fix.reason)]
    patch = (fix.patch or "").rstrip("\n").split("\n")
    lines = ["", f"PROVEN FIX: undo {commit}", _fill(fix.reason), ""]
    # Before an approval nothing may be left out, neither lines nor the end of a long one.
    shown = patch if whole else [line[: WIDTH + 20] for line in patch[:PATCH_LINES]]
    lines += [f"  {_code(line)}" for line in shown]
    if len(patch) > len(shown):
        lines.append(f"  ... {len(patch) - PATCH_LINES} more lines")
    return lines


def report(
    incident_id: str,
    r: Report,
    fix: Fix | None = None,
    outcome: dict[str, Any] | None = None,
    whole: bool = False,
) -> str:
    f = r.finding
    calls = {c.split(":")[0]: c.split(": ", 1)[1] for c in r.checked}
    if r.status == "finding" and f.category:
        head = f"{f.category.value}, confidence {f.confidence:.0%}"
    else:
        head = f"{r.status}: {plain(r.reason or '')}"
    lines = [incident_id, head, "", _fill(f.summary)]
    if f.location:
        lines += ["", "WHERE", _fill(f.location)]
    if f.claims:
        lines += ["", "WHY"]
        for claim in f.claims:
            lines.append(textwrap.fill(f"- {plain(claim.text)}", WIDTH, subsequent_indent="  "))
            lines += [f"    {i} {plain(calls.get(i, ''))}"[:WIDTH] for i in claim.citations]
    if fix and fix.status != "no_code_fix":
        lines += _fix(fix, whole)
    elif f.proposed_fix:
        lines += ["", "SUGGESTED FIX (not tested)", _fill(f.proposed_fix)]
    if outcome:
        lines += ["", f"OUTCOME: {outcome['status']}", _fill(outcome["detail"])]
    u = r.usage
    lines += ["", f"{u.tool_calls} tool calls, {u.model_calls} model calls, {u.seconds:.0f} s"]
    return "\n".join(lines)


def table(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "no incidents yet"
    lines = []
    for row in rows:
        result = row["category"] or plain(row["problem"] or "")
        sure = f" {row['confidence']:.0%}" if row["category"] else ""
        again = f" ({row['alerts']} alerts)" if row["alerts"] > 1 else ""
        when = row["opened_at"].astimezone()
        lines.append(
            f"{when:%d %b %H:%M}  {row['incident_id']:<36} {row['status']:<13} "
            f"{result}{sure}{again}"[: WIDTH + 20].rstrip()
        )
    return "\n".join(lines)
