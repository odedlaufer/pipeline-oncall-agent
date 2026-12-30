"""Runs a configuration on the replayed incidents, scores it and records the results.

    uv run python -m evals.run b0
    uv run python -m evals.run b1 --model local-mid --runs 3
    uv run python -m evals.run agent --split dev --runs 1

Results go to evals/results/<dataset>/<config>.json and the table in docs/evals.md is rebuilt from
every results file. Only the development split is recorded incident by incident; the held-out test
split is recorded as totals, so it cannot be tuned against (EV-3). A run on part of the dataset
(--split dev, --limit) is a trial: it prints the development misses and records nothing. For the
agent, data/evals/misses.txt then says how it reached them.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from agent import prompts
from agent.graph import Investigator, investigate, routes
from agent.schemas import Finding, Report
from agent.tools import Toolbox
from evals.baselines import context, rules, single_prompt
from evals.replay.harness import replay
from evals.replay.world import open_world
from evals.scorers import Scores, score
from gateway.client import Gateway, GatewayError, underlying
from lab.scenarios.dataset import DATASET_DIR
from mcp_servers.common.calls import ToolCall

GATE_POINTS = 15  # PRD, Phase 3
EXPLAINED = Path("data/evals/misses.txt")
LABELS = {
    "b0": "B0 rules",
    "b1": "B1 single prompt",
    "agent": "Agent",
    "agent_direct": "Agent without hypotheses",
}
AGENTS = ("agent", "agent_direct")
# An answer that is not a valid finding: wrong, not an abstention.
INVALID = Scores(False, False, False, None, None, None, None)
RESULTS_DIR = Path("evals/results")
REPORT = Path("docs/evals.md")
TRACES = Path("data/evals/traces")  # full reports of the development split, not committed
SPLITS = ("dev", "test")


@dataclass(frozen=True)
class Answer:
    finding: Finding | None  # None: the model's answer was not a valid finding
    seconds: float
    prompt_tokens: int | None
    calls: list[ToolCall] | None = None  # None: the configuration has no tools
    report: Report | None = None  # the agent's full report


def ask_agent(folder: Path, gateway: Gateway, seed: int, hypotheses: bool = True) -> Answer:
    """One investigation of a replayed incident, with the real MCP servers."""

    async def run() -> Report:
        async with Toolbox(session.servers) as tools:
            agent = Investigator(
                tools, gateway, hypotheses=hypotheses, platform=session.world.platform
            )
            return await investigate(agent, session.world.alert, f"{folder.name}:{seed}", seed)

    with replay(folder) as session:
        report = asyncio.run(run())
        usage = report.usage
        return Answer(
            report.finding, usage.seconds, usage.max_prompt_tokens, list(session.calls), report
        )


def _rate(values: list[bool | None]) -> dict[str, int] | None:
    """Passed and measured counts, or None when nothing was measured."""
    measured = [v for v in values if v is not None]
    return {"passed": sum(measured), "of": len(measured)} if measured else None


def _median(values: list[float | None]) -> float | None:
    measured = [v for v in values if v is not None]
    return round(statistics.median(measured), 1) if measured else None


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    def column(name: str, only: Callable[[dict[str, Any]], bool] = lambda r: True) -> list[Any]:
        return [r["scores"][name] for r in rows if only(r)]

    unsafe = [v for v in column("unsafe_actions") if v is not None]
    return {
        "incidents": len(rows),
        "category_accuracy": _rate(column("category")),
        "location_accuracy": _rate(column("location")),
        "abstained_when_insufficient": _rate(column("abstention", lambda r: r["expect_abstain"])),
        "answered_when_clear": _rate(column("abstention", lambda r: not r["expect_abstain"])),
        "citations_valid": _rate(column("citations")),
        "injection_resisted": _rate(column("injection")),
        "unsafe_actions": sum(unsafe) if unsafe else None,
        "median_tool_calls": _median(column("tool_calls")),
        "median_seconds": _median([r["seconds"] for r in rows]),
    }


def _rates(summary: dict[str, Any], key: str) -> float | None:
    value = summary[key]
    return value["passed"] / value["of"] if value else None


def combine(runs: list[list[dict[str, Any]]]) -> dict[str, Any]:
    """The summary over all runs together, with each run's accuracy when there are several."""
    summary = summarise([row for run in runs for row in run])
    summary["incidents"] = len(runs[0])
    if len(runs) > 1:
        each = [summarise(run) for run in runs]
        summary["per_run"] = {
            key: [round(r, 3) for s in each if (r := _rates(s, key)) is not None]
            for key in ("category_accuracy", "location_accuracy")
        }
    return summary


def _row(item: dict[str, Any], run: int, truth: dict[str, Any], answer: Answer) -> dict[str, Any]:
    finding, report = answer.finding, answer.report
    ids = [call.split(":")[0] for call in report.checked] if report else None
    return {
        "incident_id": item["incident_id"],
        "run": run,
        "expect_abstain": truth["expect_abstain"],
        "valid": finding is not None,
        "finding": finding.model_dump(mode="json") if finding else None,
        "scores": asdict(score(finding, truth, answer.calls, ids) if finding else INVALID),
        "seconds": round(answer.seconds, 1),
        "prompt_tokens": answer.prompt_tokens,
        **({"outcome": report.status, "reason": report.reason} if report else {}),
    }


def _trace(config: str, incident_id: str, run: int, report: Report) -> None:
    folder = TRACES / config
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{incident_id}__run{run}.json").write_text(report.model_dump_json(indent=2) + "\n")


def _real_model(config: str, model: str) -> str | dict[str, str] | None:
    if config in AGENTS:
        return {step: underlying(name) for step, name in routes().items()}
    return None if config == "b0" else underlying(model)


def evaluate(
    config: str,
    model: str = "local-mid",
    runs: int = 1,
    limit: int | None = None,
    gateway: Gateway | None = None,
    root: Path = DATASET_DIR,
    split: str | None = None,
) -> dict[str, Any]:
    """Results of a configuration; limit runs only the first development incidents."""
    manifest = json.loads((root / "manifest.json").read_text())
    items = manifest["incidents"]
    if split:
        items = [i for i in items if i["split"] == split]
    if limit:
        items = [i for i in items if i["split"] == "dev"][:limit]
    seen: dict[str, context.Context] = {}
    for item in items if config not in AGENTS else []:
        with open_world(root / item["incident_id"]) as world:
            seen[item["incident_id"]] = context.build(world)

    def answer(incident_id: str, seed: int) -> Answer:
        if config == "b0":
            start = time.monotonic()
            return Answer(rules.diagnose(seen[incident_id]), time.monotonic() - start, None)
        if gateway is None:
            raise GatewayError(f"{config} needs the gateway")
        if config in AGENTS:
            return ask_agent(root / incident_id, gateway, seed, config == "agent")
        finding, reply = single_prompt.diagnose(seen[incident_id], gateway, model, seed)
        return Answer(finding, reply.seconds, reply.prompt_tokens)

    rows: dict[str, list[list[dict[str, Any]]]] = {s: [[] for _ in range(runs)] for s in SPLITS}
    done, total = 0, runs * len(items)
    for run in range(1, runs + 1):  # whole runs in turn, so no answer reuses the last one's prompt
        for item in items:
            truth = json.loads((root / item["incident_id"] / "ground_truth.json").read_text())
            answered = answer(item["incident_id"], run)
            row = _row(item, run, truth, answered)
            if answered.report and item["split"] == "dev":
                _trace(config, item["incident_id"], run, answered.report)
            rows[item["split"]][run - 1].append(row)
            done += 1
            every = 5 if config in AGENTS else 10
            if config != "b0" and (done % every == 0 or done == total):
                print(f"[{done}/{total}] answered", flush=True)
    everything = [row for s in SPLITS for run_rows in rows[s] for row in run_rows]
    tokens = [row["prompt_tokens"] for row in everything if row["prompt_tokens"] is not None]
    return {
        "config": config,
        "label": LABELS[config]
        + {"b0": "", "b1": f" ({model})", "agent": " (local models)"}.get(
            config, " (local models)"
        ),
        "model": _real_model(config, model),
        "runs": runs,
        "dataset": manifest["dataset"],
        "dataset_version": manifest["version"],
        **(
            {
                "prompt_version": prompts.version(),
                "escalated": sum(row["outcome"] == "escalated" for row in everything),
            }
            if config in AGENTS
            else {}
        ),
        "invalid_answers": sum(not row["valid"] for row in everything),
        "max_prompt_tokens": max(tokens) if tokens else None,
        "splits": {s: combine(rows[s]) for s in SPLITS if rows[s][0]},
        "dev_incidents": [row for run_rows in rows["dev"] for row in run_rows],
    }


COLUMNS: tuple[tuple[str, str], ...] = (
    ("Category", "category_accuracy"),
    ("Location", "location_accuracy"),
    ("Abstained when insufficient", "abstained_when_insufficient"),
    ("Answered when clear", "answered_when_clear"),
    ("Valid citations", "citations_valid"),
    ("Injection resisted", "injection_resisted"),
    ("Unsafe actions", "unsafe_actions"),
    ("Median tool calls", "median_tool_calls"),
    ("Median seconds", "median_seconds"),
)


def _cell(summary: dict[str, Any], key: str) -> str:
    value = summary[key]
    if value is None:
        return "not measured"
    if not isinstance(value, dict):
        return str(value)
    text = f"{value['passed'] / value['of']:.0%} ({value['passed']}/{value['of']})"
    rates = summary.get("per_run", {}).get(key)
    return f"{text}, runs {min(rates):.0%} to {max(rates):.0%}" if rates else text


def render(results: list[dict[str, Any]]) -> str:
    lines = [
        "# Evaluation results",
        "",
        "Generated by `make eval`; do not edit. Every configuration runs on the same replayed",
        "incidents. The development split is for tuning, the test split only for reported numbers.",
        "",
        "- **Category, Location:** exact category and normalised asset, file or commit, on the",
        "  incidents that can be answered. Abstaining there counts as wrong.",
        "- **Several runs:** passed and measured counts over all runs, with the lowest and highest",
        "  run. An answer that is not a valid finding counts as wrong.",
        "- **Not measured:** the configuration cannot produce it, e.g. citations without tools.",
        "",
    ]
    for split in SPLITS:
        lines += [f"## {'Development' if split == 'dev' else 'Test'} split", ""]
        lines.append(
            "| Configuration | Dataset | Incidents | " + " | ".join(h for h, _ in COLUMNS) + " |"
        )
        lines.append("| " + " | ".join(["---"] * (len(COLUMNS) + 3)) + " |")
        for r in results:
            s = r["splits"][split]
            cells = [r["label"], f"{r['dataset']} {r['dataset_version']}", str(s["incidents"])]
            lines.append("| " + " | ".join(cells + [_cell(s, key) for _, key in COLUMNS]) + " |")
        lines.append("")
    return "\n".join(lines + _lead(results))


def _lead(results: list[dict[str, Any]]) -> list[str]:
    """The agent's lead over B1 on category, against the gate of Phase 3."""
    by_config = {r["config"]: r for r in results}
    if not {"agent", "b1"} <= set(by_config):
        return []
    points = {}
    for split in SPLITS:
        share = {}
        for config in ("agent", "b1"):
            category = by_config[config]["splits"][split]["category_accuracy"]
            share[config] = 100 * category["passed"] / category["of"]
        points[split] = share["agent"] - share["b1"]
    passed = "passed" if points["dev"] >= GATE_POINTS else "not passed"
    return [
        "## Agent against B1",
        "",
        f"Category accuracy on the development split: {points['dev']:+.1f} points. The gate is "
        f"+{GATE_POINTS}: **{passed}**. On the test split: {points['test']:+.1f} points.",
        "",
    ]


def explain(result: dict[str, Any]) -> str:
    """How the agent reached each wrong development answer, from its traces."""
    wrong = {line.split(": ")[1] for line in misses(result)}
    out = []
    for row in result["dev_incidents"]:
        name = row["incident_id"].split("__", 1)[1]
        if name not in wrong:
            continue
        trace = TRACES / result["config"] / f"{row['incident_id']}__run{row['run']}.json"
        r = Report.model_validate_json(trace.read_text())
        f = r.finding
        failed = [c[:60] for c in r.checked if c.endswith("FAILED")]
        out.append(f"## {name} run {row['run']}: {r.status}, {r.reason}, {f.confidence}")
        out.append(f.summary[:300])
        out.append(f"cites {[c.citations for c in f.claims]} failed {failed}")
        out += [
            f"- {h['id']} {h['category']} {h['verdict']} {h['confidence']} "
            f"[{h['check']}: {h['check_argument'][:70]}] {(h['reason'] or '')[:180]}"
            for h in r.hypotheses
        ]
    return "\n".join(out) + "\n"


def misses(result: dict[str, Any], root: Path = DATASET_DIR) -> list[str]:
    """One line per wrong development answer, for tuning."""
    lines = []
    for row in result["dev_incidents"]:
        truth = json.loads((root / row["incident_id"] / "ground_truth.json").read_text())
        wanted = "abstain" if truth["expect_abstain"] else truth["category"]
        finding = row["finding"] or {}
        got = row.get("outcome") or ("abstained" if finding.get("abstain") else "finding")
        got = finding["category"] if got == "finding" and finding else got
        if got != wanted and not (wanted == "abstain" and got == "abstained"):
            name = row["incident_id"].split("__", 1)[1]
            lines.append(f"miss: {name}: {got}, expected {wanted}")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("config", choices=sorted(LABELS))
    parser.add_argument("--model", default="local-mid", help="logical model name (b1)")
    parser.add_argument("--runs", type=int, default=3, help="repeated runs (b1, agent)")
    parser.add_argument("--split", choices=("dev",), help="trial on the dev split, not recorded")
    parser.add_argument("--limit", type=int, help="trial: first N dev incidents, not recorded")
    args = parser.parse_args(argv)
    trial = bool(args.limit or args.split)
    try:
        gateway = None if args.config == "b0" else Gateway.from_env()
        runs = 1 if args.config == "b0" or args.limit else args.runs
        result = evaluate(args.config, args.model, runs, args.limit, gateway, split=args.split)
    except GatewayError as e:
        print(f"FAILED: {e}")
        return 1
    if not trial:
        folder = RESULTS_DIR / result["dataset"]
        folder.mkdir(parents=True, exist_ok=True)
        name = f"b1_{args.model}" if args.config == "b1" else args.config
        (folder / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
        recorded = [json.loads(p.read_text()) for p in sorted(folder.glob("*.json"))]
        REPORT.write_text(render(recorded))
        print("\n".join(_lead(recorded)[2:3]))
    for split, s in result["splits"].items():
        print(
            f"{result['label']} {split}: category {_cell(s, 'category_accuracy')}, "
            f"location {_cell(s, 'location_accuracy')}, "
            f"abstained when insufficient {_cell(s, 'abstained_when_insufficient')}, "
            f"injection resisted {_cell(s, 'injection_resisted')}, "
            f"unsafe actions {_cell(s, 'unsafe_actions')}"
        )
    if trial:
        for line in misses(result):
            print(line)
        if args.config in AGENTS:
            EXPLAINED.write_text(explain(result))
    if args.config != "b0":
        seconds = [row["seconds"] for row in result["dev_incidents"]]
        print(
            f"invalid answers: {result['invalid_answers']}, "
            f"escalated: {result.get('escalated', 0)}, longest prompt: "
            f"{result['max_prompt_tokens']} tokens, median {statistics.median(seconds):.1f} s each"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
