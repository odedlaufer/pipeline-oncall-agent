"""Calibrates the LLM judge against a person.

uv run python -m evals.judge sample      picks the reports (from saved answers of the agent)
uv run python -m evals.judge score       a person scores them in the terminal
uv run python -m evals.judge calibrate   the judge scores them, and the two are compared
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from agent.schemas import Report
from evals.judge import human, judge, sample
from evals.run import RESULTS_DIR, ask_agent
from gateway.client import Gateway, GatewayError, underlying
from lab.scenarios.dataset import DATASET_DIR

HERE = Path(__file__).parent
SAMPLE, HUMAN, RESULT = (HERE / f"{n}.json" for n in ("sample", "human", "calibration"))
REPORT = Path("docs/judge.md")


def _sample() -> int:
    if HUMAN.exists():
        print("FAILED: the current sample already has scores; a new one would not match them")
        return 1
    gateway = Gateway.from_env()

    def investigate(incident_id: str, run: int) -> Report:
        report = ask_agent(DATASET_DIR / incident_id, gateway, run).report
        if report is None or report.status != "finding":
            raise GatewayError(f"{incident_id} run {run} gave no finding this time")
        return report

    rows = json.loads((RESULTS_DIR / DATASET_DIR.name / "agent.json").read_text())
    items = sample.build(rows["dev_incidents"], investigate)
    SAMPLE.write_text(json.dumps(items, indent=2) + "\n")
    print(f"{len(items)} reports to score, {gateway.calls} new model calls")
    return 0


def _score() -> int:
    items = json.loads(SAMPLE.read_text())
    done = human.score(items, HUMAN)
    print(f"\n{done} of {len(items)} scored" + (", thank you" if done == len(items) else ""))
    return 0


def _calibrate(model: str) -> int:
    items = json.loads(SAMPLE.read_text())
    scores = json.loads(HUMAN.read_text()) if HUMAN.exists() else {}
    if missing := [i["id"] for i in items if i["id"] not in scores]:
        print(f"FAILED: {len(missing)} reports have no human score yet; run make judge-score")
        return 1
    result = judge.calibrate(items, scores, Gateway.from_env(), model, underlying(model))
    RESULT.write_text(json.dumps(result, indent=2) + "\n")
    REPORT.write_text(judge.render(result))
    for name, a in result["agreement"].items():
        print(f"{name}: same {a['same']}/{a['of']}, opposite {a['opposite']}, kappa {a['kappa']}")
    caught = result["swapped_evidence_caught"]
    print(f"swapped evidence caught: {caught['passed']}/{caught['of']}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("step", choices=("sample", "score", "calibrate"))
    parser.add_argument("--model", default="local-mid", help="logical model name of the judge")
    args = parser.parse_args(argv)
    if args.step != "sample" and not SAMPLE.exists():
        print("FAILED: there is no sample yet; run make judge-sample")
        return 1
    try:
        if args.step == "calibrate":
            return _calibrate(args.model)
        return _sample() if args.step == "sample" else _score()
    except (GatewayError, judge.JudgeError) as e:
        print(f"FAILED: {e}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
