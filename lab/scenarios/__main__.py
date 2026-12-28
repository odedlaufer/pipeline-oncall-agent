"""Run incident scenarios on Lab C and build the labelled dataset.

Usage: python -m lab.scenarios run <fault_id> --day YYYY-MM-DD
           [--param key=value ...] [--red-herring] [--history 2] [--out DIR]
           [--variant insufficient|adversarial]
       python -m lab.scenarios batch [--plan FILE] [--out DIR] [--limit N]
       python -m lab.scenarios validate [--plan FILE] [--out DIR]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from lab.faults.registry import REGISTRY
from lab.scenarios import dataset
from lab.scenarios.runner import break_pipeline, run_scenario
from lab.scenarios.variants import VARIANTS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lab.scenarios", description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)

    run = sub.add_parser("run", help="run one scenario")
    run.add_argument("fault_id", choices=sorted(REGISTRY))
    run.add_argument("--day", required=True)
    run.add_argument("--param", action="append", default=[], help="key=value")
    run.add_argument("--red-herring", action="store_true", help="add red herrings (difficulty L3)")
    run.add_argument("--history", type=int, default=2)
    run.add_argument("--variant", default="", choices=VARIANTS, help="evidence variant")
    # Runs are local working output (gitignored); the labelled dataset is written on purpose.
    run.add_argument("--out", default="data/scenarios/lab_c")

    broken = sub.add_parser("break", help="break the pipeline and leave it broken")
    broken.add_argument("fault_id", choices=sorted(REGISTRY))
    broken.add_argument("--day", required=True)

    for name, text in (
        ("batch", "run the plan's missing or invalid incidents"),
        ("validate", "check every incident and write the manifest"),
    ):
        cmd = sub.add_parser(name, help=text)
        cmd.add_argument("--plan", type=Path, default=dataset.PLAN)
        cmd.add_argument("--out", type=Path, default=dataset.DATASET_DIR)
        if name == "batch":
            cmd.add_argument("--limit", type=int, help="run at most N incidents")
    args = parser.parse_args(argv)

    factory: Any = REGISTRY[getattr(args, "fault_id", "missing_delivery")]
    if args.action == "break":
        print(f"broken: {break_pipeline(factory(args.day), args.day).location}")
        return 0
    if args.action == "batch":
        return 1 if dataset.run_batch(dataset.load_plan(args.plan), args.out, args.limit) else 0
    if args.action == "validate":
        plan = dataset.load_plan(args.plan)
        problems = {i.incident_id: dataset.validate(args.out / i.incident_id, i) for i in plan}
        bad = {k: v for k, v in problems.items() if v}
        for iid, issues in bad.items():
            print(f"INVALID {iid}: {'; '.join(issues)}")
        if bad:
            return 1
        counts = dataset.write_manifest(plan, args.out)["counts"]
        print("OK: " + " ".join(f"{k}={v}" for k, v in counts.items()))
        return 0

    params: dict[str, str] = {}
    for item in args.param:
        key, _, value = item.partition("=")
        params[key] = value
    fault = factory(day=args.day, **params)
    summary = run_scenario(
        fault, args.day, Path(args.out), args.red_herring, args.history, args.variant
    )
    print(" ".join(f"{k}={v}" for k, v in summary.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
