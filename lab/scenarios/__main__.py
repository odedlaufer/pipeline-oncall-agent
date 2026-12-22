"""Run one incident scenario on Lab C.

Usage: python -m lab.scenarios run <fault_id> --day YYYY-MM-DD
       [--param key=value ...] [--red-herring] [--history 2] [--out DIR]
       [--variant insufficient|adversarial]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from lab.faults.registry import REGISTRY
from lab.scenarios.runner import run_scenario
from lab.scenarios.variants import VARIANTS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lab.scenarios", description=__doc__)
    parser.add_argument("action", choices=["run"])
    parser.add_argument("fault_id", choices=sorted(REGISTRY))
    parser.add_argument("--day", required=True)
    parser.add_argument("--param", action="append", default=[], help="key=value")
    parser.add_argument(
        "--red-herring", action="store_true", help="add red herrings (difficulty L3)"
    )
    parser.add_argument("--history", type=int, default=2)
    parser.add_argument("--variant", default="", choices=VARIANTS, help="evidence variant")
    # Runs are local working output (gitignored); the labelled dataset is written on purpose.
    parser.add_argument("--out", default="data/scenarios/lab_c")
    args = parser.parse_args(argv)

    params: dict[str, str] = {}
    for item in args.param:
        key, _, value = item.partition("=")
        params[key] = value
    factory: Any = REGISTRY[args.fault_id]
    fault = factory(day=args.day, **params)
    summary = run_scenario(
        fault, args.day, Path(args.out), args.red_herring, args.history, args.variant
    )
    print(" ".join(f"{k}={v}" for k, v in summary.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
