"""Inject or revert a fault.

Usage: python -m lab.faults list
       python -m lab.faults inject|revert <fault_id> --day YYYY-MM-DD [--param key=value ...]
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from lab.faults.base import LabContext
from lab.faults.registry import REGISTRY


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lab.faults", description=__doc__)
    parser.add_argument("action", choices=["list", "inject", "revert"])
    parser.add_argument("fault_id", nargs="?")
    parser.add_argument("--day")
    parser.add_argument("--param", action="append", default=[], help="key=value")
    args = parser.parse_args(argv)

    if args.action == "list":
        for fault_id, cls in sorted(REGISTRY.items()):
            print(f"{fault_id}\t{cls.category.value}")
        return 0
    if args.fault_id not in REGISTRY:
        parser.error(f"unknown fault: {args.fault_id}")

    params: dict[str, str] = {}
    for item in args.param:
        key, _, value = item.partition("=")
        params[key] = value
    factory: Any = REGISTRY[args.fault_id]
    fault = factory(day=args.day, **params)
    ctx = LabContext()
    if args.action == "inject":
        print(json.dumps(fault.inject(ctx).to_dict(), indent=2))
    else:
        fault.revert(ctx)
        print(f"reverted {args.fault_id} for {args.day}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
