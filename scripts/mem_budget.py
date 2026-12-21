"""Refuse to start a set of compose profiles whose memory limits add up to more than Docker has.

Limits are ceilings, not reservations, so this is conservative on purpose: every service can grow
to its limit at the same time without the Docker VM running out of memory and killing whatever it
picks. Set ALLOW_OVERCOMMIT=1 to start anyway.

    python scripts/mem_budget.py --profiles "core observability" --docker-mem-bytes 6212812800
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path
from typing import Any

import yaml

COMPOSE = Path(__file__).resolve().parents[1] / "docker-compose.yml"
MIB = 1024 * 1024
_UNITS = {"": 1, "b": 1, "k": 1024, "m": MIB, "g": 1024 * MIB}
_SIZE = re.compile(r"(\d+)([bkmg]?)")


def parse_size(value: str | int) -> int:
    """Bytes from a compose memory value such as 512m, 1g or 1073741824."""
    if isinstance(value, int):
        return value
    m = _SIZE.fullmatch(value.strip().lower())
    if not m:
        raise ValueError(f"unsupported memory value: {value!r}")
    return int(m.group(1)) * _UNITS[m.group(2)]


def services_for(compose: dict[str, Any], profiles: list[str]) -> dict[str, dict[str, Any]]:
    wanted = set(profiles)
    services: dict[str, dict[str, Any]] = compose["services"]
    return {n: s for n, s in services.items() if wanted & set(s.get("profiles", []))}


def budget(
    compose: dict[str, Any], profiles: list[str], running: list[str] | None = None
) -> dict[str, int]:
    """Memory limit in bytes per service started by the profiles or already running."""
    selected = services_for(compose, profiles)
    services: dict[str, dict[str, Any]] = compose["services"]
    selected |= {n: services[n] for n in running or [] if n in services}
    missing = sorted(n for n, s in selected.items() if "mem_limit" not in s)
    if missing:
        raise ValueError(f"services without mem_limit: {', '.join(missing)}")
    return {n: parse_size(s["mem_limit"]) for n, s in sorted(selected.items())}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profiles", required=True, help="space-separated compose profiles")
    parser.add_argument("--docker-mem-bytes", required=True, type=int)
    parser.add_argument(
        "--running", default="", help="space-separated services of this project already running"
    )
    parser.add_argument("--compose", type=Path, default=COMPOSE)
    args = parser.parse_args(argv)

    profiles = args.profiles.split()
    running = args.running.split()
    limits = budget(yaml.safe_load(args.compose.read_text()), profiles, running)
    if not limits:
        print(f"no services in profiles: {args.profiles}", file=sys.stderr)
        return 1
    total = sum(limits.values())
    docker = args.docker_mem_bytes
    print(f"memory budget for profiles: {' '.join(profiles)}")
    if running:
        print(f"  (plus already running: {' '.join(sorted(running))})")
    for name, limit in limits.items():
        print(f"  {name:22} {limit // MIB:6} MiB")
    print(f"  {'total limits':22} {total // MIB:6} MiB of {docker // MIB} MiB Docker memory")
    if total <= docker:
        return 0
    if os.environ.get("ALLOW_OVERCOMMIT") == "1":
        print("over budget, starting anyway (ALLOW_OVERCOMMIT=1)")
        return 0
    print(
        f"over budget by {(total - docker) // MIB} MiB: run make down first or start fewer "
        "profiles (for example PROFILES=lab-c or PROFILES='core observability'), "
        "or set ALLOW_OVERCOMMIT=1",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
