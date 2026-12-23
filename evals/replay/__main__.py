"""Replays one tool call against an incident's snapshot and prints what the model would see.

    uv run python -m evals.replay lab_c__dq_null_spike__2024-01-05 quality-mcp get_check_results \\
        '{"asset": "stg_green_trips"}'
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import anyio
from mcp import Client
from mcp.types import TextContent

from evals.replay.harness import replay
from lab.scenarios.dataset import DATASET_DIR


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("incident", help="incident id, or a path to an incident folder")
    parser.add_argument("server", help="e.g. logs-mcp")
    parser.add_argument("tool", help="e.g. get_error_context")
    parser.add_argument("arguments", nargs="?", default="{}", help="tool arguments as JSON")
    args = parser.parse_args(argv)
    incident = Path(args.incident) if "/" in args.incident else DATASET_DIR / args.incident
    if not (incident / "scenario.json").exists():
        print(f"no incident at {incident}", file=sys.stderr)
        return 2
    with replay(incident) as session:
        if args.server not in session.servers:
            print(f"unknown server; one of: {', '.join(session.servers)}", file=sys.stderr)
            return 2

        async def call() -> tuple[bool, str]:
            async with Client(session.servers[args.server]) as client:
                result = await client.call_tool(args.tool, json.loads(args.arguments))
            content = result.content[0]
            return result.is_error, content.text if isinstance(content, TextContent) else ""

        is_error, text = anyio.run(call)
    print(text)
    return 1 if is_error else 0


if __name__ == "__main__":
    raise SystemExit(main())
