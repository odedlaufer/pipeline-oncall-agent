"""Mirror the agent's prompts into Langfuse prompt management (FR-AG5).

The files in agent/prompts stay the source of truth, and the agent reads only those. Every prompt
becomes a Langfuse prompt oncall-agent/<name>, with a new version only when its text changed. The
label agent-<prompt version> marks the versions that belong together: with the prompt version of a
finding, it gives the exact text behind it.
"""

from __future__ import annotations

import argparse
import os
import sys
import urllib.parse
from collections import Counter
from typing import Any

from agent import prompts
from evals.langfuse_sync import DEFAULT_URL, Langfuse, LangfuseError

FOLDER = "oncall-agent"
PRODUCTION = "production"  # what Langfuse returns when no version or label is asked for


def label(version: str) -> str:
    return f"agent-{version}"


def _path(name: str) -> str:
    return "/api/public/v2/prompts/" + urllib.parse.quote(f"{FOLDER}/{name}", safe="")


def find(client: Langfuse, name: str, with_label: str) -> dict[str, Any] | None:
    query = urllib.parse.urlencode({"label": with_label, "resolve": "false"})
    try:
        found: dict[str, Any] = client.call("GET", f"{_path(name)}?{query}")
    except LangfuseError as e:
        if e.status == 404:
            return None
        raise
    return found


def sync(
    client: Langfuse, texts: dict[str, str], version: str, dry_run: bool = False
) -> Counter[str]:
    """Creates a version of every changed prompt and moves the labels to the current versions."""
    counts: Counter[str] = Counter()
    wanted = [PRODUCTION, label(version)]
    for name, text in texts.items():
        # By its label first: after a revert, the version from before is used again.
        current = find(client, name, label(version)) or find(client, name, "latest")
        if current is None or current["prompt"] != text:
            counts["created"] += 1
            if not dry_run:
                body = {
                    "type": "text",
                    "name": f"{FOLDER}/{name}",
                    "prompt": text,
                    "labels": wanted,
                    "commitMessage": f"Agent prompts {version}",
                }
                client.call("POST", "/api/public/v2/prompts", body)
        elif missing := [w for w in wanted if w not in current["labels"]]:
            counts["relabelled"] += 1
            if not dry_run:
                path = f"{_path(name)}/versions/{current['version']}"
                client.call("PATCH", path, {"newLabels": missing})
        else:
            counts["unchanged"] += 1
    return counts


def differences(client: Langfuse, texts: dict[str, str], version: str) -> list[str]:
    """The prompts that Langfuse does not return with exactly this text, by either label."""
    return [
        name
        for name, text in texts.items()
        for with_label in (PRODUCTION, label(version))
        if (find(client, name, with_label) or {}).get("prompt") != text
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="report changes, write nothing")
    args = parser.parse_args(argv)
    public, secret = os.environ.get("LANGFUSE_PUBLIC_KEY"), os.environ.get("LANGFUSE_SECRET_KEY")
    if not public or not secret:
        print("LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY must be set (in .env)", file=sys.stderr)
        return 2
    client = Langfuse(os.environ.get("LANGFUSE_URL", DEFAULT_URL), public, secret)
    texts, version = prompts.sources(), prompts.version()
    try:
        counts = sync(client, texts, version, args.dry_run)
        wrong = [] if args.dry_run else differences(client, texts, version)
    except LangfuseError as e:
        print(f"FAILED: {e}", file=sys.stderr)
        return 1
    if wrong:
        print(f"FAILED: Langfuse has another text for {', '.join(wrong)}", file=sys.stderr)
        return 1
    parts = ", ".join(f"{k} {counts[k]}" for k in ("created", "relabelled", "unchanged"))
    print(f"{'DRY RUN ' if args.dry_run else ''}prompts {version}: {parts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
