"""Mirror the committed incident dataset into Langfuse datasets (EV-4).

The repo stays the source of truth: each split becomes a Langfuse dataset (lab_c/dev, lab_c/test)
whose items hold the alert as input and the ground truth as expected output, with the evidence
left in git and referenced by path. Items are upserted only when they changed, and items no longer
in the manifest are archived, not deleted, so experiment runs that used them keep their links.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from lab.scenarios.dataset import DATASET_DIR

DEFAULT_URL = "http://localhost:53000"
PAGE_LIMIT = 100  # the public API's maximum page size


@dataclass(frozen=True)
class Dataset:
    name: str
    description: str
    metadata: dict[str, Any]


@dataclass(frozen=True)
class Item:
    dataset: str
    id: str
    input: dict[str, Any]
    expected_output: dict[str, Any]
    metadata: dict[str, Any]

    def body(self) -> dict[str, Any]:
        return {
            "datasetName": self.dataset,
            "id": self.id,
            "input": self.input,
            "expectedOutput": self.expected_output,
            "metadata": self.metadata,
            "status": "ACTIVE",
        }


def _read(path: Path) -> Any:
    return json.loads(path.read_text())


def build(root: Path = DATASET_DIR) -> tuple[list[Dataset], list[Item]]:
    """Datasets and items for every incident in root/manifest.json."""
    manifest = _read(root / "manifest.json")
    lab, version = manifest["dataset"], manifest["version"]
    items = []
    for row in manifest["incidents"]:
        incident_id = row["incident_id"]
        name = f"{lab}/{row['split']}"
        items.append(
            Item(
                dataset=name,
                # Item ids are unique per Langfuse project, so the split is part of the id:
                # an incident that moves split gets a new item and the old one is archived.
                id=f"{name}:{incident_id}",
                input={
                    "incident_id": incident_id,
                    "alert": _read(root / incident_id / "alert.json"),
                    "evidence": f"evals/datasets/{lab}/{incident_id}/evidence",
                },
                expected_output=_read(root / incident_id / "ground_truth.json"),
                metadata={**row, "dataset_version": version},
            )
        )
    datasets = [
        Dataset(
            name=name,
            description=(
                f"{lab} incidents, {name.split('/')[-1]} split. Mirrored from "
                f"evals/datasets/{lab} in the repo, which is the source of truth."
            ),
            metadata={"source": f"evals/datasets/{lab}/manifest.json", "version": version},
        )
        for name in sorted({i.dataset for i in items})
    ]
    return datasets, items


class LangfuseError(RuntimeError):
    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class Langfuse:
    """The few public API calls the sync needs (basic auth with the project's API keys)."""

    def __init__(self, url: str, public_key: str, secret_key: str, timeout: float = 30) -> None:
        if not url.startswith(("http://", "https://")):
            raise ValueError(f"refusing non-http URL: {url}")
        self.url = url.rstrip("/")
        token = base64.b64encode(f"{public_key}:{secret_key}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}", "Content-Type": "application/json"}
        self.timeout = timeout

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(  # noqa: S310 - scheme validated in __init__
            self.url + path, data=data, headers=self.headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:  # noqa: S310
                return json.load(resp)
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:300]
            raise LangfuseError(f"{method} {path}: HTTP {e.code} {detail}", e.code) from e
        except urllib.error.URLError as e:
            raise LangfuseError(f"{method} {path}: {e.reason} (is Langfuse up?)") from e

    def upsert_dataset(self, dataset: Dataset) -> None:
        body = {
            "name": dataset.name,
            "description": dataset.description,
            "metadata": dataset.metadata,
        }
        self._call("POST", "/api/public/v2/datasets", body)

    def items(self, dataset: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        page = 1
        while True:
            query = urllib.parse.urlencode(
                {"datasetName": dataset, "page": page, "limit": PAGE_LIMIT}
            )
            result = self._call("GET", f"/api/public/dataset-items?{query}")
            found.extend(result["data"])
            if page >= result["meta"]["totalPages"]:
                return found
            page += 1

    def upsert_item(self, body: dict[str, Any]) -> None:
        self._call("POST", "/api/public/dataset-items", body)


def _same(existing: dict[str, Any], item: Item) -> bool:
    return (
        existing.get("status") == "ACTIVE"
        and existing.get("input") == item.input
        and existing.get("expectedOutput") == item.expected_output
        and existing.get("metadata") == item.metadata
    )


def sync(
    client: Langfuse, datasets: list[Dataset], items: list[Item], dry_run: bool = False
) -> dict[str, Counter[str]]:
    """Upserts changed items and archives the ones no longer in the manifest, per dataset."""
    report: dict[str, Counter[str]] = {}
    for dataset in datasets:
        counts: Counter[str] = Counter()
        if not dry_run:
            client.upsert_dataset(dataset)
        try:
            existing = {i["id"]: i for i in client.items(dataset.name)}
        except LangfuseError as e:
            if not (dry_run and e.status == 404):
                raise
            existing = {}  # a dry run before the dataset exists
        wanted = [i for i in items if i.dataset == dataset.name]
        for item in wanted:
            current = existing.get(item.id)
            if current is not None and _same(current, item):
                counts["unchanged"] += 1
                continue
            counts["created" if current is None else "updated"] += 1
            if not dry_run:
                client.upsert_item(item.body())
        keep = {i.id for i in wanted}
        for item_id, current in sorted(existing.items()):
            if item_id not in keep and current.get("status") == "ACTIVE":
                counts["archived"] += 1
                if not dry_run:
                    # Fields left out keep their stored values; only the status changes.
                    client.upsert_item(
                        {"datasetName": dataset.name, "id": item_id, "status": "ARCHIVED"}
                    )
        report[dataset.name] = counts
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=DATASET_DIR)
    parser.add_argument("--dry-run", action="store_true", help="report changes, write nothing")
    args = parser.parse_args(argv)
    public, secret = os.environ.get("LANGFUSE_PUBLIC_KEY"), os.environ.get("LANGFUSE_SECRET_KEY")
    if not public or not secret:
        print("LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY must be set (in .env)", file=sys.stderr)
        return 2
    client = Langfuse(os.environ.get("LANGFUSE_URL", DEFAULT_URL), public, secret)
    datasets, items = build(args.root)
    try:
        report = sync(client, datasets, items, dry_run=args.dry_run)
    except LangfuseError as e:
        print(f"FAILED: {e}", file=sys.stderr)
        return 1
    prefix = "DRY RUN " if args.dry_run else ""
    for name, counts in report.items():
        parts = ", ".join(
            f"{k} {counts[k]}" for k in ("created", "updated", "unchanged", "archived")
        )
        print(f"{prefix}{name}: {parts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
