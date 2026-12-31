"""What lineage-mcp reads: the dbt project's manifest (an OpenMetadata adapter comes with Lab A).

The manifest is built with `dbt parse`, which reads the project without querying the warehouse,
into a temporary folder, and cached until a project file changes. Sources whose meta names the
Airflow task that loads them (produced_by) and where the data comes from (origin) get those as
upstream nodes, so lineage reaches past dbt.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from mcp_servers.common.platform import LAB_C
from mcp_servers.common.tools import Blocked

MAX_DEPTH = 5
PARSE_TIMEOUT_S = 120
_ASSET_TYPES = ("model", "seed", "snapshot", "source")
_SKIP_DIRS = {"target", "logs", "dbt_packages"}


class LineageError(RuntimeError):
    pass


class Lineage(Protocol):
    def upstream(self, asset: str, depth: int) -> dict[str, Any]: ...
    def downstream(self, asset: str, depth: int) -> dict[str, Any]: ...
    def owner(self, asset: str) -> dict[str, Any]: ...


@dataclass
class Graph:
    nodes: dict[str, dict[str, Any]]  # key -> name, type, owner, materialized, checks, ...
    parents: dict[str, list[str]]
    children: dict[str, list[str]] = field(default_factory=dict)
    tests: dict[str, tuple[list[str], str]] = field(
        default_factory=dict
    )  # test id -> (asset keys, label)

    def __post_init__(self) -> None:
        for child, parents in self.parents.items():
            for parent in parents:
                self.children.setdefault(parent, []).append(child)


def _dbt() -> str:
    beside = Path(sys.executable).with_name("dbt")
    return str(beside) if beside.exists() else (shutil.which("dbt") or "dbt")


def build_graph(manifest: dict[str, Any]) -> Graph:
    nodes: dict[str, dict[str, Any]] = {}
    checks: dict[str, list[str]] = {}
    tests: dict[str, tuple[list[str], str]] = {}
    for uid, node in manifest["nodes"].items():
        if node["resource_type"] == "test":
            name = (node.get("test_metadata") or {}).get("name") or node["name"]
            column = node.get("column_name")
            label = f"{name}({column})" if column else name
            # A test in its own SQL file is attached to nothing: it checks every table it reads.
            attached = node.get("attached_node")
            assets = [attached] if attached else manifest["parent_map"].get(uid, [])
            tests[uid] = (assets, label)
            for asset in assets:
                checks.setdefault(asset, []).append(label)
    everything = {**manifest["nodes"], **manifest["sources"]}
    for uid, node in everything.items():
        if node["resource_type"] not in _ASSET_TYPES:
            continue
        table = node.get("identifier") or node.get("alias") or node["name"]
        meta = node.get("meta") or {}
        nodes[uid] = {
            "name": f"{node['schema']}.{table}",
            "type": node["resource_type"],
            "owner": meta.get("owner"),
            "materialized": (node.get("config") or {}).get("materialized"),
            "description": node.get("description") or None,
            "file": node.get("original_file_path"),
            "checks": sorted(checks.get(uid, [])),
            "aliases": {node["name"].lower(), f"{node['schema']}.{table}".lower(), uid.lower()},
        }
    parents = {uid: [p for p in manifest["parent_map"].get(uid, []) if p in nodes] for uid in nodes}
    for uid in list(nodes):
        meta = everything[uid].get("meta") or {}
        upstream_of = uid
        if meta.get("produced_by"):
            task = f"airflow:{meta['produced_by']}"
            nodes[task] = {"name": task, "type": "orchestrator_task", "aliases": {task.lower()}}
            parents[upstream_of] = [*parents.get(upstream_of, []), task]
            upstream_of = task
        if meta.get("origin"):
            origin = f"origin:{meta['origin']}"
            nodes[origin] = {"name": origin, "type": "external", "aliases": {origin.lower()}}
            parents[upstream_of] = [*parents.get(upstream_of, []), origin]
    return Graph(nodes, parents, tests=tests)


@dataclass
class DbtLineage:
    project: Path
    # Environment the project's profile needs to parse; the warehouse is never opened.
    extra_env: dict[str, str] = field(default_factory=lambda: dict(LAB_C.dbt_env))
    _cache: tuple[tuple[Any, ...], Graph] | None = field(default=None, init=False, repr=False)
    parses: int = field(default=0, init=False)

    def _fingerprint(self) -> tuple[Any, ...]:
        files = []
        for path in sorted(self.project.rglob("*")):
            rel = path.relative_to(self.project)
            if rel.parts and rel.parts[0] in _SKIP_DIRS:
                continue
            if path.is_file() and path.suffix in (".sql", ".yml", ".yaml", ".csv", ".md"):
                stat = path.stat()
                files.append((str(rel), stat.st_mtime_ns, stat.st_size))
        return tuple(files)

    def _parse(self) -> dict[str, Any]:
        if not (self.project / "dbt_project.yml").is_file():
            raise LineageError(f"no dbt project at {self.project}")
        with tempfile.TemporaryDirectory(prefix="lineage-") as tmp:
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": tmp,
                "DBT_USE_COLORS": "false",
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
                "DBT_PARTIAL_PARSE": "false",
                **{
                    k: str(Path(tmp) / v) if k.endswith("WAREHOUSE") else v
                    for k, v in self.extra_env.items()
                },
            }
            cmd = [
                _dbt(),
                "parse",
                "--project-dir",
                str(self.project),
                "--profiles-dir",
                str(self.project),
                "--target-path",
                f"{tmp}/target",
                "--log-path",
                f"{tmp}/logs",
            ]
            try:
                result = subprocess.run(  # noqa: S603 - the project's dbt, fixed arguments
                    cmd,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=PARSE_TIMEOUT_S,
                    check=False,
                )
            except subprocess.TimeoutExpired as e:
                raise TimeoutError(f"dbt parse stopped after {PARSE_TIMEOUT_S} s") from e
            manifest = Path(tmp) / "target" / "manifest.json"
            if result.returncode != 0 or not manifest.exists():
                errors = [ln for ln in result.stdout.splitlines() if ln.strip()][-3:]
                raise LineageError("dbt parse failed: " + " | ".join(errors))
            self.parses += 1
            return dict(json.loads(manifest.read_text()))

    def graph(self) -> Graph:
        fingerprint = self._fingerprint()
        if self._cache is None or self._cache[0] != fingerprint:
            self._cache = (fingerprint, build_graph(self._parse()))
        return self._cache[1]

    def resolve(self, asset: str) -> tuple[Graph, str]:
        """The graph and the key of an asset by any of its names."""
        graph = self.graph()
        return graph, self._resolve(graph, asset)

    def _resolve(self, graph: Graph, asset: str) -> str:
        wanted = asset.strip().lower()
        if not wanted or len(wanted) > 250:
            raise Blocked("asset is a table or model name, e.g. raw.green_trips or stg_green_trips")
        matches = [k for k, n in graph.nodes.items() if wanted in n["aliases"]]
        if len(matches) == 1:
            return matches[0]
        names = sorted(n["name"] for k, n in graph.nodes.items() if n["type"] in _ASSET_TYPES)
        if matches:
            raise LineageError(
                f"{asset} is ambiguous: {sorted(graph.nodes[m]['name'] for m in matches)}"
            )
        raise LineageError(f"unknown asset {asset}; known: {', '.join(names)}")

    def _walk(self, asset: str, depth: int, direction: str) -> dict[str, Any]:
        graph = self.graph()
        start = self._resolve(graph, asset)
        links = graph.parents if direction == "upstream" else graph.children
        depth = max(1, min(depth, MAX_DEPTH))
        seen, edges, found = {start}, [], []
        queue = deque([(start, 0)])
        while queue:
            key, level = queue.popleft()
            if level == depth:
                continue
            for other in sorted(links.get(key, [])):
                pair = (other, key) if direction == "upstream" else (key, other)
                edges.append([graph.nodes[pair[0]]["name"], graph.nodes[pair[1]]["name"]])
                if other not in seen:
                    seen.add(other)
                    found.append((other, level + 1))
                    queue.append((other, level + 1))
        return {
            "asset": graph.nodes[start]["name"],
            "direction": direction,
            "depth": depth,
            "nodes": [_public(graph.nodes[k], level) for k, level in found],
            "edges": edges,
        }

    def upstream(self, asset: str, depth: int) -> dict[str, Any]:
        return self._walk(asset, depth, "upstream")

    def downstream(self, asset: str, depth: int) -> dict[str, Any]:
        return self._walk(asset, depth, "downstream")

    def owner(self, asset: str) -> dict[str, Any]:
        graph = self.graph()
        node = graph.nodes[self._resolve(graph, asset)]
        result = {k: node.get(k) for k in ("name", "type", "owner", "description", "file")}
        if not node.get("owner"):
            result["note"] = "no owner recorded in the dbt project's meta"
        return result


def _public(node: dict[str, Any], depth: int) -> dict[str, Any]:
    keys = ("name", "type", "owner", "materialized", "checks")
    return {"depth": depth, **{k: node[k] for k in keys if node.get(k)}}
