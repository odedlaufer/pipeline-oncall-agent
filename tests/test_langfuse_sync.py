import base64
import json
import shutil
import threading
import urllib.parse
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from evals import langfuse_sync
from evals.langfuse_sync import Langfuse, LangfuseError
from lab.scenarios.dataset import DATASET_DIR

COUNTS = json.loads((DATASET_DIR / "manifest.json").read_text())["counts"]
TOTAL, DEV, TEST = COUNTS["incidents"], COUNTS["dev"], COUNTS["test"]
AUTH = "Basic " + base64.b64encode(b"pk-lf-test:sk-lf-test").decode()


class FakeLangfuse:
    """Stand-in for the Langfuse public API endpoints the sync uses, with Langfuse's upsert
    rules: datasets upsert by name, items by id, fields left out keep their stored value, and an
    item id that exists in another dataset is rejected."""

    def __init__(self) -> None:
        self.datasets: dict[str, dict[str, Any]] = {}
        self.items: dict[str, dict[str, Any]] = {}
        self.writes = 0

    def handle(self, method: str, url: str, body: Any) -> tuple[int, Any]:
        parsed = urllib.parse.urlparse(url)
        if method == "POST" and parsed.path == "/api/public/v2/datasets":
            self.datasets[body["name"]] = body
            return 200, body
        if method == "POST" and parsed.path == "/api/public/dataset-items":
            if body["datasetName"] not in self.datasets:
                return 404, {"message": "Dataset not found"}
            current = self.items.get(body["id"])
            if current and current["datasetName"] != body["datasetName"]:
                return 409, {"message": "item id exists in another dataset"}
            merged = {"input": None, "expectedOutput": None, "metadata": None, "status": "ACTIVE"}
            merged.update(current or {})
            merged.update({k: v for k, v in body.items() if v is not None})
            self.items[body["id"]] = merged
            self.writes += 1
            return 200, merged
        if method == "GET" and parsed.path == "/api/public/dataset-items":
            query = dict(urllib.parse.parse_qsl(parsed.query))
            if query["datasetName"] not in self.datasets:
                return 404, {"message": "Dataset not found"}
            rows = [i for i in self.items.values() if i["datasetName"] == query["datasetName"]]
            page, limit = int(query["page"]), int(query["limit"])
            assert limit <= 100
            total_pages = -(-len(rows) // limit)
            data = rows[(page - 1) * limit : page * limit]
            return 200, {
                "data": data,
                "meta": {
                    "page": page,
                    "limit": limit,
                    "totalPages": total_pages,
                    "totalItems": len(rows),
                },
            }
        return 404, {"message": "unknown route"}


@pytest.fixture
def fake() -> Iterator[tuple[FakeLangfuse, str]]:
    state = FakeLangfuse()

    class Handler(BaseHTTPRequestHandler):
        def _serve(self) -> None:
            if self.headers.get("Authorization") != AUTH:
                status, payload = 401, {"message": "Invalid credentials"}
            else:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                status, payload = state.handle(self.command, self.path, body)
            raw = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        do_GET = do_POST = _serve

        def log_message(self, *_: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield state, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


@pytest.fixture
def dataset_copy(tmp_path: Path) -> Path:
    root = tmp_path / "lab_c"
    shutil.copytree(DATASET_DIR, root)
    return root


def _client(url: str) -> Langfuse:
    return Langfuse(url, "pk-lf-test", "sk-lf-test", timeout=5)


def test_build_maps_the_committed_dataset() -> None:
    datasets, items = langfuse_sync.build()
    assert [d.name for d in datasets] == ["lab_c/dev", "lab_c/test"]
    assert len(items) == TOTAL and len({i.id for i in items}) == TOTAL
    assert sum(i.dataset == "lab_c/dev" for i in items) == DEV
    for item in items:
        incident = item.input["incident_id"]
        assert item.id == f"{item.dataset}:{incident}"
        assert item.input["alert"]["source"] == "airflow"
        assert (Path(item.input["evidence"])).is_dir()
        assert item.expected_output["category"] == item.metadata["category"]
        assert item.metadata["split"] == item.dataset.split("/")[1]
    assert "/Users/" not in json.dumps([i.body() for i in items])


def test_sync_is_idempotent_and_archives_removed_incidents(
    fake: tuple[FakeLangfuse, str], dataset_copy: Path
) -> None:
    state, url = fake
    client = _client(url)
    datasets, items = langfuse_sync.build(dataset_copy)

    first = langfuse_sync.sync(client, datasets, items)
    assert first["lab_c/dev"]["created"] == DEV and first["lab_c/test"]["created"] == TEST
    assert set(state.datasets) == {"lab_c/dev", "lab_c/test"}
    assert state.datasets["lab_c/dev"]["metadata"]["version"]

    writes = state.writes
    second = langfuse_sync.sync(client, datasets, items)
    assert sum(c["unchanged"] for c in second.values()) == TOTAL and state.writes == writes

    # Change one ground truth, drop one incident and move another to the other split.
    manifest = json.loads((dataset_copy / "manifest.json").read_text())
    changed, dropped, moved = (r["incident_id"] for r in manifest["incidents"][:3])
    dropped_split = next(r["split"] for r in manifest["incidents"] if r["incident_id"] == dropped)
    gt = dataset_copy / changed / "ground_truth.json"
    gt.write_text(json.dumps({**json.loads(gt.read_text()), "root_cause": "edited"}))
    manifest["incidents"] = [r for r in manifest["incidents"] if r["incident_id"] != dropped]
    row = next(r for r in manifest["incidents"] if r["incident_id"] == moved)
    old_split = row["split"]
    row["split"] = "test" if old_split == "dev" else "dev"
    (dataset_copy / "manifest.json").write_text(json.dumps(manifest))

    third = langfuse_sync.sync(client, *langfuse_sync.build(dataset_copy))
    totals = {k: sum(c[k] for c in third.values()) for k in ("created", "updated", "archived")}
    assert totals == {"created": 1, "updated": 1, "archived": 2}
    assert state.items[f"lab_c/{dropped_split}:{dropped}"]["status"] == "ARCHIVED"
    archived = state.items[f"lab_c/{old_split}:{moved}"]
    assert archived["status"] == "ARCHIVED" and archived["input"]["incident_id"] == moved
    assert state.items[f"lab_c/{row['split']}:{moved}"]["status"] == "ACTIVE"


def test_dry_run_writes_nothing(fake: tuple[FakeLangfuse, str]) -> None:
    state, url = fake
    report = langfuse_sync.sync(_client(url), *langfuse_sync.build(), dry_run=True)
    assert sum(c["created"] for c in report.values()) == TOTAL
    assert state.datasets == {} and state.writes == 0


def test_pages_through_more_than_one_page(fake: tuple[FakeLangfuse, str]) -> None:
    state, url = fake
    state.datasets["big"] = {"name": "big"}
    for n in range(205):
        state.items[f"big:{n}"] = {"datasetName": "big", "id": f"big:{n}", "status": "ACTIVE"}
    assert len(_client(url).items("big")) == 205


def test_bad_keys_fail_with_the_http_status(fake: tuple[FakeLangfuse, str]) -> None:
    _, url = fake
    client = Langfuse(url, "pk-lf-test", "wrong", timeout=5)
    with pytest.raises(LangfuseError) as err:
        langfuse_sync.sync(client, *langfuse_sync.build(), dry_run=True)
    assert err.value.status == 401


def test_cli_needs_keys_and_reports_counts(
    fake: tuple[FakeLangfuse, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _, url = fake
    monkeypatch.delenv("LANGFUSE_PUBLIC_KEY", raising=False)
    monkeypatch.delenv("LANGFUSE_SECRET_KEY", raising=False)
    assert langfuse_sync.main([]) == 2
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "pk-lf-test")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "sk-lf-test")
    monkeypatch.setenv("LANGFUSE_URL", url)
    assert langfuse_sync.main([]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == [
        f"lab_c/dev: created {DEV}, updated 0, unchanged 0, archived 0",
        f"lab_c/test: created {TEST}, updated 0, unchanged 0, archived 0",
    ]
    monkeypatch.setenv("LANGFUSE_URL", "http://127.0.0.1:9")
    assert langfuse_sync.main([]) == 1


def test_refuses_non_http_urls() -> None:
    with pytest.raises(ValueError):
        Langfuse("file:///etc/passwd", "a", "b")
