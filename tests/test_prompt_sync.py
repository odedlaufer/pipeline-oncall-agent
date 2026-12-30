import json
import threading
import urllib.parse
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from agent import prompts
from evals import prompt_sync
from evals.langfuse_sync import Langfuse

TEXTS = {"triage": "Read the log.", "decide": "Decide."}


class FakePrompts:
    """Stand-in for Langfuse's prompt endpoints, with the rules of its server code: versions count
    up per name, the newest gets the label "latest", a label is on one version only, and PATCH
    adds labels to the ones a version has."""

    def __init__(self) -> None:
        self.versions: dict[str, list[dict[str, Any]]] = {}
        self.writes: list[str] = []

    def _move(self, name: str, target: dict[str, Any], labels: list[str]) -> None:
        for v in self.versions[name]:
            v["labels"] = [x for x in v["labels"] if x not in labels]
        target["labels"] += labels

    def handle(self, method: str, url: str, body: Any) -> tuple[int, Any]:
        parsed = urllib.parse.urlparse(url)
        parts = [urllib.parse.unquote(p) for p in parsed.path.split("/")[5:]]
        if method != "GET":
            self.writes.append(method)
        if method == "POST":
            found = self.versions.setdefault(body["name"], [])
            new = {**body, "version": len(found) + 1, "labels": []}
            found.append(new)
            self._move(body["name"], new, [*body["labels"], "latest"])
            return 200, new
        versions = self.versions.get(parts[0], [])
        if method == "PATCH":
            target = versions[int(parts[2]) - 1]
            self._move(parts[0], target, body["newLabels"])
            return 200, target
        wanted = dict(urllib.parse.parse_qsl(parsed.query)).get("label", "production")
        match = [v for v in versions if wanted in v["labels"]]
        return (200, match[0]) if match else (404, {"message": "Prompt not found"})


@pytest.fixture
def fake() -> Iterator[tuple[FakePrompts, Langfuse]]:
    state = FakePrompts()

    class Handler(BaseHTTPRequestHandler):
        def _serve(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length)) if length else None
            status, payload = state.handle(self.command, self.path, body)
            raw = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        do_GET = do_POST = do_PATCH = _serve

        def log_message(self, *_: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield state, Langfuse(f"http://127.0.0.1:{server.server_address[1]}", "pk", "sk", timeout=5)
    server.shutdown()


def test_only_changed_prompts_get_a_version(fake: tuple[FakePrompts, Langfuse]) -> None:
    state, client = fake
    assert prompt_sync.sync(client, TEXTS, "a1") == {"created": 2}
    assert prompt_sync.sync(client, TEXTS, "a1") == {"unchanged": 2}
    assert state.writes == ["POST", "POST"]

    edited = TEXTS | {"decide": "Decide now."}
    assert prompt_sync.sync(client, edited, "b2") == {"created": 1, "relabelled": 1}
    assert prompt_sync.differences(client, edited, "b2") == []
    assert [len(v) for v in state.versions.values()] == [1, 2]
    # The old finding's version still leads to the old text.
    old = {name: prompt_sync.find(client, name, "agent-a1") for name in TEXTS}
    assert {name: found and found["prompt"] for name, found in old.items()} == TEXTS


def test_a_revert_uses_the_earlier_version_again(fake: tuple[FakePrompts, Langfuse]) -> None:
    state, client = fake
    prompt_sync.sync(client, TEXTS, "a1")
    prompt_sync.sync(client, TEXTS | {"decide": "Decide now."}, "b2")
    assert prompt_sync.sync(client, TEXTS, "a1") == {"relabelled": 1, "unchanged": 1}
    assert prompt_sync.differences(client, TEXTS, "a1") == []
    assert len(state.versions["oncall-agent/decide"]) == 2


def test_dry_run_writes_nothing(fake: tuple[FakePrompts, Langfuse]) -> None:
    state, client = fake
    assert prompt_sync.sync(client, TEXTS, "a1", dry_run=True) == {"created": 2}
    assert not state.writes
    assert set(prompt_sync.differences(client, TEXTS, "a1")) == set(TEXTS)


def test_cli_syncs_every_source(
    fake: tuple[FakePrompts, Langfuse],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    state, client = fake
    monkeypatch.delenv("LANGFUSE_PUBLIC_KEY", raising=False)
    assert prompt_sync.main([]) == 2
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "pk")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "sk")
    monkeypatch.setenv("LANGFUSE_URL", client.url)
    assert prompt_sync.main([]) == 0
    files = {p.stem for p in Path("agent/prompts").glob("*.md")}
    assert set(prompts.sources()) == files | {"categories", "checks", "untrusted-data-rule"}
    assert set(state.versions) == {f"oncall-agent/{n}" for n in prompts.sources()}
    total = len(prompts.sources())
    out = capsys.readouterr().out.strip()
    assert out == f"prompts {prompts.version()}: created {total}, relabelled 0, unchanged 0"
    monkeypatch.setenv("LANGFUSE_URL", "http://127.0.0.1:9")
    assert prompt_sync.main([]) == 1


def test_the_label_is_one_langfuse_accepts() -> None:
    # Its server allows lowercase letters, digits, "_", "-" and ".", at most 36 characters.
    text = prompt_sync.label(prompts.version())
    assert len(text) <= 36 and text == text.lower() and text.replace("-", "").isalnum()
