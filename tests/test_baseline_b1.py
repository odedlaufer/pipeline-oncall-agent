import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
import yaml

from evals import run
from evals.baselines import context, single_prompt
from evals.replay.world import open_world
from gateway import client as llm
from gateway.client import Gateway, GatewayError, PromptTooLong, Reply
from lab.faults.base import Category

DATASET = Path("evals/datasets/lab_c")
ANSWER = {
    "summary": "The zone API refused the calls.",
    "category": "external_rate_limit",
    "location": "zone-reference-api",
    "confidence": 0.8,
    "proposed_fix": "Retry later.",
}


class FakeGateway:
    def __init__(self) -> None:
        self.bodies: list[dict[str, Any]] = []
        self.content = json.dumps(ANSWER)
        self.prompt_tokens = 3000
        self.status = 200


@pytest.fixture
def fake(tmp_path: Path) -> Iterator[tuple[FakeGateway, Gateway]]:
    state = FakeGateway()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            assert self.headers["Authorization"] == "Bearer test-key"
            state.bodies.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            answer = {
                "choices": [{"message": {"content": state.content}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": state.prompt_tokens, "completion_tokens": 80},
            }
            raw = json.dumps(answer).encode()
            self.send_response(state.status)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *_: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}"
    yield state, Gateway(url, "test-key", tmp_path / "cache", timeout_s=5)
    server.shutdown()


def _seen() -> context.Context:
    with open_world(DATASET / "lab_c__external_rate_limit_zone_api__2024-01-12") as world:
        return context.build(world)


def _reply(content: str, finish: str = "stop") -> Reply:
    return Reply(content, 100, 10, finish, 1.0)


def test_one_call_with_the_evidence_and_no_tools(fake: tuple[FakeGateway, Gateway]) -> None:
    state, gateway = fake
    finding, _ = single_prompt.diagnose(_seen(), gateway, "local-mid", seed=2)
    assert finding is not None and finding.category == Category.EXTERNAL_RATE_LIMIT
    (body,) = state.bodies
    assert (body["model"], body["seed"], body["reasoning_effort"]) == ("local-mid", 2, "none")
    assert "tools" not in body
    user = body["messages"][1]["content"]
    assert "RateLimitError" in user and "## Recent runs" in user and "manual__2024-01-12" in user
    enum = body["response_format"]["json_schema"]["schema"]["properties"]["category"]["enum"]
    assert set(enum) == {c.value for c in Category} | {"insufficient_evidence"}


def test_answers_are_cached_by_seed(fake: tuple[FakeGateway, Gateway]) -> None:
    state, gateway = fake
    seen = _seen()
    for seed in (1, 1, 2, 1):
        single_prompt.diagnose(seen, gateway, "local-mid", seed)
    assert len(state.bodies) == gateway.calls == 2


def test_cache_knows_the_real_model(
    fake: tuple[FakeGateway, Gateway], monkeypatch: pytest.MonkeyPatch
) -> None:
    state, gateway = fake
    seen = _seen()
    single_prompt.diagnose(seen, gateway, "local-mid", 1)
    monkeypatch.setattr(llm, "underlying", lambda model: "ollama_chat/another")
    single_prompt.diagnose(seen, gateway, "local-mid", 1)
    assert len(state.bodies) == 2


def test_abstention_and_invalid_answers() -> None:
    abstained = single_prompt.parse(
        _reply(json.dumps(ANSWER | {"category": "insufficient_evidence"}))
    )
    assert abstained is not None and abstained.abstain and abstained.location is None
    assert single_prompt.parse(_reply("Sure! The cause is...")) is None
    assert single_prompt.parse(_reply(json.dumps(ANSWER | {"confidence": 80}))) is None
    assert single_prompt.parse(_reply(json.dumps(ANSWER | {"category": "gremlins"}))) is None
    assert single_prompt.parse(_reply(json.dumps(ANSWER), finish="length")) is None


def test_a_prompt_that_may_have_been_cut_stops_the_run(
    fake: tuple[FakeGateway, Gateway],
) -> None:
    state, gateway = fake
    state.prompt_tokens = 7500
    with pytest.raises(GatewayError, match="may have been cut"):
        single_prompt.diagnose(_seen(), gateway, "local-mid", 1)
    # Asked once: the next run gets the same error from the cache, with the gateway stopped.
    asked = len(state.bodies)
    with pytest.raises(PromptTooLong):
        gateway.chat("local-mid", [{"role": "user", "content": "long"}], {}, 1)
    with pytest.raises(PromptTooLong):
        gateway.chat("local-mid", [{"role": "user", "content": "long"}], {}, 1)
    assert len(state.bodies) == asked + 1


def test_gateway_failures_are_reported(fake: tuple[FakeGateway, Gateway]) -> None:
    state, gateway = fake
    state.status = 500
    with pytest.raises(GatewayError, match="HTTP 500"):
        single_prompt.diagnose(_seen(), gateway, "local-mid", 1)
    gateway.url = "http://127.0.0.1:9"
    with pytest.raises(GatewayError, match="no answer from the gateway"):
        single_prompt.diagnose(_seen(), gateway, "local-mid", 1)


def test_gateway_config_sets_the_context_the_code_expects() -> None:
    config = yaml.safe_load(Path("gateway/litellm.yaml").read_text())
    assert {m["litellm_params"]["num_ctx"] for m in config["model_list"]} == {llm.NUM_CTX}
    assert llm.underlying("local-mid") == "ollama_chat/qwen3:8b"


def test_repeated_runs_report_their_spread(fake: tuple[FakeGateway, Gateway]) -> None:
    state, gateway = fake
    result = run.evaluate("b1", "local-mid", runs=2, gateway=gateway)
    rows = json.loads((DATASET / "manifest.json").read_text())["incidents"]
    unclear = [r["expect_abstain"] for r in rows if r["split"] == "dev"]
    assert len(state.bodies) == 2 * len(rows) and result["model"] == "ollama_chat/qwen3:8b"
    dev = result["splits"]["dev"]
    assert dev["incidents"] == len(unclear)
    assert dev["category_accuracy"]["of"] == 2 * unclear.count(False)
    assert len(dev["per_run"]["category_accuracy"]) == 2
    assert dev["abstained_when_insufficient"] == {"passed": 0, "of": 2 * sum(unclear)}
    page = run.render([result])
    assert "B1 single prompt (local-mid)" in page and ", runs " in page


def test_invalid_answers_count_as_wrong(fake: tuple[FakeGateway, Gateway]) -> None:
    state, gateway = fake
    state.content = "not json"
    result = run.evaluate("b1", "local-mid", limit=2, gateway=gateway)
    assert result["invalid_answers"] == 2 and list(result["splits"]) == ["dev"]
    dev = result["splits"]["dev"]
    assert dev["category_accuracy"] == {"passed": 0, "of": 2}
    assert dev["answered_when_clear"] == {"passed": 0, "of": 2}
