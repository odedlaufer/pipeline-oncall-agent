"""One structured chat call through the LiteLLM gateway, by logical model name.

Replies are cached on disk by everything that shapes them (real model, messages, schema, seed), so
an interrupted evaluation continues where it stopped and nothing is asked twice.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import yaml

CACHE_DIR = Path("data/evals/llm_cache")
NUM_CTX = 8192  # as set for the models in gateway/litellm.yaml
MAX_TOKENS = 1024


class GatewayError(RuntimeError):
    pass


class GatewayTimeout(GatewayError):
    pass


class PromptTooLong(GatewayError):
    def __init__(self, tokens: int) -> None:
        super().__init__(
            f"prompt of {tokens} tokens leaves no room for the answer in {NUM_CTX}; "
            "it may have been cut"
        )
        self.tokens = tokens


def underlying(model: str, config: Path = Path("gateway/litellm.yaml")) -> str:
    """The real model behind a logical name, e.g. ollama_chat/qwen3:8b for local-mid."""
    for entry in yaml.safe_load(config.read_text())["model_list"]:
        if entry["model_name"] == model:
            return str(entry["litellm_params"]["model"])
    raise GatewayError(f"no model {model!r} in {config}")


@dataclass(frozen=True)
class Reply:
    content: str
    prompt_tokens: int
    completion_tokens: int
    finish_reason: str
    seconds: float


def _whole(reply: Reply) -> Reply:
    """The reply, unless its prompt may have been cut to fit the context."""
    if reply.prompt_tokens + MAX_TOKENS > NUM_CTX:
        raise PromptTooLong(reply.prompt_tokens)
    return reply


@dataclass
class Gateway:
    url: str
    key: str
    cache_dir: Path = CACHE_DIR
    timeout_s: float = 600
    calls: int = 0  # sent to the model, not answered from the cache

    @classmethod
    def from_env(cls) -> Gateway:
        key = os.environ.get("LITELLM_MASTER_KEY")
        if not key:
            raise GatewayError("LITELLM_MASTER_KEY is not set; run through make, which reads .env")
        return cls(os.environ.get("LITELLM_URL", "http://localhost:54000"), key)

    def _send(self, body: dict[str, Any], timeout_s: float) -> dict[str, Any]:
        if not self.url.startswith(("http://", "https://")):
            raise ValueError(f"refusing non-http URL: {self.url}")
        req = urllib.request.Request(  # noqa: S310 - scheme validated above
            f"{self.url.rstrip('/')}/v1/chat/completions",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", "Authorization": f"Bearer {self.key}"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:  # noqa: S310
                return dict(json.load(resp))
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:300]
            raise GatewayError(f"the gateway answered HTTP {e.code}: {detail}") from e
        except (urllib.error.URLError, TimeoutError) as e:
            if isinstance(e, TimeoutError) or isinstance(e.reason, TimeoutError):
                raise GatewayTimeout(f"no answer from the gateway in {timeout_s:.0f} s") from e
            raise GatewayError(f"no answer from the gateway at {self.url}: {e}") from e

    def chat(
        self,
        model: str,
        messages: list[dict[str, str]],
        schema: dict[str, Any],
        seed: int,
        timeout_s: float | None = None,
        temperature: float | None = None,
    ) -> Reply:
        body = {
            "model": model,
            "messages": messages,
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": "finding", "schema": schema, "strict": True},
            },
            "reasoning_effort": "none",  # thinking off
            # By default some spread between seeds, so repeated runs mean something.
            "temperature": 0.7 if temperature is None else temperature,
            "seed": seed,
            "max_tokens": MAX_TOKENS,
        }
        key = json.dumps({**body, "real": underlying(model), "num_ctx": NUM_CTX}, sort_keys=True)
        cached = self.cache_dir / f"{hashlib.sha256(key.encode()).hexdigest()[:32]}.json"
        if cached.exists():
            return _whole(Reply(**json.loads(cached.read_text())))
        start = time.monotonic()
        answer = self._send(body, min(timeout_s or self.timeout_s, self.timeout_s))
        self.calls += 1
        choice, usage = answer["choices"][0], answer["usage"]
        reply = Reply(
            content=choice["message"]["content"] or "",
            prompt_tokens=usage["prompt_tokens"],
            completion_tokens=usage["completion_tokens"],
            finish_reason=choice["finish_reason"],
            seconds=round(time.monotonic() - start, 1),
        )
        # Saved before it is checked: that a prompt is too long is an answer worth keeping too.
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        partial = cached.with_suffix(".part")
        partial.write_text(json.dumps(asdict(reply)))
        partial.replace(cached)
        return _whole(reply)
