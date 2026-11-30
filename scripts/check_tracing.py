"""Phase 0 gate: a model call through LiteLLM shows up as an observation in Langfuse.

Sends one chat completion carrying a random nonce through the gateway, then polls the
Langfuse v4 Observations API (v2) until an observation containing the nonce appears.
"""

from __future__ import annotations

import base64
import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from typing import Any

LITELLM_URL = os.environ.get("LITELLM_URL", "http://localhost:54000")
LANGFUSE_URL = os.environ.get("LANGFUSE_URL", "http://localhost:53000")


def _request(url: str, headers: dict[str, str], body: dict[str, Any] | None = None) -> Any:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"refusing non-http URL: {url}")
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(  # noqa: S310 - scheme validated above
        url, data=data, headers={"Content-Type": "application/json", **headers}
    )
    with urllib.request.urlopen(req, timeout=300) as resp:  # noqa: S310 - scheme validated above
        return json.load(resp)


def call_gateway(nonce: str) -> str:
    prompt = f"Reply with the single word OK. trace-nonce:{nonce} /no_think"
    body = {"model": "local-small", "messages": [{"role": "user", "content": prompt}]}
    auth = {"Authorization": f"Bearer {os.environ['LITELLM_MASTER_KEY']}"}
    result = _request(f"{LITELLM_URL}/v1/chat/completions", auth, body)
    return str(result["choices"][0]["message"]["content"]).strip()


def find_observation(nonce: str, timeout_s: int = 90) -> dict[str, Any] | None:
    keys = f"{os.environ['LANGFUSE_PUBLIC_KEY']}:{os.environ['LANGFUSE_SECRET_KEY']}"
    auth = {"Authorization": "Basic " + base64.b64encode(keys.encode()).decode()}
    since = (datetime.now(UTC) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    url = (
        f"{LANGFUSE_URL}/api/public/v2/observations"
        f"?fromStartTime={since}&limit=50&fields=core,basic,io,model"
    )
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            data = _request(url, auth)
        except urllib.error.HTTPError as err:
            print(f"Langfuse API error {err.code}: {err.read().decode()[:300]}")
            return None
        for obs in data.get("data", []):
            if nonce in json.dumps(obs):
                return dict(obs)
        time.sleep(3)
    return None


def main() -> int:
    nonce = secrets.token_hex(4)
    print(f"gateway reply: {call_gateway(nonce)[:60]} (nonce {nonce})")
    obs = find_observation(nonce)
    if obs is None:
        print("FAIL: no Langfuse observation contains the nonce")
        return 1
    print(
        f"OK: observation {obs.get('id')} type={obs.get('type')} "
        f"name={obs.get('name')} trace={obs.get('traceId')}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
