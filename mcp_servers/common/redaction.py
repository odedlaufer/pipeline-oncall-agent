"""Secrets redaction for tool outputs (SAFE-5).

Every MCP server passes its output through a Redactor before it reaches the model or a trace.
Three layers, in order:

1. Exact values of this deployment's secrets (from the environment, i.e. .env), also URL-encoded,
   so a password echoed in a log or a DSN is caught whatever it looks like.
2. Known token shapes: private keys, credentials in URLs, Authorization headers, and the token
   formats of AWS, GitHub, Slack, Langfuse, OpenAI/Anthropic/LiteLLM, Google, Stripe and JWTs.
3. Assignments whose name says secret (password=, "api_key": ..., client_secret: ...); in
   structured output, any value under such a key.

There is deliberately no entropy rule: it would mask commit SHAs, run ids and checksums, which the
agent needs. Each replacement is [REDACTED:<kind>], and the counts per kind go to the tool log.
"""

from __future__ import annotations

import functools
import os
import re
import urllib.parse
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

# Environment variable names whose values are secrets, e.g. LITELLM_MASTER_KEY, AIRFLOW_JWT_SECRET.
SECRET_ENV_NAME = re.compile(r"(PASSWORD|PASSWD|SECRET|TOKEN|_KEY|SALT|_AUTH)$|PRIVATE", re.I)
MIN_KNOWN_LENGTH = 8  # shorter values would mask ordinary words

# A name that says its value is secret: the secret word must end the name, so max_tokens or
# password_hash are not matched.
_SENSITIVE_NAME = (
    r"[\w.-]*?(?:password|passwd|secret|token|api[_-]?key|apikey|access[_-]?key|"
    r"private[_-]?key|secret[_-]?key|client[_-]?secret|fernet[_-]?key|credentials?)"
)
SECRET_KEY = re.compile(rf"^{_SENSITIVE_NAME}$", re.I)
_PLACEHOLDERS = frozenset({"", "null", "none", "true", "false", "***", "xxx", "changeme"})

PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "private_key",
        re.compile(
            r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)", re.S
        ),
    ),
    # scheme://user:password@host -> the password only
    ("url_password", re.compile(r"(?P<keep>\b[a-z][a-z0-9+.-]*://[^\s:/@]+:)[^\s@/]+(?=@)", re.I)),
    (
        "auth_header",
        re.compile(
            r"(?P<keep>\b(?:proxy-)?authorization[\"']?\s*[:=]\s*[\"']?(?:bearer|basic|token)\s+)"
            r"[A-Za-z0-9._~+/-]+=*",
            re.I,
        ),
    ),
    ("bearer_token", re.compile(r"(?P<keep>\bbearer\s+)[A-Za-z0-9._~+/-]{16,}=*", re.I)),
    ("aws_access_key", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("github_token", re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{22,})")),
    ("slack_token", re.compile(r"\b(?:xox[abprs]|xapp)-[A-Za-z0-9-]{10,}")),
    ("slack_webhook", re.compile(r"https://hooks\.slack\.com/services/[A-Za-z0-9/]+")),
    ("langfuse_key", re.compile(r"\bsk-lf-[A-Za-z0-9-]{8,}")),
    ("api_key", re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}")),
    ("google_api_key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}")),
    ("stripe_key", re.compile(r"\b[rs]k_(?:live|test)_[A-Za-z0-9]{16,}")),
    ("jwt", re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}")),
    (
        "assignment",
        re.compile(
            rf"(?P<keep>(?<![\w.-]){_SENSITIVE_NAME}[\"']?\s*(?:=|:)\s*[\"']?)"
            r"(?P<value>[^\s\"',;&}\]]+)",
            re.I,
        ),
    ),
)


def mask(kind: str) -> str:
    return f"[REDACTED:{kind}]"


@dataclass
class Redacted:
    value: Any
    counts: Counter[str] = field(default_factory=Counter)

    @property
    def total(self) -> int:
        return sum(self.counts.values())


class Redactor:
    def __init__(self, known_secrets: Iterable[str] = ()) -> None:
        values = set()
        for secret in known_secrets:
            if len(secret) >= MIN_KNOWN_LENGTH:
                values.add(secret)
                values.add(urllib.parse.quote(secret, safe=""))
        # Longest first, so a secret that contains another is masked whole.
        self.known = sorted(values, key=len, reverse=True)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Redactor:
        env = os.environ if environ is None else environ
        return cls(value for name, value in env.items() if SECRET_ENV_NAME.search(name))

    def text(self, text: str) -> Redacted:
        counts: Counter[str] = Counter()
        for secret in self.known:
            if secret in text:
                counts["known_secret"] += text.count(secret)
                text = text.replace(secret, mask("known_secret"))
        for kind, pattern in PATTERNS:
            text = pattern.sub(functools.partial(self._replace, kind=kind, counts=counts), text)
        return Redacted(text, counts)

    @staticmethod
    def _replace(match: re.Match[str], kind: str, counts: Counter[str]) -> str:
        groups = match.groupdict()
        value = groups.get("value")
        if value is not None and not _is_secret_value(value):
            return match.group(0)
        counts[kind] += 1
        return (groups.get("keep") or "") + mask(kind)

    def value(self, obj: Any) -> Redacted:
        """Redacts strings in JSON-like data; any value under a secret-named key is masked."""
        counts: Counter[str] = Counter()
        return Redacted(self._walk(obj, counts), counts)

    def _walk(self, obj: Any, counts: Counter[str]) -> Any:
        if isinstance(obj, str):
            result = self.text(obj)
            counts.update(result.counts)
            return result.value
        if isinstance(obj, Mapping):
            out = {}
            for key, item in obj.items():
                if isinstance(key, str) and SECRET_KEY.match(key) and _is_secret_value(item):
                    counts["secret_field"] += 1
                    out[key] = mask("secret_field")
                else:
                    out[key] = self._walk(item, counts)
            return out
        if isinstance(obj, list | tuple):
            items = [self._walk(item, counts) for item in obj]
            return items if isinstance(obj, list) else tuple(items)
        return obj


def _is_secret_value(value: Any) -> bool:
    if isinstance(value, str):
        return value.lower() not in _PLACEHOLDERS and not value.startswith(("${", "[REDACTED"))
    return isinstance(value, int | float) and not isinstance(value, bool)
