"""Writes .env with fresh random secrets, for a new installation. An existing .env stays as it is.

uv run python scripts/make_env.py
"""

from __future__ import annotations

import base64
import os
import secrets
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VOLUME = "oncall_pgdata"  # Postgres keeps the passwords it was first started with

# Where 48 random hex characters are not the right format.
SPECIAL: dict[str, Callable[[], str]] = {
    "LITELLM_MASTER_KEY": lambda: f"sk-{secrets.token_hex(24)}",
    "LITELLM_SALT_KEY": lambda: f"sk-{secrets.token_hex(24)}",
    "LANGFUSE_ENCRYPTION_KEY": lambda: secrets.token_hex(32),
    "LANGFUSE_PUBLIC_KEY": lambda: f"pk-lf-{secrets.token_hex(16)}",
    "LANGFUSE_SECRET_KEY": lambda: f"sk-lf-{secrets.token_hex(16)}",
    "AIRFLOW_FERNET_KEY": lambda: base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
}


def fill(example: str) -> str:
    """The example with a new secret for every variable that has no value."""
    lines = []
    for line in example.splitlines():
        name, equals, value = line.partition("=")
        if equals and not value and not line.startswith("#"):
            line = f"{name}={SPECIAL.get(name, lambda: secrets.token_hex(24))()}"
        lines.append(line)
    return "\n".join(lines) + "\n"


def used_before() -> bool:
    found = subprocess.run(["docker", "volume", "inspect", VOLUME], capture_output=True)  # noqa: S603, S607
    return found.returncode == 0


def main(root: Path = ROOT, used: Callable[[], bool] = used_before) -> int:
    target = root / ".env"
    if target.exists():
        print(".env exists and stays as it is")
        return 0
    if used():
        print(
            f"FAILED: the database of an earlier installation is still there (volume {VOLUME}). "
            "New passwords would not fit it: copy the .env of that installation here."
        )
        return 1
    text = fill((root / ".env.example").read_text())
    with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(text)
    print(".env written with new secrets")
    return 0


if __name__ == "__main__":
    sys.exit(main())
