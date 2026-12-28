"""Approvals (FR-HL2, SAFE-3): a signed token for one fix of one incident, valid for one hour.

The token names the commit to undo and a hash of the exact change that was shown and approved, so
nothing else can be done with it.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

VALID_FOR = timedelta(hours=1)
KEY, SWITCH = "ONCALL_APPROVAL_KEY", "ONCALL_ACTIONS"


class NotApproved(PermissionError):
    """The action is refused; str(error) says why."""


@dataclass(frozen=True)
class Approval:
    incident_id: str
    commit: str  # to undo
    patch_hash: str
    approver: str
    expires_at: str


def patch_hash(patch: str) -> str:
    return hashlib.sha256(patch.encode()).hexdigest()


def key(env: Mapping[str, str] | None = None) -> bytes:
    value = (os.environ if env is None else env).get(KEY, "")
    if len(value) < 32:
        raise NotApproved(f"{KEY} is missing or too short")
    return value.encode()


def check_switch(env: Mapping[str, str] | None = None) -> None:
    """The kill switch (SAFE-9): ONCALL_ACTIONS=off in .env stops every change."""
    if (os.environ if env is None else env).get(SWITCH, "on").strip().lower() != "on":
        raise NotApproved(f"changes are switched off ({SWITCH} is not on)")


def _signature(body: bytes, secret: bytes) -> bytes:
    return hmac.new(secret, body, hashlib.sha256).digest()


def sign(
    incident_id: str, commit: str, patch: str, approver: str, now: datetime, secret: bytes
) -> str:
    expires = (now + VALID_FOR).isoformat()
    approval = Approval(incident_id, commit, patch_hash(patch), approver, expires)
    body = json.dumps(asdict(approval), sort_keys=True).encode()
    return ".".join(
        base64.urlsafe_b64encode(part).decode() for part in (body, _signature(body, secret))
    )


def verify(token: str, incident_id: str, now: datetime, secret: bytes) -> Approval:
    """The approval in the token; NotApproved unless genuine, in time and for this incident."""
    try:
        body, signature = (base64.b64decode(p, b"-_", validate=True) for p in token.split("."))
    except ValueError as e:
        raise NotApproved("this is not an approval") from e
    if not hmac.compare_digest(signature, _signature(body, secret)):
        raise NotApproved("the approval's signature is wrong")
    approval = Approval(**json.loads(body))
    if approval.incident_id != incident_id:
        raise NotApproved(f"the approval is for {approval.incident_id}, not for {incident_id}")
    if now >= datetime.fromisoformat(approval.expires_at):
        raise NotApproved("the approval has expired; approve the fix again")
    return approval
