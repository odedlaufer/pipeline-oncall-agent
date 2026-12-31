"""make demo: a new installation's secrets, and the steps from the alert to the approval."""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from intake import demo
from sandbox.fix import Fix

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import make_env

NOW = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)
PROVEN = Fix("verified", "fails with it, works without it", "abc1234567", "perf", "+a\n")


def test_every_secret_is_filled_in_its_format(tmp_path: Path) -> None:
    (tmp_path / ".env.example").write_text(Path(".env.example").read_text())
    assert make_env.main(tmp_path, used=lambda: False) == 0
    path = tmp_path / ".env"
    values = dict(
        line.split("=", 1) for line in path.read_text().splitlines() if line and line[0] != "#"
    )
    assert path.stat().st_mode & 0o777 == 0o600
    assert all(len(v) >= 32 for k, v in values.items() if k != "ONCALL_ACTIONS")
    assert values["ONCALL_ACTIONS"] == "on"
    assert len(set(values.values())) == len(values)
    assert values["LITELLM_MASTER_KEY"].startswith("sk-")
    assert len(values["LANGFUSE_ENCRYPTION_KEY"]) == 64
    assert len(values["AIRFLOW_FERNET_KEY"]) == 44 and values["AIRFLOW_FERNET_KEY"].endswith("=")


def test_an_installation_that_exists_is_not_touched(tmp_path: Path) -> None:
    (tmp_path / ".env.example").write_text("A=\n")
    assert make_env.main(tmp_path, used=lambda: True) == 1
    assert not (tmp_path / ".env").exists()  # its database has other passwords
    (tmp_path / ".env").write_text("A=mine\n")
    assert make_env.main(tmp_path, used=lambda: False) == 0
    assert (tmp_path / ".env").read_text() == "A=mine\n"


class Incident:
    """A store with one incident that goes through its states, one per question."""

    def __init__(self, end: str, fix: Fix | None, outcome: str = "healed") -> None:
        self.states = ["open", "investigating", end]
        self.proven, self.result = fix, outcome
        self.decided = ""

    def latest(self, limit: int = 15) -> list[dict[str, Any]]:
        old = {"incident_id": "old", "opened_at": NOW - timedelta(minutes=5)}
        return [{"incident_id": "new", "opened_at": NOW + timedelta(minutes=1)}, old]

    def alert(self, incident: str) -> Any:
        return SimpleNamespace(run_id="manual__2024-01-05")

    def status(self, incident: str) -> str:
        assert incident == "new"
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]

    def fix(self, incident: str) -> Fix | None:
        return self.proven

    def report(self, incident: str) -> None:
        return None

    def outcome(self, incident: str) -> dict[str, Any] | None:
        return {"status": self.result, "detail": "x"} if self.decided == "yes" else None


def follow(store: Any, monkeypatch: pytest.MonkeyPatch, *typed: str) -> int:
    answers = list(typed)

    def approve(store: Any, incident: str, read: Any) -> int:
        store.decided = read("? ")
        return 0 if store.decided in ("yes", "no") else 1

    monkeypatch.setattr("builtins.input", lambda _: answers.pop(0))
    monkeypatch.setattr(demo, "approve", approve)
    result = demo.follow(store, "manual__2024-01-05", NOW, lambda: True, poll_s=0)
    assert not answers
    return result


def test_from_the_alert_to_a_working_pipeline(monkeypatch: pytest.MonkeyPatch) -> None:
    assert follow(Incident("reported", PROVEN), monkeypatch, "maybe", "yes") == 0
    assert follow(Incident("reported", PROVEN, "still_failing"), monkeypatch, "yes") == 1


def test_a_no_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert follow(Incident("reported", PROVEN), monkeypatch, "no") == 0
    assert "make lab-c-reset" in capsys.readouterr().out


@pytest.mark.parametrize("end", ["reported", "abstained", "failed"])
def test_without_a_proven_fix_nothing_is_asked(end: str, monkeypatch: pytest.MonkeyPatch) -> None:
    fix = Fix("not_fixed", "fails without it too", "abc") if end == "reported" else None
    assert follow(Incident(end, fix), monkeypatch) == 1


def test_a_service_that_stops_ends_the_demo() -> None:
    with pytest.raises(demo.DemoError, match="stopped"):
        demo.wait(lambda: None, 5, "it", lambda: False, poll_s=0)
    with pytest.raises(demo.DemoError, match="gave up waiting for it"):
        demo.wait(lambda: None, 0, "it")


def test_a_second_demo_takes_another_day() -> None:
    runs = demo.recent_runs(Incident("open", None), NOW)  # type: ignore[arg-type]
    assert demo.free_day(set()) == "2024-01-05"
    assert demo.free_day(runs) == "2024-01-06"
