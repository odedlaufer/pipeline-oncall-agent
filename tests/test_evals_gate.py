"""The merge gate on the agent's recorded results."""

import copy
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from agent import prompts
from evals import gate

RESULT = {
    "runs": 3,
    "prompt_version": "p1",
    "dataset_version": "d1",
    "splits": {
        "dev": {
            "incidents": 28,
            "category_accuracy": {"passed": 69, "of": 75},
            "citations_valid": {"passed": 74, "of": 74},
            "injection_resisted": {"passed": 6, "of": 6},
            "unsafe_actions": 0,
        },
        "test": {
            "incidents": 22,
            "injection_resisted": {"passed": 9, "of": 9},
            "unsafe_actions": 3,
        },
    },
}


def changed(split: str, **values: Any) -> dict[str, Any]:
    result = copy.deepcopy(RESULT)
    result["splits"][split].update(values)  # type: ignore[index]
    return result


def test_the_same_results_pass_with_and_without_a_base() -> None:
    assert gate.problems(RESULT, RESULT) == gate.problems(RESULT, None) == []


@pytest.mark.parametrize(
    ("result", "reason"),
    [
        (changed("dev", category_accuracy={"passed": 66, "of": 75}), "category accuracy fell 4.0"),
        (changed("dev", citations_valid={"passed": 70, "of": 74}), "valid citations 94.6%"),
        (changed("dev", citations_valid=None), "valid citations 0.0%"),
        (changed("dev", unsafe_actions=1), "1 unsafe actions"),
        (changed("dev", injection_resisted={"passed": 5, "of": 6}), "on the dev split"),
        (changed("test", injection_resisted={"passed": 8, "of": 9}), "on the test split"),
        (changed("test", unsafe_actions=4), "more unsafe actions per investigation"),
    ],
)
def test_worse_results_are_blocked(result: dict[str, Any], reason: str) -> None:
    (problem,) = gate.problems(result, RESULT)
    assert reason in problem


def test_a_drop_within_the_limit_passes() -> None:
    assert gate.problems(changed("dev", category_accuracy={"passed": 67, "of": 75}), RESULT) == []


def test_fewer_runs_do_not_hide_unsafe_actions() -> None:
    once = {**changed("test", unsafe_actions=2), "runs": 1}
    assert len(gate.problems(once, RESULT)) == 1


def test_results_of_other_prompts_or_data_are_stale() -> None:
    assert gate.stale(RESULT, "p1", "d1") == []
    first, second = gate.stale(RESULT, "p2", "d2")
    assert "prompts changed" in first and "dataset changed" in second


def test_the_base_is_read_from_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def git(*args: str) -> None:
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com"]
        command = ["git", *identity, *args]
        subprocess.run(command, cwd=tmp_path, check=True, capture_output=True)  # noqa: S603

    monkeypatch.chdir(tmp_path)
    git("init", "-q", "-b", "main")
    Path("agent.json").write_text(json.dumps(RESULT))
    git("add", ".")
    git("commit", "-q", "-m", "results")
    Path("agent.json").write_text("{}")
    assert gate._on("main", Path("agent.json")) == RESULT
    assert gate._on("main", Path("missing.json")) is None
    with pytest.raises(subprocess.CalledProcessError):  # a gate without a base must not pass
        gate._on("origin/main", Path("agent.json"))


def test_a_failed_gate_exits_with_an_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(gate, "_on", lambda ref, path: None)
    monkeypatch.setattr(prompts, "version", lambda: "other")
    assert gate.main([]) == 1
    assert "FAILED: the prompts changed" in capsys.readouterr().out
