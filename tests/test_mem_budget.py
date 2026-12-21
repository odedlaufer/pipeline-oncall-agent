import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import mem_budget

COMPOSE: dict[str, Any] = yaml.safe_load(mem_budget.COMPOSE.read_text())
# Docker Desktop's memory as `docker info` reports it on the 6 GB setting (measured: 5925 MiB).
DOCKER_6GB = 5925 * mem_budget.MIB


@pytest.mark.parametrize(
    ("value", "expected"),
    [("512m", 512 * 1024**2), ("1g", 1024**3), ("64M", 64 * 1024**2), (1024, 1024), ("2048", 2048)],
)
def test_parse_size(value: str | int, expected: int) -> None:
    assert mem_budget.parse_size(value) == expected


@pytest.mark.parametrize("value", ["", "1.5g", "12t", "lots"])
def test_parse_size_rejects(value: str) -> None:
    with pytest.raises(ValueError):
        mem_budget.parse_size(value)


def test_every_service_has_a_memory_limit() -> None:
    assert [n for n, s in COMPOSE["services"].items() if "mem_limit" not in s] == []


@pytest.mark.parametrize("profiles", ["core observability", "lab-c", "temporal", "storage", "ci"])
def test_working_sets_fit_6gb(profiles: str) -> None:
    assert sum(mem_budget.budget(COMPOSE, profiles.split()).values()) <= DOCKER_6GB


def test_everything_at_once_is_refused(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ALLOW_OVERCOMMIT", raising=False)
    args = ["--profiles", "core observability lab-c", "--docker-mem-bytes", str(DOCKER_6GB)]
    assert mem_budget.main(args) == 1
    assert "over budget" in capsys.readouterr().err
    monkeypatch.setenv("ALLOW_OVERCOMMIT", "1")
    assert mem_budget.main(args) == 0


def test_unknown_profile_fails() -> None:
    assert mem_budget.main(["--profiles", "nope", "--docker-mem-bytes", "1"]) == 1


def test_airflow_concurrency_sized_to_its_cap() -> None:
    env = COMPOSE["services"]["airflow"]["environment"]
    assert env["AIRFLOW__CORE__PARALLELISM"] == "2"
    assert env["AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES"] == "1"


def test_already_running_services_count(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("ALLOW_OVERCOMMIT", raising=False)
    running = "postgres litellm langfuse-web langfuse-worker clickhouse seaweedfs redis loki"
    args = ["--profiles", "lab-c", "--docker-mem-bytes", str(DOCKER_6GB)]
    assert mem_budget.main(args) == 0
    assert mem_budget.main([*args, "--running", running]) == 1
    assert "run make down first" in capsys.readouterr().err
    # a running service that is also in the profiles is counted once
    assert mem_budget.main([*args, "--running", "postgres airflow"]) == 0


@pytest.mark.parametrize("service", ["langfuse-web", "langfuse-worker"])
def test_node_heap_set_below_container_limit(service: str) -> None:
    # Node otherwise sizes its heap from the cgroup limit (about half), which crashed langfuse-web
    # at startup; the explicit heap must leave room for memory outside the JS heap.
    svc = COMPOSE["services"][service]
    flag = svc["environment"]["NODE_OPTIONS"]
    assert flag.startswith("--max-old-space-size=")
    heap_mib = int(flag.split("=", 1)[1])
    assert heap_mib * mem_budget.MIB <= 0.75 * mem_budget.parse_size(svc["mem_limit"])
