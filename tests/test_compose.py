"""Structure of docker-compose.yml: profiles start only what they should, and nothing more."""

from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SERVICES: dict[str, dict[str, Any]] = yaml.safe_load((ROOT / "docker-compose.yml").read_text())[
    "services"
]
PROFILES = sorted({p for s in SERVICES.values() for p in s.get("profiles", [])})


def in_profile(profile: str) -> set[str]:
    return {name for name, s in SERVICES.items() if profile in s.get("profiles", [])}


def test_every_service_has_a_profile() -> None:
    # A service without profiles would start on any `docker compose up`, whatever PROFILES says.
    assert [n for n, s in SERVICES.items() if not s.get("profiles")] == []


@pytest.mark.parametrize("profile", PROFILES)
def test_profile_includes_its_dependencies(profile: str) -> None:
    services = in_profile(profile)
    missing = {d for n in services for d in SERVICES[n].get("depends_on", {}) if d not in services}
    assert missing == set()


def test_expected_profiles() -> None:
    assert in_profile("storage") == {"postgres"}
    assert in_profile("ci") == {"postgres"}
    assert in_profile("logs") == {"loki"}
    assert in_profile("lab-c") == {
        "postgres",
        "loki",
        "airflow",
        "alloy",
        "docker-socket-proxy",
        "lab-api",
    }
    assert in_profile("core") == {"postgres", "litellm"}
    assert in_profile("temporal") == {
        "postgres",
        "temporal-db-init",
        "temporal-schema",
        "temporal",
        "temporal-namespace",
        "temporal-ui",
    }
    assert in_profile("observability") == in_profile("tracing") | in_profile("logs")


def test_ci_never_starts_schedulers_or_shippers() -> None:
    assert in_profile("ci").isdisjoint({"airflow", "alloy", "litellm", "langfuse-worker"})


def test_a_service_waits_for_the_end_of_every_one_off_job() -> None:
    """Otherwise docker compose up --wait reports a job that finished in time as a failure."""
    jobs = {name for name, service in SERVICES.items() if service.get("restart") == "no"}
    awaited = {
        name
        for service in SERVICES.values()
        for name, on in (service.get("depends_on") or {}).items()
        if on["condition"] == "service_completed_successfully"
    }
    assert jobs and jobs <= awaited
