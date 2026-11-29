import importlib

import pytest

PACKAGES = [
    "lab",
    "intake",
    "workflows",
    "agent",
    "mcp_servers",
    "knowledge",
    "slack_app",
    "evals",
    "gateway",
]


@pytest.mark.parametrize("name", PACKAGES)
def test_package_imports(name: str) -> None:
    assert importlib.import_module(name).__doc__
