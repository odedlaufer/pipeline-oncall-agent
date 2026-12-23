from pathlib import Path

import pytest

from lab.scenarios.snapshot import text_files
from mcp_servers.common.redaction import Redactor, mask

R = Redactor()
# Test values are assembled at run time so gitleaks and GitHub push protection do not flag them.
GH = "ghp_" + "a1B2c3D4e5F6g7H8i9J0" * 2
AWS = "AKIA" + "IOSFODNN7EXAMPLE"
SLACK = "xoxb-" + "123456789012-1234567890123-abcdefABCDEF"
JWT = (
    "eyJhbGciOiJIUzI1NiJ9"
    + ".eyJzdWIiOiIxMjM0NTY3ODkwIn0"
    + ".dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"
)
_PK = "PRIVATE" + " KEY"
PEM = f"-----BEGIN RSA {_PK}-----\nMIIEpAIBAAKCAQEA0Z3\nabc\n-----END RSA {_PK}-----"


@pytest.mark.parametrize(
    ("text", "expected", "kind"),
    [
        (
            "postgresql://airflow:s3cr3t-pw@postgres:5432/airflow",
            "postgresql://airflow:[REDACTED:url_password]@postgres:5432/airflow",
            "url_password",
        ),
        (
            "Authorization: Bearer abc.def.ghi-123",
            "Authorization: Bearer [REDACTED:auth_header]",
            "auth_header",
        ),
        (
            '{"Authorization": "Basic dXNlcjpwYXNz"}',
            '{"Authorization": "Basic [REDACTED:auth_header]"}',
            "auth_header",
        ),
        (
            "curl -H 'bearer abcdefghijklmnopqrstuv'",
            "curl -H 'bearer [REDACTED:bearer_token]'",
            "bearer_token",
        ),
        (f"token {GH} expired", "token [REDACTED:github_token] expired", "github_token"),
        (f"key={AWS}", "key=[REDACTED:aws_access_key]", "aws_access_key"),
        (f"slack {SLACK}", "slack [REDACTED:slack_token]", "slack_token"),
        (
            "post to https://hooks.slack.com/services/T000/B000/XXXX now",
            "post to [REDACTED:slack_webhook] now",
            "slack_webhook",
        ),
        ("langfuse sk-lf-" + "1234abcd-5678", "langfuse [REDACTED:langfuse_key]", "langfuse_key"),
        ("model key sk-ant-" + "api03-" + "x" * 30, "model key [REDACTED:api_key]", "api_key"),
        ("AIza" + "SyA" + "1" * 32 + " used", "[REDACTED:google_api_key] used", "google_api_key"),
        ("sk_live_" + "4eC39HqLyjWDarjtT1zdp7dc", "[REDACTED:stripe_key]", "stripe_key"),
        (f"jwt={JWT}", "jwt=[REDACTED:jwt]", "jwt"),
        (f"key:\n{PEM}\nend", "key:\n[REDACTED:private_key]\nend", "private_key"),
        ("password=hunter2 user=bob", "password=[REDACTED:assignment] user=bob", "assignment"),
        ('{"db_password": "hunter2"}', '{"db_password": "[REDACTED:assignment]"}', "assignment"),
        ("client_secret: abc123", "client_secret: [REDACTED:assignment]", "assignment"),
        ("export API_KEY='zzz-999'", "export API_KEY='[REDACTED:assignment]'", "assignment"),
        (
            "airflow --fernet-key=Zm9vYmFy",
            "airflow --fernet-key=[REDACTED:assignment]",
            "assignment",
        ),
    ],
)
def test_patterns(text: str, expected: str, kind: str) -> None:
    result = R.text(text)
    assert result.value == expected
    assert result.counts[kind] >= 1


@pytest.mark.parametrize(
    "text",
    [
        "commit 5434971d7de4090ebc52967c872df3e40212ca31 by Dana Levi",
        "run_id=manual__2024-01-08 trace 0f8e2c1a-9b7d-4e3f-a6c5-1d2e3f4a5b6c",
        "max_tokens: 512, total_tokens=900",
        "password_hash column added; token_count 5",
        "password: ${LANGFUSE_DB_PASSWORD}",
        "password=null secret: none token=***",
        "postgresql://postgres:5432/airflow and http://user@host/path",
        "task-risk-adjusted-model-sk-learn",
        "checksum sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
        "Bearer short",
    ],
)
def test_leaves_ordinary_output_alone(text: str) -> None:
    result = R.text(text)
    assert result.value == text and result.total == 0


def test_known_secrets_from_env_are_masked_exactly() -> None:
    env = {
        "LITELLM_MASTER_KEY": "sk-1234-master-key-value",
        "AIRFLOW_DB_PASSWORD": "p@ss word/with+chars",
        "LANGFUSE_REDIS_AUTH": "redis-auth-value",
        "AIRFLOW_FERNET_KEY": "Zm9vYmFy" + "YmF6cXV4Cg==",
        "TEMPORAL_DB_PASSWORD": "short",  # too short to mask safely
        "PATH": "/usr/bin:/bin",
        "HOME": "/Users/someone",
    }
    redactor = Redactor.from_env(env)
    log = (
        "connecting with p@ss word/with+chars and "
        "postgres://u:p%40ss%20word%2Fwith%2Bchars@db/x, redis-auth-value, "
        "fernet Zm9vYmFyYmF6cXV4Cg==, short, /usr/bin"
    )
    result = redactor.text(log)
    assert "p@ss word" not in result.value and "p%40ss" not in result.value
    assert "redis-auth-value" not in result.value and "Zm9vYmFy" not in result.value
    assert "short" in result.value and "/usr/bin" in result.value
    assert result.counts["known_secret"] == 4


def test_longest_known_secret_wins() -> None:
    result = Redactor(["abcdefgh", "abcdefgh-longer"]).text("x abcdefgh-longer y abcdefgh")
    assert result.value == f"x {mask('known_secret')} y {mask('known_secret')}"


def test_structured_output() -> None:
    data = {
        "conn": {"host": "postgres", "password": "hunter2", "port": 5432, "api_key": 12345678},
        "logs": [f"pushed with {GH}", "ok"],
        "rows": (("a", 1),),
        "secret": None,
        "token": "${TOKEN}",
        "max_tokens": 512,
        "enabled": True,
    }
    result = R.value(data)
    assert result.value == {
        "conn": {
            "host": "postgres",
            "password": "[REDACTED:secret_field]",
            "port": 5432,
            "api_key": "[REDACTED:secret_field]",
        },
        "logs": ["pushed with [REDACTED:github_token]", "ok"],
        "rows": (("a", 1),),
        "secret": None,
        "token": "${TOKEN}",
        "max_tokens": 512,
        "enabled": True,
    }
    assert result.counts == {"secret_field": 2, "github_token": 1}


def test_redaction_is_stable() -> None:
    once = R.text(f"password=hunter2 {GH}").value
    assert R.text(once).value == once


def test_no_false_positives_on_the_incident_dataset() -> None:
    # 2 MB of real Airflow, Loki, git and warehouse output: nothing in it is a secret.
    # Every text file, the snapshot's dbt results and warehouse index included.
    for path in text_files(Path("evals/datasets/lab_c")):
        result = R.text(path.read_text())
        assert result.total == 0, (path, result.counts)
