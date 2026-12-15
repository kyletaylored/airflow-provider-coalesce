from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import yaml
from airflow.exceptions import AirflowNotFoundException
from conftest import PEM

import airflow_provider_coalesce
from airflow_provider_coalesce import cli
from airflow_provider_coalesce.hooks import coalesce as hook_module
from airflow_provider_coalesce.hooks.coalesce import CoalesceApiError, CoalesceHook

TOKEN = "cst-0123456789abcdef"
SKILL = Path(__file__).parents[1] / "skills" / "airflow-provider-coalesce" / "SKILL.md"


@pytest.fixture
def connections(fake, monkeypatch, snowflake_conn):
    """Airflow connections for the CLI, and its hooks wired to the fake API."""
    conns = {
        "coalesce_default": SimpleNamespace(host="app.coalescesoftware.io", password=TOKEN),
        "contoso_snowflake": snowflake_conn,
    }

    def get_connection(conn_id):
        if conn_id not in conns:
            raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined")
        return conns[conn_id]

    make_hook = cli.make_hook

    def make_fake_hook(conn_id):
        hook = make_hook(conn_id)
        hook._transport = httpx.MockTransport(fake.handler)
        return hook

    monkeypatch.setattr(cli, "get_connection", get_connection)
    monkeypatch.setattr(cli, "make_hook", make_fake_hook)
    monkeypatch.setattr(hook_module.time, "sleep", lambda _: None)
    return conns


@pytest.fixture
def openlineage(monkeypatch):
    """An OpenLineage provider with an HTTP transport."""
    from airflow.providers.openlineage import conf

    monkeypatch.setattr(conf, "is_disabled", lambda: False)
    monkeypatch.setattr(conf, "transport", lambda: {"type": "http", "url": "https://lineage.example"})


def run(capsys, *argv) -> tuple[int, str]:
    code = cli.main(argv)
    return code, capsys.readouterr().out


def lines(out: str) -> dict[str, str]:
    """``{check: status}`` from ``check``'s output."""
    return {m[2]: m[1] for m in re.finditer(r"^(PASS|WARN|FAIL|SKIP) +(\S+)", out, re.M)}


# --- instructions -------------------------------------------------------------------------------------


def test_instructions_print_the_skill(capsys):
    code, out = run(capsys, "instructions")
    assert code == 0
    assert out == SKILL.read_text(encoding="utf-8")


def test_the_skill_follows_the_agent_skills_spec():
    text = SKILL.read_text(encoding="utf-8")
    _, frontmatter, body = text.split("---\n", 2)
    meta = yaml.safe_load(frontmatter)
    assert meta["name"] == SKILL.parent.name
    assert re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", meta["name"]) and len(meta["name"]) <= 64
    assert 0 < len(meta["description"]) <= 1024
    assert len(text.splitlines()) < 500
    # The commands the skill tells an agent to run exist.
    for command in ("instructions", "check", "lineage"):
        assert f"python -m airflow_provider_coalesce {command}" in body


def test_python_dash_m_runs_the_cli():
    result = subprocess.run(
        [sys.executable, "-m", "airflow_provider_coalesce", "--version"], capture_output=True, text=True
    )
    assert result.returncode == 0
    assert result.stdout.strip() == f"airflow-provider-coalesce {airflow_provider_coalesce.__version__}"


# --- check --------------------------------------------------------------------------------------------


def test_check_passes_a_working_setup(capsys, connections, openlineage):
    code, out = run(
        capsys,
        "check",
        "--snowflake-conn-id",
        "contoso_snowflake",
        "--environment-id",
        "2",
        "--job-id",
        "1",
    )
    assert code == 0, out
    assert lines(out) == {
        "provider": "PASS",
        "openlineage": "PASS",
        "coalesce": "PASS",
        "environment": "PASS",
        "job": "PASS",
        "snowflake": "PASS",
    }
    assert "Environment 2 exists: Production" in out
    assert "Job 1 in environment 2 exists: Customer orders" in out
    assert "transport: http" in out and "lineage.example" not in out
    assert "key-pair credentials, with role, warehouse and account" in out
    assert "All checks passed" in out


def test_check_prints_no_secrets(capsys, connections, openlineage):
    _, out = run(capsys, "check", "--snowflake-conn-id", "contoso_snowflake")
    assert TOKEN not in out and "MIIabc" not in out and "COALESCE_SVC" not in out


def test_without_openlineage_its_a_warning_not_a_failure(capsys, connections, monkeypatch):
    monkeypatch.setitem(sys.modules, "airflow.providers.openlineage", None)
    code, out = run(capsys, "check")
    assert code == 0
    assert lines(out)["openlineage"] == "WARN"
    assert "fix: For lineage, install airflow-provider-coalesce[openlineage]" in out


def test_openlineage_without_a_transport_is_a_warning(capsys, connections, monkeypatch):
    from airflow.providers.openlineage import conf

    monkeypatch.setattr(conf, "is_disabled", lambda: True)
    code, out = run(capsys, "check")
    assert (code, lines(out)["openlineage"]) == (0, "WARN")


def test_a_missing_environment_fails_with_a_fix(capsys, connections, openlineage):
    code, out = run(capsys, "check", "--environment-id", "9", "--job-id", "1")
    assert code == 1
    assert lines(out)["environment"] == "FAIL"
    assert "Coalesce has no environment 9 for this token (404)" in out
    assert "fix: Find the environment ID in Coalesce under Build Settings → Environments" in out
    assert lines(out)["job"] == "FAIL" and "2 failed" in out


def test_a_rejected_token_fails_and_skips_the_lookups(capsys, connections, openlineage, fake):
    fake.queue(
        "GET", "/api/v1/environments", httpx.Response(401, json={"error": {"errorString": "Bad token"}})
    )
    code, out = run(capsys, "check", "--environment-id", "2", "--job-id", "1")
    assert code == 1
    assert lines(out) == {
        "provider": "PASS",
        "openlineage": "PASS",
        "coalesce": "FAIL",
        "environment": "SKIP",
        "job": "SKIP",
        "snowflake": "SKIP",
    }
    assert "Bad token" in out and "fix: Generate a new token in Coalesce" in out


def test_a_missing_connection_fails_with_how_to_create_it(capsys, connections, openlineage):
    code, out = run(capsys, "check", "--coalesce-conn-id", "nope")
    assert code == 1
    assert "There's no Airflow connection 'nope'" in out
    assert "fix: Create a coalesce connection" in out


def test_a_connection_without_a_token_fails(capsys, connections, openlineage):
    connections["coalesce_default"].password = None
    code, out = run(capsys, "check")
    assert code == 1 and "has no password (the Coalesce API token)" in out


def test_a_job_needs_its_environment(capsys, connections, openlineage):
    code, out = run(capsys, "check", "--job-id", "1")
    assert code == 1 and "--job-id needs --environment-id" in out


def test_a_snowflake_connection_without_credentials_fails(capsys, connections, openlineage, snowflake_conn):
    snowflake_conn.extra_dejson = {}
    code, out = run(capsys, "check", "--snowflake-conn-id", "contoso_snowflake")
    assert code == 1
    assert "has neither a private key nor a password" in out


def test_an_unreadable_key_fails_without_printing_it(capsys, connections, openlineage, snowflake_conn):
    snowflake_conn.extra_dejson = {"private_key_content": "not base64 at all"}
    code, out = run(capsys, "check", "--snowflake-conn-id", "contoso_snowflake")
    assert code == 1
    assert "Couldn't read the private key of 'contoso_snowflake'" in out
    assert "not base64" not in out and PEM not in out


def test_basic_snowflake_credentials_pass(capsys, connections, openlineage, snowflake_conn):
    snowflake_conn.extra_dejson = {}
    snowflake_conn.password = "secret"
    code, out = run(capsys, "check", "--snowflake-conn-id", "contoso_snowflake")
    assert code == 0
    assert "builds basic credentials" in out and "secret" not in out


# --- lineage ------------------------------------------------------------------------------------------


def test_lineage_prints_the_runs_tables_and_child_jobs(capsys, connections):
    code, out = run(capsys, "lineage", "--environment-id", "2", "--run-id", "7")
    assert code == 0, out
    assert out.splitlines() == [
        "Coalesce run 7 in environment 2",
        "Namespace: snowflake://myorg-myaccount",
        "Task inputs:",
        "  CONTOSO_DW.RAW.CUSTOMERS",
        "  CONTOSO_DW.RAW.ORDERS",
        "Task outputs:",
        "  CONTOSO_DW.STAGING.STG_CUSTOMERS (10000 rows inserted)",
        "  CONTOSO_DW.STAGING.STG_ORDERS (99 rows inserted)",
        "  CONTOSO_DW.MART.CUSTOMER_ORDERS (99 rows inserted)",
        "Child jobs, named <dag_id>.<task_id>.<LOCATION>.<NODE>:",
        "  STAGING.STG_CUSTOMERS (complete): CONTOSO_DW.RAW.CUSTOMERS -> CONTOSO_DW.STAGING.STG_CUSTOMERS",
        "  STAGING.STG_ORDERS (complete): CONTOSO_DW.RAW.ORDERS -> CONTOSO_DW.STAGING.STG_ORDERS",
        "  MART.CUSTOMER_ORDERS (complete): CONTOSO_DW.STAGING.STG_CUSTOMERS, CONTOSO_DW.STAGING.STG_ORDERS"
        " -> CONTOSO_DW.MART.CUSTOMER_ORDERS",
    ]


def test_lineage_as_json(capsys, connections):
    code, out = run(capsys, "lineage", "--environment-id", "2", "--run-id", "7", "--json")
    report = json.loads(out)
    assert code == 0
    assert report["namespace"] == "snowflake://myorg-myaccount"
    assert [o["name"] for o in report["outputs"]][-1] == "CONTOSO_DW.MART.CUSTOMER_ORDERS"
    assert len(report["child_jobs"]) == 3 and report["problems"] == []


def test_lineage_without_an_account_exits_1_until_one_is_given(capsys, connections, fake):
    fake.run = {"runCounter": 7}
    code, out = run(capsys, "lineage", "--environment-id", "2", "--run-id", "7")
    assert code == 1
    assert "No lineage: Coalesce doesn't report the run's Snowflake account" in out

    code, out = run(
        capsys,
        "lineage",
        "--environment-id",
        "2",
        "--run-id",
        "7",
        "--snowflake-conn-id",
        "contoso_snowflake",
    )
    assert code == 0 and "Namespace: snowflake://myorg-myaccount" in out

    code, out = run(
        capsys, "lineage", "--environment-id", "2", "--run-id", "7", "--snowflake-account", "other-account"
    )
    assert code == 0 and "Namespace: snowflake://other-account" in out


def test_lineage_of_a_run_where_nothing_completed_exits_1(capsys, connections, fake):
    fake.results = [dict(r, runState="failed") for r in fake.results]
    code, out = run(capsys, "lineage", "--environment-id", "2", "--run-id", "7")
    assert code == 1
    assert "No lineage: No node in the run completed" in out
    assert "MART.CUSTOMER_ORDERS (failed)" in out


def test_lineage_of_an_unknown_run_exits_1(capsys, connections):
    code = cli.main(["lineage", "--environment-id", "2", "--run-id", "8"])
    err = capsys.readouterr().err
    assert code == 1 and "Couldn't read Coalesce run 8" in err


# --- errors -------------------------------------------------------------------------------------------


def test_a_malformed_host_fails_with_a_fix_instead_of_crashing(capsys, connections, openlineage):
    connections["coalesce_default"].host = "https://app.coalescesoftware.io/\nhttps://app.coalescesoftware.io"
    code, out = run(
        capsys, "check", "--environment-id", "2", "--job-id", "1", "--snowflake-conn-id", "contoso_snowflake"
    )
    assert code == 1
    assert lines(out) == {
        "provider": "PASS",
        "openlineage": "PASS",
        "coalesce": "FAIL",
        "environment": "SKIP",
        "job": "SKIP",
        "snowflake": "PASS",
    }
    assert "InvalidURL" in out
    assert "fix: Set the connection's host to your Coalesce region's base URL" in out
    assert TOKEN not in out
    assert "1 failed, 0 warnings" in out


def test_credentials_in_the_host_are_never_printed(capsys, connections, openlineage):
    connections["coalesce_default"].host = "https://svc:hunter2@app.coalescesoftware.io"
    code, out = run(capsys, "check")
    assert code == 0
    assert "reaches https://***@app.coalescesoftware.io" in out
    assert "hunter2" not in out and TOKEN not in out


def test_an_unexpected_error_in_a_check_fails_it_and_the_rest_still_run(
    capsys, connections, openlineage, monkeypatch
):
    def boom():
        raise RuntimeError(f"providers manager exploded, token {TOKEN}\nat line 2")

    monkeypatch.setattr(cli, "check_provider", boom)
    code, out = run(capsys, "check", "--environment-id", "2")
    assert code == 1
    assert lines(out) == {
        "provider": "FAIL",
        "openlineage": "PASS",
        "coalesce": "PASS",
        "environment": "PASS",
        "snowflake": "SKIP",
    }
    assert "Unexpected error (RuntimeError: providers manager exploded" in out
    assert "fix: Run this with the Python Airflow runs on" in out
    assert "1 failed, 0 warnings" in out


def test_an_unexpected_error_in_the_coalesce_check_skips_the_lookups(
    capsys, connections, openlineage, monkeypatch
):
    monkeypatch.setattr(cli, "check_coalesce", lambda conn_id: 1 / 0)
    code, out = run(capsys, "check", "--environment-id", "2")
    assert code == 1
    assert (lines(out)["coalesce"], lines(out)["environment"]) == ("FAIL", "SKIP")
    assert "Unexpected error (ZeroDivisionError: division by zero)" in out


def test_redact_removes_secrets_url_credentials_and_line_breaks():
    text = f"GET https://user:pass@host/x?token={TOKEN}\nfailed"
    assert cli.redact(text, TOKEN) == "GET https://***@host/x?token=*** failed"


def test_lineage_with_a_malformed_host_exits_1_without_a_traceback(capsys, connections):
    connections["coalesce_default"].host = "https://app.coalescesoftware.io/\nx"
    code = cli.main(["lineage", "--environment-id", "2", "--run-id", "7"])
    captured = capsys.readouterr()
    assert code == 1 and captured.out == ""
    assert "Couldn't read Coalesce run 7 (InvalidURL:" in captured.err
    assert (
        "run: python -m airflow_provider_coalesce check --coalesce-conn-id coalesce_default" in captured.err
    )
    assert "Traceback" not in captured.err and TOKEN not in captured.err


ENV_TOKEN = "cst-from-the-environment-42"


@pytest.fixture
def env_connection(monkeypatch):
    """``coalesce_default`` from an AIRFLOW_CONN_ variable, resolved by Airflow as it would be in a deployment."""
    conn = {"conn_type": "coalesce", "host": "https://app.coalescesoftware.io", "password": ENV_TOKEN}
    monkeypatch.setenv("AIRFLOW_CONN_COALESCE_DEFAULT", json.dumps(conn))


def _error_quoting_the_token(exc_type):
    def request(self, method, path, **kwargs):
        token = self._credentials[1]
        if exc_type is CoalesceApiError:
            raise CoalesceApiError(500, method, path, f"bearer {token} rejected by the proxy")
        raise exc_type(f"bearer {token} rejected by the proxy")

    return request


@pytest.mark.parametrize("exc_type", [CoalesceApiError, RuntimeError])
def test_check_redacts_the_connections_token(capsys, env_connection, openlineage, monkeypatch, exc_type):
    monkeypatch.setattr(CoalesceHook, "_request", _error_quoting_the_token(exc_type))
    code, out = run(capsys, "check")
    assert code == 1 and lines(out)["coalesce"] == "FAIL"
    assert "bearer *** rejected by the proxy" in out
    assert ENV_TOKEN not in out


def test_lineage_redacts_the_connections_token(capsys, env_connection, monkeypatch):
    monkeypatch.setattr(CoalesceHook, "_request", _error_quoting_the_token(RuntimeError))
    code = cli.main(["lineage", "--environment-id", "2", "--run-id", "7"])
    captured = capsys.readouterr()
    assert code == 1
    assert "Couldn't read Coalesce run 7 (RuntimeError: bearer *** rejected by the proxy)" in captured.err
    assert ENV_TOKEN not in captured.out + captured.err
