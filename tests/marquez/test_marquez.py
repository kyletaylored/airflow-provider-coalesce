"""End to end through Marquez: run a DAG with CoalesceRunOperator, then read its lineage from Marquez's API.

Marquez is an open-source OpenLineage backend. This needs it running (``docker compose -f
tests/marquez/docker-compose.yml up -d``) and Airflow 3 with the OpenLineage provider, and is left out of
a plain ``pytest`` run. Run it with ``pytest -m marquez tests/marquez``. Coalesce is the tests' fake API,
served over HTTP, so no Coalesce account or Snowflake is needed.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
from conftest import FakeCoalesce

pytestmark = pytest.mark.marquez

MARQUEZ_URL = os.environ.get("MARQUEZ_URL", "http://localhost:5000")
DAGS = Path(__file__).parent / "dags"
DAG_ID, TASK_ID = "coalesce_marquez", "run_coalesce"
TASK_JOB = f"{DAG_ID}.{TASK_ID}"
SNOWFLAKE = "snowflake://myorg-myaccount"
TOKEN = "fake-coalesce-token"

NODES = {
    "STAGING.STG_CUSTOMERS": (["CONTOSO_DW.RAW.CUSTOMERS"], "CONTOSO_DW.STAGING.STG_CUSTOMERS"),
    "STAGING.STG_ORDERS": (["CONTOSO_DW.RAW.ORDERS"], "CONTOSO_DW.STAGING.STG_ORDERS"),
    "MART.CUSTOMER_ORDERS": (
        ["CONTOSO_DW.STAGING.STG_CUSTOMERS", "CONTOSO_DW.STAGING.STG_ORDERS"],
        "CONTOSO_DW.MART.CUSTOMER_ORDERS",
    ),
}
ROWS = {
    "CONTOSO_DW.STAGING.STG_CUSTOMERS": 10000,
    "CONTOSO_DW.STAGING.STG_ORDERS": 99,
    "CONTOSO_DW.MART.CUSTOMER_ORDERS": 99,
}


@pytest.fixture(scope="module")
def coalesce_url():
    """The fake Coalesce API, over HTTP on a free local port."""
    fake = FakeCoalesce()

    class Handler(BaseHTTPRequestHandler):
        def handle_one(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            request = httpx.Request(self.command, f"http://fake{self.path}", content=body)
            if self.headers.get("Authorization") == f"Bearer {TOKEN}":
                response = fake.handler(request)
            else:
                response = httpx.Response(401, json={"error": {"errorString": "Invalid token"}})
            self.send_response(response.status_code)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(response.content)

        do_GET = do_POST = handle_one

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


@pytest.fixture(scope="module")
def namespace(coalesce_url, tmp_path_factory):
    """Run the DAG once with an HTTP transport to Marquez; return the OpenLineage namespace it used."""
    try:
        httpx.get(f"{MARQUEZ_URL}/api/v1/namespaces", timeout=5).raise_for_status()
    except httpx.HTTPError as exc:
        pytest.fail(
            f"Marquez isn't reachable at {MARQUEZ_URL} ({exc}); start it with tests/marquez/docker-compose.yml"
        )
    namespace = f"coalesce-marquez-{uuid.uuid4().hex[:8]}"
    env = {
        **os.environ,
        "AIRFLOW_HOME": str(tmp_path_factory.mktemp("airflow")),
        "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__OPENLINEAGE__NAMESPACE": namespace,
        "AIRFLOW__OPENLINEAGE__TRANSPORT": json.dumps({"type": "http", "url": MARQUEZ_URL}),
        "AIRFLOW_CONN_COALESCE_DEFAULT": json.dumps(
            {"conn_type": "coalesce", "host": coalesce_url, "password": TOKEN}
        ),
        "AIRFLOW_CONN_SNOWFLAKE_COALESCE": json.dumps(
            {
                "conn_type": "snowflake",
                "login": "COALESCE_SVC",
                "password": "unused",
                "extra": {"account": "myorg-myaccount"},
            }
        ),
    }
    if sys.platform == "darwin":
        # On macOS the listener's forked emitter hangs until [openlineage] execution_timeout kills it, so
        # the task's own events never go out. CI runs on Linux, with the default fork.
        env["AIRFLOW__OPENLINEAGE__EXECUTE_IN_THREAD"] = "True"
    airflow = [sys.executable, "-m", "airflow"]
    subprocess.run([*airflow, "db", "migrate"], env=env, check=True, capture_output=True)
    run = subprocess.run([*airflow, "dags", "test", DAG_ID], env=env, capture_output=True, text=True)
    assert run.returncode == 0, run.stdout[-4000:] + run.stderr[-4000:]
    return namespace


def marquez(path: str) -> dict:
    response = httpx.get(f"{MARQUEZ_URL}/api/v1/{path}", timeout=10)
    response.raise_for_status()
    return response.json()


def job(namespace: str, name: str) -> dict:
    return marquez(f"namespaces/{quote(namespace, safe='')}/jobs/{quote(name, safe='')}")


def eventually(check, timeout: float = 60):
    """Marquez applies events asynchronously: retry ``check`` until it passes or the timeout runs out."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            return check()
        except (AssertionError, httpx.HTTPError):
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


def names(datasets: list[dict]) -> set[tuple[str, str]]:
    return {(d["namespace"], d["name"]) for d in datasets}


def test_the_task_reads_the_raw_tables_and_builds_the_rest(namespace):
    def check():
        task = job(namespace, TASK_JOB)
        assert task["latestRun"]["state"] == "COMPLETED"
        assert names(task["inputs"]) == {
            (SNOWFLAKE, "CONTOSO_DW.RAW.CUSTOMERS"),
            (SNOWFLAKE, "CONTOSO_DW.RAW.ORDERS"),
        }
        assert names(task["outputs"]) == {(SNOWFLAKE, table) for table in ROWS}

    eventually(check)


def test_each_node_is_a_child_job_with_its_own_datasets(namespace):
    def check():
        for node, (inputs, output) in NODES.items():
            child = job(namespace, f"{TASK_JOB}.{node}")
            assert child["latestRun"]["state"] == "COMPLETED", node
            assert names(child["inputs"]) == {(SNOWFLAKE, name) for name in inputs}, node
            assert names(child["outputs"]) == {(SNOWFLAKE, output)}, node

    eventually(check)


def test_the_child_jobs_are_nested_under_the_tasks_run(namespace):
    def check():
        task = job(namespace, TASK_JOB)
        task_run_id = task["latestRun"]["id"]
        for node in NODES:
            child = job(namespace, f"{TASK_JOB}.{node}")
            # Marquez links a job to its parent job from the OpenLineage parent run facet.
            assert child["parentJobName"] == TASK_JOB, node
            parent = child["latestRun"]["facets"]["parent"]
            assert parent["job"] == {"namespace": namespace, "name": TASK_JOB}, node
            assert parent["run"]["runId"] == task_run_id, node

    eventually(check)


def rows_inserted(run: dict) -> dict[str, int]:
    """``{table: rowCount}`` from a Marquez run's output dataset versions (their output facets)."""
    return {
        version["datasetVersionId"]["name"]: version["facets"]["outputStatistics"]["rowCount"]
        for version in run["outputDatasetVersions"]
        if "outputStatistics" in version.get("facets", {})
    }


def test_the_outputs_carry_the_rows_inserted(namespace):
    def check():
        assert rows_inserted(job(namespace, TASK_JOB)["latestRun"]) == ROWS
        for node, (_, output) in NODES.items():
            assert rows_inserted(job(namespace, f"{TASK_JOB}.{node}")["latestRun"]) == {
                output: ROWS[output]
            }, node

    eventually(check)
