"""What the lineage backend tests share: the fake Coalesce API over HTTP, the DAG run, and the expected lineage.

Each backend's test (``tests/lineage/<backend>``) runs ``tests/lineage/dags/coalesce_lineage.py`` once with
``airflow dags test`` and that backend's OpenLineage transport, then reads the lineage back from the
backend's API. Coalesce is the tests' fake API, so no Coalesce account or Snowflake is needed.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, TypeVar

import httpx
from conftest import FakeCoalesce

DAGS = Path(__file__).parent / "dags"
DAG_ID, TASK_ID = "coalesce_lineage", "run_coalesce"
TASK_JOB = f"{DAG_ID}.{TASK_ID}"
ACCOUNT = "myorg-myaccount"
SNOWFLAKE = f"snowflake://{ACCOUNT}"
TOKEN = "fake-coalesce-token"

# What the fixtures' run builds: each node's inputs and output, and the rows it inserted.
INPUTS = {"CONTOSO_DW.RAW.CUSTOMERS", "CONTOSO_DW.RAW.ORDERS"}
NODES = {
    "STAGING.STG_CUSTOMERS": ({"CONTOSO_DW.RAW.CUSTOMERS"}, "CONTOSO_DW.STAGING.STG_CUSTOMERS"),
    "STAGING.STG_ORDERS": ({"CONTOSO_DW.RAW.ORDERS"}, "CONTOSO_DW.STAGING.STG_ORDERS"),
    "MART.CUSTOMER_ORDERS": (
        {"CONTOSO_DW.STAGING.STG_CUSTOMERS", "CONTOSO_DW.STAGING.STG_ORDERS"},
        "CONTOSO_DW.MART.CUSTOMER_ORDERS",
    ),
}
ROWS = {
    "CONTOSO_DW.STAGING.STG_CUSTOMERS": 10000,
    "CONTOSO_DW.STAGING.STG_ORDERS": 99,
    "CONTOSO_DW.MART.CUSTOMER_ORDERS": 99,
}
OUTPUTS = set(ROWS)

T = TypeVar("T")


@contextmanager
def fake_coalesce() -> Iterator[str]:
    """Serve the fake Coalesce API over HTTP on a free local port; yield its URL."""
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
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()


def run_dag(airflow_home: Path, namespace: str, env: dict[str, str]) -> None:
    """Run the DAG once with ``airflow dags test``, with the given OpenLineage namespace and extra environment."""
    with fake_coalesce() as coalesce_url:
        full_env = {
            **os.environ,
            "AIRFLOW_HOME": str(airflow_home),
            "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__OPENLINEAGE__NAMESPACE": namespace,
            "AIRFLOW_CONN_COALESCE_DEFAULT": json.dumps(
                {"conn_type": "coalesce", "host": coalesce_url, "password": TOKEN}
            ),
            "AIRFLOW_CONN_SNOWFLAKE_COALESCE": json.dumps(
                {
                    "conn_type": "snowflake",
                    "login": "COALESCE_SVC",
                    "password": "unused",
                    "extra": {"account": ACCOUNT},
                }
            ),
            **env,
        }
        if sys.platform == "darwin":
            # On macOS the listener's forked emitter hangs until [openlineage] execution_timeout kills it, so
            # the task's own events never go out. CI runs on Linux, with the default fork.
            full_env.setdefault("AIRFLOW__OPENLINEAGE__EXECUTE_IN_THREAD", "True")
        airflow = [sys.executable, "-m", "airflow"]
        subprocess.run([*airflow, "db", "migrate"], env=full_env, check=True, capture_output=True)
        run = subprocess.run([*airflow, "dags", "test", DAG_ID], env=full_env, capture_output=True, text=True)
    output = run.stdout + run.stderr
    (airflow_home / "dags-test.log").write_text(output)
    # What the OpenLineage listener and client did: pytest shows it with any test that fails.
    print("--- OpenLineage in the DAG run's log")
    print("\n".join(line for line in output.splitlines() if "lineage" in line.lower()))
    assert run.returncode == 0, output[-8000:]


def eventually(
    check: Callable[[], T],
    timeout: float = 60,
    interval: float = 1,
    errors: tuple[type[BaseException], ...] = (AssertionError, httpx.HTTPError),
) -> T:
    """Backends apply events asynchronously: retry ``check`` until it passes or the timeout runs out."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            return check()
        except errors:
            if time.monotonic() > deadline:
                raise
            time.sleep(interval)


def wait_until_up(url: str, what: str) -> None:
    """Fail clearly if a backend isn't reachable."""
    try:
        httpx.get(url, timeout=10).raise_for_status()
    except httpx.HTTPError as exc:
        raise AssertionError(f"{what} isn't reachable at {url} ({exc}); see its run.sh") from exc


def dump(label: str, value: Any) -> None:
    """Print a backend's response, for the log when an assertion fails."""
    print(f"--- {label}\n{json.dumps(value, indent=2, default=str)[:20000]}")
