"""The lineage end to end in Marquez, an open-source OpenLineage backend, read back through its REST API.

Needs Marquez on MARQUEZ_URL (default http://localhost:5000): ``tests/lineage/marquez/run.sh`` starts it with
Docker and runs this. See ``tests/lineage/harness.py`` for what runs.
"""

from __future__ import annotations

import json
import os
import uuid
from urllib.parse import quote

import httpx
import pytest

from lineage.harness import (
    INPUTS,
    NODES,
    OUTPUTS,
    ROWS,
    SNOWFLAKE,
    TASK_JOB,
    eventually,
    run_dag,
    wait_until_up,
)

pytestmark = pytest.mark.lineage

MARQUEZ_URL = os.environ.get("MARQUEZ_URL", "http://localhost:5000")


@pytest.fixture(scope="module")
def namespace(tmp_path_factory):
    """Run the DAG once with an HTTP transport to Marquez; return the OpenLineage namespace it used."""
    wait_until_up(f"{MARQUEZ_URL}/api/v1/namespaces", "Marquez")
    namespace = f"coalesce-marquez-{uuid.uuid4().hex[:8]}"
    transport = json.dumps({"type": "http", "url": MARQUEZ_URL})
    run_dag(tmp_path_factory.mktemp("airflow"), namespace, {"AIRFLOW__OPENLINEAGE__TRANSPORT": transport})
    return namespace


def marquez(path: str) -> dict:
    response = httpx.get(f"{MARQUEZ_URL}/api/v1/{path}", timeout=10)
    response.raise_for_status()
    return response.json()


def job(namespace: str, name: str) -> dict:
    return marquez(f"namespaces/{quote(namespace, safe='')}/jobs/{quote(name, safe='')}")


def names(datasets: list[dict]) -> set[tuple[str, str]]:
    return {(d["namespace"], d["name"]) for d in datasets}


def in_snowflake(tables) -> set[tuple[str, str]]:
    return {(SNOWFLAKE, table) for table in tables}


def test_the_task_reads_the_raw_tables_and_builds_the_rest(namespace):
    def check():
        task = job(namespace, TASK_JOB)
        assert task["latestRun"]["state"] == "COMPLETED"
        assert names(task["inputs"]) == in_snowflake(INPUTS)
        assert names(task["outputs"]) == in_snowflake(OUTPUTS)

    eventually(check)


def test_each_node_is_a_child_job_with_its_own_datasets(namespace):
    def check():
        for node, (inputs, output) in NODES.items():
            child = job(namespace, f"{TASK_JOB}.{node}")
            assert child["latestRun"]["state"] == "COMPLETED", node
            assert names(child["inputs"]) == in_snowflake(inputs), node
            assert names(child["outputs"]) == in_snowflake({output}), node

    eventually(check)


def test_the_child_jobs_are_nested_under_the_tasks_run(namespace):
    def check():
        task_run_id = job(namespace, TASK_JOB)["latestRun"]["id"]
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
