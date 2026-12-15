"""The lineage end to end in DataHub, an open-source metadata platform, read back through GMS's OpenAPI.

Sends the events to GMS's OpenLineage endpoint (``/openapi/openlineage/api/v1/lineage``). Needs GMS on
DATAHUB_GMS_URL (default http://localhost:8080) without auth, as in DataHub's quickstart:
``tests/lineage/datahub/run.sh`` starts it with Docker and runs this. See ``tests/lineage/harness.py`` for
what runs.

What DataHub 1.9 makes of the events:

- The DAG becomes a DataFlow ``(airflow, <dag_id>, <namespace>)``, and each task a DataJob in it, named by
  its full OpenLineage job name.
- A dataset keeps the OpenLineage name's case: ``urn:li:dataset:(urn:li:dataPlatform:snowflake,
  CONTOSO_DW.RAW.CUSTOMERS,PROD)``.
- Each child job becomes a DataJob in the same DataFlow, beside the task, with its own input and output
  datasets. GMS takes a job's orchestrator from its ``processing_engine`` run facet, which the child events
  carry for that reason; without it, it rejects them ("Unable to determine orchestrator").
- Nothing nests a child job under the task: DataHub 1.9 keeps no link to an OpenLineage parent run, neither
  on the DataJob (``inputDatajobEdges``) nor on its run (``parentInstance``), so this doesn't check for one.
"""

from __future__ import annotations

import json
import os
import uuid
from urllib.parse import quote

import httpx
import pytest

from lineage.harness import DAG_ID, INPUTS, NODES, OUTPUTS, TASK_JOB, dump, eventually, run_dag, wait_until_up

pytestmark = pytest.mark.lineage

GMS_URL = os.environ.get("DATAHUB_GMS_URL", "http://localhost:8080")


@pytest.fixture(scope="module")
def namespace(tmp_path_factory):
    """Run the DAG once with an HTTP transport to GMS's OpenLineage endpoint; return the namespace it used."""
    wait_until_up(f"{GMS_URL}/health", "DataHub GMS")
    namespace = f"coalesce-datahub-{uuid.uuid4().hex[:8]}"
    transport = json.dumps(
        {"type": "http", "url": f"{GMS_URL}/openapi/openlineage/", "endpoint": "api/v1/lineage"}
    )
    run_dag(tmp_path_factory.mktemp("airflow"), namespace, {"AIRFLOW__OPENLINEAGE__TRANSPORT": transport})
    return namespace


def flow_urn(namespace: str) -> str:
    return f"urn:li:dataFlow:(airflow,{DAG_ID},{namespace})"


def job_urn(namespace: str, job: str) -> str:
    return f"urn:li:dataJob:({flow_urn(namespace)},{job})"


def dataset_urn(table: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,{table},PROD)"


def entity(kind: str, urn: str) -> dict:
    """An entity's aspects from GMS's OpenAPI v3; fails while GMS hasn't stored it yet."""
    response = httpx.get(f"{GMS_URL}/openapi/v3/entity/{kind}/{quote(urn, safe='')}", timeout=30)
    response.raise_for_status()
    return response.json()


def edges(job: dict, key: str) -> set[str]:
    return {edge["destinationUrn"] for edge in job["dataJobInputOutput"]["value"][key]}


def data_jobs() -> list[str]:
    response = httpx.get(f"{GMS_URL}/openapi/v3/entity/datajob", params={"count": 100}, timeout=30)
    response.raise_for_status()
    return [e["urn"] for e in response.json().get("entities", [])]


def check(assertions) -> None:
    """Retry until GMS has applied the events; on the last failure, print the DataJobs it has."""
    try:
        eventually(assertions)
    except (AssertionError, httpx.HTTPError):
        dump("DataHub's DataJobs", data_jobs())
        raise


def test_the_dag_is_a_dataflow_and_the_task_a_datajob_in_it(namespace):
    def assertions():
        task = entity("datajob", job_urn(namespace, TASK_JOB))
        assert task["dataJobInfo"]["value"]["flowUrn"] == flow_urn(namespace)
        assert task["dataJobKey"]["value"]["jobId"] == TASK_JOB

    check(assertions)


def test_the_task_reads_the_raw_tables_and_builds_the_rest(namespace):
    def assertions():
        task = entity("datajob", job_urn(namespace, TASK_JOB))
        assert edges(task, "inputDatasetEdges") == {dataset_urn(t) for t in INPUTS}
        assert edges(task, "outputDatasetEdges") == {dataset_urn(t) for t in OUTPUTS}

    check(assertions)


def test_every_table_is_a_snowflake_dataset(namespace):
    def assertions():
        for table in INPUTS | OUTPUTS:
            assert entity("dataset", dataset_urn(table))["urn"] == dataset_urn(table)

    check(assertions)


def test_each_node_is_a_datajob_beside_the_task_with_its_own_datasets(namespace):
    def assertions():
        for node, (inputs, output) in NODES.items():
            child = entity("datajob", job_urn(namespace, f"{TASK_JOB}.{node}"))
            assert child["dataJobInfo"]["value"]["flowUrn"] == flow_urn(namespace), node
            assert edges(child, "inputDatasetEdges") == {dataset_urn(t) for t in inputs}, node
            assert edges(child, "outputDatasetEdges") == {dataset_urn(output)}, node

    check(assertions)
