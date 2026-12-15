"""The lineage end to end in Datadog Data Jobs Monitoring, read back through the Spans search API.

Sends the events with OpenLineage's ``datadog`` transport, then finds the spans Data Jobs Monitoring builds
from them. Needs DD_API_KEY (to send), DD_APP_KEY (to read; an application key with the ``apm_read`` scope)
and DD_SITE (for example ``us3.datadoghq.com``); without the keys it's skipped. Each run uses its own
OpenLineage namespace, which Data Jobs Monitoring uses as the ``env`` tag. ``tests/lineage/datadog/run.sh``
runs it. See ``tests/lineage/harness.py`` for what runs.
"""

from __future__ import annotations

import json
import os
import uuid

import httpx
import pytest

from lineage.harness import (
    DAG_ID,
    INPUTS,
    NODES,
    OUTPUTS,
    ROWS,
    SNOWFLAKE,
    TASK_ID,
    TASK_JOB,
    dump,
    eventually,
    run_dag,
)

pytestmark = pytest.mark.lineage

SITE = os.environ.get("DD_SITE", "datadoghq.com")
CHILD_OPERATION = "custom.ol.coalesce.job"
# Spans take a few minutes to be searchable after the events are sent.
TIMEOUT, INTERVAL = 300, 15


@pytest.fixture(scope="module")
def namespace(tmp_path_factory):
    """Run the DAG once with the datadog transport; return the OpenLineage namespace (the spans' env)."""
    missing = [key for key in ("DD_API_KEY", "DD_APP_KEY") if not os.environ.get(key)]
    if missing:
        pytest.skip(f"set {' and '.join(missing)} to run the Datadog lineage test")
    run_id, attempt = os.environ.get("GITHUB_RUN_ID"), os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    namespace = f"ci-{run_id}-{attempt}" if run_id else f"coalesce-datadog-{uuid.uuid4().hex[:8]}"
    # The transport reads DD_API_KEY and DD_SITE from the environment, so the key isn't in the config.
    transport = json.dumps({"type": "datadog"})
    run_dag(tmp_path_factory.mktemp("airflow"), namespace, {"AIRFLOW__OPENLINEAGE__TRANSPORT": transport})
    return namespace


def search_spans(query: str) -> list[dict]:
    """Spans matching the query in the last hour, through POST /api/v2/spans/events/search."""
    response = httpx.post(
        f"https://api.{SITE}/api/v2/spans/events/search",
        headers={"DD-API-KEY": os.environ["DD_API_KEY"], "DD-APPLICATION-KEY": os.environ["DD_APP_KEY"]},
        json={
            "data": {
                "type": "search_request",
                "attributes": {
                    "filter": {"query": query, "from": "now-1h", "to": "now"},
                    "page": {"limit": 100},
                },
            }
        },
        timeout=30,
    )
    response.raise_for_status()
    return [span["attributes"] for span in response.json().get("data", [])]


def attr(span: dict, path: str):
    """A span attribute by dotted path, whether the API nests it (``run: {status}``) or not (``run.status``)."""
    for source in (span.get("custom") or {}, span.get("attributes") or {}):
        if path in source:
            return source[path]
        value = source
        for part in path.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        if value is not None:
            return value
    return None


def datasets(span: dict, key: str) -> list[dict]:
    """The span's ``inputs`` or ``outputs``: Data Jobs Monitoring stores them as a JSON list."""
    value = attr(span, key) or "[]"
    return json.loads(value) if isinstance(value, str) else value


def names(span: dict, key: str) -> set[tuple[str, str]]:
    return {(d["Namespace"], d["Name"]) for d in datasets(span, key)}


def in_snowflake(tables) -> set[tuple[str, str]]:
    return {(SNOWFLAKE, table) for table in tables}


def task_span(namespace: str) -> dict:
    spans = search_spans(
        f"env:{namespace} service:{DAG_ID} operation_name:airflow.task resource_name:{TASK_ID}"
    )
    assert len(spans) == 1, f"{len(spans)} task spans"
    return spans[0]


def child_spans(namespace: str) -> dict[str, dict]:
    """The child job spans, by node (``LOCATION.NODE``)."""
    spans = search_spans(f"env:{namespace} operation_name:{CHILD_OPERATION}")
    by_node = {attr(s, "openlineage.job.name").removeprefix(f"{TASK_JOB}."): s for s in spans}
    assert set(by_node) == set(NODES), sorted(by_node)
    return by_node


def check(namespace: str, assertions) -> None:
    """Retry until the spans are searchable; on the last failure, print what Datadog has for the run."""
    try:
        eventually(assertions, timeout=TIMEOUT, interval=INTERVAL)
    except AssertionError:
        dump(f"spans in env:{namespace}", search_spans(f"env:{namespace}"))
        raise


def test_the_task_reads_the_raw_tables_and_builds_the_rest(namespace):
    def assertions():
        task = task_span(namespace)
        assert attr(task, "run.status") == "COMPLETE"
        assert names(task, "inputs") == in_snowflake(INPUTS)
        assert names(task, "outputs") == in_snowflake(OUTPUTS)

    check(namespace, assertions)


def test_each_node_is_a_child_job_with_its_own_datasets(namespace):
    def assertions():
        for node, span in child_spans(namespace).items():
            inputs, output = NODES[node]
            assert attr(span, "run.status") == "COMPLETE", node
            assert names(span, "inputs") == in_snowflake(inputs), node
            assert names(span, "outputs") == in_snowflake({output}), node

    check(namespace, assertions)


def test_the_child_jobs_are_nested_under_the_tasks_span(namespace):
    def assertions():
        task = task_span(namespace)
        for node, span in child_spans(namespace).items():
            assert span["parent_id"] == task["span_id"], node
            assert attr(span, "parent.job.name") == TASK_JOB, node
            assert attr(span, "parent.run.runId") == attr(task, "run.runId"), node

    check(namespace, assertions)


def rows_inserted(span: dict) -> dict[str, int]:
    return {
        d["Name"]: d["OutputFacets"]["outputStatistics"]["rowCount"]
        for d in datasets(span, "outputs")
        if (d.get("OutputFacets") or {}).get("outputStatistics")
    }


def test_the_outputs_carry_the_rows_inserted(namespace):
    def assertions():
        assert rows_inserted(task_span(namespace)) == ROWS
        for node, span in child_spans(namespace).items():
            output = NODES[node][1]
            assert rows_inserted(span) == {output: ROWS[output]}, node

    check(namespace, assertions)
