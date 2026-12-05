from __future__ import annotations

import json

import pytest

pytest.importorskip("airflow.providers.openlineage")

from openlineage.client.serde import Serde

from airflow_provider_coalesce import lineage
from airflow_provider_coalesce.lineage import coalesce_lineage, read_run_graph

NAMESPACE = "snowflake://myorg-myaccount"
PARENT_RUN_ID = "01936f8a-8d47-7c9e-9b5a-3c4f1e2d0a11"
ROOT_RUN_ID = "01936f8a-8d47-7c9e-9b5a-3c4f1e2d0a00"


@pytest.fixture
def emitted(monkeypatch):
    """The events coalesce_lineage emits, with the task's OpenLineage run faked."""
    from airflow.providers.openlineage.plugins import macros

    monkeypatch.setattr(macros, "lineage_job_namespace", lambda: "airflow-prod")
    monkeypatch.setattr(
        macros, "lineage_job_name", lambda ti: "contoso_coalesce.run_coalesce_customer_orders"
    )
    monkeypatch.setattr(macros, "lineage_run_id", lambda ti: PARENT_RUN_ID)
    monkeypatch.setattr(macros, "lineage_root_job_name", lambda ti: "contoso_coalesce", raising=False)
    monkeypatch.setattr(macros, "lineage_root_run_id", lambda ti: ROOT_RUN_ID, raising=False)
    monkeypatch.setattr(macros, "lineage_root_job_namespace", lambda ti: "airflow-prod", raising=False)
    events = []
    monkeypatch.setattr(lineage, "_emit", events.append)
    return events


def _json(event):
    return json.loads(Serde.to_json(event))


def test_read_run_graph_follows_coalesces_dependencies(hook):
    graph = read_run_graph(hook, "2", 7)
    assert graph.account == "MYORG-MYACCOUNT"
    assert [(n.table, n.inputs, n.rows, n.query_id) for n in graph.nodes] == [
        ("CONTOSO_DW.STAGING.STG_CUSTOMERS", ("CONTOSO_DW.RAW.CUSTOMERS",), 10000, "01b9-0001-insert"),
        ("CONTOSO_DW.STAGING.STG_ORDERS", ("CONTOSO_DW.RAW.ORDERS",), 99, "01b9-0002-insert"),
        (
            "CONTOSO_DW.MART.CUSTOMER_ORDERS",
            ("CONTOSO_DW.STAGING.STG_CUSTOMERS", "CONTOSO_DW.STAGING.STG_ORDERS"),
            99,
            "01b9-0003-insert",
        ),
    ]
    assert graph.inputs == ["CONTOSO_DW.RAW.CUSTOMERS", "CONTOSO_DW.RAW.ORDERS"]


def test_task_lineage_names_tables_like_the_snowflake_provider(hook, emitted):
    result = coalesce_lineage(hook, "2", 7, mode="task")
    assert [(d.namespace, d.name) for d in result.inputs] == [
        (NAMESPACE, "CONTOSO_DW.RAW.CUSTOMERS"),
        (NAMESPACE, "CONTOSO_DW.RAW.ORDERS"),
    ]
    assert [(d.namespace, d.name, d.outputFacets["outputStatistics"].rowCount) for d in result.outputs] == [
        (NAMESPACE, "CONTOSO_DW.STAGING.STG_CUSTOMERS", 10000),
        (NAMESPACE, "CONTOSO_DW.STAGING.STG_ORDERS", 99),
        (NAMESPACE, "CONTOSO_DW.MART.CUSTOMER_ORDERS", 99),
    ]
    assert emitted == []


def test_a_job_of_just_the_join_reads_the_stage_tables(make_hook, fake):
    fake.results = fake.results[-1:]
    result = coalesce_lineage(make_hook(), "2", 7, mode="task")
    assert [d.name for d in result.inputs] == [
        "CONTOSO_DW.STAGING.STG_CUSTOMERS",
        "CONTOSO_DW.STAGING.STG_ORDERS",
    ]
    assert [d.name for d in result.outputs] == ["CONTOSO_DW.MART.CUSTOMER_ORDERS"]


def test_nodes_that_didnt_complete_arent_outputs(make_hook, fake):
    fake.results[-1]["runState"] = "failed"
    result = coalesce_lineage(make_hook(), "2", 7, mode="task")
    assert "CONTOSO_DW.MART.CUSTOMER_ORDERS" not in [d.name for d in result.outputs]


def test_the_connections_account_is_the_fallback(make_hook, fake):
    del fake.run["userCredentials"]
    result = coalesce_lineage(make_hook(), "2", 7, mode="task", snowflake_account="Other-Account")
    assert {d.namespace for d in result.inputs} == {"snowflake://other-account"}


def test_no_account_means_no_lineage(make_hook, fake, emitted):
    del fake.run["userCredentials"]
    result = coalesce_lineage(make_hook(), "2", 7, task_instance="ti")
    assert (result.inputs, result.outputs, emitted) == ([], [], [])


def test_no_run_means_no_lineage(hook, fake):
    result = coalesce_lineage(hook, "2", None)
    assert (result.inputs, result.outputs, fake.requests) == ([], [], [])


def test_rejects_an_unknown_mode(hook):
    with pytest.raises(ValueError, match="mode"):
        coalesce_lineage(hook, "2", 7, mode="all")


def test_both_returns_task_lineage_and_emits_a_child_job_per_node(hook, emitted):
    result = coalesce_lineage(hook, "2", 7, task_instance="ti")
    assert len(result.outputs) == 3
    assert [(e.eventType.value, e.job.name) for e in emitted] == [
        ("START", "contoso_coalesce.run_coalesce_customer_orders.STAGING.STG_CUSTOMERS"),
        ("COMPLETE", "contoso_coalesce.run_coalesce_customer_orders.STAGING.STG_CUSTOMERS"),
        ("START", "contoso_coalesce.run_coalesce_customer_orders.STAGING.STG_ORDERS"),
        ("COMPLETE", "contoso_coalesce.run_coalesce_customer_orders.STAGING.STG_ORDERS"),
        ("START", "contoso_coalesce.run_coalesce_customer_orders.MART.CUSTOMER_ORDERS"),
        ("COMPLETE", "contoso_coalesce.run_coalesce_customer_orders.MART.CUSTOMER_ORDERS"),
    ]
    # A START and its COMPLETE share a run; each node has its own.
    assert len({e.run.runId for e in emitted}) == 3
    assert all(e.run.runId == emitted[i - i % 2].run.runId for i, e in enumerate(emitted))


def test_a_child_job_carries_its_nodes_lineage_sql_and_query(hook, emitted):
    coalesce_lineage(hook, "2", 7, task_instance="ti", mode="nodes")
    event = _json(emitted[-1])
    assert event["eventType"] == "COMPLETE"
    assert event["job"]["namespace"] == "airflow-prod"
    assert event["inputs"] == [
        {"namespace": NAMESPACE, "name": "CONTOSO_DW.STAGING.STG_CUSTOMERS", "facets": {}, "inputFacets": {}},
        {"namespace": NAMESPACE, "name": "CONTOSO_DW.STAGING.STG_ORDERS", "facets": {}, "inputFacets": {}},
    ]
    (output,) = event["outputs"]
    assert (output["namespace"], output["name"]) == (NAMESPACE, "CONTOSO_DW.MART.CUSTOMER_ORDERS")
    assert output["outputFacets"]["outputStatistics"]["rowCount"] == 99

    run = event["run"]["facets"]
    assert run["parent"]["run"]["runId"] == PARENT_RUN_ID
    parent_job = run["parent"]["job"]
    assert (parent_job["namespace"], parent_job["name"]) == (
        "airflow-prod",
        "contoso_coalesce.run_coalesce_customer_orders",
    )
    assert run["parent"]["root"]["run"]["runId"] == ROOT_RUN_ID
    assert run["parent"]["root"]["job"]["name"] == "contoso_coalesce"
    assert run["externalQuery"]["externalQueryId"] == "01b9-0003-insert"
    assert run["externalQuery"]["source"] == NAMESPACE

    job = event["job"]["facets"]
    assert job["sql"]["query"].startswith('INSERT INTO "CONTOSO_DW"."MART"."CUSTOMER_ORDERS"')
    assert (job["jobType"]["integration"], job["jobType"]["processingType"]) == ("COALESCE", "BATCH")


def test_a_nodes_sql_lists_all_its_statements(hook, emitted):
    coalesce_lineage(hook, "2", 7, task_instance="ti", mode="nodes")
    query = emitted[1].job.facets["sql"].query
    assert query.split(";\n") == [
        'TRUNCATE IF EXISTS "CONTOSO_DW"."STAGING"."STG_CUSTOMERS"',
        'INSERT INTO "CONTOSO_DW"."STAGING"."STG_CUSTOMERS" SELECT * FROM "CONTOSO_DW"."RAW"."CUSTOMERS"',
    ]


def test_nodes_mode_reports_nothing_on_the_task(hook, emitted):
    result = coalesce_lineage(hook, "2", 7, task_instance="ti", mode="nodes")
    assert (result.inputs, result.outputs) == ([], [])
    assert len(emitted) == 6


def test_a_failed_node_emits_fail_with_its_error(make_hook, fake, emitted):
    fake.results[-1]["runState"] = "failed"
    fake.results[-1]["queryResults"][0]["error"] = {
        "errorString": "SQL compilation error",
        "errorDetail": "bad",
    }
    fake.results[-1]["queryResults"][0].pop("rowsInserted")
    coalesce_lineage(make_hook(), "2", 7, task_instance="ti")
    end = _json(emitted[-1])
    assert end["eventType"] == "FAIL"
    assert end["run"]["facets"]["errorMessage"]["message"] == "SQL compilation error: bad"
    assert "outputStatistics" not in end["outputs"][0]["outputFacets"]


def test_nodes_that_never_ran_get_no_child_job(make_hook, fake, emitted):
    fake.results[-1]["runState"] = "skipped"
    coalesce_lineage(make_hook(), "2", 7, task_instance="ti")
    assert len(emitted) == 4


def test_without_a_task_instance_no_child_jobs(hook, emitted):
    assert len(coalesce_lineage(hook, "2", 7).outputs) == 3
    assert emitted == []


def test_an_emit_error_never_fails_the_lineage(hook, emitted, monkeypatch):
    def broken(event):
        raise RuntimeError("transport down")

    monkeypatch.setattr(lineage, "_emit", broken)
    assert len(coalesce_lineage(hook, "2", 7, task_instance="ti").outputs) == 3


def test_event_times_come_from_coalesce_when_it_reports_them(make_hook, fake, emitted):
    queries = fake.results[-1]["queryResults"]
    queries[0]["startTime"] = "2026-12-01T10:00:00.000Z"
    queries[0]["endTime"] = 1764583265000  # epoch ms
    coalesce_lineage(make_hook(), "2", 7, task_instance="ti", mode="nodes")
    assert emitted[-2].eventTime == "2026-12-01T10:00:00.000Z"
    assert emitted[-1].eventTime.startswith("2025-12-01T10:01:05")


def test_events_are_sent_through_the_providers_listener(monkeypatch):
    from airflow.providers.openlineage.plugins import listener as listener_module

    sent = []

    class Adapter:
        def emit(self, event):
            sent.append(event)

    monkeypatch.setattr(
        listener_module, "get_openlineage_listener", lambda: type("L", (), {"adapter": Adapter()})()
    )
    try:
        from airflow.providers.openlineage.api import core
    except ImportError:
        pass
    else:
        monkeypatch.setattr(core, "get_openlineage_listener", listener_module.get_openlineage_listener)
        monkeypatch.setattr(core.conf, "is_disabled", lambda: False)
    from airflow.providers.openlineage import conf

    monkeypatch.setattr(conf, "is_disabled", lambda: False)
    lineage._emit("event")
    assert sent == ["event"]
