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


def _json_facet(facet):
    return json.loads(Serde.to_json(facet))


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


def test_a_child_job_says_airflow_runs_it_like_the_tasks_events(hook, emitted):
    import airflow
    from airflow.providers.openlineage.utils.utils import get_processing_engine_facet

    coalesce_lineage(hook, "2", 7, task_instance="ti", mode="nodes")
    expected = _json_facet(get_processing_engine_facet()["processing_engine"])
    assert (expected["name"], expected["version"]) == ("Airflow", airflow.__version__)
    for event in emitted:
        facet = _json(event)["run"]["facets"]["processing_engine"]
        assert facet == expected, event.eventType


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
    except ImportError:  # providers before the public api module
        core = None
    if core is not None:
        monkeypatch.setattr(core, "get_openlineage_listener", listener_module.get_openlineage_listener)
        monkeypatch.setattr(core.conf, "is_disabled", lambda: False)
    from airflow.providers.openlineage import conf

    monkeypatch.setattr(conf, "is_disabled", lambda: False)
    lineage._emit("event")
    assert sent == ["event"]


# --- When the operator reads its lineage ---------------------------------------------------------------


class _TI:
    """The parts of ``context["ti"]`` the operator reads; the OpenLineage macros are faked by ``emitted``."""

    dag_id = "contoso_coalesce"
    task_id = "run_coalesce_customer_orders"


def _lineage_calls(fake):
    return [r for r in fake.requests if r.url.path.startswith("/api/v1/")]


@pytest.fixture
def make_operator(make_hook, coalesce_conn, snowflake_conn, monkeypatch):
    """A CoalesceRunOperator on the fake API, with OpenLineage active unless a test says otherwise."""
    from airflow_provider_coalesce.hooks.coalesce import CoalesceHook
    from airflow_provider_coalesce.operators import coalesce as operator_module
    from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

    monkeypatch.setattr(CoalesceRunOperator, "hook", make_hook())
    conns = {"coalesce_default": coalesce_conn, "contoso_snowflake": snowflake_conn}
    monkeypatch.setattr(CoalesceHook, "get_connection", classmethod(lambda cls, conn_id: conns[conn_id]))
    monkeypatch.setattr(operator_module, "openlineage_active", lambda operator, dag_id, task_id: True)

    def make(**kwargs):
        kwargs = {"task_id": _TI.task_id, "environment_id": "2", "job_id": "1", "poll_interval": 0, **kwargs}
        return CoalesceRunOperator(snowflake_conn_id="contoso_snowflake", **kwargs)

    return make


def _assert_task_lineage(result):
    assert [d.name for d in result.inputs] == ["CONTOSO_DW.RAW.CUSTOMERS", "CONTOSO_DW.RAW.ORDERS"]
    assert {d.name for d in result.outputs} == {
        "CONTOSO_DW.STAGING.STG_CUSTOMERS",
        "CONTOSO_DW.STAGING.STG_ORDERS",
        "CONTOSO_DW.MART.CUSTOMER_ORDERS",
    }
    assert {d.namespace for d in result.inputs + result.outputs} == {NAMESPACE}


def test_the_lineage_is_read_when_the_run_ends_so_the_listener_has_no_api_calls_to_make(
    make_operator, fake, emitted
):
    """The task's COMPLETE shouldn't wait on Coalesce's API, or it can land after its DAG run's."""
    operator = make_operator()
    operator.execute({"ti": _TI()})
    assert _lineage_calls(fake)
    assert len(emitted) == 6  # the child jobs went out with the task, before its COMPLETE
    before = len(fake.requests)
    _assert_task_lineage(operator.get_openlineage_facets_on_complete("ti"))
    assert len(fake.requests) == before
    assert len(emitted) == 6


def test_a_deferred_task_reads_its_lineage_when_it_resumes(make_operator, fake, emitted):
    """Airflow resumes a deferred task on a new operator; it reads the lineage in execute_complete."""
    try:  # Airflow 3
        from airflow.sdk.exceptions import TaskDeferred
    except ImportError:  # Airflow 2.x
        from airflow.exceptions import TaskDeferred

    with pytest.raises(TaskDeferred) as deferred:
        make_operator(deferrable=True).execute({"ti": _TI()})
    assert not _lineage_calls(fake)
    resumed = make_operator(deferrable=True)
    event = {"status": "completed", "run_id": deferred.value.trigger.run_id, "run_link": "L", "message": "m"}
    resumed.execute_complete({"ti": _TI()}, event)
    assert len(emitted) == 6
    before = len(fake.requests)
    _assert_task_lineage(resumed.get_openlineage_facets_on_complete("ti"))
    assert len(fake.requests) == before


def test_a_failed_run_reads_its_lineage_before_failing_the_task(make_operator, fake, emitted):
    import httpx

    from airflow_provider_coalesce.hooks.coalesce import CoalesceRunError

    fake.queue(
        "GET", "/scheduler/runStatus", httpx.Response(200, json={"runStatus": "failed", "runLink": "L"})
    )
    operator = make_operator()
    with pytest.raises(CoalesceRunError):
        operator.execute({"ti": _TI()})
    assert _lineage_calls(fake)
    before = len(fake.requests)
    operator.get_openlineage_facets_on_failure("ti")
    assert len(fake.requests) == before


def test_a_resumed_task_whose_run_failed_reads_its_lineage_too(make_operator, fake, emitted):
    from airflow_provider_coalesce.hooks.coalesce import CoalesceRunError

    operator = make_operator(deferrable=True)
    with pytest.raises(CoalesceRunError):
        operator.execute_complete({"ti": _TI()}, {"status": "failed", "run_id": 7, "message": "run 7 failed"})
    assert _lineage_calls(fake)


def test_without_openlineage_the_task_makes_no_lineage_calls(make_operator, fake, emitted, monkeypatch):
    """If the listener won't report the task, the run's lineage isn't read; the hooks still work if called."""
    from airflow_provider_coalesce.operators import coalesce as operator_module

    monkeypatch.setattr(operator_module, "openlineage_active", lambda operator, dag_id, task_id: False)
    operator = make_operator()
    operator.execute({"ti": _TI()})
    assert not _lineage_calls(fake)
    assert not emitted
    _assert_task_lineage(operator.get_openlineage_facets_on_complete("ti"))
    assert len(emitted) == 6


def test_reading_the_lineage_never_fails_the_task(make_operator, fake, emitted, monkeypatch):
    operator = make_operator()

    def broken(task_instance):
        raise RuntimeError("Coalesce is down")

    monkeypatch.setattr(operator, "_lineage", broken)
    assert operator.execute({"ti": _TI()}) == 7
    assert operator._openlineage is None


# --- openlineage_active --------------------------------------------------------------------------------


@pytest.fixture
def ol_conf(monkeypatch):
    from airflow.providers.openlineage import conf

    monkeypatch.setattr(conf, "is_disabled", lambda: False)
    return conf


def _operator():
    from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

    return CoalesceRunOperator(task_id="run_coalesce", environment_id="2", job_id="1")


def test_openlineage_is_active_when_the_provider_is_configured(ol_conf):
    assert lineage.openlineage_active(_operator(), "contoso_coalesce", "run_coalesce") is True


def test_openlineage_is_inactive_when_the_provider_is_disabled(ol_conf, monkeypatch):
    monkeypatch.setattr(ol_conf, "is_disabled", lambda: True)
    assert lineage.openlineage_active(_operator(), "contoso_coalesce", "run_coalesce") is False


def test_openlineage_is_inactive_for_a_disabled_operator(ol_conf, monkeypatch):
    path = "airflow_provider_coalesce.operators.coalesce.CoalesceRunOperator"
    monkeypatch.setattr(ol_conf, "disabled_operators", lambda: {path})
    assert lineage.openlineage_active(_operator(), "contoso_coalesce", "run_coalesce") is False


def test_openlineage_active_says_false_when_it_cant_tell(ol_conf, monkeypatch):
    def broken():
        raise RuntimeError("bad config")

    monkeypatch.setattr(ol_conf, "is_disabled", broken)
    assert lineage.openlineage_active(_operator(), "contoso_coalesce", "run_coalesce") is False
