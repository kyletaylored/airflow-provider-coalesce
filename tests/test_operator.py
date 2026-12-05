from __future__ import annotations

import json

import httpx
import pytest

try:  # Airflow 3
    from airflow.sdk.exceptions import TaskDeferred
except ImportError:  # Airflow 2.x
    from airflow.exceptions import TaskDeferred
from conftest import PEM

from airflow_provider_coalesce.hooks.coalesce import CoalesceHook, CoalesceRunError
from airflow_provider_coalesce.operators import coalesce as operator_module
from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator
from airflow_provider_coalesce.triggers.coalesce import CoalesceRunTrigger


@pytest.fixture
def connections(coalesce_conn, snowflake_conn, monkeypatch):
    conns = {"coalesce_default": coalesce_conn, "contoso_snowflake": snowflake_conn}
    monkeypatch.setattr(CoalesceHook, "get_connection", classmethod(lambda cls, conn_id: conns[conn_id]))
    return conns


def _operator(make_hook, monkeypatch, **kwargs):
    kwargs = {"task_id": "run_coalesce", "environment_id": "2", "job_id": "1", **kwargs}
    operator = CoalesceRunOperator(**kwargs)
    hook = make_hook()
    monkeypatch.setattr(CoalesceRunOperator, "hook", hook)
    monkeypatch.setattr(CoalesceHook, "wait_for_run", _no_wait(CoalesceHook.wait_for_run))
    return operator


def _no_wait(wait_for_run):
    def wait(self, run_id, poll_interval=30, timeout=3600):
        return wait_for_run(self, run_id, poll_interval=0, timeout=timeout)

    return wait


def test_starts_the_job_with_snowflake_credentials_and_waits(make_hook, fake, connections, monkeypatch):
    operator = _operator(make_hook, monkeypatch, snowflake_conn_id="contoso_snowflake")
    assert operator.execute({}) == 7
    assert operator.run_id == 7
    body = json.loads(fake.calls("POST", "/scheduler/startRun")[0].content)
    assert body["runDetails"] == {"environmentID": "2", "jobID": "1", "parallelism": 16}
    assert body["userCredentials"]["snowflakeKeyPairKey"] == PEM
    assert fake.calls("GET", "/scheduler/runStatus")


def test_without_a_snowflake_connection_no_credentials_are_sent(make_hook, fake, connections, monkeypatch):
    _operator(make_hook, monkeypatch).execute({})
    assert "userCredentials" not in json.loads(fake.calls("POST", "/scheduler/startRun")[0].content)


def test_a_failed_run_fails_the_task_with_its_link(make_hook, fake, connections, monkeypatch):
    fake.queue(
        "GET", "/scheduler/runStatus", httpx.Response(200, json={"runStatus": "failed", "runLink": "L"})
    )
    with pytest.raises(CoalesceRunError, match="run 7 failed: L"):
        _operator(make_hook, monkeypatch).execute({})


def test_without_waiting_it_returns_once_started(make_hook, fake, connections, monkeypatch):
    operator = _operator(make_hook, monkeypatch, wait_for_completion=False)
    assert operator.execute({}) == 7
    assert not fake.calls("GET", "/scheduler/runStatus")


def test_deferrable_defers_to_the_trigger(make_hook, fake, connections, monkeypatch):
    operator = _operator(make_hook, monkeypatch, deferrable=True, poll_interval=10, run_timeout=600)
    with pytest.raises(TaskDeferred) as deferred:
        operator.execute({})
    trigger = deferred.value.trigger
    assert isinstance(trigger, CoalesceRunTrigger)
    assert (trigger.run_id, trigger.coalesce_conn_id, trigger.poll_interval) == (7, "coalesce_default", 10)
    assert deferred.value.method_name == "execute_complete"
    assert not fake.calls("GET", "/scheduler/runStatus")


def test_execute_complete_returns_the_run_id():
    operator = CoalesceRunOperator(task_id="t", environment_id="2", job_id="1")
    event = {"status": "completed", "run_id": 7, "run_link": "L", "message": "m"}
    assert operator.execute_complete({}, event) == 7
    assert operator.run_id == 7


@pytest.mark.parametrize("status", ["failed", "canceled", "timeout", "error"])
def test_execute_complete_fails_unless_completed(status):
    operator = CoalesceRunOperator(task_id="t", environment_id="2", job_id="1")
    event = {"status": status, "run_id": 7, "run_link": "L", "message": f"Coalesce run 7 {status}: L"}
    with pytest.raises(CoalesceRunError, match=f"Coalesce run 7 {status}: L"):
        operator.execute_complete({}, event)
    # Kept for the on-failure lineage.
    assert operator.run_id == 7


def test_rejects_an_unknown_openlineage_mode():
    with pytest.raises(ValueError, match="openlineage_mode"):
        CoalesceRunOperator(task_id="t", environment_id="2", openlineage_mode="all")


def test_template_fields():
    assert set(CoalesceRunOperator.template_fields) >= {"environment_id", "job_id", "parameters"}


@pytest.mark.parametrize(
    "method", ["get_openlineage_facets_on_complete", "get_openlineage_facets_on_failure"]
)
def test_lineage_hooks_pass_the_run_to_coalesce_lineage(connections, monkeypatch, method):
    seen = {}

    def fake_lineage(hook, environment_id, run_id, **kwargs):
        seen.update(environment_id=environment_id, run_id=run_id, **kwargs)
        return "lineage"

    monkeypatch.setattr(operator_module, "coalesce_lineage", fake_lineage)
    operator = CoalesceRunOperator(
        task_id="t",
        environment_id="2",
        job_id="1",
        snowflake_conn_id="contoso_snowflake",
        openlineage_mode="nodes",
    )
    operator.run_id = 7
    assert getattr(operator, method)("ti") == "lineage"
    assert seen == {
        "environment_id": "2",
        "run_id": 7,
        "task_instance": "ti",
        "mode": "nodes",
        "snowflake_account": "myorg-myaccount",
    }


def test_no_lineage_without_waiting(connections, monkeypatch):
    seen = {}
    monkeypatch.setattr(
        operator_module, "coalesce_lineage", lambda hook, env, run_id, **kw: seen.update(run=run_id)
    )
    operator = CoalesceRunOperator(task_id="t", environment_id="2", job_id="1", wait_for_completion=False)
    operator.run_id = 7
    operator.get_openlineage_facets_on_complete("ti")
    assert seen == {"run": None}
