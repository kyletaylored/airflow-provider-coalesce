from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from airflow_provider_coalesce.hooks import coalesce as hook_module
from airflow_provider_coalesce.hooks.coalesce import (
    CoalesceApiError,
    CoalesceHook,
    CoalesceRunError,
    normalize_base_url,
)


def test_start_run_sends_the_job_and_returns_the_run_counter(hook, fake):
    creds = {"snowflakeAuthType": "KeyPair", "snowflakeUsername": "COALESCE_SVC"}
    assert hook.start_run(2, job_id=1, user_credentials=creds) == 7
    (request,) = fake.calls("POST", "/scheduler/startRun")
    assert str(request.url) == "https://app.coalescesoftware.io/scheduler/startRun"
    assert request.headers["Authorization"] == "Bearer tok"
    assert json.loads(request.content) == {
        "runDetails": {"environmentID": "2", "jobID": "1", "parallelism": 16},
        "userCredentials": creds,
    }


def test_start_run_sends_selectors_and_parameters(hook, fake):
    hook.start_run(
        "2",
        include_nodes_selector="+{ location: MART name: CUSTOMER_ORDERS }",
        exclude_nodes_selector="{ location: RAW }",
        parallelism=4,
        parameters={"run_date": "2026-12-01"},
    )
    body = json.loads(fake.calls("POST", "/scheduler/startRun")[0].content)
    assert body == {
        "runDetails": {
            "environmentID": "2",
            "parallelism": 4,
            "includeNodesSelector": "+{ location: MART name: CUSTOMER_ORDERS }",
            "excludeNodesSelector": "{ location: RAW }",
            "parameters": {"run_date": "2026-12-01"},
        }
    }


def test_run_status_asks_by_run_counter(hook, fake):
    assert hook.run_status(7)["runStatus"] == "completed"
    assert fake.calls("GET", "/scheduler/runStatus")[0].url.params["runCounter"] == "7"


def test_get_run_and_results(hook):
    assert hook.get_run(7)["userCredentials"]["snowflakeAccount"] == "MYORG-MYACCOUNT"
    assert [r["nodeID"] for r in hook.run_results(7)][-1] == "mart-customer-orders"


def test_list_nodes_reads_every_page_with_details(hook, fake):
    nodes = hook.list_nodes(2)
    assert [n["id"] for n in nodes] == [n["id"] for n in fake.nodes]
    pages = fake.calls("GET", "/api/v1/environments/2/nodes")
    assert len(pages) == 3
    assert all(p.url.params["detail"] == "true" for p in pages)
    assert [p.url.params.get("startingFrom") for p in pages] == [None, "src-orders", "stg-orders"]


def test_get_environment_and_job(hook, fake):
    assert hook.get_environment("2")["name"] == "Production"
    assert hook.get_job("2", "1")["name"] == "Customer orders"
    assert [r.url.path for r in fake.requests] == ["/api/v1/environments/2", "/api/v1/environments/2/jobs/1"]


def test_api_errors_carry_coalesces_message(hook, fake):
    fake.queue(
        "POST",
        "/scheduler/startRun",
        httpx.Response(401, json={"error": {"errorString": "Bad token", "errorDetail": "expired"}}),
    )
    with pytest.raises(CoalesceApiError, match="401 on POST /scheduler/startRun: Bad token: expired") as err:
        hook.start_run(2, job_id=1)
    assert (err.value.status_code, err.value.error_string, err.value.error_detail) == (
        401,
        "Bad token",
        "expired",
    )


def test_api_errors_without_json_keep_the_body(hook, fake):
    fake.queue("GET", "/api/v1/runs/7", httpx.Response(403, text="Forbidden"))
    with pytest.raises(CoalesceApiError, match="403 on GET /api/v1/runs/7: Forbidden"):
        hook.get_run(7)


def test_reads_are_retried_on_5xx_and_429(hook, fake):
    fake.queue("GET", "/scheduler/runStatus", httpx.Response(503), httpx.Response(429))
    assert hook.run_status(7)["runStatus"] == "completed"
    assert len(fake.calls("GET", "/scheduler/runStatus")) == 3


def test_reads_give_up_after_the_retries(make_hook, fake):
    hook = make_hook(retries=1)
    fake.queue("GET", "/scheduler/runStatus", httpx.Response(502), httpx.Response(502))
    with pytest.raises(CoalesceApiError, match="502"):
        hook.run_status(7)


def test_start_run_is_never_retried(hook, fake):
    fake.queue("POST", "/scheduler/startRun", httpx.Response(503))
    with pytest.raises(CoalesceApiError, match="503"):
        hook.start_run(2, job_id=1)
    assert len(fake.calls("POST", "/scheduler/startRun")) == 1


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("app.coalescesoftware.io", "https://app.coalescesoftware.io"),
        ("https://app.eu.coalescesoftware.io/", "https://app.eu.coalescesoftware.io"),
        (" http://localhost:8080 ", "http://localhost:8080"),
    ],
)
def test_base_url_is_normalized(host, expected):
    assert normalize_base_url(host) == expected


def test_an_empty_host_means_the_default_region(make_hook, coalesce_conn):
    coalesce_conn.host = None
    assert make_hook().base_url == "https://app.coalescesoftware.io"


def test_a_connection_without_a_token_fails_clearly(make_hook, coalesce_conn):
    coalesce_conn.password = None
    with pytest.raises(Exception, match="No Coalesce API token"):
        make_hook().run_status(7)


def test_base_url_and_token_override_the_connection(fake, monkeypatch):
    def no_connection(*args, **kwargs):
        raise AssertionError("read a connection")

    monkeypatch.setattr(CoalesceHook, "get_connection", classmethod(no_connection))
    hook = CoalesceHook(base_url="https://app.coalescesoftware.io", token="override")
    hook._transport = httpx.MockTransport(fake.handler)
    hook.run_status(7)
    assert fake.requests[0].headers["Authorization"] == "Bearer override"


def _wait(hook, monkeypatch, timeout=60):
    clock = iter(range(0, 10_000, 15))
    monkeypatch.setattr(hook_module.time, "monotonic", lambda: next(clock))
    return hook.wait_for_run(7, poll_interval=15, timeout=timeout)


def test_wait_polls_until_the_run_completes(hook, fake, monkeypatch):
    fake.queue(
        "GET",
        "/scheduler/runStatus",
        httpx.Response(200, json={"runStatus": "waitingToRun"}),
        httpx.Response(200, json={"runStatus": "running"}),
    )
    assert _wait(hook, monkeypatch)["runStatus"] == "completed"
    assert len(fake.calls("GET", "/scheduler/runStatus")) == 3


@pytest.mark.parametrize("state", ["failed", "canceled"])
def test_a_run_that_doesnt_complete_raises_with_its_link(hook, fake, monkeypatch, state):
    fake.queue(
        "GET",
        "/scheduler/runStatus",
        httpx.Response(200, json={"runStatus": state, "runLink": "https://app.coalescesoftware.io/runs/7"}),
    )
    with pytest.raises(CoalesceRunError, match=f"run 7 {state}: https://app.coalescesoftware.io/runs/7"):
        _wait(hook, monkeypatch)


def test_a_run_that_outlasts_the_timeout_raises(hook, fake, monkeypatch):
    fake.queue("GET", "/scheduler/runStatus", *[httpx.Response(200, json={"runStatus": "running"})] * 10)
    with pytest.raises(CoalesceRunError, match="still running after 30s"):
        _wait(hook, monkeypatch, timeout=30)


def test_async_run_status(hook, fake):
    fake.queue("GET", "/scheduler/runStatus", httpx.Response(200, json={"runStatus": "running"}))
    assert asyncio.run(hook.arun_status(7)) == {"runStatus": "running"}
    assert fake.requests[0].headers["Authorization"] == "Bearer tok"


def test_async_errors_carry_coalesces_message(hook, fake):
    fake.queue(
        "GET",
        "/scheduler/runStatus",
        httpx.Response(404, json={"error": {"errorString": "Run not found", "errorDetail": "7"}}),
    )
    with pytest.raises(CoalesceApiError, match="Run not found: 7"):
        asyncio.run(hook.arun_status(7))


def test_test_connection(hook, fake):
    assert hook.test_connection() == (True, "Connected to https://app.coalescesoftware.io")
    fake.queue(
        "GET", "/api/v1/environments", httpx.Response(401, json={"error": {"errorString": "Bad token"}})
    )
    ok, message = hook.test_connection()
    assert not ok and "Bad token" in message


def test_connection_form():
    behaviour = CoalesceHook.get_ui_field_behaviour()
    assert behaviour["relabeling"] == {"host": "Coalesce base URL", "password": "Coalesce API token"}
    assert "login" in behaviour["hidden_fields"]
