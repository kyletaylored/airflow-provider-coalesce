from __future__ import annotations

import asyncio
import time

import httpx
import pytest

from airflow_provider_coalesce.triggers.coalesce import CoalesceRunTrigger


def _trigger(make_hook, monkeypatch, end_time=None):
    trigger = CoalesceRunTrigger(
        run_id=7, coalesce_conn_id="coalesce_default", end_time=end_time or time.time() + 60, poll_interval=0
    )
    hook = make_hook()
    monkeypatch.setattr(trigger, "_hook", lambda: hook)
    return trigger


def _events(trigger):
    async def collect():
        return [event async for event in trigger.run()]

    return [e.payload for e in asyncio.run(collect())]


def test_serialize_round_trips():
    trigger = CoalesceRunTrigger(run_id=7, coalesce_conn_id="c", end_time=123.0, poll_interval=5)
    path, kwargs = trigger.serialize()
    assert path == "airflow_provider_coalesce.triggers.coalesce.CoalesceRunTrigger"
    assert kwargs == {"run_id": 7, "coalesce_conn_id": "c", "end_time": 123.0, "poll_interval": 5}
    assert CoalesceRunTrigger(**kwargs).serialize() == (path, kwargs)


def test_fires_once_the_run_completes(make_hook, fake, monkeypatch):
    fake.queue(
        "GET",
        "/scheduler/runStatus",
        httpx.Response(200, json={"runStatus": "initializing"}),
        httpx.Response(200, json={"runStatus": "running"}),
    )
    (event,) = _events(_trigger(make_hook, monkeypatch))
    assert event == {
        "status": "completed",
        "run_id": 7,
        "run_link": "https://app.coalescesoftware.io/runs/7",
        "message": "Coalesce run 7 completed: https://app.coalescesoftware.io/runs/7",
    }
    assert len(fake.calls("GET", "/scheduler/runStatus")) == 3


@pytest.mark.parametrize("state", ["failed", "canceled"])
def test_fires_when_the_run_fails(make_hook, fake, monkeypatch, state):
    fake.queue("GET", "/scheduler/runStatus", httpx.Response(200, json={"runStatus": state, "runLink": "L"}))
    (event,) = _events(_trigger(make_hook, monkeypatch))
    assert (event["status"], event["message"]) == (state, f"Coalesce run 7 {state}: L")


def test_fires_timeout_after_end_time(make_hook, fake, monkeypatch):
    fake.queue(
        "GET", "/scheduler/runStatus", httpx.Response(200, json={"runStatus": "running", "runLink": "L"})
    )
    (event,) = _events(_trigger(make_hook, monkeypatch, end_time=time.time() - 1))
    assert event["status"] == "timeout"
    assert event["message"] == "Coalesce run 7 still running at timeout: L"


def test_fires_error_when_the_status_cant_be_read(make_hook, fake, monkeypatch):
    fake.queue(
        "GET",
        "/scheduler/runStatus",
        httpx.Response(401, json={"error": {"errorString": "Bad token", "errorDetail": "expired"}}),
    )
    (event,) = _events(_trigger(make_hook, monkeypatch))
    assert event["status"] == "error"
    assert "Bad token: expired" in event["message"]
