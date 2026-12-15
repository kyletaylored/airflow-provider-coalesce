"""A fake Coalesce API for the tests, answering from fixtures shaped like real responses."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from airflow_provider_coalesce.hooks import coalesce as hook_module
from airflow_provider_coalesce.hooks.coalesce import CoalesceHook

FIXTURES = Path(__file__).parent / "fixtures"
BASE_URL = "https://app.coalescesoftware.io"
PEM = "-----BEGIN PRIVATE KEY-----\nMIIabc\n-----END PRIVATE KEY-----\n"


def load(name: str):
    return json.loads((FIXTURES / name).read_text())


class FakeCoalesce:
    """Routes requests by method and path. ``responses`` overrides a route with a queue of responses."""

    def __init__(self, nodes=None, results=None, run=None, page_size=2):
        self.nodes = load("nodes.json") if nodes is None else nodes
        self.results = load("run_results.json")["data"] if results is None else results
        self.run = load("run.json") if run is None else run
        self.page_size = page_size
        self.requests: list[httpx.Request] = []
        self.queued: dict[tuple[str, str], list[httpx.Response]] = {}

    def queue(self, method: str, path: str, *responses: httpx.Response) -> None:
        self.queued.setdefault((method, path), []).extend(responses)

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        key = (request.method, request.url.path)
        if self.queued.get(key):
            return self.queued[key].pop(0)
        path = request.url.path
        if key == ("POST", "/scheduler/startRun"):
            return httpx.Response(200, json={"runCounter": 7})
        if key == ("GET", "/scheduler/runStatus"):
            return httpx.Response(
                200, json={"runStatus": "completed", "runType": "deploy", "runLink": f"{BASE_URL}/runs/7"}
            )
        if path == "/api/v1/runs/7":
            return httpx.Response(200, json=self.run)
        if path == "/api/v1/runs/7/results":
            return httpx.Response(200, json={"data": self.results})
        if path == "/api/v1/environments/2/nodes":
            ids = [n["id"] for n in self.nodes]
            after = request.url.params.get("startingFrom")
            start = ids.index(after) + 1 if after else 0
            page = self.nodes[start : start + self.page_size]
            more = start + self.page_size < len(self.nodes)
            return httpx.Response(200, json={"data": page, "next": page[-1]["id"] if more else None})
        if path == "/api/v1/environments":
            return httpx.Response(200, json={"data": [{"id": "2"}]})
        if path == "/api/v1/environments/2":
            return httpx.Response(200, json={"id": "2", "name": "Production", "project": "1"})
        if path == "/api/v1/environments/2/jobs/1":
            return httpx.Response(200, json={"id": "1", "name": "Customer orders", "includeSelector": ""})
        return httpx.Response(404, json={"error": {"errorString": "Not found", "errorDetail": path}})

    def calls(self, method: str | None = None, path: str | None = None) -> list[httpx.Request]:
        return [
            r
            for r in self.requests
            if (method is None or r.method == method) and (path is None or r.url.path == path)
        ]


@pytest.fixture
def fake() -> FakeCoalesce:
    return FakeCoalesce()


@pytest.fixture
def coalesce_conn(monkeypatch):
    """The ``coalesce_default`` connection: base URL and token."""
    conn = SimpleNamespace(conn_id="coalesce_default", host="app.coalescesoftware.io", password="tok")
    monkeypatch.setattr(CoalesceHook, "get_connection", classmethod(lambda cls, conn_id: conn))
    return conn


@pytest.fixture
def make_hook(fake, coalesce_conn, monkeypatch):
    """A CoalesceHook wired to the fake API, with retries that don't sleep."""
    monkeypatch.setattr(hook_module.time, "sleep", lambda _: None)

    def make(**kwargs) -> CoalesceHook:
        hook = CoalesceHook(**kwargs)
        hook._transport = httpx.MockTransport(fake.handler)
        hook._async_transport = httpx.MockTransport(fake.handler)
        return hook

    return make


@pytest.fixture
def hook(make_hook) -> CoalesceHook:
    return make_hook()


@pytest.fixture
def snowflake_conn():
    extra = {
        "account": "myorg-myaccount",
        "warehouse": "COALESCE_WH",
        "database": "CONTOSO_DW",
        "role": "COALESCE_ROLE",
        "private_key_content": base64.b64encode(PEM.encode()).decode(),
    }
    return SimpleNamespace(
        conn_id="contoso_snowflake", login="COALESCE_SVC", password=None, extra_dejson=extra
    )
