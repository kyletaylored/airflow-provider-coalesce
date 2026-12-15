"""CoalesceHook: Coalesce's scheduler and REST API, with a ``coalesce`` connection type."""

from __future__ import annotations

import asyncio
import time
from functools import cached_property
from typing import TYPE_CHECKING, Any

import httpx

try:  # Airflow 3.1+
    from airflow.sdk import BaseHook
except ImportError:  # pragma: no cover - Airflow 2.x and 3.0
    from airflow.hooks.base import BaseHook

from airflow.exceptions import AirflowException

if TYPE_CHECKING:
    try:  # Airflow 3
        from airflow.sdk import Connection
    except ImportError:  # Airflow 2.x
        from airflow.models.connection import Connection

DEFAULT_BASE_URL = "https://app.coalescesoftware.io"

# runStatus values that end a run. The others are initializing, rendering,
# waitingToRun and running.
TERMINAL_STATES = frozenset({"completed", "failed", "canceled"})

# Retried on GETs only: retrying startRun could start the job twice.
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})


class CoalesceApiError(AirflowException):
    """Coalesce's API answered with an error. Carries Coalesce's own ``errorString`` and ``errorDetail``."""

    def __init__(
        self,
        status_code: int,
        method: str,
        path: str,
        error_string: str | None = None,
        error_detail: Any = None,
    ) -> None:
        self.status_code = status_code
        self.error_string = error_string
        self.error_detail = error_detail
        detail = ": ".join(str(part) for part in (error_string, error_detail) if part)
        super().__init__(f"Coalesce API {status_code} on {method} {path}" + (f": {detail}" if detail else ""))


class CoalesceRunError(AirflowException):
    """A Coalesce run ended failed or canceled, or didn't end in time."""


class CoalesceHook(BaseHook):
    """Talk to Coalesce's API with a ``coalesce`` connection.

    The connection's host is the base URL of your Coalesce region (``https://app.coalescesoftware.io`` when
    it's empty), and its password is a Coalesce API token (Deploy → Generate Access Token).

    ``base_url`` and ``token`` override the connection, for operators that keep the token elsewhere, such
    as in an Airflow Variable. With both set, no connection is read.

    :param coalesce_conn_id: The Airflow connection to use.
    :param base_url: The Coalesce base URL, instead of the connection's host.
    :param token: The Coalesce API token, instead of the connection's password.
    :param timeout: Seconds to wait for each API call.
    :param retries: How many times to retry a read (GET) that failed with a network error, 429 or 5xx.
    """

    conn_name_attr = "coalesce_conn_id"
    default_conn_name = "coalesce_default"
    conn_type = "coalesce"
    hook_name = "Coalesce"

    def __init__(
        self,
        coalesce_conn_id: str = default_conn_name,
        *,
        base_url: str | None = None,
        token: str | None = None,
        timeout: float = 30,
        retries: int = 3,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.coalesce_conn_id = coalesce_conn_id
        self._base_url_override = base_url
        self._token_override = token
        self.timeout = timeout
        self.retries = retries
        # Tests swap these for httpx.MockTransport.
        self._transport: httpx.BaseTransport | None = None
        self._async_transport: httpx.AsyncBaseTransport | None = None

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        return {
            "hidden_fields": ["schema", "port", "login", "extra"],
            "relabeling": {"host": "Coalesce base URL", "password": "Coalesce API token"},
            "placeholders": {"host": DEFAULT_BASE_URL},
        }

    # --- Connection -------------------------------------------------------------------------------------

    def _credentials_from(self, conn: Connection | None) -> tuple[str, str]:
        base_url = self._base_url_override or (conn.host if conn else None) or DEFAULT_BASE_URL
        token = self._token_override or (conn.password if conn else None)
        if not token:
            raise AirflowException(
                f"No Coalesce API token: set the password of connection {self.coalesce_conn_id!r}."
            )
        return normalize_base_url(base_url), token

    @cached_property
    def _credentials(self) -> tuple[str, str]:
        conn = None
        if not (self._base_url_override and self._token_override):
            conn = self.get_connection(self.coalesce_conn_id)
        return self._credentials_from(conn)

    async def _acredentials(self) -> tuple[str, str]:
        if "_credentials" in self.__dict__:
            return self._credentials
        conn = None
        if not (self._base_url_override and self._token_override):
            from asgiref.sync import sync_to_async

            conn = await sync_to_async(self.get_connection)(self.coalesce_conn_id)
        self.__dict__["_credentials"] = self._credentials_from(conn)
        return self._credentials

    @property
    def base_url(self) -> str:
        return self._credentials[0]

    def _headers(self, token: str) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def get_conn(self) -> httpx.Client:
        """An ``httpx.Client`` for the Coalesce API, authenticated with the token."""
        base_url, token = self._credentials
        return httpx.Client(
            base_url=base_url, headers=self._headers(token), timeout=self.timeout, transport=self._transport
        )

    # --- Requests ---------------------------------------------------------------------------------------

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        attempts = 1 + (self.retries if method == "GET" else 0)
        with self.get_conn() as client:
            for attempt in range(attempts):
                last = attempt == attempts - 1
                try:
                    response = client.request(method, path, **kwargs)
                except httpx.TransportError:
                    if last:
                        raise
                else:
                    if response.status_code not in RETRY_STATUSES or last:
                        return _parse(response, method, path)
                self.log.info(
                    "Coalesce API %s %s failed; retrying (%s/%s)", method, path, attempt + 1, attempts - 1
                )
                time.sleep(_backoff(attempt))
        raise AssertionError("unreachable")  # pragma: no cover

    async def _arequest(self, method: str, path: str, **kwargs: Any) -> Any:
        base_url, token = await self._acredentials()
        attempts = 1 + (self.retries if method == "GET" else 0)
        async with httpx.AsyncClient(
            base_url=base_url,
            headers=self._headers(token),
            timeout=self.timeout,
            transport=self._async_transport,
        ) as client:
            for attempt in range(attempts):
                last = attempt == attempts - 1
                try:
                    response = await client.request(method, path, **kwargs)
                except httpx.TransportError:
                    if last:
                        raise
                else:
                    if response.status_code not in RETRY_STATUSES or last:
                        return _parse(response, method, path)
                await asyncio.sleep(_backoff(attempt))
        raise AssertionError("unreachable")  # pragma: no cover

    # --- API --------------------------------------------------------------------------------------------

    def start_run(
        self,
        environment_id: str | int,
        *,
        job_id: str | int | None = None,
        include_nodes_selector: str | None = None,
        exclude_nodes_selector: str | None = None,
        parallelism: int = 16,
        parameters: dict[str, Any] | None = None,
        user_credentials: dict[str, Any] | None = None,
    ) -> int:
        """Start a run (``POST /scheduler/startRun``) and return its run ID (Coalesce's ``runCounter``).

        :param environment_id: The environment to run in.
        :param job_id: The job to run. Without it, the selectors pick the nodes (or the whole environment).
        :param include_nodes_selector: A Coalesce node selector, e.g. ``+{ location: MART name: ORDERS }``.
        :param exclude_nodes_selector: Nodes to leave out, in the same syntax.
        :param parallelism: How many nodes Coalesce runs at once.
        :param parameters: Run parameters, passed to the run as ``runDetails.parameters``.
        :param user_credentials: Snowflake credentials for the run (see ``snowflake_user_credentials``).
        """
        run_details: dict[str, Any] = {"environmentID": str(environment_id), "parallelism": parallelism}
        if job_id not in (None, ""):
            run_details["jobID"] = str(job_id)
        if include_nodes_selector:
            run_details["includeNodesSelector"] = include_nodes_selector
        if exclude_nodes_selector:
            run_details["excludeNodesSelector"] = exclude_nodes_selector
        if parameters:
            run_details["parameters"] = parameters
        body: dict[str, Any] = {"runDetails": run_details}
        if user_credentials:
            body["userCredentials"] = user_credentials
        return self._request("POST", "/scheduler/startRun", json=body)["runCounter"]

    def run_status(self, run_id: str | int) -> dict[str, Any]:
        """``GET /scheduler/runStatus``: the run's ``runStatus``, ``runType`` and ``runLink``."""
        return self._request("GET", "/scheduler/runStatus", params={"runCounter": run_id})

    async def arun_status(self, run_id: str | int) -> dict[str, Any]:
        """``run_status``, without blocking the event loop (for the triggerer)."""
        return await self._arequest("GET", "/scheduler/runStatus", params={"runCounter": run_id})

    def get_run(self, run_id: str | int) -> dict[str, Any]:
        """``GET /api/v1/runs/{runID}``: the run, including ``userCredentials.snowflakeAccount``."""
        return self._request("GET", f"/api/v1/runs/{run_id}")

    def run_results(self, run_id: str | int) -> list[dict[str, Any]]:
        """``GET /api/v1/runs/{runID}/results``: every node in the run, with its ``runState`` and queries."""
        return self._request("GET", f"/api/v1/runs/{run_id}/results").get("data", [])

    def list_nodes(self, environment_id: str | int, *, detail: bool = True, limit: int = 100) -> list[dict]:
        """Every node deployed to the environment (``GET /api/v1/environments/{envID}/nodes``), all pages."""
        nodes: list[dict] = []
        starting_from = None
        while True:
            params: dict[str, Any] = {"detail": str(detail).lower(), "limit": limit}
            if starting_from:
                params["startingFrom"] = starting_from
            page = self._request("GET", f"/api/v1/environments/{environment_id}/nodes", params=params)
            nodes.extend(page.get("data", []))
            starting_from = page.get("next")
            if not starting_from:
                return nodes

    def get_environment(self, environment_id: str | int) -> dict[str, Any]:
        """``GET /api/v1/environments/{environmentID}``: the environment's ``name``, ``project`` and so on."""
        return self._request("GET", f"/api/v1/environments/{environment_id}")

    def get_job(self, environment_id: str | int, job_id: str | int) -> dict[str, Any]:
        """``GET /api/v1/environments/{environmentID}/jobs/{jobID}``: the job's ``name`` and selectors."""
        return self._request("GET", f"/api/v1/environments/{environment_id}/jobs/{job_id}")

    def wait_for_run(
        self, run_id: str | int, *, poll_interval: float = 30, timeout: float = 3600
    ) -> dict[str, Any]:
        """Poll ``run_status`` until the run ends; return its last status, or raise if it didn't complete."""
        deadline = time.monotonic() + timeout
        last = None
        while True:
            status = self.run_status(run_id)
            state = status.get("runStatus")
            if state != last:
                self.log.info("Coalesce run %s: %s", run_id, state)
                last = state
            if state in TERMINAL_STATES:
                break
            if time.monotonic() >= deadline:
                raise CoalesceRunError(
                    f"Coalesce run {run_id} still {state} after {timeout:.0f}s: {status.get('runLink')}"
                )
            time.sleep(poll_interval)
        if state != "completed":
            raise CoalesceRunError(f"Coalesce run {run_id} {state}: {status.get('runLink')}")
        return status

    def test_connection(self) -> tuple[bool, str]:
        """Called by the UI's Test button: list one environment with the token."""
        try:
            self._request("GET", "/api/v1/environments", params={"limit": 1})
        except Exception as exc:
            return False, str(exc)
        return True, f"Connected to {self.base_url}"


def normalize_base_url(url: str) -> str:
    """``app.coalescesoftware.io`` or ``https://app.coalescesoftware.io/`` → ``https://app.coalescesoftware.io``."""
    base_url = url.strip()
    if "://" not in base_url:
        base_url = f"https://{base_url}"
    return base_url.rstrip("/")


def _backoff(attempt: int) -> float:
    return min(2.0**attempt, 30.0)


def _parse(response: httpx.Response, method: str, path: str) -> Any:
    """The JSON body, or ``CoalesceApiError`` with Coalesce's own message (``error.errorString``)."""
    if response.status_code >= 400:
        error_string, error_detail = None, None
        try:
            body = response.json()
        except ValueError:
            body = None
        error = body.get("error") if isinstance(body, dict) else None
        if isinstance(error, dict):
            error_string, error_detail = error.get("errorString"), error.get("errorDetail")
        if not error_string and not error_detail:
            error_detail = response.text[:500] or None
        raise CoalesceApiError(response.status_code, method, path, error_string, error_detail)
    return response.json()
