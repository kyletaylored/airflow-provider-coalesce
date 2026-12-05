"""CoalesceRunTrigger: wait for a Coalesce run in the triggerer."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any

from airflow.triggers.base import BaseTrigger, TriggerEvent

from airflow_provider_coalesce.hooks.coalesce import TERMINAL_STATES, CoalesceHook


class CoalesceRunTrigger(BaseTrigger):
    """Poll a Coalesce run's ``runStatus`` without holding a worker slot, and fire once it ends.

    The event is ``{"status", "run_id", "run_link", "message"}``. ``status`` is the run's final
    ``runStatus`` (``completed``, ``failed`` or ``canceled``), ``timeout`` when ``end_time`` passes first,
    or ``error`` when the status couldn't be read.

    :param run_id: The run's ID (``startRun``'s ``runCounter``).
    :param coalesce_conn_id: The Coalesce connection.
    :param end_time: Unix time after which the run counts as timed out.
    :param poll_interval: Seconds between status checks.
    """

    def __init__(
        self,
        run_id: int | str,
        coalesce_conn_id: str,
        end_time: float,
        poll_interval: float = 30,
    ) -> None:
        super().__init__()
        self.run_id = run_id
        self.coalesce_conn_id = coalesce_conn_id
        self.end_time = end_time
        self.poll_interval = poll_interval

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            f"{type(self).__module__}.{type(self).__qualname__}",
            {
                "run_id": self.run_id,
                "coalesce_conn_id": self.coalesce_conn_id,
                "end_time": self.end_time,
                "poll_interval": self.poll_interval,
            },
        )

    def _hook(self) -> CoalesceHook:
        return CoalesceHook(coalesce_conn_id=self.coalesce_conn_id)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = self._hook()
        last = None
        try:
            while True:
                status = await hook.arun_status(self.run_id)
                state = status.get("runStatus")
                link = status.get("runLink")
                if state != last:
                    self.log.info("Coalesce run %s: %s", self.run_id, state)
                    last = state
                if state in TERMINAL_STATES:
                    yield self._event(state, link, f"Coalesce run {self.run_id} {state}: {link}")
                    return
                if time.time() >= self.end_time:
                    yield self._event(
                        "timeout", link, f"Coalesce run {self.run_id} still {state} at timeout: {link}"
                    )
                    return
                await asyncio.sleep(self.poll_interval)
        except Exception as exc:
            yield self._event("error", None, f"Couldn't read Coalesce run {self.run_id}'s status: {exc}")

    def _event(self, status: str, run_link: str | None, message: str) -> TriggerEvent:
        return TriggerEvent(
            {"status": status, "run_id": self.run_id, "run_link": run_link, "message": message}
        )
