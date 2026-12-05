"""CoalesceRunOperator: start a Coalesce run and wait for it, in a worker or the triggerer."""

from __future__ import annotations

import time
from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar

try:  # Airflow 3
    from airflow.sdk import BaseOperator
except ImportError:  # pragma: no cover - Airflow 2.x
    from airflow.models.baseoperator import BaseOperator

from airflow.configuration import conf

from airflow_provider_coalesce.hooks.coalesce import CoalesceHook, CoalesceRunError
from airflow_provider_coalesce.lineage import MODES, coalesce_lineage, openlineage_active
from airflow_provider_coalesce.snowflake import snowflake_account, snowflake_user_credentials
from airflow_provider_coalesce.triggers.coalesce import CoalesceRunTrigger

if TYPE_CHECKING:
    from airflow.providers.openlineage.extractors import OperatorLineage

    try:  # Airflow 3
        from airflow.sdk import Connection, Context
        from airflow.sdk.types import RuntimeTaskInstanceProtocol as TaskInstance
    except ImportError:  # Airflow 2.x
        from airflow.models.connection import Connection
        from airflow.models.taskinstance import TaskInstance
        from airflow.utils.context import Context


class CoalesceRunOperator(BaseOperator):
    """Start a Coalesce run of a job, or of the nodes a selector picks, and wait for it to finish.

    The task fails if the run ends ``failed`` or ``canceled``, or is still going after ``run_timeout``
    seconds; the error carries the run's link in Coalesce. It returns the run's ID (Coalesce's
    ``runCounter``), which goes to XCom.

    Coalesce runs the SQL, so the OpenLineage provider has no statements to read tables from. This operator
    asks Coalesce instead, as soon as the run ends and before the task does, and reports what it finds
    (``openlineage_mode``):

    - ``task``: the Airflow task's own inputs and outputs: every table the run built, and the tables those
      read that the run didn't build.
    - ``nodes``: one child OpenLineage job per Coalesce node, nested under the task, with that node's inputs,
      its table, its SQL and its Snowflake query ID.
    - ``both`` (the default): both.

    :param environment_id: The Coalesce environment to run in. Templated.
    :param job_id: The Coalesce job to run. Templated.
    :param include_nodes_selector: Nodes to run, as a Coalesce selector, instead of or on top of a job. Templated.
    :param exclude_nodes_selector: Nodes to leave out. Templated.
    :param parallelism: How many nodes Coalesce runs at once.
    :param parameters: Run parameters (``runDetails.parameters``). Templated.
    :param coalesce_conn_id: The ``coalesce`` connection: base URL and API token.
    :param snowflake_conn_id: A Snowflake connection whose credentials the run uses: key pair
        (``private_key_content`` as PEM or base64, or ``private_key_file``) or login and password. Without
        it, the run gets no ``userCredentials``.
    :param wait_for_completion: Wait for the run to end. If False, return as soon as it starts (and report
        no lineage).
    :param deferrable: Wait in the triggerer instead of a worker. Defaults to ``[operators] default_deferrable``.
    :param poll_interval: Seconds between status checks.
    :param run_timeout: Seconds to wait for the run before failing the task. The Coalesce run isn't canceled.
    :param openlineage_mode: ``task``, ``nodes`` or ``both``.
    """

    template_fields: Sequence[str] = (
        "environment_id",
        "job_id",
        "include_nodes_selector",
        "exclude_nodes_selector",
        "parameters",
    )
    template_fields_renderers: ClassVar[dict[str, str]] = {"parameters": "json"}
    ui_color = "#e8f1ff"

    def __init__(
        self,
        *,
        environment_id: str | int,
        job_id: str | int | None = None,
        include_nodes_selector: str | None = None,
        exclude_nodes_selector: str | None = None,
        parallelism: int = 16,
        parameters: dict[str, Any] | None = None,
        coalesce_conn_id: str = CoalesceHook.default_conn_name,
        snowflake_conn_id: str | None = None,
        wait_for_completion: bool = True,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        poll_interval: float = 30,
        run_timeout: float = 3600,
        openlineage_mode: str = "both",
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if openlineage_mode not in MODES:
            raise ValueError(f"openlineage_mode must be one of {MODES}, not {openlineage_mode!r}")
        self.environment_id = environment_id
        self.job_id = job_id
        self.include_nodes_selector = include_nodes_selector
        self.exclude_nodes_selector = exclude_nodes_selector
        self.parallelism = parallelism
        self.parameters = parameters
        self.coalesce_conn_id = coalesce_conn_id
        self.snowflake_conn_id = snowflake_conn_id
        self.wait_for_completion = wait_for_completion
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.run_timeout = run_timeout
        self.openlineage_mode = openlineage_mode
        self.run_id: int | None = None
        self._openlineage: OperatorLineage | None = None

    @cached_property
    def hook(self) -> CoalesceHook:
        return CoalesceHook(coalesce_conn_id=self.coalesce_conn_id)

    @cached_property
    def _snowflake_conn(self) -> Connection | None:
        return CoalesceHook.get_connection(self.snowflake_conn_id) if self.snowflake_conn_id else None

    def execute(self, context: Context) -> int:
        credentials = snowflake_user_credentials(self._snowflake_conn) if self._snowflake_conn else None
        self.run_id = self.hook.start_run(
            self.environment_id,
            job_id=self.job_id,
            include_nodes_selector=self.include_nodes_selector,
            exclude_nodes_selector=self.exclude_nodes_selector,
            parallelism=self.parallelism,
            parameters=self.parameters,
            user_credentials=credentials,
        )
        self.log.info(
            "Started Coalesce run %s in environment %s (job %s)",
            self.run_id,
            self.environment_id,
            self.job_id,
        )
        if not self.wait_for_completion:
            return self.run_id
        if self.deferrable:
            self.defer(
                trigger=CoalesceRunTrigger(
                    run_id=self.run_id,
                    coalesce_conn_id=self.coalesce_conn_id,
                    end_time=time.time() + self.run_timeout,
                    poll_interval=self.poll_interval,
                ),
                method_name="execute_complete",
            )
        try:
            status = self.hook.wait_for_run(
                self.run_id, poll_interval=self.poll_interval, timeout=self.run_timeout
            )
        except CoalesceRunError:
            self._read_lineage(context)
            raise
        self._read_lineage(context)
        self.log.info("Coalesce run %s completed: %s", self.run_id, status.get("runLink"))
        return self.run_id

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> int:
        """Resume after ``CoalesceRunTrigger``: fail unless the run completed."""
        if not event:
            raise CoalesceRunError("CoalesceRunTrigger fired with no event")
        self.run_id = event["run_id"]
        self._read_lineage(context)
        if event["status"] != "completed":
            raise CoalesceRunError(event["message"])
        self.log.info("Coalesce run %s completed: %s", self.run_id, event.get("run_link"))
        return self.run_id

    # --- OpenLineage ------------------------------------------------------------------------------------
    # The lineage is read when the run ends, inside the task (``_read_lineage``), and the child jobs are
    # emitted then. The OpenLineage provider calls the two methods below after the task ends; they return
    # what was read, so the task's COMPLETE goes out without waiting on Coalesce's API and the work doesn't
    # count against the provider's ``[openlineage] execution_timeout``. If nothing was read (OpenLineage
    # looked inactive, or reading failed), they read it themselves. Lineage never fails the task.

    def _read_lineage(self, context: Context) -> None:
        if not self.wait_for_completion or self.run_id is None:
            return
        ti = context.get("ti") if context else None
        if ti is None or not openlineage_active(self, ti.dag_id, ti.task_id):
            return
        try:
            self._openlineage = self._lineage(ti)
        except Exception:
            self.log.warning("Couldn't read the OpenLineage for Coalesce run %s", self.run_id, exc_info=True)

    def get_openlineage_facets_on_complete(self, task_instance: TaskInstance) -> OperatorLineage:
        return self._openlineage if self._openlineage is not None else self._lineage(task_instance)

    def get_openlineage_facets_on_failure(self, task_instance: TaskInstance) -> OperatorLineage:
        return self._openlineage if self._openlineage is not None else self._lineage(task_instance)

    def _lineage(self, task_instance: TaskInstance) -> OperatorLineage:
        return coalesce_lineage(
            self.hook,
            self.environment_id,
            self.run_id if self.wait_for_completion else None,
            task_instance=task_instance,
            mode=self.openlineage_mode,
            snowflake_account=snowflake_account(self._snowflake_conn) if self._snowflake_conn else None,
        )
