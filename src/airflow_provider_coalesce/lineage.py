"""OpenLineage for Coalesce runs: which Snowflake tables a run read and built, from Coalesce's own graph.

Coalesce runs a job's SQL itself, so the OpenLineage provider sees an Airflow task that only made API
calls. After the run, Coalesce can say what it did:

1. ``GET /api/v1/runs/{runID}/results`` lists every node in the run, with its ``runState`` and the queries
   it ran (``sql``, Snowflake ``queryID``, ``rowsInserted``).
2. ``GET /api/v1/environments/{envID}/nodes?detail=true`` gives each node's database, schema and table, and
   its dependencies as ``{locationName, nodeName}``. Only Source nodes have a ``table``; any other node's
   table is named after the node.
3. ``GET /api/v1/runs/{runID}`` has the Snowflake account the run used (``userCredentials.snowflakeAccount``).

Datasets are named the way the Snowflake provider names them, so they join the same tables in any
OpenLineage backend: namespace ``snowflake://<orgname>-<accountname>`` in lowercase, name
``DATABASE.SCHEMA.TABLE`` exactly as Coalesce quotes it in its SQL (not upper-cased).

``coalesce_lineage`` is the entry point; any operator that starts Coalesce runs can call it from its own
``get_openlineage_facets_on_complete``.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from airflow_provider_coalesce import __version__

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from airflow.providers.openlineage.extractors import OperatorLineage
    from openlineage.client.event_v2 import OutputDataset, RunEvent
    from openlineage.client.facet_v2 import parent_run

    try:  # Airflow 3
        from airflow.sdk import BaseOperator
        from airflow.sdk.types import RuntimeTaskInstanceProtocol as TaskInstance
    except ImportError:  # Airflow 2.x
        from airflow.models.baseoperator import BaseOperator
        from airflow.models.taskinstance import TaskInstance

    from airflow_provider_coalesce.hooks.coalesce import CoalesceHook

log = logging.getLogger(__name__)

MODES = ("task", "nodes", "both")
PRODUCER = f"https://github.com/kyletaylored/airflow-provider-coalesce/tree/v{__version__}"

# A node's runState once it ran. Nodes in any other state (not reached, skipped) get no child job.
COMPLETE = "complete"
FAILED_STATES = frozenset({"failed", "error", "canceled"})


@dataclass(frozen=True)
class NodeRun:
    """One non-Source node's part of a run."""

    node_id: str
    location: str | None
    name: str
    table: str
    inputs: tuple[str, ...]
    state: str | None
    rows: int | None = None
    sql: tuple[str, ...] = ()
    query_id: str | None = None
    start_time: str | None = None
    end_time: str | None = None
    error: str | None = None

    @property
    def completed(self) -> bool:
        return self.state == COMPLETE

    @property
    def failed(self) -> bool:
        return self.state in FAILED_STATES


@dataclass(frozen=True)
class RunGraph:
    """What a Coalesce run did, node by node."""

    run_id: int | str
    environment_id: str | int
    account: str | None
    nodes: tuple[NodeRun, ...] = field(default_factory=tuple)

    @property
    def outputs(self) -> list[NodeRun]:
        """The nodes the run built: every non-Source node that completed."""
        return [n for n in self.nodes if n.completed]

    @property
    def inputs(self) -> list[str]:
        """The tables the built nodes read that the run didn't build itself."""
        built = {n.table for n in self.outputs}
        return sorted({t for n in self.outputs for t in n.inputs} - built)


def table_name(node: dict[str, Any]) -> str:
    """``DATABASE.SCHEMA.TABLE`` for a Coalesce node, as Coalesce quotes it."""
    return f"{node['database']}.{node['schema']}.{node.get('table') or node['name']}"


def snowflake_namespace(account: str) -> str:
    """``snowflake://<account>``, normalized the way the Snowflake provider's OpenLineage support does it."""
    try:
        from airflow.providers.snowflake.utils.openlineage import fix_account_name
    except ImportError:  # Snowflake provider not installed
        return f"snowflake://{account.lower()}"
    return f"snowflake://{fix_account_name(account).lower()}"


def read_run_graph(hook: CoalesceHook, environment_id: str | int, run_id: int | str) -> RunGraph:
    """Read a run's nodes, their tables and their dependencies from Coalesce (three or so API calls)."""
    run = hook.get_run(run_id)
    results = hook.run_results(run_id)
    nodes = {n["id"]: n for n in hook.list_nodes(environment_id)}
    by_name = {(n.get("locationName"), n.get("name")): n for n in nodes.values()}

    node_runs = []
    for result in results:
        node = nodes.get(result.get("nodeID"))
        if not node or node.get("nodeType") == "Source":
            continue
        deps = []
        for mapping in (node.get("metadata") or {}).get("sourceMapping") or []:
            for dep in mapping.get("dependencies") or []:
                upstream = by_name.get((dep.get("locationName"), dep.get("nodeName")))
                if upstream and table_name(upstream) not in deps:
                    deps.append(table_name(upstream))
        queries = result.get("queryResults") or []
        rows = [q["rowsInserted"] for q in queries if q.get("rowsInserted") is not None]
        node_runs.append(
            NodeRun(
                node_id=node["id"],
                location=node.get("locationName"),
                name=node["name"],
                table=table_name(node),
                inputs=tuple(deps),
                state=result.get("runState"),
                rows=sum(rows) if rows else None,
                sql=tuple(q["sql"] for q in queries if q.get("sql")),
                query_id=_main_query_id(queries),
                start_time=_first(q.get("startTime") for q in queries),
                end_time=_first(q.get("endTime") for q in reversed(queries)),
                error=_error_text(result),
            )
        )
    account = (run.get("userCredentials") or {}).get("snowflakeAccount")
    return RunGraph(run_id=run_id, environment_id=environment_id, account=account, nodes=tuple(node_runs))


def openlineage_active(operator: BaseOperator, dag_id: str, task_id: str) -> bool:
    """Whether the OpenLineage provider will extract this task's lineage, decided the way its listener does.

    False when the provider isn't installed or is disabled, the operator is in ``disabled_for_operators``,
    selective enable leaves the task out, or (on providers with emission policies) the policy skips the
    task or its operator metadata. Never raises: if it can't tell, it says False.
    """
    try:
        from airflow.providers.openlineage import conf

        if conf.is_disabled():
            return False
        try:
            from airflow.providers.openlineage.utils.emission_policy import resolve_task_emission_policy
        except ImportError:  # providers before emission policies
            from airflow.providers.openlineage.utils.utils import (
                is_operator_disabled,
                is_selective_lineage_enabled,
            )

            return not is_operator_disabled(operator) and is_selective_lineage_enabled(operator)
        controls = resolve_task_emission_policy(operator=operator, dag_id=dag_id, task_id=task_id)
        return bool(controls.emit and controls.extract_operator_metadata)
    except Exception:
        log.debug("Couldn't tell whether OpenLineage is active", exc_info=True)
        return False


def coalesce_lineage(
    hook: CoalesceHook,
    environment_id: str | int,
    run_id: int | str | None,
    *,
    task_instance: TaskInstance | None = None,
    mode: str = "both",
    snowflake_account: str | None = None,
) -> OperatorLineage:
    """OpenLineage for a finished Coalesce run, for ``get_openlineage_facets_on_complete`` (or ``_on_failure``).

    Returns the task's lineage: inputs are the tables the run read but didn't build, outputs the tables it
    built, each with the rows the run inserted. With ``mode`` ``nodes`` or ``both`` and a ``task_instance``,
    it also emits one child OpenLineage job per node (``emit_node_lineage``), nested under the task's run.

    :param hook: A ``CoalesceHook``.
    :param environment_id: The environment the run ran in.
    :param run_id: The run's ID (``startRun``'s ``runCounter``). With None, there's no lineage.
    :param task_instance: The task instance the OpenLineage provider passes in. Needed for the child jobs.
    :param mode: ``task`` (task lineage only), ``nodes`` (child jobs only) or ``both``.
    :param snowflake_account: The Snowflake account, if Coalesce doesn't report the run's.
    """
    from airflow.providers.openlineage.extractors import OperatorLineage

    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}, not {mode!r}")
    if run_id is None:
        return OperatorLineage()
    graph = read_run_graph(hook, environment_id, run_id)
    account = graph.account or snowflake_account
    if not account:
        log.warning("Coalesce run %s: no Snowflake account to name its tables by; no lineage", run_id)
        return OperatorLineage()
    namespace = snowflake_namespace(account)
    log.info("Coalesce run %s lineage: %s -> %s", run_id, graph.inputs, [n.table for n in graph.outputs])

    if mode in ("nodes", "both"):
        if task_instance is None:
            log.warning("Coalesce run %s: no task_instance, so no child jobs for its nodes", run_id)
        else:
            emit_node_lineage(graph, namespace, task_instance)
    if mode == "nodes":
        return OperatorLineage()
    return task_lineage(graph, namespace)


def task_lineage(graph: RunGraph, namespace: str) -> OperatorLineage:
    """The Airflow task's inputs and outputs for a run."""
    from airflow.providers.openlineage.extractors import OperatorLineage
    from openlineage.client.event_v2 import Dataset

    return OperatorLineage(
        inputs=[Dataset(namespace=namespace, name=name) for name in graph.inputs],
        outputs=[_output(namespace, n) for n in graph.outputs],
    )


def emit_node_lineage(graph: RunGraph, namespace: str, task_instance: TaskInstance) -> int:
    """Emit a START and a COMPLETE (or FAIL) event for each node that ran; return how many nodes.

    Each node is its own job, ``<dag_id>.<task_id>.<LOCATION>.<NODE>``, with a ParentRunFacet pointing at
    the Airflow task's run, so backends nest it under the task. Its inputs are the tables it depends on, its
    output its own table (with ``outputStatistics``), and it carries an SQL job facet with the node's
    statements and an ExternalQuery run facet with its Snowflake query ID. Errors are logged, never raised.
    """
    try:
        parent = _parent_facet(task_instance)
    except Exception:
        log.warning("Couldn't build the OpenLineage parent facet; no child jobs", exc_info=True)
        return 0
    emitted = 0
    with _emitter() as emit:
        if emit is None:
            return 0
        for node in graph.nodes:
            if not (node.completed or node.failed):
                continue
            try:
                for event in node_events(node, namespace, parent):
                    emit(event)
                emitted += 1
            except Exception:
                log.warning("Couldn't emit OpenLineage for Coalesce node %s", node.table, exc_info=True)
    log.info("Emitted OpenLineage child jobs for %s Coalesce nodes of run %s", emitted, graph.run_id)
    return emitted


def node_events(node: NodeRun, namespace: str, parent: parent_run.ParentRunFacet) -> list[RunEvent]:
    """The START and COMPLETE/FAIL ``RunEvent``s for one node, as a child of ``parent`` (a ParentRunFacet)."""
    from airflow.providers.openlineage.utils.utils import get_processing_engine_facet
    from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
    from openlineage.client.facet_v2 import error_message_run, external_query_run, job_type_job, sql_job

    # processing_engine is the provider's own, as on the task's events. Some backends need it to tell which
    # orchestrator sent an event: DataHub rejects events that have neither it nor a producer it recognizes.
    run_facets: dict[str, Any] = {"parent": parent, **get_processing_engine_facet()}
    if node.query_id:
        run_facets["externalQuery"] = external_query_run.ExternalQueryRunFacet(
            externalQueryId=node.query_id, source=namespace
        )
    job_facets: dict[str, Any] = {
        "jobType": job_type_job.JobTypeJobFacet(processingType="BATCH", integration="COALESCE", jobType="JOB")
    }
    if node.sql:
        job_facets["sql"] = sql_job.SQLJobFacet(query=";\n".join(node.sql))
    end_facets = dict(run_facets)
    if node.failed:
        end_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
            message=node.error or f"Coalesce node {node.table} {node.state}", programmingLanguage="SQL"
        )

    run_id = _new_run_id()
    job_name = f"{parent.job.name}.{node.location}.{node.name}"
    inputs = [InputDataset(namespace=namespace, name=name) for name in node.inputs]
    now = _now()
    start = RunEvent(
        eventType=RunState.START,
        eventTime=_iso(node.start_time) or now,
        # Separate facet dicts per event: the client may add facets to each as it sends it.
        run=Run(runId=run_id, facets=dict(run_facets)),
        job=Job(namespace=parent.job.namespace, name=job_name, facets=dict(job_facets)),
        inputs=inputs,
        outputs=[OutputDataset(namespace=namespace, name=node.table)],
        producer=PRODUCER,
    )
    end = RunEvent(
        eventType=RunState.COMPLETE if node.completed else RunState.FAIL,
        eventTime=_iso(node.end_time) or now,
        run=Run(runId=run_id, facets=end_facets),
        job=Job(namespace=parent.job.namespace, name=job_name, facets=dict(job_facets)),
        inputs=inputs,
        outputs=[_output(namespace, node)],
        producer=PRODUCER,
    )
    return [start, end]


def _output(namespace: str, node: NodeRun) -> OutputDataset:
    from openlineage.client.event_v2 import OutputDataset
    from openlineage.client.facet_v2 import output_statistics_output_dataset

    facets = {}
    if node.rows is not None:
        facets["outputStatistics"] = output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
            rowCount=node.rows
        )
    return OutputDataset(namespace=namespace, name=node.table, outputFacets=facets)


def _parent_facet(task_instance: TaskInstance) -> parent_run.ParentRunFacet:
    """A ParentRunFacet for the task's OpenLineage run, with the DAG run (or its own parent) as root."""
    from airflow.providers.openlineage.plugins.macros import (
        lineage_job_name,
        lineage_job_namespace,
        lineage_run_id,
    )
    from openlineage.client.facet_v2 import parent_run

    namespace = lineage_job_namespace()
    root = None
    try:
        from airflow.providers.openlineage.plugins.macros import lineage_root_job_name, lineage_root_run_id
    except ImportError:  # older providers: no root
        lineage_root_job_name = lineage_root_run_id = None
    if lineage_root_job_name is not None and lineage_root_run_id is not None:
        try:
            from airflow.providers.openlineage.plugins.macros import lineage_root_job_namespace

            root_namespace = lineage_root_job_namespace(task_instance)
        except ImportError:
            root_namespace = namespace
        root = parent_run.Root(
            run=parent_run.RootRun(runId=lineage_root_run_id(task_instance)),
            job=parent_run.RootJob(namespace=root_namespace, name=lineage_root_job_name(task_instance)),
        )
    return parent_run.ParentRunFacet(
        run=parent_run.Run(runId=lineage_run_id(task_instance)),
        job=parent_run.Job(namespace=namespace, name=lineage_job_name(task_instance)),
        root=root,
    )


@contextmanager
def _emitter() -> Iterator[Callable[[RunEvent], None] | None]:
    """Yield a function that sends events to the configured OpenLineage transport; None if OpenLineage is off.

    The events go through an OpenLineage adapter of their own, configured like the provider's listener (same
    transport, redaction and metrics), whose client is closed afterwards. They don't go through the listener's
    shared client: the listener sends the task's own COMPLETE from a process it forks after the task ends, which
    would inherit that client's pooled keep-alive connection. Over HTTPS, the two processes then write to one
    TLS connection, which corrupts it ("SSL record layer failure"), and the task's COMPLETE can be lost.
    """
    from airflow.providers.openlineage import conf
    from airflow.providers.openlineage.plugins.adapter import OpenLineageAdapter
    from airflow.providers.openlineage.plugins.listener import get_openlineage_listener

    if conf.is_disabled() or get_openlineage_listener() is None:
        yield None
        return
    adapter = OpenLineageAdapter()
    used = False

    def emit(event: RunEvent) -> None:
        nonlocal used
        used = True
        adapter.emit(event)

    try:
        yield emit
    finally:
        if used:
            try:
                adapter.get_or_create_openlineage_client().close()
            except Exception:
                log.warning("Couldn't close the OpenLineage client for the child jobs", exc_info=True)


def _new_run_id() -> str:
    try:
        from openlineage.client.uuid import generate_new_uuid
    except ImportError:  # pragma: no cover - old openlineage-python
        import uuid

        return str(uuid.uuid4())
    return str(generate_new_uuid())


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _iso(value: str | int | float | None) -> str | None:
    """An event time from Coalesce's ISO string or epoch (seconds or milliseconds)."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        seconds = value / 1000 if value > 1e11 else value
        return datetime.fromtimestamp(seconds, timezone.utc).isoformat()
    return str(value)


def _first(values: Iterable[str | None]) -> str | None:
    return next((v for v in values if v), None)


def _main_query_id(queries: list[dict[str, Any]]) -> str | None:
    """The Snowflake query ID of the statement that loaded the table, else of the node's last statement."""
    with_ids = [q for q in queries if q.get("queryID")]
    loading = [q for q in with_ids if q.get("rowsInserted") is not None]
    chosen = (loading or with_ids)[-1:] if with_ids else []
    return chosen[0]["queryID"] if chosen else None


def _error_text(result: dict[str, Any]) -> str | None:
    for error in [result.get("error"), *(q.get("error") for q in result.get("queryResults") or [])]:
        if not error:
            continue
        if isinstance(error, dict):
            parts = [error.get("errorString"), error.get("errorDetail")]
            return ": ".join(str(p) for p in parts if p) or str(error)
        return str(error)
    return None
