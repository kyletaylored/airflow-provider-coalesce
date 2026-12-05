# Changelog

## 0.1.0 (unreleased)

First release.

- `CoalesceHook` with a `coalesce` connection type (host = base URL, password = API token): `start_run`, `run_status` (sync and async), `get_run`, `run_results`, `list_nodes` (all pages), `wait_for_run` and a connection test. API errors carry Coalesce's `errorString` and `errorDetail`; reads are retried on network errors, 429 and 5xx.
- `CoalesceRunOperator`: runs a job or the nodes a selector picks, with run parameters and Snowflake credentials from a Snowflake connection (key pair or basic). Waits in a worker or, deferrable, in the triggerer with `CoalesceRunTrigger`. Fails on `failed`, `canceled` or a timeout, with the run's link.
- OpenLineage: the task's inputs and outputs from Coalesce's graph, and one child job per Coalesce node nested under the task, with its inputs, output, SQL, Snowflake query ID and row count. `openlineage_mode` picks `task`, `nodes` or `both`.
- `coalesce_lineage(hook, environment_id, run_id, ...)` for operators that already start Coalesce runs.
- The operator reads the run's lineage and sends the child jobs as soon as the run ends, in `execute` (or `execute_complete` when deferred), so the OpenLineage listener only formats the task's COMPLETE: it goes out sooner, and the reading doesn't count against `[openlineage] execution_timeout`. With OpenLineage off for the task, it makes no lineage calls.
- A README note on lineage backends that show a task as still running when its COMPLETE arrives after its DAG run's, with a workaround.
- Released to PyPI from a GitHub release through Trusted Publishing, with a manual run that publishes to TestPyPI.
- Type hints use Airflow's `Context`, `TaskInstance` and `Connection` (from the Task SDK on Airflow 3, from `airflow.models` and `airflow.utils` on 2.x) and OpenLineage's `RunEvent`, `OutputDataset` and `ParentRunFacet` instead of `Any`. They are imported only for type checking.
