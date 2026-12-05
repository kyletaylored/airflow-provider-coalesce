# Changelog

## 0.1.0 (unreleased)

First release.

- `CoalesceHook` with a `coalesce` connection type (host = base URL, password = API token): `start_run`, `run_status` (sync and async), `get_run`, `run_results`, `list_nodes` (all pages), `wait_for_run` and a connection test. API errors carry Coalesce's `errorString` and `errorDetail`; reads are retried on network errors, 429 and 5xx.
- `CoalesceRunOperator`: runs a job or the nodes a selector picks, with run parameters and Snowflake credentials from a Snowflake connection (key pair or basic). Waits in a worker or, deferrable, in the triggerer with `CoalesceRunTrigger`. Fails on `failed`, `canceled` or a timeout, with the run's link.
- OpenLineage: the task's inputs and outputs from Coalesce's graph, and one child job per Coalesce node nested under the task, with its inputs, output, SQL, Snowflake query ID and row count. `openlineage_mode` picks `task`, `nodes` or `both`.
- `coalesce_lineage(hook, environment_id, run_id, ...)` for operators that already start Coalesce runs.
