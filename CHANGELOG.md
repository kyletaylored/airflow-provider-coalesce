# Changelog

## [0.2.2](https://github.com/kyletaylored/airflow-provider-coalesce/compare/v0.2.1...v0.2.2) (2026-12-15)


### Fixed

* say which engine produced the per-node child jobs ([#18](https://github.com/kyletaylored/airflow-provider-coalesce/issues/18)) ([f913b4f](https://github.com/kyletaylored/airflow-provider-coalesce/commit/f913b4f6149e1cfdc98c9e41df6b86ef8841d800))
* send the per-node child events on a connection of their own ([#21](https://github.com/kyletaylored/airflow-provider-coalesce/issues/21)) ([e2856a6](https://github.com/kyletaylored/airflow-provider-coalesce/commit/e2856a66fd872fd7d7433b7b3f8e9d362810728c))

## [0.2.1](https://github.com/kyletaylored/airflow-provider-coalesce/compare/v0.2.0...v0.2.1) (2026-12-15)


### Fixed

* redact the connection's token from lineage errors too ([9c59c0c](https://github.com/kyletaylored/airflow-provider-coalesce/commit/9c59c0c0da8c531e591749ebc698107cb79a7a44))
* report check and lineage errors instead of crashing ([0e99920](https://github.com/kyletaylored/airflow-provider-coalesce/commit/0e99920a9efdd2e42373b88f908028a70203aefe))

## [0.2.0](https://github.com/kyletaylored/airflow-provider-coalesce/compare/v0.1.1...v0.2.0) (2026-12-15)


### Added

* install the provider with a coding agent ([3f79b5d](https://github.com/kyletaylored/airflow-provider-coalesce/commit/3f79b5d6e762f97cd2d44b539ca40adc432186fd))

## [0.1.1](https://github.com/kyletaylored/airflow-provider-coalesce/compare/v0.1.0...v0.1.1) (2026-12-06)


### Documentation

* keep the README to using the package ([a4e5429](https://github.com/kyletaylored/airflow-provider-coalesce/commit/a4e542921399fce90d66d604ce042264052f9716))
* mark 0.1.0 as released in the changelog ([a2b1e50](https://github.com/kyletaylored/airflow-provider-coalesce/commit/a2b1e5091f0ddbba9678990c407f0e40a04706e0))

## 0.1.0 (2026-12-05)

First release.

- `CoalesceHook` with a `coalesce` connection type (host = base URL, password = API token): `start_run`, `run_status` (sync and async), `get_run`, `run_results`, `list_nodes` (all pages), `wait_for_run` and a connection test. API errors carry Coalesce's `errorString` and `errorDetail`; reads are retried on network errors, 429 and 5xx.
- `CoalesceRunOperator`: runs a job or the nodes a selector picks, with run parameters and Snowflake credentials from a Snowflake connection (key pair or basic). Waits in a worker or, deferrable, in the triggerer with `CoalesceRunTrigger`. Fails on `failed`, `canceled` or a timeout, with the run's link.
- OpenLineage: the task's inputs and outputs from Coalesce's graph, and one child job per Coalesce node nested under the task, with its inputs, output, SQL, Snowflake query ID and row count. `openlineage_mode` picks `task`, `nodes` or `both`.
- `coalesce_lineage(hook, environment_id, run_id, ...)` for operators that already start Coalesce runs.
- The operator reads the run's lineage and sends the child jobs as soon as the run ends, in `execute` (or `execute_complete` when deferred), so the OpenLineage listener only formats the task's COMPLETE: it goes out sooner, and the reading doesn't count against `[openlineage] execution_timeout`. With OpenLineage off for the task, it makes no lineage calls.
- A README note on lineage backends that show a task as still running when its COMPLETE arrives after its DAG run's, with a workaround.
- Released to PyPI from a GitHub release through Trusted Publishing, with a manual run that publishes to TestPyPI.
- Type hints use Airflow's `Context`, `TaskInstance` and `Connection` (from the Task SDK on Airflow 3, from `airflow.models` and `airflow.utils` on 2.x) and OpenLineage's `RunEvent`, `OutputDataset` and `ParentRunFacet` instead of `Any`. They are imported only for type checking.
