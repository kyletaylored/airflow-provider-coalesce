# airflow-provider-coalesce

A community [Apache Airflow](https://airflow.apache.org) provider for [Coalesce](https://coalesce.io): start Coalesce jobs from Airflow, wait for them in a worker or the triggerer, and report the Snowflake tables they read and build to [OpenLineage](https://openlineage.io).

> **Not official software.** This is an independent, community-maintained project. It isn't made, endorsed or supported by Coalesce.io, Inc., or by the Apache Software Foundation, and it isn't one of the Apache Airflow project's own providers. "Coalesce", "Apache Airflow" and "Airflow" are trademarks of their owners, used here only to say what the package works with.

## Why

When an Airflow task starts a Coalesce job through Coalesce's API, Coalesce runs the SQL, not Airflow. The OpenLineage provider then sees a task that only made HTTP calls, so its events have no inputs or outputs, and lineage tools such as Marquez or DataHub show the task with no tables around it. Nothing errors, so nothing looks broken.

This provider asks Coalesce, after the run, which tables the run read and built, and reports them in two ways:

- **On the task.** The Airflow task's OpenLineage events list the run's tables: inputs are the tables it read but didn't build, outputs the tables it built, with the rows the run inserted.
- **One child job per Coalesce node.** Each node that ran becomes its own OpenLineage job, nested under the Airflow task through the parent run facet, with that node's inputs (its dependencies), its output table, its SQL and its Snowflake query ID. A backend can then draw `RAW → STAGING → MART` step by step instead of one task with every table attached.

## Contents

| | |
|---|---|
| `CoalesceHook` | Coalesce's scheduler and REST API, with a `coalesce` connection type. |
| `CoalesceRunOperator` | Starts a run of a job (or of the nodes a selector picks) and waits for it. Sync or deferrable. Reports lineage. |
| `CoalesceRunTrigger` | Polls the run's status asynchronously in the triggerer. |
| `coalesce_lineage` | The lineage on its own, for a Coalesce operator you already have. |
| `python -m airflow_provider_coalesce` | Setup instructions for coding agents, a setup check, and a run's lineage. |

## Install

Requires Python 3.10+ and Airflow 2.11 or 3.x. Install it everywhere your Airflow runs (scheduler, workers, triggerer, API server), with the OpenLineage provider for lineage:

```bash
pip install "airflow-provider-coalesce[openlineage]"
```

Or without lineage:

```bash
pip install airflow-provider-coalesce
```

Airflow finds the provider through its `apache_airflow_provider` entry point: it shows up in `airflow providers list`, and the `coalesce` connection type shows up in the connection form.

If the Snowflake provider (`apache-airflow-providers-snowflake`) is installed, its account-name normalization is used for dataset namespaces, so the names match the ones its own operators emit.

## Install with an AI agent

A coding agent (Claude Code, Codex, Cursor and others) can do the install for you. Paste this into the agent, in your Airflow project:

```text
Install airflow-provider-coalesce in this Airflow project: add it to the project's dependencies, install it, run `python -m airflow_provider_coalesce instructions`, and follow those instructions. Ask me before changing deployment config or starting a Coalesce run, and never print or commit secrets.
```

`instructions` prints the package's [agent skill](https://github.com/kyletaylored/airflow-provider-coalesce/blob/main/skills/airflow-provider-coalesce/SKILL.md), the copy that matches the installed version. It walks the agent through adding the package where your Airflow is installed (requirements, an image, the Helm chart, Astronomer, MWAA or Cloud Composer), creating the connections through your secrets backend, finding the environment and job IDs, adding the operator to a DAG (or `coalesce_lineage` to the Coalesce operator you already have), and checking the result with `check` and `lineage` (see "Check a setup" below). It asks before editing deployment config or starting a run, since a run spends Coalesce and Snowflake credits.

Agents that load [Agent Skills](https://agentskills.io) can install the skill itself:

```bash
npx skills add kyletaylored/airflow-provider-coalesce
```

## Set up the connection

The `coalesce` connection has two fields:

| Field | Value |
|---|---|
| Host | Your Coalesce region's base URL, e.g. `https://app.coalescesoftware.io` (the default when empty) or `https://app.eu.coalescesoftware.io`. The scheme is optional. |
| Password | A Coalesce API token: in Coalesce, **Deploy → Generate Access Token**. |

The operator uses `coalesce_default` unless you pass `coalesce_conn_id`. As an environment variable:

```bash
export AIRFLOW_CONN_COALESCE_DEFAULT='{"conn_type": "coalesce", "host": "https://app.coalescesoftware.io", "password": "<token>"}'
```

Or with the CLI:

```bash
airflow connections add coalesce_default --conn-type coalesce --conn-host https://app.coalescesoftware.io --conn-password "<token>"
```

The connection form's **Test** button lists one environment with the token.

### Snowflake credentials

Coalesce runs a job's SQL with credentials sent in the run request. Point `snowflake_conn_id` at an Airflow Snowflake connection, the same kind the Snowflake provider uses:

- **Key pair:** `private_key_content` in the extras, as the PEM itself or base64 of it (the form the Snowflake provider reads), or `private_key_file` with a path. The password, if set, is the key's passphrase.
- **Basic:** no key; the login and password are sent.

`role` and `warehouse` come from the extras. `account` names the datasets when Coalesce doesn't report the run's own account.

## Use the operator

```python
from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

CoalesceRunOperator(
    task_id="build_customer_orders",
    environment_id="2",
    job_id="1",
    snowflake_conn_id="snowflake_coalesce",
    deferrable=True,
)
```

The environment ID is in Coalesce under **Build Settings → Environments**, or in the URL after selecting the environment on the **Deploy** page. Its jobs, with their IDs, are on the **Deploy** page once the environment is selected.

Run the nodes a selector picks instead of a job, with run parameters:

```python
CoalesceRunOperator(
    task_id="build_mart",
    environment_id="{{ var.value.coalesce_environment_id }}",
    include_nodes_selector="+{ location: MART name: CUSTOMER_ORDERS }",
    exclude_nodes_selector="{ location: RAW }",
    parameters={"run_date": "{{ ds }}"},
    parallelism=8,
    snowflake_conn_id="snowflake_coalesce",
)
```

| Parameter | Default | |
|---|---|---|
| `environment_id` | required | The Coalesce environment. Templated. |
| `job_id` | `None` | The job to run. Templated. |
| `include_nodes_selector`, `exclude_nodes_selector` | `None` | Coalesce node selectors. Templated. |
| `parameters` | `None` | Run parameters (`runDetails.parameters`). Templated. |
| `parallelism` | `16` | How many nodes Coalesce runs at once. |
| `coalesce_conn_id` | `coalesce_default` | The Coalesce connection. |
| `snowflake_conn_id` | `None` | The Snowflake connection whose credentials the run uses. Without it, no credentials are sent. |
| `wait_for_completion` | `True` | If `False`, return once the run starts (and report no lineage). |
| `deferrable` | `[operators] default_deferrable` | Wait in the triggerer instead of holding a worker slot. |
| `poll_interval` | `30` | Seconds between status checks. |
| `run_timeout` | `3600` | Seconds to wait before failing the task. The Coalesce run itself isn't canceled. |
| `openlineage_mode` | `"both"` | `"task"`, `"nodes"` or `"both"`; see below. |

The task fails when the run ends `failed` or `canceled`, or is still going after `run_timeout`; the error includes the run's link in Coalesce. It returns the run's ID (Coalesce's `runCounter`), which goes to XCom. API errors carry Coalesce's own `errorString` and `errorDetail`. Reads are retried on network errors, 429 and 5xx; starting a run is never retried, so a job can't start twice.

## OpenLineage

With the OpenLineage provider installed and configured, the operator reports lineage for the run, on success and on failure. It reads the lineage as soon as the run ends, inside the task, and sends the child jobs then; the OpenLineage provider's listener, which sends the task's own COMPLETE after the task ends, only formats what was read. So the COMPLETE goes out without waiting on Coalesce, and the reading doesn't count against `[openlineage] execution_timeout`. If OpenLineage is off for the task (disabled, `disabled_for_operators`, selective enable or an emission policy), the task makes no lineage calls. It reads three things from Coalesce's API, a few calls per run:

1. `GET /api/v1/runs/{runID}/results`: every node in the run, with its `runState` and the queries it ran (`sql`, `queryID`, `rowsInserted`).
2. `GET /api/v1/environments/{envID}/nodes?detail=true`, all pages: each node's database, schema and table, and its dependencies by storage location and node name.
3. `GET /api/v1/runs/{runID}`: the Snowflake account the run used.

`openlineage_mode` picks what's reported:

| Mode | Task events | Child jobs |
|---|---|---|
| `task` | Inputs and outputs | None |
| `nodes` | No datasets | One per node |
| `both` (default) | Inputs and outputs | One per node |

### On the task

The task's **outputs** are the run's non-Source nodes that completed, each with an `outputStatistics` facet when Coalesce reports the rows inserted. Its **inputs** are the tables those nodes depend on, less the ones the run built: for a job that builds `STAGING` and `MART` from `RAW`, that's the `RAW` tables. On failure, only the nodes that completed count.

### A child job per node

For each node that completed or failed, the operator emits a START and a COMPLETE (or FAIL) event:

| | |
|---|---|
| Job name | `<dag_id>.<task_id>.<LOCATION>.<NODE>`, e.g. `contoso_coalesce.run_coalesce_customer_orders.MART.CUSTOMER_ORDERS`, in the task's OpenLineage namespace. |
| `parent` run facet | The Airflow task's run, with the DAG run (or whatever started it) as root, so backends nest the node under the task. |
| `jobType` job facet | `processingType: BATCH`, `integration: COALESCE`, `jobType: JOB`. |
| `sql` job facet | The node's statements from `queryResults[].sql`, joined with `;`. |
| `externalQuery` run facet | The Snowflake query ID of the statement that loaded the table, with the Snowflake namespace as source. |
| Inputs | The tables the node depends on. |
| Output | The node's table, with `outputStatistics` (rows inserted) on the final event. |
| `errorMessage` run facet | On FAIL, Coalesce's error for the node. |

Event times come from Coalesce's query timestamps when the results have them, else the time the event is sent. Nodes that didn't run (skipped, never reached) get no child job. Events go through the OpenLineage provider's own client, so they use its transport and configuration. Lineage never fails the task: errors are logged.

### Dataset naming

Datasets are named the way the Snowflake provider names them, so they join the tables its operators, Snowflake's own lineage and other lineage backends already know:

- **Namespace:** `snowflake://<orgname>-<accountname>`, lowercase, e.g. `snowflake://myorg-myaccount`. The account comes from the run (`userCredentials.snowflakeAccount`), else the Snowflake connection's `account` extra. With the Snowflake provider installed, it's normalized with the provider's `fix_account_name`, as its operators do.
- **Name:** `DATABASE.SCHEMA.TABLE` exactly as Coalesce quotes it in its SQL, e.g. `CONTOSO_DW.STAGING.STG_ORDERS`. It isn't upper-cased, so a quoted mixed-case table keeps its case, as in Snowflake. A Source node's table is its `table`; any other node's table is named after the node.

## Already have your own Coalesce operator?

Keep it. Call `coalesce_lineage` from its `get_openlineage_facets_on_complete` (and `_on_failure`), the methods the OpenLineage provider calls on any operator that defines them. All it needs is the environment and the run ID your operator got from `startRun`:

```python
from airflow_provider_coalesce.hooks.coalesce import CoalesceHook
from airflow_provider_coalesce.lineage import coalesce_lineage


class MyCoalesceOperator(BaseOperator):
    def execute(self, context):
        self.run_counter = start_my_coalesce_run(...)  # what you do today
        ...

    def get_openlineage_facets_on_complete(self, task_instance):
        hook = CoalesceHook(coalesce_conn_id="coalesce_default")
        # Or, if the token lives in a Variable rather than a connection:
        # hook = CoalesceHook(base_url="https://app.coalescesoftware.io", token=Variable.get("coalesce_api_token"))
        return coalesce_lineage(
            hook,
            environment_id=self.environment_id,
            run_id=self.run_counter,
            task_instance=task_instance,  # needed for the child jobs
            mode="both",
            snowflake_account="myorg-myaccount",  # only used if Coalesce doesn't report it
        )

    get_openlineage_facets_on_failure = get_openlineage_facets_on_complete
```

It returns an `OperatorLineage` for the task and, with `task_instance` and mode `nodes` or `both`, emits the child jobs. With `run_id=None` it returns empty lineage. Keep the run ID on `self` in `execute` (and in `execute_complete`, if you defer), since that's the instance the provider calls.

Lower-level pieces in `airflow_provider_coalesce.lineage`: `read_run_graph` (what the run did, node by node), `task_lineage`, `emit_node_lineage`, `node_events` and `snowflake_namespace`.

## Use the hook

```python
from airflow_provider_coalesce.hooks.coalesce import CoalesceHook

hook = CoalesceHook()  # coalesce_default
run_id = hook.start_run("2", job_id="1", user_credentials={...})
hook.run_status(run_id)  # {"runStatus": "running", "runLink": ...}
hook.wait_for_run(run_id, poll_interval=15, timeout=1800)
hook.get_run(run_id)
hook.run_results(run_id)  # the run's nodes and queries
hook.list_nodes("2")  # every node in the environment, all pages
```

`runStatus` is one of `initializing`, `rendering`, `waitingToRun`, `running`, `completed`, `failed` or `canceled`. `airflow_provider_coalesce.snowflake.snowflake_user_credentials(conn)` builds `user_credentials` from a Snowflake connection.

## Check a setup

The package has a small command-line tool, as `python -m airflow_provider_coalesce` or `airflow-provider-coalesce`. Run it where Airflow runs, so it sees the same connections: environment variables, secrets backends and the metadata database. It only reads from Coalesce, and prints no secrets.

```bash
python -m airflow_provider_coalesce check \
  --coalesce-conn-id coalesce_default \
  --snowflake-conn-id snowflake_coalesce \
  --environment-id 2 \
  --job-id 1
```

`check` prints `PASS`, `WARN`, `FAIL` or `SKIP` for each of these, with a one-line fix under each warning or failure, and exits 1 if anything failed:

| Check | |
|---|---|
| `provider` | Airflow registers the provider and its `coalesce` connection type. |
| `openlineage` | The OpenLineage provider is installed and has a transport. A warning, not a failure, when it isn't: lineage is optional. |
| `coalesce` | The Coalesce connection resolves and its token works (the same call as the connection form's **Test** button). |
| `environment`, `job` | The environment exists, and the job exists in it (`GET /api/v1/environments/{envID}` and `.../jobs/{jobID}`). Only with `--environment-id` and `--job-id`. |
| `snowflake` | The Snowflake connection builds the credentials a run sends: a login, and a private key or a password. Only with `--snowflake-conn-id`. |

After a run, `lineage` prints what the operator reports to OpenLineage for it: the task's input and output tables, with rows inserted, and the child job for each node. It exits 1 if the run would report no lineage, because no node completed or there's no Snowflake account to name the tables by (pass `--snowflake-conn-id` or `--snowflake-account` if Coalesce doesn't report the run's). `--json` prints it as JSON.

```bash
python -m airflow_provider_coalesce lineage --environment-id 2 --run-id 7
```

The run ID is the task's return value (Coalesce's `runCounter`), also in its log as `Coalesce run <N> completed`.

## Status and limits

Version 0.1, alpha.

- **Checked against Coalesce's live API:** starting a job by ID with key-pair Snowflake credentials, polling its status, and reading its results, nodes and Snowflake account.
- **Not yet run against it:** node selectors, run parameters and basic-auth Snowflake credentials. These follow Coalesce's API reference.
- **Lineage:** the task's inputs and outputs and the child jobs have been checked end to end through the OpenLineage provider on Airflow 3.4, deferred and not, with a file transport, in the open-source [Marquez](https://marquezproject.ai) and [DataHub](https://datahub.com), and in a commercial backend. CI checks Marquez and DataHub on every pull request: a DAG with `CoalesceRunOperator` runs against a fake Coalesce API, and the tests read back the task's input and output tables and, in Marquez, a child job per node with its own tables, each child job's parent run and the rows inserted.
- **DataHub and the child jobs:** DataHub 1.9 shows each node's child job as its own DataJob, beside the task in the DAG's DataFlow, with the node's input and output tables. It doesn't nest a child job under the task, because it keeps no link to an OpenLineage parent run.

### A task that ends with its DAG run

When a task is the last to finish in its DAG run, the scheduler can close the DAG run, and the OpenLineage listener send the DAG run's COMPLETE, before the listener sends the task's own COMPLETE. Some lineage backends treat the DAG run's COMPLETE as final and may then show the task as still running, with no duration and no inputs or outputs, though the task's COMPLETE carries them. This happens with stock Airflow operators as well as this one, and the events are valid OpenLineage either way.

The operator narrows the window by reading the lineage before the task ends (see OpenLineage above), but can't close it. If your backend shows this, make sure the DAG run doesn't end at the same moment as the Coalesce task, for example with a downstream task after it. That moves the race to whichever task then finishes last.

Not in 0.1:

- Canceling the Coalesce run when the task times out or is killed.
- Column-level lineage, and schema facets from Coalesce's column metadata.
- A link to the Coalesce run in the Airflow UI.

Issues and pull requests are welcome. See [CONTRIBUTING.md](https://github.com/kyletaylored/airflow-provider-coalesce/blob/main/CONTRIBUTING.md) for running the tests and cutting a release.

## License

[Apache License 2.0](https://github.com/kyletaylored/airflow-provider-coalesce/blob/main/LICENSE).
