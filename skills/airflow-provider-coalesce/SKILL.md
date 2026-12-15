---
name: airflow-provider-coalesce
description: Install and set up airflow-provider-coalesce in an Apache Airflow project, so DAGs start Coalesce jobs on Snowflake and report the tables they read and build to OpenLineage. Use when the user wants to run Coalesce jobs from Airflow, add Coalesce to an Airflow deployment (pip, Docker, Helm, Astronomer, MWAA, Cloud Composer), get lineage for Coalesce runs, or mentions CoalesceRunOperator, CoalesceHook or coalesce_lineage.
license: Apache-2.0
---

# Set up airflow-provider-coalesce

[airflow-provider-coalesce](https://pypi.org/project/airflow-provider-coalesce/) is a community Airflow provider for [Coalesce](https://coalesce.io). Its `CoalesceRunOperator` starts a Coalesce job, waits for it in a worker or the triggerer, and, with the OpenLineage provider installed, reports the Snowflake tables the run read and built. These steps install it in the user's Airflow project, wire it into a DAG and check the result.

## Ground rules

- **Ask before you change deployment config** (a Dockerfile, Helm values, docker-compose files, Astronomer, MWAA or Cloud Composer settings, CI/CD pipelines) **and before you start a Coalesce run.** A run spends Coalesce and Snowflake credits and changes tables. Editing the project's dependency list and DAG files is fine once the user has asked for the install.
- **Never write a secret into a file that's committed, and never print one.** That covers the Coalesce API token, Snowflake passwords, private keys and their passphrases. Use placeholders such as `<coalesce-api-token>`, and have the user put the real value in their secrets backend or environment. Don't echo secrets back in commands, logs or summaries.
- **Follow the project's own conventions** for dependencies, connections and DAGs, rather than adding a second way of doing things.
- **These instructions match the installed version.** Once the package is installed, `python -m airflow_provider_coalesce instructions` prints the copy that ships with it. If it differs from what you're reading, follow the printed one.

## 1. Find how Airflow is installed, and add the package there

Look at the repository before choosing anything:

| You find | Airflow runs from | Add the package to |
|---|---|---|
| `Dockerfile` with `FROM apache/airflow:<version>` | A custom image | The `requirements.txt` the Dockerfile installs, or a `pip install` line in the Dockerfile, using the same constraints file the image uses |
| `docker-compose.yaml` from the Airflow quick start | The `apache/airflow` image | A Dockerfile that extends the image (preferred), or `_PIP_ADDITIONAL_REQUIREMENTS` for a quick local trial only |
| A Helm `values.yaml` for the official `apache-airflow` chart | A custom image the chart points to | The image's Dockerfile or `requirements.txt`, then the image tag in the values |
| `.astro/` and a Dockerfile `FROM` an Astro Runtime image | Astronomer | `requirements.txt` in the project root |
| An MWAA environment (Terraform, CloudFormation or CDK with `requirements_s3_path`) | Amazon MWAA | The `requirements.txt` the environment points to, with the `--constraint` line MWAA documents for its Airflow version |
| A Cloud Composer environment (Terraform `pypi_packages`, or `gcloud composer environments update --update-pypi-packages-from-file`) | Google Cloud Composer | The environment's PyPI packages |
| `requirements.txt`, `pyproject.toml`, `uv.lock` or `poetry.lock` with `apache-airflow` | A virtualenv | That file, installed with the project's own tool |

Then:

1. **Find the Airflow version** from the image tag, the pinned `apache-airflow` version or `airflow version`. The provider needs Airflow 2.11 or 3.x, on Python 3.10 or later. If the project is older, stop and tell the user.
2. **Pin the package**: `airflow-provider-coalesce==<version>`, using the latest release on PyPI unless the user names one. If the project installs with Airflow's constraints file (`constraints-<airflow>/constraints-<python>.txt`), keep installing with it.
3. **Install it everywhere Airflow runs:** the scheduler, the workers, the triggerer (for deferrable tasks) and the API server or webserver (for the connection form). An image or requirements file used by all of them covers this.
4. **Install it** with the project's own tool (for example `pip install -r requirements.txt`, `uv sync`, `docker compose build`, `astro dev restart`). For a deployed environment (MWAA, Composer, a production image), ask before updating it.

## 2. Decide whether to install the OpenLineage extra

Install `airflow-provider-coalesce[openlineage]` instead of the plain package only if one of these is true:

- The project already uses OpenLineage: `apache-airflow-providers-openlineage` in its dependencies, an `[openlineage]` section or `AIRFLOW__OPENLINEAGE__*` variables in its config, `OPENLINEAGE_URL`, or an `openlineage.yml`.
- The user asks for lineage. In that case, ask where the events should go (the transport); don't pick a lineage backend for them.

Without the extra, the operator still runs Coalesce jobs; it just reports no lineage.

## 3. Create the connections

Use the project's existing mechanism: a secrets backend (HashiCorp Vault, AWS Secrets Manager, Google Secret Manager, Azure Key Vault and so on), `AIRFLOW_CONN_*` environment variables set by the deployment, or, for local development only, `airflow connections add`. Tell the user what to create and where; let them supply the secret values.

**Coalesce** (`coalesce_default` unless the user wants another ID), connection type `coalesce`:

| Field | Value |
|---|---|
| Host | The base URL of the user's Coalesce region: the address they sign in to Coalesce at, such as `https://app.coalescesoftware.io` (the default) or `https://app.eu.coalescesoftware.io` |
| Password | A Coalesce API token, generated in Coalesce under **Deploy → Generate Access Token** |

As an environment variable, the value has this shape (the token stays a placeholder in anything you write):

```bash
AIRFLOW_CONN_COALESCE_DEFAULT='{"conn_type": "coalesce", "host": "https://app.coalescesoftware.io", "password": "<coalesce-api-token>"}'
```

**Snowflake**, connection type `snowflake`, for the credentials Coalesce runs the job's SQL with. Reuse an existing Snowflake connection for the right user if the project has one.

- Login: the Snowflake user Coalesce should run as.
- Key pair: put the private key in the `private_key_content` extra (the PEM, or base64 of it) or point `private_key_file` at a file on the Airflow machines. The password, if set, is the key's passphrase.
- Basic: no key; the password is the user's password.
- Extras: `role` and `warehouse` if the run needs them, and `account` (for example `myorg-myaccount`), which names the lineage datasets when Coalesce doesn't report the run's account.

Without a Snowflake connection, the operator sends no credentials with the run.

## 4. Find the environment and job IDs

Ask the user for them, or point them to where Coalesce shows them. Don't guess.

- **Environment ID:** in Coalesce, **Build Settings → Environments**, or the ID in the browser URL after selecting the environment on the **Deploy** page.
- **Job ID:** on the **Deploy** page, select the environment; its jobs and their IDs are listed there.

A job is optional: without one, the operator runs the nodes that `include_nodes_selector` and `exclude_nodes_selector` pick. Running a whole environment with neither is rarely what the user wants, so confirm it.

## 5. Wire it into a DAG

First look for a Coalesce integration the project already has: search the DAGs and plugins for `coalesce`, `startRun` or `coalescesoftware`.

**If there's none**, add a `CoalesceRunOperator` to the DAG the user names, or a new DAG in the project's DAG folder that follows the project's style (TaskFlow or classic, `default_args`, schedule, tags):

```python
from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

run_coalesce = CoalesceRunOperator(
    task_id="run_coalesce_job",
    environment_id="<environment-id>",
    job_id="<job-id>",
    snowflake_conn_id="<snowflake-conn-id>",
    deferrable=True,  # only if the deployment runs a triggerer
)
```

Other parameters: `include_nodes_selector` and `exclude_nodes_selector`, `parameters` (run parameters), `parallelism` (default 16), `coalesce_conn_id` (default `coalesce_default`), `poll_interval` (default 30 s), `run_timeout` (default 3600 s), `wait_for_completion` (default `True`) and `openlineage_mode` (`"task"`, `"nodes"` or `"both"`, the default). `environment_id`, `job_id`, the selectors and `parameters` are templated, so values can come from Airflow Variables, for example `"{{ var.value.coalesce_environment_id }}"`.

**If the project already has its own Coalesce operator**, keep it and add lineage to it instead of replacing it. Call `coalesce_lineage` from the operator's `get_openlineage_facets_on_complete`, and use the same method for `get_openlineage_facets_on_failure`:

```python
from airflow_provider_coalesce.hooks.coalesce import CoalesceHook
from airflow_provider_coalesce.lineage import coalesce_lineage


class MyCoalesceOperator(BaseOperator):
    def execute(self, context):
        self.run_counter = ...  # the run ID its startRun call returned; keep it on self

    def get_openlineage_facets_on_complete(self, task_instance):
        return coalesce_lineage(
            CoalesceHook(coalesce_conn_id="coalesce_default"),
            environment_id=self.environment_id,
            run_id=self.run_counter,
            task_instance=task_instance,
        )

    get_openlineage_facets_on_failure = get_openlineage_facets_on_complete
```

If that operator reads its token from somewhere other than a connection, `CoalesceHook(base_url=..., token=...)` takes them directly. If it defers, also set `self.run_counter` in `execute_complete`.

Then make sure the DAG parses, with the project's own check if it has one, or `airflow dags list-import-errors`.

## 6. Check the setup

Run the check where Airflow's connections resolve: in the Airflow environment itself, for example `docker compose exec airflow-scheduler …`, `astro dev bash`, or the activated virtualenv with the deployment's environment variables.

```bash
python -m airflow_provider_coalesce check \
  --coalesce-conn-id coalesce_default \
  --snowflake-conn-id <snowflake-conn-id> \
  --environment-id <environment-id> \
  --job-id <job-id>
```

It prints `PASS`, `WARN`, `FAIL` or `SKIP` for each check, with a one-line fix under each failure, and exits non-zero if anything failed. It checks that:

- Airflow registers the provider.
- The OpenLineage provider is installed and has a transport. This is only a `WARN` when it isn't, since lineage is optional.
- The Coalesce connection resolves and its token works.
- The environment exists, and the job exists in it.
- The Snowflake connection builds the credentials a run sends. No values are printed.

Fix each `FAIL` and rerun until none are left. It reads from Coalesce and starts nothing.

## 7. Optionally, check a real run

Only with the user's go-ahead, since it costs credits: run the task, for example with `airflow dags test <dag_id>` or by triggering the DAG. The task's log says `Coalesce run <N> completed`, and `<N>` is the task's return value (XCom). Then:

```bash
python -m airflow_provider_coalesce lineage --environment-id <environment-id> --run-id <N>
```

It reads the run from Coalesce and prints what the task reports to OpenLineage: its input and output tables (with rows inserted) and one child job per node. It exits non-zero if the run would report no lineage, for example because no node completed or there's no Snowflake account to name the tables by. Add `--snowflake-conn-id` or `--snowflake-account` when Coalesce doesn't report the run's account. This is the done-check for lineage. If the user already has a finished run, its run ID works too, at no cost.

## 8. Tell the user about the DAG-run-ends-first caveat

When the Coalesce task is the last to finish in its DAG run, the scheduler can close the DAG run, and the OpenLineage listener send the DAG run's COMPLETE, before the task's own COMPLETE. Some lineage backends treat the DAG run's COMPLETE as final, and may then show the task as still running, with no duration and no inputs or outputs. The events are valid either way. If their backend shows this, a downstream task after the Coalesce task keeps the DAG run from ending at the same moment.

## 9. Report back

Summarize for the user:

- The files you changed, and the dependency pin.
- The connections and secrets they still need to create, by name, with placeholders only.
- Deployment steps you didn't take, such as rebuilding the image or updating MWAA or Composer.
- The `check` output, and the `lineage` output if a run was checked.
- The DAG-run-ends-first caveat, if they use lineage.

The package's README has the full reference for the operator, the hook and the lineage it reports: https://github.com/kyletaylored/airflow-provider-coalesce
