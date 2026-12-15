"""The DAG the lineage backend tests run: CoalesceRunOperator against the fake Coalesce API, then a short task.

The short task keeps the DAG run from ending with the Coalesce task, so the task's COMPLETE reaches the
backend before the DAG run's (see "A task that ends with its DAG run" in the README).
"""

from __future__ import annotations

import time
from datetime import datetime

from airflow.sdk import DAG, task

from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

with DAG("coalesce_lineage", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):

    @task
    def settle():
        time.sleep(5)

    (
        CoalesceRunOperator(
            task_id="run_coalesce",
            environment_id="2",
            job_id="1",
            snowflake_conn_id="snowflake_coalesce",
            deferrable=False,
            poll_interval=1,
        )
        >> settle()
    )
