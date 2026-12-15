"""The DAG tests/marquez runs: one CoalesceRunOperator, against the fake Coalesce API the test serves."""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG

from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

with DAG("coalesce_marquez", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    CoalesceRunOperator(
        task_id="run_coalesce",
        environment_id="2",
        job_id="1",
        snowflake_conn_id="snowflake_coalesce",
        deferrable=False,
        poll_interval=1,
    )
