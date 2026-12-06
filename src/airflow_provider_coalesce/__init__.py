"""A community Apache Airflow provider for Coalesce (not affiliated with Coalesce or the Apache Software Foundation)."""

from __future__ import annotations

__version__ = "0.1.1"


def get_provider_info() -> dict:
    """Provider metadata for Airflow's ``apache_airflow_provider`` entry point."""
    return {
        "package-name": "airflow-provider-coalesce",
        "name": "Coalesce",
        "description": "Start [Coalesce](https://coalesce.io) jobs from Airflow and report the Snowflake tables they build to OpenLineage.",
        "versions": [__version__],
        "integrations": [
            {
                "integration-name": "Coalesce",
                "external-doc-url": "https://github.com/kyletaylored/airflow-provider-coalesce",
                "tags": ["service"],
            }
        ],
        "hooks": [
            {
                "integration-name": "Coalesce",
                "python-modules": ["airflow_provider_coalesce.hooks.coalesce"],
            }
        ],
        "operators": [
            {
                "integration-name": "Coalesce",
                "python-modules": ["airflow_provider_coalesce.operators.coalesce"],
            }
        ],
        "triggers": [
            {
                "integration-name": "Coalesce",
                "python-modules": ["airflow_provider_coalesce.triggers.coalesce"],
            }
        ],
        "connection-types": [
            {
                "connection-type": "coalesce",
                "hook-class-name": "airflow_provider_coalesce.hooks.coalesce.CoalesceHook",
                "hook-name": "Coalesce",
            }
        ],
    }
