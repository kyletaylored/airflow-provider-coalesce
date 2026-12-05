"""Snowflake credentials for a Coalesce run, read from an Airflow Snowflake connection.

Coalesce runs a job's SQL with the credentials in ``startRun``'s ``userCredentials``. These helpers build
them from the same connection the Snowflake provider uses, so a DAG keeps one Snowflake connection.
"""

from __future__ import annotations

import base64
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    try:  # Airflow 3
        from airflow.sdk import Connection
    except ImportError:  # Airflow 2.x
        from airflow.models.connection import Connection


def _extra(extra: dict[str, Any], key: str) -> Any:
    # Older connections prefix their extras with extra__snowflake__.
    return extra.get(key) or extra.get(f"extra__snowflake__{key}")


def private_key_pem(extra: dict[str, Any]) -> str | None:
    """The connection's private key as PEM, from ``private_key_content`` (PEM or base64 of it) or ``private_key_file``."""
    content = _extra(extra, "private_key_content")
    if content:
        if content.lstrip().startswith("-----BEGIN"):
            return content
        return base64.b64decode(content.strip()).decode()
    path = _extra(extra, "private_key_file")
    if path:
        return Path(path).expanduser().read_text()
    return None


def snowflake_user_credentials(conn: Connection) -> dict[str, Any]:
    """``userCredentials`` for ``startRun`` from an Airflow Snowflake connection.

    With a private key (``private_key_content``, as PEM or base64 of the PEM the way the Snowflake provider
    reads it, or ``private_key_file``), this is key-pair auth and the password is the key's passphrase, as
    it is for the provider. Without one, it's basic auth with the login and password. Role and warehouse
    come from the connection's extras when set.
    """
    extra = conn.extra_dejson or {}
    credentials: dict[str, Any] = {"snowflakeUsername": conn.login}
    pem = private_key_pem(extra)
    if pem:
        credentials["snowflakeAuthType"] = "KeyPair"
        credentials["snowflakeKeyPairKey"] = pem
        # Required by Coalesce's schema; empty for an unencrypted key.
        credentials["snowflakeKeyPairPass"] = conn.password or ""
    else:
        credentials["snowflakeAuthType"] = "Basic"
        credentials["snowflakePassword"] = conn.password or ""
    for key, field in (("role", "snowflakeRole"), ("warehouse", "snowflakeWarehouse")):
        value = _extra(extra, key)
        if value:
            credentials[field] = value
    return credentials


def snowflake_account(conn: Connection) -> str | None:
    """The connection's Snowflake account identifier (``account`` extra), if any."""
    return _extra(conn.extra_dejson or {}, "account")
