from __future__ import annotations

from types import SimpleNamespace

from conftest import PEM

from airflow_provider_coalesce.snowflake import snowflake_account, snowflake_user_credentials


def test_key_pair_from_base64_is_sent_as_pem(snowflake_conn):
    assert snowflake_user_credentials(snowflake_conn) == {
        "snowflakeAuthType": "KeyPair",
        "snowflakeUsername": "COALESCE_SVC",
        "snowflakeKeyPairKey": PEM,
        "snowflakeKeyPairPass": "",
        "snowflakeRole": "COALESCE_ROLE",
        "snowflakeWarehouse": "COALESCE_WH",
    }


def test_a_pem_key_is_taken_as_is_and_the_password_is_its_passphrase(snowflake_conn):
    snowflake_conn.extra_dejson["private_key_content"] = PEM
    snowflake_conn.password = "secret"
    creds = snowflake_user_credentials(snowflake_conn)
    assert creds["snowflakeKeyPairKey"] == PEM
    assert creds["snowflakeKeyPairPass"] == "secret"


def test_a_key_file(snowflake_conn, tmp_path):
    key = tmp_path / "rsa_key.p8"
    key.write_text(PEM)
    del snowflake_conn.extra_dejson["private_key_content"]
    snowflake_conn.extra_dejson["private_key_file"] = str(key)
    assert snowflake_user_credentials(snowflake_conn)["snowflakeKeyPairKey"] == PEM


def test_basic_auth_without_a_key():
    conn = SimpleNamespace(login="u", password="pw", extra_dejson={"extra__snowflake__role": "R"})
    assert snowflake_user_credentials(conn) == {
        "snowflakeAuthType": "Basic",
        "snowflakeUsername": "u",
        "snowflakePassword": "pw",
        "snowflakeRole": "R",
    }


def test_account(snowflake_conn):
    assert snowflake_account(snowflake_conn) == "myorg-myaccount"
    assert snowflake_account(SimpleNamespace(extra_dejson={})) is None
