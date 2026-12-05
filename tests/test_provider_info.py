from __future__ import annotations

import json
from importlib.metadata import entry_points
from pathlib import Path

import airflow
import pytest

import airflow_provider_coalesce
from airflow_provider_coalesce import get_provider_info


def test_provider_info_matches_airflows_schema():
    jsonschema = pytest.importorskip("jsonschema")
    schema = Path(airflow.__file__).parent / "provider_info.schema.json"
    jsonschema.validate(get_provider_info(), json.loads(schema.read_text()))


def test_entry_point_is_registered():
    (entry_point,) = [
        e
        for e in entry_points(group="apache_airflow_provider")
        if e.value.startswith("airflow_provider_coalesce")
    ]
    assert entry_point.load() is get_provider_info
    assert get_provider_info()["versions"] == [airflow_provider_coalesce.__version__]


def test_every_class_in_the_provider_info_imports():
    import importlib

    info = get_provider_info()
    for conn in info["connection-types"]:
        module, _, name = conn["hook-class-name"].rpartition(".")
        hook = getattr(importlib.import_module(module), name)
        assert hook.conn_type == conn["connection-type"]
    for section in ("hooks", "operators", "triggers"):
        for entry in info[section]:
            for module in entry["python-modules"]:
                importlib.import_module(module)
