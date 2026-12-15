from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
SKILL = "skills/airflow-provider-coalesce/SKILL.md"


@pytest.fixture(scope="module")
def wheel(tmp_path_factory) -> zipfile.ZipFile:
    hatchling = pytest.importorskip("hatchling.builders.wheel")
    out = tmp_path_factory.mktemp("dist")
    (path,) = hatchling.WheelBuilder(str(ROOT)).build(directory=str(out), versions=["standard"])
    return zipfile.ZipFile(path)


def test_the_wheel_carries_the_skill(wheel):
    packaged = wheel.read(f"airflow_provider_coalesce/{SKILL}")
    assert packaged == (ROOT / SKILL).read_bytes()


def test_the_wheel_has_the_console_script(wheel):
    (entry_points,) = [n for n in wheel.namelist() if n.endswith(".dist-info/entry_points.txt")]
    text = wheel.read(entry_points).decode()
    assert "airflow-provider-coalesce = airflow_provider_coalesce.cli:main" in text
