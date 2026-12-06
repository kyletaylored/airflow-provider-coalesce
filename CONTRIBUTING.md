# Contributing

## Development

```bash
uv venv && source .venv/bin/activate
uv pip install -c "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt" \
  "apache-airflow==3.4.0" apache-airflow-providers-openlineage -e . pytest jsonschema ruff
AIRFLOW_HOME="$(mktemp -d)" pytest
ruff check . && ruff format --check .
```

The tests need no Coalesce account: they run against a fake API that answers with fixtures shaped like Coalesce's responses (`tests/fixtures/`). CI runs them on Airflow 2.11 and 3.0 through 3.4, each with the OpenLineage provider that release's constraints pin.

## Releasing

Releases go to PyPI from `.github/workflows/release.yml` through [Trusted Publishing](https://docs.pypi.org/trusted-publishers/), so the repository holds no PyPI token.

1. Set `__version__` in `src/airflow_provider_coalesce/__init__.py`, move the CHANGELOG's entries under that version, and merge to `main`.
2. Optionally, run the Release workflow by hand (Actions → Release → Run workflow) to publish that build to TestPyPI first, then try `pip install -i https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ airflow-provider-coalesce`.
3. Publish a GitHub release whose tag is `v` plus the version, e.g. `v0.1.0`. The workflow builds the sdist and wheel, fails if the tag doesn't match `__version__`, and uploads them to PyPI.

The PyPI project trusts this repository's `release.yml` in the `pypi` environment, and TestPyPI the same file in the `testpypi` environment. Renaming the workflow file or either environment breaks publishing until the publisher on PyPI is updated to match.
