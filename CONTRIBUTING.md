# Contributing

## Development

```bash
uv venv && source .venv/bin/activate
uv pip install -c "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt" \
  "apache-airflow==3.4.0" apache-airflow-providers-openlineage -e . pytest jsonschema hatchling ruff
AIRFLOW_HOME="$(mktemp -d)" pytest
ruff check . && ruff format --check .
```

The tests need no Coalesce account: they run against a fake API that answers with fixtures shaped like Coalesce's responses (`tests/fixtures/`). CI runs them on Airflow 2.11 and 3.0 through 3.4, each with the OpenLineage provider that release's constraints pin.

`tests/marquez` checks the lineage end to end in [Marquez](https://marquezproject.ai), an open-source OpenLineage backend. It runs a DAG with `CoalesceRunOperator` against the fake API, served over HTTP, with an HTTP transport to Marquez, then reads the lineage back from Marquez's API. It needs Docker and Airflow 3 with the OpenLineage provider, so plain `pytest` leaves it out. To run it:

```bash
tests/marquez/run.sh
```

The script starts Marquez 0.50.0 and its Postgres with `tests/marquez/docker-compose.yml`, waits for Marquez's healthcheck, runs `pytest -m marquez tests/marquez` and stops them. `KEEP_MARQUEZ=1` leaves Marquez running, with its API on http://localhost:5000. CI runs the same script on every pull request, on Airflow 3.4.0.

## Releasing

Releases are cut by [release-please](https://github.com/googleapis/release-please) from `.github/workflows/release.yml`, and go to PyPI through [Trusted Publishing](https://docs.pypi.org/trusted-publishers/), so the repository holds no PyPI token.

1. Write commit messages as [Conventional Commits](https://www.conventionalcommits.org/): `feat:` for a new feature, `fix:` for a bug fix, `docs:`, `perf:`, `refactor:` and so on, with `!` or a `BREAKING CHANGE:` footer for a breaking change. release-please reads them to pick the next version and write the changelog: `feat` goes under Added, `fix` under Fixed, `perf`, `refactor` and `deps` under Changed, `revert` under Removed and `docs` under Documentation. `ci`, `chore`, `test`, `build` and `style` commits are left out. Squash-merge pull requests, with the PR title as the commit message: a merge commit lists each change twice, since release-please reads both the branch's commits and the merge commit, whose body is the PR title, and it has no setting to skip merge commits.
2. On every push to `main`, release-please opens or updates a release PR, titled like `chore(main): release 0.1.1`. It sets `__version__` in `src/airflow_provider_coalesce/__init__.py`, adds the new version's entries to `CHANGELOG.md` and updates `.release-please-manifest.json`. That PR is the list of unreleased changes.
3. Optionally, run the Release workflow by hand on the release PR's branch (Actions → Release → Run workflow) to publish that build to TestPyPI first, then try `pip install -i https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ airflow-provider-coalesce`.
4. Merge the release PR. release-please tags the merge `vX.Y.Z` and creates the GitHub release, and the same workflow run builds the sdist and wheel, checks that the built version matches the tag, and uploads them to PyPI.

To release a specific version, add a `Release-As: x.y.z` footer to a commit, or set `release-as` for the package in `release-please-config.json` and remove it once that version ships.

The PyPI project trusts this repository's `release.yml` in the `pypi` environment, and TestPyPI the same file in the `testpypi` environment. Renaming the workflow file or either environment breaks publishing until the publisher on PyPI is updated to match.
