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

`tests/lineage` checks the lineage end to end in three OpenLineage backends. Each test runs the same DAG, `tests/lineage/dags/coalesce_lineage.py` (a `CoalesceRunOperator` against the fake API served over HTTP, then a short task), with `airflow dags test` on Airflow 3 and that backend's transport, then reads the lineage back from the backend's API. They need Airflow 3 with the OpenLineage provider, and a running backend, so plain `pytest` leaves them out (they're marked `lineage`). `tests/lineage/harness.py` holds what they share. CI runs each in its own reusable workflow, `.github/workflows/lineage-<backend>.yml`, which `ci.yml` calls, and which can also be run by hand. `ci.yml` runs on every pull request, and on every push to `main` through `release.yml`, which runs it before anything else. Each CI job writes a short summary to its workflow run's page: the lint results, each test leg's versions and counts, what each lineage test checked, and the built files; `.github/scripts` has the helpers.

| Backend | Run it | What it needs |
|---|---|---|
| [Marquez](https://marquezproject.ai) 0.50.0 | `tests/lineage/marquez/run.sh` | Docker. Starts Marquez and Postgres with `tests/lineage/marquez/docker-compose.yml`. |
| [DataHub](https://datahub.com) v1.9.1 | `tests/lineage/datahub/run.sh` | Docker with about 4 GB of memory, and git. Starts what GMS needs from that release's `quickstart-postgres` profile: Postgres (which GMS also uses as its queue, instead of Kafka), OpenSearch and the system-update job, without auth, the frontend or the actions service. |
| Datadog Data Jobs Monitoring | `tests/lineage/datadog/run.sh` | `DD_API_KEY`, `DD_APP_KEY` and `DD_SITE`. Sends the events with OpenLineage's `datadog` transport and reads the spans back with the Spans search API. Nothing runs locally. |

Each script starts its backend, waits for it, runs `pytest -m lineage tests/lineage/<backend>` and stops it; `KEEP_MARQUEZ=1` and `KEEP_DATAHUB=1` leave the backend running. Extra arguments go to pytest.

The DataHub test checks the task's DataJob and tables, and a DataJob per node beside it. DataHub 1.9 doesn't nest child jobs under their parent, so it doesn't check for that.

The Datadog workflow needs three repository secrets, and skips with a notice when they're missing, as they are on pull requests from forks:

- `DD_API_KEY`: an API key, to send the events.
- `DD_APP_KEY`: an application key, to read the spans back. It only needs the `apm_read` scope.
- `DD_SITE`: the Datadog site, for example `us3.datadoghq.com`.

Each run sends to its own OpenLineage namespace, `ci-<run id>-<attempt>`, which Datadog uses as the spans' `env`.

## Releasing

Releases are cut by [release-please](https://github.com/googleapis/release-please) from `.github/workflows/release.yml`, and go to PyPI through [Trusted Publishing](https://docs.pypi.org/trusted-publishers/), so the repository holds no PyPI token. Each push to `main` runs CI first, from `release.yml`, and nothing is released, and the release PR isn't updated, unless it passes.

1. Write commit messages as [Conventional Commits](https://www.conventionalcommits.org/): `feat:` for a new feature, `fix:` for a bug fix, `docs:`, `perf:`, `refactor:` and so on, with `!` or a `BREAKING CHANGE:` footer for a breaking change. release-please reads them to pick the next version and write the changelog: `feat` goes under Added, `fix` under Fixed, `perf`, `refactor` and `deps` under Changed, `revert` under Removed and `docs` under Documentation. `ci`, `chore`, `test`, `build` and `style` commits are left out. Pull requests are squash-merged, with the PR title as the commit message and a blank body, so the PR title is what release-please reads. The repository has merge commits turned off: release-please would read both the branch's commits and the merge commit, and list each change twice, and it has no setting to skip merge commits. Rebase merges are still allowed, but they put every branch commit in the changelog.
2. On every push to `main` that passes CI, release-please opens or updates a release PR, titled like `chore(main): release 0.1.1`. It sets `__version__` in `src/airflow_provider_coalesce/__init__.py`, adds the new version's entries to `CHANGELOG.md` and updates `.release-please-manifest.json`. That PR is the list of unreleased changes.
3. Optionally, run the Release workflow by hand on the release PR's branch (Actions → Release → Run workflow) to publish that build to TestPyPI first, then try `pip install -i https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ airflow-provider-coalesce`.
4. Merge the release PR. The workflow run for the merge commit runs CI on it, then release-please tags it `vX.Y.Z` and creates the GitHub release, and the same run builds the sdist and wheel, checks that the built version matches the tag, and uploads them to PyPI. Only that run can release it, so a later commit's run never publishes a merge that CI didn't pass. The next release PR opens on the next push after the release.

If CI fails on the release PR's merge commit, nothing is released, and release-please won't open another release PR while that one is merged but untagged. For a flake, re-run the failed jobs of that workflow run. For a real failure, open a PR that reverts the release PR's merge and fixes the failure, titled as a `chore:` so the revert stays out of the changelog, merge it, then remove the `autorelease: pending` label from the merged release PR. release-please then proposes the same version again, with the fix in it.

To release a specific version, add a `Release-As: x.y.z` footer to a commit, or set `release-as` for the package in `release-please-config.json` and remove it once that version ships.

The PyPI project trusts this repository's `release.yml` in the `pypi` environment, and TestPyPI the same file in the `testpypi` environment. Renaming the workflow file or either environment breaks publishing until the publisher on PyPI is updated to match.
