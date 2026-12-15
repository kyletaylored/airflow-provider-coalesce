# Agent notes

Notes for coding agents working on this repository. To install the provider in an Airflow project instead, see [skills/airflow-provider-coalesce/SKILL.md](skills/airflow-provider-coalesce/SKILL.md).

- **Tests:** `AIRFLOW_HOME="$(mktemp -d)" pytest`. They need no Coalesce account: `tests/conftest.py` has a fake API that answers from `tests/fixtures/`. [CONTRIBUTING.md](CONTRIBUTING.md) shows how to set up a virtualenv with Airflow's constraints. CI runs them on Airflow 2.11 and 3.0 through 3.4. `tests/lineage/<backend>/run.sh` runs the end-to-end lineage tests against Marquez, DataHub or Datadog; they need a running backend, and plain `pytest` skips them.
- **Lint:** `ruff check . && ruff format --check .`.
- **Commits and PR titles:** [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `chore:` and so on). release-please reads them to pick the next version and write `CHANGELOG.md`, so don't edit the changelog or `__version__` by hand. Pull requests are squash-merged with their title as the commit message (merge commits are turned off), so the PR title must be a Conventional Commit.
- **The agent skill:** `skills/airflow-provider-coalesce/SKILL.md` is the only copy. The wheel bundles it (see `[tool.hatch.build.targets.wheel.force-include]` in `pyproject.toml`), and `python -m airflow_provider_coalesce instructions` prints it. Keep it under 500 lines, and keep its commands in step with `src/airflow_provider_coalesce/cli.py`.
- **Keep it vendor-neutral:** the package is for anyone using Airflow, Coalesce and OpenLineage. Describe lineage in OpenLineage terms, not in terms of one lineage backend.
- **Coalesce's API:** only call endpoints in [Coalesce's API reference](https://docs.coalesce.io/docs/api/coalesce/get-environments).
