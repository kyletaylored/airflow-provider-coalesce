"""``python -m airflow_provider_coalesce``: print the setup instructions, check a setup, preview a run's lineage.

- ``instructions`` prints the agent skill (``SKILL.md``) that ships with this version.
- ``check`` checks that Airflow registers the provider, OpenLineage has a transport, the Coalesce connection
  and token work, the environment and job exist, and the Snowflake connection builds run credentials. It
  exits 1 if any check fails.
- ``lineage`` reads a finished run from Coalesce and prints the lineage the operator reports for it. It
  exits 1 if the run would report none.

``check`` and ``lineage`` only read from Coalesce, and print no secrets.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import re
import sys
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow_provider_coalesce import __version__

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from airflow_provider_coalesce.hooks.coalesce import CoalesceHook

SKILL_NAME = "airflow-provider-coalesce"
PACKAGE = "airflow-provider-coalesce"

PASS, WARN, FAIL, SKIP = "PASS", "WARN", "FAIL", "SKIP"

HOST_FIX = (
    "Set the connection's host to your Coalesce region's base URL, such as https://app.coalescesoftware.io, "
    "with no spaces or line breaks."
)


@dataclass
class Result:
    status: str
    name: str
    message: str
    fix: str | None = None


# --- instructions -----------------------------------------------------------------------------------------


def skill_text() -> str:
    """The agent skill: the copy in the installed wheel, else the one in a source checkout's ``skills/``."""
    packaged = resources.files("airflow_provider_coalesce") / "skills" / SKILL_NAME / "SKILL.md"
    if packaged.is_file():
        return packaged.read_text(encoding="utf-8")
    # An editable install runs from the source tree, which has skills/ at its root instead.
    source = Path(__file__).resolve().parents[2] / "skills" / SKILL_NAME / "SKILL.md"
    if source.is_file():
        return source.read_text(encoding="utf-8")
    raise FileNotFoundError(f"SKILL.md isn't in this installation of {PACKAGE} {__version__}")


# --- connections ------------------------------------------------------------------------------------------


def get_connection(conn_id: str) -> Any:
    """An Airflow connection from any secrets backend, environment variable or the metadata database.

    On Airflow 3, ``BaseHook.get_connection`` outside a task doesn't read the metadata database, so this
    uses the core ``Connection`` model, which does on both 2.x and 3.x.
    """
    from airflow.models.connection import Connection

    return Connection.get_connection_from_secrets(conn_id)


def make_hook(coalesce_conn_id: str) -> CoalesceHook:
    """A CoalesceHook for the connection, resolved with ``get_connection``."""
    from airflow_provider_coalesce.hooks.coalesce import DEFAULT_BASE_URL, CoalesceHook

    conn = get_connection(coalesce_conn_id)
    if not conn.password:
        raise ValueError(f"connection {coalesce_conn_id!r} has no password (the Coalesce API token)")
    return CoalesceHook(
        coalesce_conn_id, base_url=conn.host or DEFAULT_BASE_URL, token=conn.password, retries=1
    )


def redact(text: object, *secrets: str | None) -> str:
    """Text that's safe to print: one line, without the given secrets or credentials in URLs."""
    text = str(text)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    text = re.sub(r"(\w+://)[^/\s@]*@", r"\1***@", text)
    return " ".join(text.split())[:300]


def _error(exc: Exception, *secrets: str | None) -> str:
    """``Type: message`` for an exception, redacted."""
    detail = redact(exc, *secrets)
    return f"{type(exc).__name__}: {detail}" if detail else type(exc).__name__


def hook_token(hook: CoalesceHook | None) -> str | None:
    """The token the hook authenticates with, to redact from messages; None if it has none yet."""
    if hook is None:
        return None
    try:
        return hook._credentials[1]
    except Exception:
        return None


def _not_found(exc: Exception) -> bool:
    # airflow.exceptions on 2.x, airflow.sdk.exceptions on 3.x.
    return type(exc).__name__ == "AirflowNotFoundException"


# --- check ------------------------------------------------------------------------------------------------


def check_provider() -> Result:
    try:
        import airflow
        from airflow.providers_manager import ProvidersManager
    except ImportError as exc:
        return Result(
            FAIL,
            "provider",
            f"Airflow isn't importable: {exc}",
            "Run this with the Python that Airflow runs on.",
        )
    manager = ProvidersManager()
    info = manager.providers.get(PACKAGE)
    if info is None:
        return Result(
            FAIL,
            "provider",
            f"Airflow {airflow.__version__} doesn't list {PACKAGE}",
            f"Install {PACKAGE} into the same environment as Airflow, then rerun.",
        )
    try:  # Airflow 3.2+: hooks moved to the Task SDK's providers manager
        from airflow.sdk.providers_manager_runtime import ProvidersManagerTaskRuntime

        hooks = ProvidersManagerTaskRuntime().hooks
    except ImportError:
        hooks = manager.hooks
    hook = hooks.get("coalesce")
    if hook is None:
        return Result(
            FAIL,
            "provider",
            f"Airflow {airflow.__version__} lists {PACKAGE} {info.version} but not its coalesce connection type",
            f"Reinstall {PACKAGE}; another package may define the coalesce connection type.",
        )
    return Result(
        PASS, "provider", f"{PACKAGE} {info.version} is registered with Airflow {airflow.__version__}"
    )


def check_openlineage() -> Result:
    try:
        from airflow.providers.openlineage import conf
    except ImportError:
        return Result(
            WARN,
            "openlineage",
            "The OpenLineage provider isn't installed, so runs report no lineage",
            f"For lineage, install {PACKAGE}[openlineage] and configure a transport.",
        )
    try:
        if conf.is_disabled():
            return Result(
                WARN,
                "openlineage",
                "OpenLineage is disabled, or has no transport configured, so runs report no lineage",
                "For lineage, set [openlineage] transport or config_path (or OPENLINEAGE_URL) for every "
                "Airflow component.",
            )
        transport = conf.transport()
    except Exception as exc:
        return Result(
            WARN,
            "openlineage",
            f"Couldn't read the OpenLineage configuration ({type(exc).__name__})",
            "Check the [openlineage] section of the Airflow configuration.",
        )
    if transport.get("type"):
        where = f"transport: {transport['type']}"
    elif conf.config_path(check_legacy_env_var=True):
        where = "transport from its config file"
    elif getattr(conf, "config_conn_id", None) and conf.config_conn_id():  # newer providers only
        where = "transport from its config connection"
    else:
        where = "transport from OPENLINEAGE_URL"
    return Result(PASS, "openlineage", f"OpenLineage is enabled ({where})")


def check_coalesce(coalesce_conn_id: str) -> tuple[Result, CoalesceHook | None]:
    import httpx

    from airflow_provider_coalesce.hooks.coalesce import CoalesceApiError

    try:
        hook = make_hook(coalesce_conn_id)
    except Exception as exc:
        if _not_found(exc):
            message = f"There's no Airflow connection {coalesce_conn_id!r}"
        else:
            message = f"Couldn't read connection {coalesce_conn_id!r} ({_error(exc)})"
        return Result(
            FAIL,
            "coalesce",
            message,
            "Create a coalesce connection: host = your Coalesce base URL, password = an API token "
            "(Deploy → Generate Access Token), in your secrets backend or an AIRFLOW_CONN_ variable.",
        ), None
    token = hook_token(hook)
    host = redact(hook.base_url, token)
    try:
        hook._request("GET", "/api/v1/environments", params={"limit": 1})
    except CoalesceApiError as exc:
        if exc.status_code in (401, 403):
            fix = "Generate a new token in Coalesce (Deploy → Generate Access Token) and set it as the password."
        else:
            fix = "Set the connection's host to the base URL of your Coalesce region."
        return Result(FAIL, "coalesce", f"Coalesce at {host} answered {redact(exc, token)}", fix), None
    except httpx.HTTPError as exc:
        return Result(
            FAIL,
            "coalesce",
            f"Couldn't reach Coalesce at {host} ({type(exc).__name__})",
            "Check the connection's host, and that this machine can reach it.",
        ), None
    except Exception as exc:
        # For example httpx.InvalidURL, for a host with a space or line break in it.
        return Result(
            FAIL, "coalesce", f"Couldn't call Coalesce at {host} ({_error(exc, token)})", HOST_FIX
        ), None
    return Result(
        PASS, "coalesce", f"Connection {coalesce_conn_id!r} reaches {host}, and its token works"
    ), hook


def _lookup(name: str, read: Callable[[], Any], what: str, fix: str) -> Result:
    from airflow_provider_coalesce.hooks.coalesce import CoalesceApiError

    try:
        found = read()
    except CoalesceApiError as exc:
        if exc.status_code in (400, 404):
            return Result(FAIL, name, f"Coalesce has no {what} for this token ({exc.status_code})", fix)
        return Result(FAIL, name, f"Couldn't read {what}: {redact(exc)}", fix)
    except Exception as exc:
        return Result(FAIL, name, f"Couldn't read {what} ({_error(exc)})", fix)
    label = found.get("name") if isinstance(found, dict) else None
    return Result(PASS, name, f"{what[0].upper()}{what[1:]} exists" + (f": {label}" if label else ""))


def check_environment(hook: CoalesceHook, environment_id: str) -> Result:
    return _lookup(
        "environment",
        lambda: hook.get_environment(environment_id),
        f"environment {environment_id}",
        "Find the environment ID in Coalesce under Build Settings → Environments, or in the Deploy page's URL.",
    )


def check_job(hook: CoalesceHook, environment_id: str, job_id: str) -> Result:
    return _lookup(
        "job",
        lambda: hook.get_job(environment_id, job_id),
        f"job {job_id} in environment {environment_id}",
        "Find the job ID on Coalesce's Deploy page, after selecting the environment.",
    )


def check_snowflake(snowflake_conn_id: str) -> Result:
    from airflow_provider_coalesce.snowflake import snowflake_account, snowflake_user_credentials

    fix = (
        "Create a snowflake connection with the login Coalesce runs as, and a private key "
        "(private_key_content or private_key_file) or a password."
    )
    try:
        conn = get_connection(snowflake_conn_id)
    except Exception as exc:
        if _not_found(exc):
            return Result(FAIL, "snowflake", f"There's no Airflow connection {snowflake_conn_id!r}", fix)
        # The error could quote the connection's extras, which hold the key, so only its type is printed.
        return Result(
            FAIL, "snowflake", f"Couldn't read connection {snowflake_conn_id!r} ({type(exc).__name__})", fix
        )
    try:
        credentials = snowflake_user_credentials(conn)
    except Exception as exc:
        # The exception could quote the key, so only its type is printed.
        return Result(
            FAIL,
            "snowflake",
            f"Couldn't read the private key of {snowflake_conn_id!r} ({type(exc).__name__})",
            "Set private_key_content to the PEM or base64 of it, or private_key_file to a readable path.",
        )
    if not credentials.get("snowflakeUsername"):
        return Result(
            FAIL,
            "snowflake",
            f"Connection {snowflake_conn_id!r} has no login",
            "Set the login to the Snowflake user Coalesce runs as.",
        )
    auth = credentials["snowflakeAuthType"]
    if auth == "Basic" and not credentials.get("snowflakePassword"):
        return Result(
            FAIL,
            "snowflake",
            f"Connection {snowflake_conn_id!r} has neither a private key nor a password",
            "Add a private key (private_key_content or private_key_file), or a password.",
        )
    details = [
        label
        for label, field in (("role", "snowflakeRole"), ("warehouse", "snowflakeWarehouse"))
        if field in credentials
    ]
    if snowflake_account(conn):
        details.append("account")
    message = (
        f"Connection {snowflake_conn_id!r} builds {'key-pair' if auth == 'KeyPair' else 'basic'} credentials"
    )
    if details:
        message += f", with {_join(details)}"
    return Result(PASS, "snowflake", message)


def _guard(name: str, fix: str, check: Callable[[], Any]) -> Any:
    """Run a check; an exception it didn't expect becomes a FAIL, so the other checks still run."""
    try:
        return check()
    except Exception as exc:
        return Result(FAIL, name, f"Unexpected error ({_error(exc)})", fix)


def run_checks(args: argparse.Namespace) -> list[Result]:
    results = [
        _guard(
            "provider", f"Run this with the Python Airflow runs on, with {PACKAGE} installed.", check_provider
        ),
        _guard(
            "openlineage", "Check the [openlineage] section of the Airflow configuration.", check_openlineage
        ),
    ]
    coalesce = _guard("coalesce", HOST_FIX, lambda: check_coalesce(args.coalesce_conn_id))
    coalesce, hook = (coalesce, None) if isinstance(coalesce, Result) else coalesce
    results.append(coalesce)
    if args.job_id and not args.environment_id:
        results.append(
            Result(FAIL, "job", "--job-id needs --environment-id", "Pass the job's environment ID too.")
        )
    elif hook is None:
        for name, given in (("environment", args.environment_id), ("job", args.job_id)):
            if given:
                results.append(Result(SKIP, name, "Skipped: the Coalesce connection doesn't work"))
    else:
        if args.environment_id:
            results.append(check_environment(hook, args.environment_id))
        if args.job_id:
            results.append(check_job(hook, args.environment_id, args.job_id))
    if args.snowflake_conn_id:
        fix = "Check the Snowflake connection's login, password and extras."
        results.append(_guard("snowflake", fix, lambda: check_snowflake(args.snowflake_conn_id)))
    else:
        results.append(Result(SKIP, "snowflake", "Skipped: no --snowflake-conn-id"))
    return results


def print_results(results: Sequence[Result]) -> None:
    for result in results:
        print(f"{result.status:<5} {result.name:<12} {result.message}")
        if result.fix and result.status in (FAIL, WARN):
            print(f"{'':<5} {'':<12} fix: {result.fix}")
    failed = sum(r.status == FAIL for r in results)
    warned = sum(r.status == WARN for r in results)
    print()
    print(
        f"{failed} failed, {warned} warning{'' if warned == 1 else 's'}"
        if failed or warned
        else "All checks passed"
    )


# --- lineage ----------------------------------------------------------------------------------------------


def lineage_report(args: argparse.Namespace, hook: CoalesceHook) -> tuple[dict[str, Any], list[str]]:
    """What the operator reports for the run, and the reasons it would report nothing."""
    from airflow_provider_coalesce.lineage import read_run_graph, snowflake_namespace
    from airflow_provider_coalesce.snowflake import snowflake_account

    graph = read_run_graph(hook, args.environment_id, args.run_id)
    account = graph.account or args.snowflake_account
    if not account and args.snowflake_conn_id:
        account = snowflake_account(get_connection(args.snowflake_conn_id))
    problems = []
    if not account:
        problems.append(
            "Coalesce doesn't report the run's Snowflake account, so its tables can't be named: "
            "pass --snowflake-conn-id or --snowflake-account"
        )
    if not graph.outputs:
        problems.append("No node in the run completed, so there are no output tables")
    report = {
        "run_id": graph.run_id,
        "environment_id": graph.environment_id,
        "namespace": snowflake_namespace(account) if account else None,
        "inputs": graph.inputs,
        "outputs": [{"name": n.table, "rows": n.rows} for n in graph.outputs],
        "child_jobs": [
            {
                "name": f"{n.location}.{n.name}",
                "state": n.state,
                "inputs": list(n.inputs),
                "output": n.table,
            }
            for n in graph.nodes
            if n.completed or n.failed
        ],
    }
    return report, problems


def print_lineage(report: dict[str, Any], problems: Sequence[str]) -> None:
    print(f"Coalesce run {report['run_id']} in environment {report['environment_id']}")
    print(f"Namespace: {report['namespace'] or '(none)'}")
    print("Task inputs:")
    for name in report["inputs"] or ["(none)"]:
        print(f"  {name}")
    print("Task outputs:")
    for output in report["outputs"] or [{"name": "(none)", "rows": None}]:
        rows = f" ({output['rows']} rows inserted)" if output["rows"] is not None else ""
        print(f"  {output['name']}{rows}")
    print("Child jobs, named <dag_id>.<task_id>.<LOCATION>.<NODE>:")
    for job in report["child_jobs"] or [{"name": "(none)", "state": None, "inputs": [], "output": None}]:
        if job["state"] is None:
            print(f"  {job['name']}")
            continue
        print(
            f"  {job['name']} ({job['state']}): {', '.join(job['inputs']) or '(no inputs)'} -> {job['output']}"
        )
    for problem in problems:
        print(f"No lineage: {problem}")


# --- main -------------------------------------------------------------------------------------------------


def _join(items: Sequence[str]) -> str:
    return items[0] if len(items) == 1 else f"{', '.join(items[:-1])} and {items[-1]}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m airflow_provider_coalesce",
        description=f"{PACKAGE}: set-up instructions for agents, a setup check, and a run's lineage.",
    )
    parser.add_argument("--version", action="version", version=f"{PACKAGE} {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("instructions", help="Print the setup instructions (SKILL.md) for this version.")

    check = commands.add_parser("check", help="Check the provider, OpenLineage and the connections.")
    check.add_argument("--coalesce-conn-id", default="coalesce_default", help="Default: coalesce_default.")
    check.add_argument(
        "--snowflake-conn-id", help="The Snowflake connection the operator sends credentials from."
    )
    check.add_argument("--environment-id", help="Check that this Coalesce environment exists.")
    check.add_argument("--job-id", help="Check that this job exists in the environment.")

    lineage = commands.add_parser(
        "lineage", help="Print the lineage the operator reports for a finished run."
    )
    lineage.add_argument("--environment-id", required=True, help="The environment the run ran in.")
    lineage.add_argument("--run-id", required=True, help="The run ID (runCounter) the task returned.")
    lineage.add_argument("--coalesce-conn-id", default="coalesce_default", help="Default: coalesce_default.")
    lineage.add_argument("--snowflake-conn-id", help="Read the Snowflake account from this connection.")
    lineage.add_argument("--snowflake-account", help="The Snowflake account, if Coalesce doesn't report it.")
    lineage.add_argument("--json", action="store_true", help="Print JSON instead of text.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "instructions":
        sys.stdout.write(skill_text())
        return 0
    # httpx logs each request at INFO, which Airflow 2's logging config sends to stdout.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    # Airflow, imported from here on, logs to stdout. Send that to stderr, so stdout has only the output.
    with contextlib.redirect_stdout(sys.stderr):
        if args.command == "check":
            results = run_checks(args)
        else:
            hook = None
            try:
                hook = make_hook(args.coalesce_conn_id)
                report, problems = lineage_report(args, hook)
            except Exception as exc:
                print(f"Couldn't read Coalesce run {args.run_id} ({_error(exc, hook_token(hook))})")
                print(
                    f"To find out why, run: python -m airflow_provider_coalesce check --coalesce-conn-id {args.coalesce_conn_id}"
                )
                return 1
    if args.command == "check":
        print_results(results)
        return 1 if any(r.status == FAIL for r in results) else 0
    if args.json:
        print(json.dumps({**report, "problems": list(problems)}, indent=2))
    else:
        print_lineage(report, problems)
    return 1 if problems else 0
