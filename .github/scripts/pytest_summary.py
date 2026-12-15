"""Write a pytest run's results, from its --junitxml file, to the GitHub Actions job summary.

    python .github/scripts/pytest_summary.py RESULTS.xml --title TITLE [--note TEXT] [--checks]
        [--packages NAME ...] [--redact ENV_VAR ...]

It counts the passed, failed, errored and skipped tests and names each failure with the first line of its
message. With --checks it lists every test instead, as a sentence made from its name, for suites whose test
names say what they check. --packages adds the installed versions of those distributions. Values of the
environment variables named by --redact, and of any whose name looks like a credential, are replaced with ***.
It uses only the standard library, and writes to stdout when GITHUB_STEP_SUMMARY isn't set.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import xml.etree.ElementTree as ET
from importlib import metadata
from pathlib import Path

CREDENTIAL = re.compile(r"KEY|TOKEN|SECRET|PASSWORD", re.IGNORECASE)
ICONS = {"passed": "✅", "failed": "❌", "error": "❌", "skipped": "⏭️"}


def outcome(case: ET.Element) -> tuple[str, str]:
    """``(outcome, first line of its message)`` for a ``<testcase>``."""
    for tag, name in (("failure", "failed"), ("error", "error"), ("skipped", "skipped")):
        found = case.find(tag)
        if found is not None:
            message = found.get("message") or (found.text or "")
            return name, message.strip().splitlines()[0] if message.strip() else ""
    return "passed", ""


def sentence(name: str) -> str:
    """``test_the_task_reads_x[param]`` -> ``the task reads x [param]``."""
    name, _, param = name.partition("[")
    text = name.removeprefix("test_").replace("_", " ")
    return f"{text} [{param}" if param else text


def redactor(names: list[str]):
    secrets = {
        value
        for key, value in os.environ.items()
        if (key in names or CREDENTIAL.search(key)) and len(value) >= 4
    }

    def redact(text: str) -> str:
        for value in sorted(secrets, key=len, reverse=True):
            text = text.replace(value, "***")
        return text

    return redact


def code(text: str, limit: int = 200) -> str:
    """Inline code, short enough for a summary line, that can't break out of its backticks."""
    text = text if len(text) <= limit else text[: limit - 1] + "…"
    return "`" + text.replace("`", "'") + "`"


def version(name: str) -> str:
    try:
        return f"{name} {metadata.version(name)}"
    except metadata.PackageNotFoundError:
        return f"{name} (not installed)"


def summarize(args: argparse.Namespace) -> str:
    redact = redactor(args.redact)
    lines = []
    results = Path(args.results)
    if not results.exists():
        lines += [f"### ⚠️ {args.title}", "", "No test results: pytest didn't run, so an earlier step failed."]
        if args.note:
            lines += ["", args.note]
        return redact("\n".join(lines)) + "\n"

    cases = list(ET.parse(results).getroot().iter("testcase"))
    outcomes = [(case, *outcome(case)) for case in cases]
    counts = {key: sum(1 for _, result, _ in outcomes if result == key) for key in ICONS}
    seconds = sum(float(case.get("time") or 0) for case in cases)
    broken = counts["failed"] + counts["error"]
    icon = "❌" if broken else ("✅" if counts["passed"] else "⚠️")

    tally = f"{counts['passed']} passed, {counts['failed']} failed, {counts['skipped']} skipped"
    if counts["error"]:
        tally += f", {counts['error']} errors"
    lines += [f"### {icon} {args.title}", "", f"{tally} in {seconds:.1f}s.", ""]
    if args.packages:
        lines += [" · ".join(version(name) for name in args.packages), ""]
    if args.note:
        lines += [args.note, ""]

    if args.checks:
        lines += [f"- {ICONS[result]} {sentence(case.get('name', ''))}" for case, result, _ in outcomes]
        lines.append("")
    failures = [(case, message) for case, result, message in outcomes if result in ("failed", "error")]
    if failures:
        lines += ["**Failed:**", ""]
        for case, message in failures:
            node = f"{case.get('classname', '')}::{case.get('name', '')}"
            lines.append(f"- {code(node)}" + (f": {code(message)}" if message else ""))
        lines.append("")
    return redact("\n".join(lines))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("results", help="pytest's --junitxml file")
    parser.add_argument("--title", required=True)
    parser.add_argument("--note", help="a line of Markdown under the title")
    parser.add_argument("--checks", action="store_true", help="list every test as what it checks")
    parser.add_argument("--packages", nargs="*", default=[], help="distributions whose versions to show")
    parser.add_argument("--redact", nargs="*", default=[], help="environment variables whose values to hide")
    text = summarize(parser.parse_args())
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as summary:
            summary.write(text + "\n")
    else:
        sys.stdout.write(text + "\n")


if __name__ == "__main__":
    main()
