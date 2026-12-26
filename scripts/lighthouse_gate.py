#!/usr/bin/env python3
"""Assert Lighthouse category scores and zero-score audits.

CI step (lighthouse-weekly workflow) and local check:

    python3 scripts/lighthouse_gate.py /tmp/lh/1.json /tmp/lh/2.json

For each Lighthouse JSON report: every scored category (performance,
accessibility, best-practices, seo) must be >= 0.90, and no
binary/numeric audit may score 0 (errors-in-console included — it is
what catches CSP-blocked inline script/style in a real browser).
Informative/notApplicable/manual audits scoring 0 are ignored.
Handles both the Lighthouse <=12 wrapper (`lighthouseResult` key) and
the LH13 top-level result shape. Exit 1 if any gate fails.
"""

import json
import sys
from pathlib import Path

CATEGORIES = ("performance", "accessibility", "best-practices", "seo")
MIN_SCORE = 0.90


def unwrap(report: dict) -> dict:
    return report.get("lighthouseResult") or report


def failures_for(result: dict) -> list[str]:
    """Gate failures for one unwrapped Lighthouse result."""
    failures = []
    for name in CATEGORIES:
        score = result["categories"][name]["score"]
        if score is None or score < MIN_SCORE:
            failures.append(f"category {name}: {score} (< {MIN_SCORE})")
    for aid, audit in result["audits"].items():
        if audit.get("score") == 0 and audit.get("scoreDisplayMode") in (
            "binary",
            "numeric",
        ):
            failures.append(f"failing audit: {aid} — {audit.get('title')}")
    return failures


def evaluate(result: dict) -> tuple[bool, list[str]]:
    """Return (passed, report_lines) for one unwrapped Lighthouse result."""
    lines = [f"== {result.get('finalDisplayedUrl') or result.get('finalUrl', '?')}"]
    for name in CATEGORIES:
        score = result["categories"][name]["score"]
        lines.append(f"  {name}: {None if score is None else round(score * 100)}")
    failures = failures_for(result)
    lines.extend(f"  {failure}" for failure in failures)
    return not failures, lines


def main(argv: list[str] | None = None) -> int:
    paths = sys.argv[1:] if argv is None else argv
    if not paths:
        print("usage: lighthouse_gate.py <report.json> [...]", file=sys.stderr)
        return 2
    failed = False
    for path in paths:
        report = json.loads(Path(path).read_text(encoding="utf8"))
        passed, lines = evaluate(unwrap(report))
        print("\n".join(lines))
        failed = failed or not passed
    if failed:
        print("Lighthouse gate FAILED")
        return 1
    print("Lighthouse gate OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
