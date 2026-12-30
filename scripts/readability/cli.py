"""Command-line behavior for readability budget checks."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any

from .source_files import collect_issues

DEFAULT_CONFIG = "readability-budget.json"
DEFAULT_BASELINE = "readability-baseline.json"
_GROWTH_METRIC_BY_CATEGORY = {
    "deep_nesting": "depth",
    "long_functions": "lines",
    "too_many_locals": "locals",
    "too_many_parameters": "parameters",
}


def build_snapshot(
    repo_root: Path,
    config: dict[str, Any],
    base_revision: str | None = None,
) -> dict[str, Any]:
    """Build the deterministic readability snapshot used for gating."""
    issues_by_category = collect_issues(repo_root, config, base_revision)
    return {
        "version": 1,
        "rules": _rules_snapshot(config),
        "thresholds": config["thresholds"],
        "issues": {
            category: [issue.to_json() for issue in values] for category, values in sorted(issues_by_category.items())
        },
        "issue_counts": {category: len(values) for category, values in sorted(issues_by_category.items())},
    }


def parse_args(argv: list[str]) -> argparse.Namespace:
    """Parse CLI flags for checking or refreshing readability baselines."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--baseline", default=DEFAULT_BASELINE)
    parser.add_argument("--base", help="Git revision used for huge-file growth checks")
    parser.add_argument("--write-baseline", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run the readability budget check and return a process exit code."""
    args = parse_args(argv or sys.argv[1:])
    repo_root = args.repo_root.resolve()
    config_path = repo_root / args.config
    baseline_path = repo_root / args.baseline
    config = _load_json(config_path)
    snapshot = build_snapshot(repo_root, config, args.base)
    _print_summary(snapshot)
    if args.write_baseline:
        baseline_path.write_text(
            json.dumps(_baseline_snapshot(snapshot), indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(f"Wrote baseline: {baseline_path.relative_to(repo_root)}")
        return 0
    if not baseline_path.exists():
        print(f"Baseline is missing: {baseline_path.relative_to(repo_root)}", file=sys.stderr)
        return 2
    baseline = _load_json(baseline_path)
    if baseline.get("rules", {"thresholds": baseline.get("thresholds")}) != snapshot.get("rules"):
        print("Readability rules changed; regenerate the baseline intentionally.", file=sys.stderr)
        return 2
    new_by_category = _new_issues(snapshot, baseline)
    if new_by_category:
        _print_new_issues(new_by_category)
        return 1
    print("No new readability debt relative to baseline.")
    return 0


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _rules_snapshot(config: dict[str, Any]) -> dict[str, Any]:
    return {
        "exclude_globs": config.get("exclude_globs", []),
        "include_suffixes": config.get("include_suffixes", [".py"]),
        "inline_suppression_patterns": config.get("inline_suppression_patterns", []),
        "readability": config.get("readability", {}),
        "source_roots": config.get("source_roots", []),
        "thresholds": config.get("thresholds", {}),
    }


def _baseline_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
    return {
        "version": snapshot.get("version", 1),
        "rules": snapshot.get("rules", {}),
        "thresholds": snapshot.get("thresholds", {}),
        "issue_counts": snapshot.get("issue_counts", {}),
        "issue_ids": {
            category: sorted(issue["id"] for issue in issues) for category, issues in snapshot.get("issues", {}).items()
        },
        "issue_metrics": _baseline_issue_metrics(snapshot),
    }


def _baseline_issue_metrics(snapshot: dict[str, Any]) -> dict[str, dict[str, int]]:
    metrics_by_category: dict[str, dict[str, int]] = {}
    for category, metric_key in _GROWTH_METRIC_BY_CATEGORY.items():
        ceiling_by_id: dict[str, int] = {}
        for issue in snapshot.get("issues", {}).get(category, []):
            raw_value = issue.get(metric_key)
            if isinstance(raw_value, int) and not isinstance(raw_value, bool):
                issue_id = _comparison_issue_id(category, issue["id"])
                previous = ceiling_by_id.get(issue_id)
                ceiling_by_id[issue_id] = raw_value if previous is None else max(previous, raw_value)
        if ceiling_by_id:
            metrics_by_category[category] = dict(sorted(ceiling_by_id.items()))
    return metrics_by_category


def _comparison_issue_id(category: str, issue_id: str) -> str:
    """Return a stable identity for protected line-based findings."""
    if category == "global_state_usage":
        prefix, separator, names = issue_id.rpartition(":")
        identity, line_separator, line = prefix.rpartition(":")
        if separator and line_separator and line.isdigit():
            return f"{identity}:{names}"
    elif category == "pass_placeholders":
        identity, separator, line = issue_id.rpartition(":")
        if separator and line.isdigit():
            return identity
    return issue_id


def _issue_ids(snapshot: dict[str, Any], category: str) -> Counter[str]:
    issue_ids = snapshot.get("issue_ids", {}).get(category)
    if issue_ids is None:
        issue_ids = [issue["id"] for issue in snapshot.get("issues", {}).get(category, [])]
    return Counter(_comparison_issue_id(category, issue_id) for issue_id in issue_ids)


def _exceeds_metric_ceiling(
    issue: dict[str, Any],
    issue_id: str,
    metric_key: str | None,
    metric_limits: dict[str, int],
) -> int | None:
    if not metric_key or issue_id not in metric_limits:
        return None
    current_metric = issue.get(metric_key)
    baseline_limit = metric_limits[issue_id]
    if isinstance(current_metric, int) and not isinstance(current_metric, bool) and current_metric > baseline_limit:
        return baseline_limit
    return None


def _new_issues(current: dict[str, Any], baseline: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    new_by_category: dict[str, list[dict[str, Any]]] = {}
    baseline_metrics = baseline.get("issue_metrics") or {}
    for category, current_issues in current.get("issues", {}).items():
        if category == "long_files":
            continue
        remaining_ids = _issue_ids(baseline, category)
        metric_key = _GROWTH_METRIC_BY_CATEGORY.get(category)
        metric_limits = baseline_metrics.get(category, {}) if metric_key else {}
        new_items = []
        for issue in current_issues:
            issue_id = _comparison_issue_id(category, issue["id"])
            if not remaining_ids[issue_id]:
                new_items.append(issue)
                continue
            remaining_ids[issue_id] -= 1
            baseline_limit = _exceeds_metric_ceiling(issue, issue_id, metric_key, metric_limits)
            if baseline_limit is not None:
                new_items.append({**issue, "baseline_limit": baseline_limit})
        if new_items:
            new_by_category[category] = new_items
    return new_by_category


def _print_summary(snapshot: dict[str, Any]) -> None:
    print("Readability budget summary:")
    for category, count in sorted(snapshot["issue_counts"].items()):
        print(f"  {category}: {count}")
    for issue in snapshot.get("issues", {}).get("long_files", []):
        print(f"  soft file-length overrun: {issue['path']} ({issue['lines']} lines)")


def _print_new_issues(new_by_category: dict[str, list[dict[str, Any]]]) -> None:
    print("New readability debt found:")
    for category, issues in sorted(new_by_category.items()):
        print(f"  {category}: {len(issues)}")
        for issue in issues[:20]:
            _print_issue(issue)
        if len(issues) > 20:
            print(f"    ... {len(issues) - 20} more")


def _print_issue(issue: dict[str, Any]) -> None:
    location = f"{issue['path']}:{issue.get('line', 1)}"
    detail = (
        issue.get("function")
        or issue.get("class")
        or issue.get("name")
        or issue.get("reason")
        or issue.get("pattern")
        or issue.get("files")
        or issue.get("lines")
        or issue.get("depth")
    )
    print(f"    {location} {detail}")
