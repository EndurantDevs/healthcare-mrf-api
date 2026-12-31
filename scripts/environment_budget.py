#!/usr/bin/env python3
"""Check production environment variable references against environment-budget.json."""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

DEFAULT_BUDGET_PATH = "environment-budget.json"
DEFAULT_SOURCE_ROOTS = (
    "main.py",
    "api",
    "db",
    "process",
    "public_evidence",
    "service",
    "alembic",
    "support/ptg2_scanner/src",
)
DEFAULT_EXCLUDE_GLOBS = (
    "**/__pycache__/**",
    "support/ptg2_scanner/src/main_test_suite*",
    "support/ptg2_scanner/src/**/tests.rs",
    "support/ptg2_scanner/src/**/*_tests.rs",
    "support/ptg2_scanner/src/**/*_test.rs",
)
_INTERNAL_PROTOCOL_PREFIXES = (
    "HLTHPRT_PTG2_COMPACT_",
    "HLTHPRT_PTG2_MANIFEST_PRICE_",
    "HLTHPRT_PTG2_MANIFEST_PROVIDER_",
    "HLTHPRT_PTG2_MANIFEST_SPILL_DIR",
    "HLTHPRT_PTG2_RAW_SOURCE_SHA256",
    "HLTHPRT_PTG2_SOURCE_WITNESS_SCRATCH_DIR",
    "HLTHPRT_PTG2_V3_COVERAGE_SCOPE_ID",
    "HLTHPRT_PTG2_V3_SERVING_RUN_DIR",
    "HLTHPRT_PTG2_INVALID_PRICE_EXCLUSION_JSON",
    "HLTHPRT_WORKER_JOB_",
    "HLTHPRT_ACTIVE_WORKER_",
)
_INTERNAL_PROTOCOL_EXACT_VARS = frozenset(
    {
        "HLTHPRT_CONTROL_RUN_ID",
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_ATTEMPT_ID",
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_HANDOFF_SHA256",
        "HLTHPRT_PTG_WAVE_BARRIER_FACTORY",
        "HLTHPRT_PTG_WAVE_CONFIG_IDENTITY",
        "HLTHPRT_PTG_WAVE_DIGEST",
        "HLTHPRT_PTG_WAVE_IMAGE_IDENTITY",
        "HLTHPRT_PTG_WAVE_JOBS_DIGEST",
        "HLTHPRT_PTG_WAVE_JOB_COUNT",
        "HLTHPRT_PTG_WAVE_MANIFEST_IDENTITY",
        "HLTHPRT_PTG_WAVE_POD_UID",
        "HLTHPRT_PTG_WAVE_REDIS_MANIFEST_DIGEST",
        "HLTHPRT_PTG_WAVE_SLOT_INDEX",
        "HLTHPRT_PTG_WAVE_WORKER_SETTINGS",
        "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID",
        "HLTHPRT_WORKER_POD_UID",
    }
)
_PLATFORM_VARS = frozenset(
    {
        "HOSTNAME",
        "KUBERNETES_SERVICE_HOST",
        "KUBERNETES_SERVICE_PORT",
        "PGOPTIONS",
    }
)
_ENV_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*[A-Z0-9]$")
_PREFIXED_ENV_RE = re.compile(r"^(?:HLTHPRT|HP_GEO_SOURCE)_[A-Z0-9]+(?:_[A-Z0-9]+)*$")
_PYTHON_ENV_HELPER_NAMES = frozenset(
    {
        "ptg_env_get",
        "_env_bool",
        "_env_int",
        "_env_float",
        "_env_str",
        "_env_sql_setting",
        "_env_positive_int",
        "_is_env_enabled",
        "_is_environment_enabled",
    }
)
_RUST_ENV_CALL_RE = re.compile(
    r"\b(?:(?:std::|crate::)?env::(?:var|var_os)|read_var(?:_os)?|env_bool|env_usize(?:_allow_zero)?|"
    r'progress_interval|split_interval|env_path|option_env!)\s*\(\s*"([A-Z][A-Z0-9_]*[A-Z0-9])"'
)
_RUST_ENV_CONST_RE = re.compile(r'\bconst\s+[A-Z0-9_]*ENV\b[^=]*=\s*"([A-Z][A-Z0-9_]*[A-Z0-9])"')
_RUST_PREFIXED_ENV_RE = re.compile(r'"((?:HLTHPRT|HP_GEO_SOURCE)_[A-Z0-9]+(?:_[A-Z0-9]+)*)"')
_PYTHON_FAST_FILTER_RE = re.compile(r"environ|getenv|HLTHPRT_|HP_GEO_SOURCE_|_ENV\b|ptg_env_get|_env_|_is_env")
_RUST_CFG_TEST_RE = re.compile(r"^\s*#\[cfg\(test\)\]", re.MULTILINE)


@dataclass(frozen=True)
class EnvironmentDiscovery:
    """Static environment names and dynamic lookup expressions found in production code."""

    locations_by_name: dict[str, list[str]]
    dynamic_families: set[str]


def _is_excluded(relative_path: str, exclude_globs: Iterable[str]) -> bool:
    return any(fnmatch(relative_path, pattern) for pattern in exclude_globs)


def _iter_production_files(
    repo_root: Path,
    source_roots: Iterable[str],
    exclude_globs: Iterable[str],
) -> list[Path]:
    discovered_files: list[Path] = []
    for root_entry in source_roots:
        root_path = repo_root / root_entry
        candidates = [root_path] if root_path.is_file() else list(root_path.rglob("*")) if root_path.is_dir() else []
        for candidate in candidates:
            if not candidate.is_file() or candidate.suffix not in {".py", ".rs"}:
                continue
            relative_path = candidate.relative_to(repo_root).as_posix()
            if not _is_excluded(relative_path, exclude_globs):
                discovered_files.append(candidate)
    return sorted(set(discovered_files))


def _module_string_constants(tree: ast.Module) -> dict[str, str]:
    constants_by_name: dict[str, str] = {}
    for statement in tree.body:
        if isinstance(statement, ast.Assign):
            if not (isinstance(statement.value, ast.Constant) and isinstance(statement.value.value, str)):
                continue
            for assign_target in statement.targets:
                if isinstance(assign_target, ast.Name):
                    constants_by_name[assign_target.id] = statement.value.value
        elif isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
            if isinstance(statement.value, ast.Constant) and isinstance(statement.value.value, str):
                constants_by_name[statement.target.id] = statement.value.value
    return constants_by_name


def _resolved_env_arg(node: ast.AST, constants_by_name: Mapping[str, str]) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value if _ENV_NAME_RE.fullmatch(node.value) else None
    if isinstance(node, ast.Name) and node.id in constants_by_name:
        constant_text = constants_by_name[node.id]
        return constant_text if _ENV_NAME_RE.fullmatch(constant_text) else None
    return None


def _is_dynamic_expression(node: ast.AST) -> bool:
    if isinstance(node, ast.JoinedStr):
        return True
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Mod)):
        return True
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "format"


def _is_os_environ_expr(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "os"
        and node.attr == "environ"
    )


def _call_env_arg(node: ast.Call) -> ast.AST | None:
    """Return the environment variable name AST argument for an OS or helper call."""
    func = node.func
    if isinstance(func, ast.Attribute):
        if isinstance(func.value, ast.Name) and func.value.id == "os" and func.attr == "getenv":
            return node.args[0] if node.args else None
        if _is_os_environ_expr(func.value) and func.attr in {"get", "pop", "setdefault"}:
            return node.args[0] if node.args else None
        if func.attr in _PYTHON_ENV_HELPER_NAMES and node.args:
            return node.args[0]
    elif isinstance(func, ast.Name) and func.id in _PYTHON_ENV_HELPER_NAMES and node.args:
        return node.args[0]
    return None


def _record_location(locations_by_name: dict[str, list[str]], env_name: str, location: str) -> None:
    entries = locations_by_name.setdefault(env_name, [])
    if len(entries) < 5:
        entries.append(location)


def _record_python_ast_node(
    node: ast.AST,
    relative_path: str,
    constants_by_name: Mapping[str, str],
    locations_by_name: dict[str, list[str]],
    dynamic_families: set[str],
) -> None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        if _PREFIXED_ENV_RE.fullmatch(node.value):
            _record_location(locations_by_name, node.value, f"{relative_path}:{node.lineno}")
        return
    if isinstance(node, ast.Call):
        arg_node = _call_env_arg(node)
        if arg_node is None:
            return
        resolved = _resolved_env_arg(arg_node, constants_by_name)
        if resolved is not None:
            _record_location(locations_by_name, resolved, f"{relative_path}:{node.lineno}")
        elif _is_dynamic_expression(arg_node):
            dynamic_families.add(f"{relative_path}:{ast.unparse(arg_node)}")
        return
    if isinstance(node, ast.Subscript) and _is_os_environ_expr(node.value):
        resolved = _resolved_env_arg(node.slice, constants_by_name)
        if resolved is not None:
            _record_location(locations_by_name, resolved, f"{relative_path}:{node.lineno}")
        elif _is_dynamic_expression(node.slice):
            dynamic_families.add(f"{relative_path}:{ast.unparse(node.slice)}")


def _scan_python_file(
    relative_path: str,
    file_path: Path,
    locations_by_name: dict[str, list[str]],
    dynamic_families: set[str],
) -> None:
    raw_text = file_path.read_text(encoding="utf-8")
    if not _PYTHON_FAST_FILTER_RE.search(raw_text):
        return
    tree = ast.parse(raw_text, filename=relative_path)
    constants_by_name = _module_string_constants(tree)
    for const_name, const_text in constants_by_name.items():
        if const_name.endswith("_ENV") and _ENV_NAME_RE.fullmatch(const_text):
            _record_location(locations_by_name, const_text, f"{relative_path}:const")
    for node in ast.walk(tree):
        _record_python_ast_node(node, relative_path, constants_by_name, locations_by_name, dynamic_families)


def _skip_rust_block_comment(text: str, start_index: int) -> int:
    index = start_index + 2
    depth = 1
    limit = len(text)
    while index < limit and depth > 0:
        if text.startswith("/*", index):
            depth += 1
            index += 2
        elif text.startswith("*/", index):
            depth -= 1
            index += 2
        else:
            index += 1
    return index


def _skip_rust_raw_string(text: str, start_index: int) -> int:
    cursor = start_index + 1
    if cursor < len(text) and text[start_index] == "b" and text[cursor] == "r":
        cursor += 1
    hash_count = 0
    while cursor < len(text) and text[cursor] == "#":
        hash_count += 1
        cursor += 1
    if cursor >= len(text) or text[cursor] != '"':
        return start_index
    closing = '"' + ("#" * hash_count)
    end_pos = text.find(closing, cursor + 1)
    return len(text) if end_pos == -1 else end_pos + len(closing)


def _skip_rust_quoted_string(text: str, start_index: int) -> int:
    index = start_index + 1
    limit = len(text)
    while index < limit:
        char = text[index]
        if char == "\\":
            index += 2
            continue
        if char == '"':
            return index + 1
        index += 1
    return limit


def _skip_rust_char_escape(text: str, cursor: int, limit: int, start_index: int) -> int:
    if cursor + 2 < limit and text[cursor + 1] == "u" and text[cursor + 2] == "{":
        close_brace = text.find("}", cursor + 3)
        if close_brace != -1 and close_brace + 1 < limit and text[close_brace + 1] == "'":
            return close_brace + 2
        return start_index
    if cursor + 4 < limit and text[cursor + 1] == "x" and text[cursor + 4] == "'":
        return cursor + 5
    if cursor + 2 < limit and text[cursor + 2] == "'":
        return cursor + 3
    return start_index


def _skip_rust_char_literal(text: str, start_index: int) -> int:
    """Skip a Rust char or byte literal while leaving lifetimes like `'a` untouched."""
    quote_index = start_index + 1 if text.startswith("b'", start_index) else start_index
    cursor = quote_index + 1
    limit = len(text)
    if cursor >= limit:
        return start_index
    if text[cursor] == "\\":
        return _skip_rust_char_escape(text, cursor, limit, start_index)
    if text[cursor] not in {"'", "\n"} and cursor + 1 < limit and text[cursor + 1] == "'":
        return cursor + 2
    return start_index


def _advance_rust_token(text: str, index: int) -> int:
    if text.startswith("//", index):
        newline_pos = text.find("\n", index + 2)
        return len(text) if newline_pos == -1 else newline_pos + 1
    if text.startswith("/*", index):
        return _skip_rust_block_comment(text, index)
    if text[index] == '"' or text.startswith('b"', index):
        return _skip_rust_quoted_string(text, index + (1 if text[index] == "b" else 0))
    if text[index] == "'" or text.startswith("b'", index):
        return _skip_rust_char_literal(text, index)
    if text[index] == "r" or text.startswith("br", index):
        return _skip_rust_raw_string(text, index)
    return index


def _step_rust_cfg_test_delimiters(char: str, brace_depth: int, bracket_depth: int) -> tuple[int, int, bool]:
    if brace_depth == 0 and char == "[":
        return brace_depth, bracket_depth + 1, False
    if brace_depth == 0 and char == "]" and bracket_depth > 0:
        return brace_depth, bracket_depth - 1, False
    if brace_depth == 0 and bracket_depth == 0 and char == ";":
        return brace_depth, bracket_depth, True
    if bracket_depth == 0 and char == "{":
        return brace_depth + 1, bracket_depth, False
    if bracket_depth == 0 and char == "}" and brace_depth > 0:
        next_brace_depth = brace_depth - 1
        return next_brace_depth, bracket_depth, next_brace_depth == 0
    return brace_depth, bracket_depth, False


def _find_rust_cfg_test_item_end(text: str, start_index: int) -> int:
    index = start_index
    limit = len(text)
    brace_depth = 0
    bracket_depth = 0
    while index < limit:
        advanced = _advance_rust_token(text, index)
        if advanced != index:
            index = advanced
            continue
        brace_depth, bracket_depth, done = _step_rust_cfg_test_delimiters(text[index], brace_depth, bracket_depth)
        if done:
            return index + 1
        index += 1
    return limit


def _strip_rust_cfg_test_items(raw_text: str) -> str:
    """Blank only #[cfg(test)]-gated Rust items while preserving line numbers."""
    chunks: list[str] = []
    cursor = 0
    for match in _RUST_CFG_TEST_RE.finditer(raw_text):
        if match.start() < cursor:
            continue
        chunks.append(raw_text[cursor : match.start()])
        item_end = _find_rust_cfg_test_item_end(raw_text, match.end())
        skipped = raw_text[match.start() : item_end]
        chunks.append("\n" * skipped.count("\n"))
        cursor = item_end
    chunks.append(raw_text[cursor:])
    return "".join(chunks)


def _rust_production_text(file_path: Path) -> str:
    return _strip_rust_cfg_test_items(file_path.read_text(encoding="utf-8"))


def _scan_rust_file(
    relative_path: str,
    file_path: Path,
    locations_by_name: dict[str, list[str]],
) -> None:
    production_text = _rust_production_text(file_path)
    for pattern in (_RUST_ENV_CALL_RE, _RUST_ENV_CONST_RE, _RUST_PREFIXED_ENV_RE):
        for match in pattern.finditer(production_text):
            env_name = match.group(1)
            line_number = production_text.count("\n", 0, match.start()) + 1
            _record_location(locations_by_name, env_name, f"{relative_path}:{line_number}")


def discover_environment_usage(
    repo_root: Path,
    *,
    source_roots: Iterable[str] = DEFAULT_SOURCE_ROOTS,
    exclude_globs: Iterable[str] = DEFAULT_EXCLUDE_GLOBS,
) -> EnvironmentDiscovery:
    """Scan production Python and Rust source files for environment variable lookups."""
    locations_by_name: dict[str, list[str]] = {}
    dynamic_families: set[str] = set()
    for file_path in _iter_production_files(repo_root, source_roots, exclude_globs):
        relative_path = file_path.relative_to(repo_root).as_posix()
        if file_path.suffix == ".py":
            _scan_python_file(relative_path, file_path, locations_by_name, dynamic_families)
        else:
            _scan_rust_file(relative_path, file_path, locations_by_name)
    return EnvironmentDiscovery(locations_by_name=locations_by_name, dynamic_families=dynamic_families)


def _is_internal_protocol_var(name: str) -> bool:
    return name in _INTERNAL_PROTOCOL_EXACT_VARS or any(
        name.startswith(prefix) for prefix in _INTERNAL_PROTOCOL_PREFIXES
    )


def _is_platform_var(name: str) -> bool:
    return name in _PLATFORM_VARS


def build_budget_document(
    repo_root: Path,
    *,
    source_roots: Iterable[str] = DEFAULT_SOURCE_ROOTS,
    exclude_globs: Iterable[str] = DEFAULT_EXCLUDE_GLOBS,
) -> dict[str, Any]:
    """Generate a baseline environment-budget.json document for the repository."""
    discovery = discover_environment_usage(
        repo_root,
        source_roots=source_roots,
        exclude_globs=exclude_globs,
    )
    platform_vars = sorted(name for name in discovery.locations_by_name if _is_platform_var(name))
    internal_vars = sorted(
        name for name in discovery.locations_by_name if not _is_platform_var(name) and _is_internal_protocol_var(name)
    )
    external_vars = sorted(
        name
        for name in discovery.locations_by_name
        if not _is_platform_var(name) and not _is_internal_protocol_var(name)
    )
    sorted_dynamic = sorted(discovery.dynamic_families)
    return {
        "version": 1,
        "source_roots": list(source_roots),
        "exclude_globs": list(exclude_globs),
        "limits": {
            "max_total_registered": len(external_vars) + len(internal_vars) + len(platform_vars),
            "max_external_settings": len(external_vars),
            "max_internal_protocol_vars": len(internal_vars),
            "max_platform_vars": len(platform_vars),
            "max_dynamic_families": len(sorted_dynamic),
        },
        "dynamic_families": sorted_dynamic,
        "platform_vars": platform_vars,
        "internal_protocol_vars": internal_vars,
        "external_settings": external_vars,
    }


def _check_budget_structure(budget_by_field: Mapping[str, Any]) -> list[str]:
    errors: list[str] = []
    external_list = budget_by_field.get("external_settings", [])
    internal_list = budget_by_field.get("internal_protocol_vars", [])
    platform_list = budget_by_field.get("platform_vars", [])
    dynamic_list = budget_by_field.get("dynamic_families", [])
    if external_list != sorted(set(external_list)):
        errors.append("external_settings must be sorted and unique")
    if internal_list != sorted(set(internal_list)):
        errors.append("internal_protocol_vars must be sorted and unique")
    if platform_list != sorted(set(platform_list)):
        errors.append("platform_vars must be sorted and unique")
    if dynamic_list != sorted(set(dynamic_list)):
        errors.append("dynamic_families must be sorted and unique")
    external_set = set(external_list)
    internal_set = set(internal_list)
    platform_set = set(platform_list)
    overlap_pairs = (
        ("external and internal", sorted(external_set & internal_set)),
        ("external and platform", sorted(external_set & platform_set)),
        ("internal and platform", sorted(internal_set & platform_set)),
    )
    for label, overlap in overlap_pairs:
        if overlap:
            errors.append(f"overlapping {label} entries: {', '.join(overlap[:10])}")
    limits_by_name = budget_by_field.get("limits", {})
    limit_checks = (
        ("max_external_settings", len(external_list)),
        ("max_internal_protocol_vars", len(internal_list)),
        ("max_platform_vars", len(platform_list)),
        ("max_total_registered", len(external_list) + len(internal_list) + len(platform_list)),
        ("max_dynamic_families", len(dynamic_list)),
    )
    for limit_key, actual_count in limit_checks:
        ceiling = limits_by_name.get(limit_key)
        if not isinstance(ceiling, int) or actual_count > ceiling:
            errors.append(f"{limit_key} exceeded: actual={actual_count}, limit={ceiling}")
    return errors


def validate_environment_budget(
    repo_root: Path,
    budget_by_field: Mapping[str, Any],
) -> list[str]:
    """Return all environment-budget violations for the repository."""
    errors = _check_budget_structure(budget_by_field)
    discovery = discover_environment_usage(
        repo_root,
        source_roots=budget_by_field.get("source_roots", DEFAULT_SOURCE_ROOTS),
        exclude_globs=budget_by_field.get("exclude_globs", DEFAULT_EXCLUDE_GLOBS),
    )
    registered_names = (
        set(budget_by_field.get("external_settings", []))
        | set(budget_by_field.get("internal_protocol_vars", []))
        | set(budget_by_field.get("platform_vars", []))
    )
    unregistered_names = sorted(set(discovery.locations_by_name) - registered_names)
    for env_name in unregistered_names:
        sample_location = discovery.locations_by_name[env_name][0]
        errors.append(f"unregistered env var {env_name} at {sample_location}")
    allowed_dynamic_families = set(budget_by_field.get("dynamic_families", []))
    for dynamic_expr in sorted(discovery.dynamic_families - allowed_dynamic_families):
        errors.append(f"unregistered dynamic env expression {dynamic_expr}")
    return errors


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for checking or baselining environment-budget.json."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--budget", default=DEFAULT_BUDGET_PATH)
    parser.add_argument("--write-baseline", action="store_true")
    return parser.parse_args(argv)


def run_environment_budget_cli(argv: list[str] | None = None) -> int:
    """Run the environment budget check and return an exit status."""
    args = parse_args(argv)
    repo_root = args.repo_root.resolve()
    budget_path = repo_root / args.budget
    if args.write_baseline:
        document = build_budget_document(repo_root)
        budget_path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        print(
            f"Wrote {budget_path.relative_to(repo_root)} "
            f"(external={len(document['external_settings'])}, "
            f"internal={len(document['internal_protocol_vars'])}, "
            f"platform={len(document['platform_vars'])}, "
            f"dynamic={len(document['dynamic_families'])})"
        )
        return 0
    if not budget_path.exists():
        print(f"Missing environment budget file: {budget_path.relative_to(repo_root)}", file=sys.stderr)
        return 2
    budget_by_field = json.loads(budget_path.read_text(encoding="utf-8"))
    errors = validate_environment_budget(repo_root, budget_by_field)
    if errors:
        print("Environment budget check failed:")
        for error in errors[:30]:
            print(f"- {error}")
        if len(errors) > 30:
            print(f"- ... {len(errors) - 30} more")
        return 1
    print(
        f"Environment budget check passed "
        f"(external={len(budget_by_field['external_settings'])}, "
        f"internal={len(budget_by_field['internal_protocol_vars'])}, "
        f"platform={len(budget_by_field.get('platform_vars', []))}, "
        f"dynamic={len(budget_by_field['dynamic_families'])})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(run_environment_budget_cli())
