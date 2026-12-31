# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Enforce environment-budget.json against production Python and Rust source files."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT_PATH = REPO_ROOT / "scripts" / "environment_budget.py"
BUDGET_PATH = REPO_ROOT / "environment-budget.json"

_SPEC = importlib.util.spec_from_file_location("environment_budget", SCRIPT_PATH)
assert _SPEC is not None and _SPEC.loader is not None
environment_budget = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = environment_budget
_SPEC.loader.exec_module(environment_budget)


def test_repository_environment_budget_passes() -> None:
    """Every production env var and dynamic env pattern must be registered within budget limits."""
    assert BUDGET_PATH.is_file(), "environment-budget.json must exist at repository root"
    budget_by_field = json.loads(BUDGET_PATH.read_text(encoding="utf-8"))
    errors = environment_budget.validate_environment_budget(REPO_ROOT, budget_by_field)
    assert errors == []


def test_environment_budget_rejects_unregistered_static_and_dynamic_vars(tmp_path: Path) -> None:
    """New unregistered static env vars and dynamic f-string env lookups fail validation."""
    package_dir = tmp_path / "pkg"
    package_dir.mkdir()
    module_path = package_dir / "settings.py"
    module_path.write_text(
        'import os\nVALUE = os.getenv("HLTHPRT_KNOWN_OPTION", "1")\n',
        encoding="utf-8",
    )
    budget_by_field = environment_budget.build_budget_document(
        tmp_path,
        source_roots=("pkg",),
        exclude_globs=(),
    )
    assert environment_budget.validate_environment_budget(tmp_path, budget_by_field) == []

    module_path.write_text(
        "import os\n"
        'VALUE = os.getenv("HLTHPRT_KNOWN_OPTION", "1")\n'
        'UNREGISTERED = os.getenv("HLTHPRT_UNREGISTERED_KNOB", "2")\n'
        "def dynamic_lookup(suffix: str) -> str | None:\n"
        '    return os.getenv(f"HLTHPRT_DYNAMIC_{suffix}")\n'
        "def dynamic_helper_lookup(prefix: str) -> int:\n"
        '    return _env_int(f"{prefix}_TIMEOUT", 5)\n',
        encoding="utf-8",
    )
    errors = environment_budget.validate_environment_budget(tmp_path, budget_by_field)
    assert any("HLTHPRT_UNREGISTERED_KNOB" in error for error in errors)
    assert any("unregistered dynamic env expression" in error and "suffix" in error for error in errors)
    assert any("unregistered dynamic env expression" in error and "prefix" in error for error in errors)


def test_environment_budget_enforces_ceilings_and_rust_scanner_detection(tmp_path: Path) -> None:
    """Budget enforces registered count ceilings and scans Rust env lookups."""
    rust_dir = tmp_path / "rust"
    rust_dir.mkdir()
    rust_file = rust_dir / "scanner.rs"
    rust_file.write_text(
        "#[cfg(test)]\n"
        "use crate::testing::{HLTHPRT_TEST_IMPORT_ONLY};\n"
        'fn load() { let _ = std::env::var("HLTHPRT_RUST_ONLY_VAR"); }\n'
        "#[cfg(test)]\n"
        "fn ignore_open_byte_brace<'a>(value: &'a str) {\n"
        "    let _ = (value, b'{', b'\\'', '\\u{7b}');\n"
        '    let _ = std::env::var("HLTHPRT_TEST_OPEN_BRACE_VAR");\n'
        "}\n"
        'fn load_after_open_brace() { let _ = std::env::var("HLTHPRT_RUST_AFTER_OPEN_BRACE"); }\n'
        "#[cfg(test)]\n"
        "fn ignore_close_char_brace() {\n"
        "    let _ = '}';\n"
        '    let _ = std::env::var("HLTHPRT_TEST_CLOSE_BRACE_VAR");\n'
        "}\n"
        'fn load_after_close_brace() { let _ = std::env::var("HLTHPRT_RUST_AFTER_CLOSE_BRACE"); }\n'
        "#[cfg(test)]\n"
        "fn ignore_byte_quote() {\n"
        "    let _ = b'\"';\n"
        '    let _ = std::env::var("HLTHPRT_TEST_BYTE_QUOTE_VAR");\n'
        "}\n"
        'fn load_after_byte_quote() { let _ = std::env::var("HLTHPRT_RUST_AFTER_BYTE_QUOTE"); }\n'
        "#[cfg(test)]\n"
        'mod tests { fn ignore() { let _ = std::env::var("HLTHPRT_TEST_ONLY_VAR"); let brace = "}"; } }\n'
        'fn load_after_mod() { let _ = std::env::var("HLTHPRT_RUST_AFTER_TEST_MOD"); }\n',
        encoding="utf-8",
    )
    budget_by_field = environment_budget.build_budget_document(
        tmp_path,
        source_roots=("rust",),
        exclude_globs=(),
    )
    assert budget_by_field["external_settings"] == [
        "HLTHPRT_RUST_AFTER_BYTE_QUOTE",
        "HLTHPRT_RUST_AFTER_CLOSE_BRACE",
        "HLTHPRT_RUST_AFTER_OPEN_BRACE",
        "HLTHPRT_RUST_AFTER_TEST_MOD",
        "HLTHPRT_RUST_ONLY_VAR",
    ]
    assert "HLTHPRT_TEST_ONLY_VAR" not in budget_by_field["external_settings"]
    assert "HLTHPRT_TEST_OPEN_BRACE_VAR" not in budget_by_field["external_settings"]
    assert "HLTHPRT_TEST_CLOSE_BRACE_VAR" not in budget_by_field["external_settings"]
    assert "HLTHPRT_TEST_BYTE_QUOTE_VAR" not in budget_by_field["external_settings"]
    assert "HLTHPRT_TEST_IMPORT_ONLY" not in budget_by_field["external_settings"]

    tight_budget_by_field = {
        **budget_by_field,
        "limits": {
            **budget_by_field["limits"],
            "max_total_registered": 0,
        },
    }
    errors = environment_budget.validate_environment_budget(tmp_path, tight_budget_by_field)
    assert any("max_total_registered exceeded" in error for error in errors)


def test_environment_budget_cli_round_trip(tmp_path: Path) -> None:
    """CLI writes a valid baseline and returns zero when validated."""
    package_dir = tmp_path / "api"
    package_dir.mkdir()
    (package_dir / "app.py").write_text(
        'import os\nHOST = os.environ.get("HLTHPRT_DB_HOST")\n',
        encoding="utf-8",
    )
    assert environment_budget.run_environment_budget_cli(["--repo-root", str(tmp_path), "--write-baseline"]) == 0
    assert environment_budget.run_environment_budget_cli(["--repo-root", str(tmp_path)]) == 0


def test_environment_budget_ignores_prefix_fragments_and_classifies_platform_and_protocol_vars(
    tmp_path: Path,
) -> None:
    """Trailing-underscore prefixes are ignored; platform and handoff vars are classified separately."""
    pkg_dir = tmp_path / "pkg"
    rust_dir = tmp_path / "rust"
    pkg_dir.mkdir()
    rust_dir.mkdir()
    (pkg_dir / "runtime.py").write_text(
        "import os\n"
        'PREFIX = "HLTHPRT_SCOPED_CATALOG_PUBLISHER_"\n'
        'HOST = os.getenv("HOSTNAME")\n'
        'K8S = os.getenv("KUBERNETES_SERVICE_HOST")\n'
        'PG = os.getenv("PGOPTIONS")\n'
        'WAVE_SLOT = os.getenv("HLTHPRT_PTG_WAVE_SLOT_INDEX")\n'
        'WAVE_ENABLED = os.getenv("HLTHPRT_PTG_WAVE_CONTROLLER_ENABLED")\n'
        'WAVE_IMAGE = os.getenv("HLTHPRT_PTG_WAVE_WORKER_IMAGE")\n'
        'WAVE_RECEIPT = os.getenv("HLTHPRT_PTG_WAVE_RECEIPT_ACTIVE_KEY_ID")\n'
        'POD_UID = os.getenv("HLTHPRT_WORKER_POD_UID")\n'
        'RUN_ID = os.getenv("HLTHPRT_CONTROL_RUN_ID")\n'
        'HANDOFF = os.getenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_HANDOFF_SHA256")\n',
        encoding="utf-8",
    )
    (rust_dir / "scanner.rs").write_text(
        'const PREFIXES: &[&str] = &["HLTHPRT_PTG2_"];\n'
        'fn load() { let _ = std::env::var("HLTHPRT_PTG2_RUST_WORKERS"); }\n',
        encoding="utf-8",
    )

    budget_by_field = environment_budget.build_budget_document(
        tmp_path,
        source_roots=("pkg", "rust"),
        exclude_globs=(),
    )
    assert budget_by_field["platform_vars"] == ["HOSTNAME", "KUBERNETES_SERVICE_HOST", "PGOPTIONS"]
    assert budget_by_field["internal_protocol_vars"] == [
        "HLTHPRT_CONTROL_RUN_ID",
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_HANDOFF_SHA256",
        "HLTHPRT_PTG_WAVE_SLOT_INDEX",
        "HLTHPRT_WORKER_POD_UID",
    ]
    assert budget_by_field["external_settings"] == [
        "HLTHPRT_PTG2_RUST_WORKERS",
        "HLTHPRT_PTG_WAVE_CONTROLLER_ENABLED",
        "HLTHPRT_PTG_WAVE_RECEIPT_ACTIVE_KEY_ID",
        "HLTHPRT_PTG_WAVE_WORKER_IMAGE",
    ]
    assert environment_budget.validate_environment_budget(tmp_path, budget_by_field) == []

    overlapping_by_field = {
        **budget_by_field,
        "external_settings": sorted([*budget_by_field["external_settings"], "HOSTNAME"]),
        "limits": {
            **budget_by_field["limits"],
            "max_external_settings": len(budget_by_field["external_settings"]) + 1,
            "max_total_registered": budget_by_field["limits"]["max_total_registered"] + 1,
        },
    }
    errors = environment_budget.validate_environment_budget(tmp_path, overlapping_by_field)
    assert any("overlapping external and platform" in error for error in errors)
