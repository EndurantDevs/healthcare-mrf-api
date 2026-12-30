"""Discovery of Rust external #[cfg(test)] module trees."""

from __future__ import annotations

import re
from collections import deque
from collections.abc import Callable
from pathlib import Path

_RUST_CFG_TEST = re.compile(r"^\s*#\[\s*cfg\s*\(\s*(?:test|all\s*\(\s*test\s*,[^)]*\))\s*\)\s*\](.*)$")
_RUST_ATTRIBUTE = re.compile(r"^\s*#\[.*\]\s*$")
_RUST_PATH_ATTRIBUTE = re.compile(r'^\s*#\[\s*path\s*=\s*"([^"]+)"\s*\]\s*$')
_RUST_EXTERNAL_MOD = re.compile(r"^\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*;\s*(?://.*)?$")
_RUST_INLINE_MOD = re.compile(r"^\s*(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*\{")
_RUST_INCLUDE = re.compile(r'\binclude!\s*\(\s*"([^"]+\.rs)"\s*\)')


def is_rust_trivia_line(line: str) -> bool:
    """Return true for blank lines, attributes, or single-line comments."""
    stripped = line.strip()
    return not stripped or stripped.startswith("//") or bool(_RUST_ATTRIBUTE.match(line))


def _resolve_rust_module_path(
    parent_file: Path,
    module_name: str,
    explicit_path: str | None,
    inline_submodules: tuple[str, ...] = (),
) -> Path | None:
    base_dir = parent_file.parent
    if explicit_path:
        explicit_dirs = [base_dir.joinpath(*inline_submodules), base_dir]
        for directory in explicit_dirs:
            candidate = (directory / explicit_path).resolve()
            if candidate.is_file():
                return candidate
        return None
    if parent_file.name in {"lib.rs", "main.rs", "mod.rs"}:
        root_dir = base_dir.joinpath(*inline_submodules)
        candidates = [root_dir / f"{module_name}.rs", root_dir / module_name / "mod.rs"]
    else:
        stem_dir = base_dir.joinpath(parent_file.stem, *inline_submodules)
        candidates = [
            stem_dir / f"{module_name}.rs",
            stem_dir / module_name / "mod.rs",
            base_dir / f"{module_name}.rs",
        ]
    for candidate in candidates:
        resolved = candidate.resolve()
        if resolved.is_file():
            return resolved
    return None


def _resolve_rust_include_path(parent_file: Path, include_target: str) -> Path | None:
    candidate = (parent_file.parent / include_target).resolve()
    return candidate if candidate.is_file() else None


def _skip_rust_trivia(lines: list[str], start_index: int) -> tuple[int, str | None]:
    explicit_path: str | None = None
    line_index = start_index
    while line_index < len(lines) and is_rust_trivia_line(lines[line_index]):
        path_match = _RUST_PATH_ATTRIBUTE.match(lines[line_index])
        if path_match:
            explicit_path = path_match.group(1)
        line_index += 1
    return line_index, explicit_path


def _match_path_attributed_mod(
    path: Path,
    lines: list[str],
    line_index: int,
    inline_submodules: tuple[str, ...],
) -> tuple[Path | None, int] | None:
    path_match = _RUST_PATH_ATTRIBUTE.match(lines[line_index])
    if not path_match:
        return None
    next_index, _ = _skip_rust_trivia(lines, line_index + 1)
    if next_index >= len(lines):
        return None
    mod_match = _RUST_EXTERNAL_MOD.match(lines[next_index])
    if not mod_match:
        return None
    resolved = _resolve_rust_module_path(path, mod_match.group(1), path_match.group(1), inline_submodules)
    return resolved, next_index + 1


def _cfg_test_module_paths(path: Path, lines: list[str]) -> list[Path]:
    module_paths: list[Path] = []
    line_index = 0
    while line_index < len(lines):
        cfg_match = _RUST_CFG_TEST.match(lines[line_index])
        if not cfg_match:
            line_index += 1
            continue
        trailing = cfg_match.group(1).strip()
        explicit_path: str | None = None
        declaration_index = line_index
        if trailing:
            declaration = trailing
        else:
            declaration_index, explicit_path = _skip_rust_trivia(lines, line_index + 1)
            if declaration_index >= len(lines):
                break
            declaration = lines[declaration_index]
        mod_match = _RUST_EXTERNAL_MOD.match(declaration)
        resolved = _resolve_rust_module_path(path, mod_match.group(1), explicit_path) if mod_match else None
        if resolved is not None:
            module_paths.append(resolved)
        line_index = (declaration_index + 1) if mod_match else (line_index + 1)
    return module_paths


def _unconditional_module_paths(path: Path, lines: list[str]) -> list[Path]:
    module_paths: list[Path] = []
    inline_frames: list[tuple[str, int]] = []
    brace_depth = 0
    line_index = 0
    while line_index < len(lines):
        line = lines[line_index]
        submodules = tuple(name for name, _ in inline_frames)
        attributed = _match_path_attributed_mod(path, lines, line_index, submodules)
        if attributed is not None:
            resolved, line_index = attributed
            if resolved is not None:
                module_paths.append(resolved)
            continue
        inline_match = _RUST_INLINE_MOD.match(line)
        if inline_match:
            inline_frames.append((inline_match.group(1), brace_depth))
        mod_match = _RUST_EXTERNAL_MOD.match(line)
        resolved = _resolve_rust_module_path(path, mod_match.group(1), None, submodules) if mod_match else None
        if resolved is not None:
            module_paths.append(resolved)
        for include_match in _RUST_INCLUDE.finditer(line):
            included = _resolve_rust_include_path(path, include_match.group(1))
            if included is not None:
                module_paths.append(included)
        code_part = line.split("//", 1)[0]
        brace_depth += code_part.count("{") - code_part.count("}")
        while inline_frames and brace_depth <= inline_frames[-1][1]:
            inline_frames.pop()
        line_index += 1
    return module_paths


def _inline_cfg_test_includes(path: Path, lines: list[str], ranges: list[tuple[int, int]]) -> list[Path]:
    module_paths: list[Path] = []
    for start, end in ranges:
        if start == end and _RUST_EXTERNAL_MOD.match(lines[start]):
            continue
        module_paths.extend(_unconditional_module_paths(path, lines[start : end + 1]))
    return module_paths


def rust_external_test_module_paths(
    source_files: list[Path],
    test_module_ranges_fn: Callable[[list[str]], list[tuple[int, int]]],
) -> set[Path]:
    """Return resolved Rust files referenced under #[cfg(test)] module trees."""
    rust_files = {path.resolve(): path for path in source_files if path.suffix == ".rs"}
    if not rust_files:
        return set()
    lines_by_path: dict[Path, list[str]] = {}
    confirmed_paths: set[Path] = set()
    pending_paths: deque[Path] = deque()

    def _read_lines(resolved: Path) -> list[str]:
        cached = lines_by_path.get(resolved)
        if cached is None:
            cached = resolved.read_text(encoding="utf-8").splitlines()
            lines_by_path[resolved] = cached
        return cached

    def _enqueue(candidate: Path) -> None:
        if candidate in rust_files and candidate not in confirmed_paths:
            confirmed_paths.add(candidate)
            pending_paths.append(candidate)

    for resolved in sorted(rust_files):
        lines = _read_lines(resolved)
        for candidate in _cfg_test_module_paths(resolved, lines):
            _enqueue(candidate)
        for candidate in _inline_cfg_test_includes(resolved, lines, test_module_ranges_fn(lines)):
            _enqueue(candidate)

    while pending_paths:
        current = pending_paths.popleft()
        for candidate in _unconditional_module_paths(current, _read_lines(current)):
            _enqueue(candidate)

    return confirmed_paths
