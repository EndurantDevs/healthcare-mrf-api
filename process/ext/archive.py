# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import importlib
import os
import unicodedata
import zipfile
from fnmatch import fnmatch
from pathlib import Path

_UNSUPPORTED_METHOD_PREFIX = "Unsupported compression method "
_NO_UVLOOP_ENV = "ASYNC_UNZIP_NO_UVLOOP"
_FORWARDED_KWARGS = frozenset(
    {
        "files",
        "regex_files",
        "buffer_size",
        "max_workers",
        "backend",
        "debug",
        "max_entries",
        "max_entry_size",
        "max_total_uncompressed_size",
        "engine",
    }
)
_FALLBACK_BLOCKING_KWARGS = (
    "files",
    "regex_files",
    "max_entries",
    "max_entry_size",
    "max_total_uncompressed_size",
)


def _import_async_unzip():
    """Import async_unzip.unzip without overriding the process event-loop policy."""
    prior_no_uvloop = os.environ.get(_NO_UVLOOP_ENV)
    if not prior_no_uvloop:
        os.environ[_NO_UVLOOP_ENV] = "1"
    try:
        return importlib.import_module("async_unzip").unzip
    finally:
        if prior_no_uvloop is None:
            os.environ.pop(_NO_UVLOOP_ENV, None)
        elif not prior_no_uvloop:
            os.environ[_NO_UVLOOP_ENV] = prior_no_uvloop


_async_unzip = _import_async_unzip()


def _ensure_safe_member(destination: Path, filename: str) -> None:
    target = (destination / filename).resolve()
    if not target.is_relative_to(destination) or (target == destination and not filename.endswith("/")):
        raise ValueError(f"Unsafe zip member path: {filename}")


def _prepare_archive(zip_path, destination, csv_patterns=()):
    """Check all member paths before any extraction, including skipped members."""
    root = Path(destination).resolve()
    root.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as archive:
        names = archive.namelist()
    for name in names:
        _ensure_safe_member(root, name)
    if not csv_patterns:
        return root, None
    # Keep extraction order when different member names may map to the same file.
    normalized_names = {unicodedata.normalize("NFC", name).casefold() for name in names}
    if len(normalized_names) == len(names) and all("/" not in name and "\\" not in name for name in names):
        for pattern in csv_patterns:
            matches = [name for name in names if not name.startswith(".") and fnmatch(name, pattern)]
            if matches:
                if len(matches) == 1:
                    return root, matches[0]
                break
    return root, None


def _extract_zip(zip_path, root, member=None):
    """Use stdlib codecs, preserving the existing archive order for ambiguous layouts."""
    with zipfile.ZipFile(zip_path) as archive:
        for name in archive.namelist():
            _ensure_safe_member(root, name)
        archive.extractall(root, members=[member] if member is not None else None)


async def _extract_archive(zip_path, root, options_by_name, *, member=None):
    try:
        # Plan readers may select a single known member even for a stdlib-only codec.
        selected = {"files": [member]} if member is not None else {}
        await _async_unzip(zip_path, path=str(root), **options_by_name, **selected)
    except NotImplementedError as exc:
        if not str(exc).startswith(_UNSUPPORTED_METHOD_PREFIX) or any(
            options_by_name.get(key) is not None for key in _FALLBACK_BLOCKING_KWARGS
        ):
            raise
        await asyncio.to_thread(_extract_zip, zip_path, root, member)


async def unzip(zip_path: str, destination: str, **kwargs) -> None:
    """Extract a checked archive with the default native engine when installed."""
    root, _ = await asyncio.to_thread(_prepare_archive, zip_path, destination)
    options_by_name = {key: value for key, value in kwargs.items() if key in _FORWARDED_KWARGS}
    await _extract_archive(zip_path, root, options_by_name)


async def unzip_plan_csv(zip_path: str, destination: str, *, state: bool = False) -> None:
    """Extract the CSV the plan reader will consume, preserving ambiguous legacy layouts."""
    patterns = ("*Plans*.csv", "*.csv") if state else ("*.csv",)
    root, member = await asyncio.to_thread(_prepare_archive, zip_path, destination, patterns)
    if member is None:
        await asyncio.to_thread(_extract_zip, zip_path, root)
    else:
        await _extract_archive(zip_path, root, {}, member=member)
