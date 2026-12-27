# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unified mounted JSON worker launcher configuration loader."""

from __future__ import annotations

import copy
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

WORKER_CONFIG_FILE_ENV = "HLTHPRT_WORKER_CONFIG_FILE"
MAX_WORKER_CONFIG_BYTES = 2 * 1024 * 1024

_ALLOWED_TOP_LEVEL_KEYS = frozenset(
    {
        "version",
        "secret_env_selectors",
        "secret_volume_mounts",
        "resource_profiles",
        "source_worker_routes",
        "source_publication_routes",
    }
)
_RESOURCE_PROFILE_SECTIONS = frozenset({"requests", "limits"})
_RESOURCE_QUANTITY_KEYS = frozenset({"cpu", "memory"})
_LEGACY_CONFLICT_ENV_VARS = frozenset(
    {
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_FILE",
        "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON",
        "HLTHPRT_WORKER_JOB_SECRET_VOLUME_MOUNTS_JSON",
        "HLTHPRT_WORKER_JOB_RESOURCE_PROFILES_JSON",
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_ROUTES_JSON",
    }
)
_SECRET_ENV_CONTINUATION_RE = re.compile(r"^HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_([2-9]|[1-9][0-9]+)\Z")


class WorkerConfigError(ValueError):
    """Raised when the mounted worker configuration file is invalid or conflicts."""


@dataclass(frozen=True)
class WorkerConfig:
    """Validated launcher configuration loaded from the mounted JSON file."""

    secret_env_selectors: tuple[dict[str, Any], ...]
    secret_volume_mounts: tuple[dict[str, Any], ...]
    resource_profiles: dict[str, dict[str, Any]]
    source_worker_routes: tuple[dict[str, Any], ...]
    source_publication_routes: tuple[dict[str, Any], ...]


def _is_legacy_conflict_env(env_name: str) -> bool:
    return env_name in _LEGACY_CONFLICT_ENV_VARS or _SECRET_ENV_CONTINUATION_RE.fullmatch(env_name) is not None


def _check_legacy_env_conflicts() -> None:
    for env_name, env_value in os.environ.items():
        if _is_legacy_conflict_env(env_name) and env_value.strip():
            raise WorkerConfigError("worker_config_conflict")


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    parsed_by_key: dict[str, Any] = {}
    for field_name, field_value in pairs:
        if field_name in parsed_by_key:
            raise WorkerConfigError("worker_config_duplicate_key")
        parsed_by_key[field_name] = field_value
    return parsed_by_key


def _reject_json_constant(_constant_text: str) -> Any:
    raise WorkerConfigError("worker_config_invalid_constant")


def _read_bounded_json(config_path: Path) -> Any:
    try:
        with config_path.open("rb") as config_handle:
            raw_bytes = config_handle.read(MAX_WORKER_CONFIG_BYTES + 1)
    except OSError as error:
        raise WorkerConfigError("worker_config_unreadable") from error
    if len(raw_bytes) > MAX_WORKER_CONFIG_BYTES:
        raise WorkerConfigError("worker_config_too_large")
    try:
        raw_text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as error:
        raise WorkerConfigError("worker_config_invalid_utf8") from error
    try:
        return json.loads(
            raw_text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_json_constant,
        )
    except WorkerConfigError:
        raise
    except (ValueError, RecursionError) as error:
        raise WorkerConfigError("worker_config_invalid_json") from error


def _parse_root_mapping(parsed_document: Any) -> dict[str, Any]:
    if type(parsed_document) is not dict:
        raise WorkerConfigError("worker_config_root_invalid")
    version = parsed_document.get("version")
    if type(version) is not int or version != 1:
        raise WorkerConfigError("worker_config_version_invalid")
    if set(parsed_document) - _ALLOWED_TOP_LEVEL_KEYS:
        raise WorkerConfigError("worker_config_unknown_key")
    return parsed_document


def _is_nonempty_text(candidate: Any) -> bool:
    return type(candidate) is str and bool(candidate.strip())


def _has_alias_text(entry_by_field: dict[str, Any], primary: str, alias: str) -> bool:
    has_primary = primary in entry_by_field
    has_alias = alias in entry_by_field
    if has_primary == has_alias:
        return False
    return _is_nonempty_text(entry_by_field[primary] if has_primary else entry_by_field[alias])


def _validate_selector_section(root_by_key: dict[str, Any]) -> tuple[dict[str, Any], ...]:
    if "secret_env_selectors" not in root_by_key:
        return ()
    raw_entries = root_by_key["secret_env_selectors"]
    if type(raw_entries) is not list:
        raise WorkerConfigError("worker_config_secret_env_selectors_invalid")
    validated_entries: list[dict[str, Any]] = []
    for entry in raw_entries:
        if (
            type(entry) is not dict
            or not _is_nonempty_text(entry.get("name"))
            or not _has_alias_text(entry, "secretName", "secret_name")
            or not _is_nonempty_text(entry.get("key"))
        ):
            raise WorkerConfigError("worker_config_secret_env_selector_invalid")
        validated_entries.append(copy.deepcopy(entry))
    return tuple(validated_entries)


def _validate_mount_section(root_by_key: dict[str, Any]) -> tuple[dict[str, Any], ...]:
    if "secret_volume_mounts" not in root_by_key:
        return ()
    raw_entries = root_by_key["secret_volume_mounts"]
    if type(raw_entries) is not list:
        raise WorkerConfigError("worker_config_secret_volume_mounts_invalid")
    validated_entries: list[dict[str, Any]] = []
    for entry in raw_entries:
        if (
            type(entry) is not dict
            or not _has_alias_text(entry, "secretName", "secret_name")
            or not _has_alias_text(entry, "mountPath", "mount_path")
        ):
            raise WorkerConfigError("worker_config_secret_volume_mount_invalid")
        validated_entries.append(copy.deepcopy(entry))
    return tuple(validated_entries)


def _is_valid_resource_quantity(quantity: Any) -> bool:
    if type(quantity) is str:
        return bool(quantity.strip())
    if type(quantity) is int:
        return quantity > 0
    return False


def _validate_resource_quantities(quantities_by_key: Any) -> dict[str, str | int]:
    if type(quantities_by_key) is not dict or set(quantities_by_key) - _RESOURCE_QUANTITY_KEYS:
        raise WorkerConfigError("worker_config_resource_profile_invalid")
    validated_by_key: dict[str, str | int] = {}
    for resource_key, quantity in quantities_by_key.items():
        if not _is_valid_resource_quantity(quantity):
            raise WorkerConfigError("worker_config_resource_profile_invalid")
        validated_by_key[resource_key] = quantity
    return validated_by_key


def _validate_resource_entry(profile_spec: Any) -> dict[str, dict[str, str | int]]:
    if type(profile_spec) is not dict or set(profile_spec) - _RESOURCE_PROFILE_SECTIONS:
        raise WorkerConfigError("worker_config_resource_profile_invalid")
    return {
        section_name: _validate_resource_quantities(section_spec) for section_name, section_spec in profile_spec.items()
    }


def _validate_resource_profiles(root_by_key: dict[str, Any]) -> dict[str, dict[str, Any]]:
    if "resource_profiles" not in root_by_key:
        return {}
    raw_profiles = root_by_key["resource_profiles"]
    if type(raw_profiles) is not dict:
        raise WorkerConfigError("worker_config_resource_profiles_invalid")
    profiles_by_name: dict[str, dict[str, Any]] = {}
    for profile_name, profile_spec in raw_profiles.items():
        if not _is_nonempty_text(profile_name):
            raise WorkerConfigError("worker_config_resource_profile_invalid")
        profiles_by_name[profile_name] = _validate_resource_entry(profile_spec)
    return profiles_by_name


def _validate_route_section(
    root_by_key: dict[str, Any],
    section_key: str,
    *,
    is_acquisition: bool,
) -> tuple[dict[str, Any], ...]:
    if section_key not in root_by_key:
        return ()
    raw_routes = root_by_key[section_key]
    from api import provider_directory_source_worker

    try:
        validated_routes = provider_directory_source_worker.validate_configured_routes(
            raw_routes,
            is_acquisition=is_acquisition,
        )
    except ValueError as error:
        raise WorkerConfigError(f"worker_config_{section_key}_invalid") from error
    return tuple(copy.deepcopy(route) for route in validated_routes)


def load_worker_config() -> WorkerConfig | None:
    """Load and validate the unified worker config file when configured."""

    config_path_text = os.getenv(WORKER_CONFIG_FILE_ENV, "").strip()
    if not config_path_text:
        return None
    _check_legacy_env_conflicts()
    root_by_key = _parse_root_mapping(_read_bounded_json(Path(config_path_text)))
    return WorkerConfig(
        secret_env_selectors=_validate_selector_section(root_by_key),
        secret_volume_mounts=_validate_mount_section(root_by_key),
        resource_profiles=_validate_resource_profiles(root_by_key),
        source_worker_routes=_validate_route_section(
            root_by_key,
            "source_worker_routes",
            is_acquisition=True,
        ),
        source_publication_routes=_validate_route_section(
            root_by_key,
            "source_publication_routes",
            is_acquisition=False,
        ),
    )
