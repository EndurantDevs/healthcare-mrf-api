# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source-discovery configuration loading, paths, and provider/resolver lookups."""

from __future__ import annotations

import json
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Any

from process.discovery.compat import discovery_override
from process.discovery.models import DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS

SOURCE_CONFIG_ENV = "HLTHPRT_MRF_DISCOVERY_SOURCE_CONFIG"
PRIVATE_SEED_CONTEXT_PATHS_ENV = "HLTHPRT_MRF_DISCOVERY_PRIVATE_SEED_CONTEXT_PATHS"
PRIVATE_QUERY_CONTEXT_PATHS_ENV = "HLTHPRT_MRF_DISCOVERY_PRIVATE_QUERY_CONTEXT_PATHS"
DEFAULT_SOURCE_CONFIG = Path("specs/mrf_source_discovery_sources.json")
DEFAULT_PRIVATE_QUERY_CONTEXT_LIMIT = 5000


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _source_config_path() -> Path:
    configured = os.getenv(SOURCE_CONFIG_ENV)
    path = Path(configured) if configured else discovery_override("DEFAULT_SOURCE_CONFIG", DEFAULT_SOURCE_CONFIG)
    return path if path.is_absolute() else discovery_override("_repo_root", _repo_root)() / path


@lru_cache(maxsize=8)
def _load_source_config(config_path: Path) -> dict[str, Any]:
    return json.loads(config_path.read_text(encoding="utf-8"))


def _source_config() -> dict[str, Any]:
    config_path = discovery_override("_source_config_path", _source_config_path)()
    return discovery_override("_load_source_config", _load_source_config)(config_path)


def _provider_config(provider: str) -> dict[str, Any]:
    """Return the configured source-discovery provider definition."""
    providers = discovery_override("_source_config", _source_config)().get("providers") or {}
    config = providers.get(provider)
    if not isinstance(config, dict):
        raise ValueError(f"unsupported provider: {provider}")
    return config


def _platform_resolver_config(platform: str | None) -> dict[str, Any]:
    """Return a copy of the resolver configuration for one platform."""
    if not platform:
        return {}
    resolvers = discovery_override("_source_config", _source_config)().get("platform_resolvers") or {}
    config = resolvers.get(str(platform))
    return dict(config) if isinstance(config, dict) else {}


def _source_query_expansion_platforms() -> set[str]:
    """Return platforms allowed to expand targeted source queries."""
    values = discovery_override("_source_config", _source_config)().get("source_query_expansion_platforms")
    if not isinstance(values, list):
        values = list(
            discovery_override("DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS", DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS)
        )
    return {str(value or "").strip() for value in values if str(value or "").strip()}


def _seed_list_config(name: str | None) -> dict[str, Any]:
    seed_list_name = str(name or "").strip()
    if not seed_list_name:
        raise ValueError("seed list name is required")
    seed_lists = discovery_override("_source_config", _source_config)().get("seed_lists") or {}
    config = seed_lists.get(seed_list_name)
    if not isinstance(config, dict):
        raise ValueError(f"unsupported seed list: {seed_list_name}")
    return dict(config)


def _configured_provider_names(key: str) -> list[str]:
    values = discovery_override("_source_config", _source_config)().get(key) or []
    return [str(item).strip().lower() for item in values if str(item).strip()]


def _resolve_config_path(value: str | None) -> Path:
    if not value:
        raise ValueError("provider path is required")
    path = Path(value)
    return path if path.is_absolute() else discovery_override("_repo_root", _repo_root)() / path


def _required_url(config: dict[str, Any]) -> str:
    url = str(config.get("url") or "").strip()
    if not url:
        raise ValueError("provider URL is required")
    return url


def _parse_provider_list(provider: str | None, *, test_mode: bool) -> list[str]:
    configured_names = discovery_override("_configured_provider_names", _configured_provider_names)
    if not provider or provider == "all":
        return configured_names("test_providers" if test_mode else "default_providers")
    parts = [item.strip().lower() for item in re.split(r"[, ]+", provider) if item.strip()]
    return parts or configured_names("test_providers" if test_mode else "default_providers")
