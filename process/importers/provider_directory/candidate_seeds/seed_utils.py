# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory seed query matching, URL base extraction, and catalog text loading."""

from __future__ import annotations

import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES

__all__ = (
    "_base_path",
    "_extract_urls_from_text",
    "_has_importable_seed_override",
    "_has_recoverable_seed_base",
    "_is_seed_row_query_match",
    "_provider_api_base_from_url",
    "_provider_directory_base_from_catalog_url",
    "_provider_directory_base_from_metadata_url",
    "_read_text_from_path_or_url",
    "_resource_type_from_provider_directory_url",
)


def _is_seed_row_query_match(row: dict[str, Any], source_query: str | None) -> bool:
    query = monolith_attr("_clean_text")(source_query)
    if not query:
        return True
    needle = query.lower()
    return any(
        needle in (monolith_attr("_clean_text")(row.get(field)) or "").lower() for field in ("org_name", "plan_name")
    )


def _has_importable_seed_override(row: dict[str, Any]) -> bool:
    source_row = monolith_attr("_source_row_from_seed")(row)
    metadata = source_row.get("metadata_json") or {}
    if not metadata.get("provider_directory_override"):
        return False
    validation = (monolith_attr("_clean_text")(source_row.get("last_validated_status")) or "").lower()
    return validation in {"", "valid", "auth_required"}


def _has_recoverable_seed_base(row: dict[str, Any]) -> bool:
    if monolith_override("_has_importable_seed_override", _has_importable_seed_override)(row):
        return True
    source_row = monolith_attr("_source_row_from_seed")(row)
    metadata = source_row.get("metadata_json") or {}
    return metadata.get("provider_directory_base_normalization") == "resource_or_metadata_parent_base"


def _provider_api_base_from_url(url: str | None) -> str | None:
    text = monolith_attr("_clean_text")(url)
    if not text or "/provider-api" not in text:
        return None
    prefix = text.split("/provider-api", 1)[0]
    return monolith_attr("_canonical_base")(f"{prefix}/provider-api")


def _provider_directory_base_from_metadata_url(url: str | None) -> str | None:
    text = monolith_attr("_clean_text")(url)
    if not text:
        return None
    parsed = monolith_override("urllib", urllib).parse.urlsplit(text)
    if not parsed.scheme or not parsed.netloc:
        return None
    path = parsed.path.rstrip("/")
    if not path.lower().endswith("/metadata"):
        return None
    base_path = path[: -len("/metadata")].rstrip("/")
    if not base_path:
        return None
    return monolith_attr("_canonical_base")(
        monolith_override("urllib", urllib).parse.urlunsplit((parsed.scheme, parsed.netloc, base_path, "", ""))
    )


def _extract_urls_from_text(value: str | None) -> list[str]:
    text = (monolith_attr("_clean_text")(value) or "").replace("\xa0", " ")
    urls: list[str] = []
    for match in monolith_attr("URL_IN_TEXT_RE").finditer(text):
        url = match.group(0).strip().rstrip(".,;")
        if url and url not in urls:
            urls.append(url)
    return urls


def _resource_type_from_provider_directory_url(url: str | None) -> str | None:
    canonical = monolith_attr("_canonical_base")(url)
    if not canonical:
        return None
    parsed = monolith_override("urllib", urllib).parse.urlsplit(canonical)
    segments = [segment for segment in parsed.path.strip("/").split("/") if segment]
    if not segments:
        return None
    resource_type_by_key = {
        resource_type.lower(): resource_type
        for resource_type in monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    }
    return resource_type_by_key.get(segments[-1].lower())


def _provider_directory_base_from_catalog_url(url: str | None) -> str | None:
    canonical = monolith_attr("_canonical_base")(url)
    if not canonical:
        return None
    return monolith_attr("_resource_or_metadata_parent_base")(canonical) or canonical


def _base_path(value: str | None) -> str:
    parsed = monolith_override("urllib", urllib).parse.urlsplit(value or "")
    return parsed.path.rstrip("/").lower()


def _read_text_from_path_or_url(path: str | None, url: str, *, timeout: int) -> tuple[str, str]:
    clean_path = monolith_attr("_clean_text")(path)
    if clean_path:
        return monolith_override("Path", Path)(clean_path).read_text(encoding="utf-8"), clean_path
    request = monolith_override("urllib", urllib).request.Request(
        url, headers={"User-Agent": monolith_attr("USER_AGENT")}
    )
    with monolith_override("urllib", urllib).request.urlopen(request, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace"), url
