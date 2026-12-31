# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CMS State Medicaid Agency directory CSV column parsing and endpoint seed builders."""

from __future__ import annotations

import csv
import hashlib
import io
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

from process.importers.provider_directory.candidate_seeds.seed_utils import (
    _base_path,
    _extract_urls_from_text,
    _is_seed_row_query_match,
    _provider_directory_base_from_catalog_url,
    _provider_directory_base_from_metadata_url,
    _read_text_from_path_or_url,
    _resource_type_from_provider_directory_url,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override

__all__ = (
    "_CmsSmaColumnIndex",
    "_CmsSmaRowContext",
    "_cms_sma_catalog_record",
    "_cms_sma_cell",
    "_cms_sma_column_index",
    "_cms_sma_columns",
    "_cms_sma_endpoint_groups",
    "_cms_sma_group_for",
    "_cms_sma_header_key",
    "_cms_sma_row_context",
    "_cms_sma_seed_rows",
    "_cms_sma_seed_rows_from_csv",
    "_cms_sma_selected_api_base",
    "_is_cms_sma_base_pair_related",
)


def _is_cms_sma_base_pair_related(left: str | None, right: str | None) -> bool:
    left_base = monolith_attr("_canonical_base")(left)
    right_base = monolith_attr("_canonical_base")(right)
    if not left_base or not right_base:
        return False
    left_parts = monolith_override("urllib", urllib).parse.urlsplit(left_base)
    right_parts = monolith_override("urllib", urllib).parse.urlsplit(right_base)
    if left_parts.netloc.lower() != right_parts.netloc.lower():
        return False
    left_path = monolith_override("_base_path", _base_path)(left_base)
    right_path = monolith_override("_base_path", _base_path)(right_base)
    return (
        left_path == right_path
        or not left_path
        or not right_path
        or left_path.startswith(f"{right_path}/")
        or right_path.startswith(f"{left_path}/")
    )


def _cms_sma_selected_api_base(production_base: str, capability_bases: list[str]) -> str:
    for capability_base in capability_bases:
        if monolith_override("_is_cms_sma_base_pair_related", _is_cms_sma_base_pair_related)(
            production_base, capability_base
        ):
            return capability_base
    return production_base


def _cms_sma_header_key(value: str | None) -> str:
    return (
        monolith_override("re", re).sub(r"[^a-z0-9]+", " ", (monolith_attr("_clean_text")(value) or "").lower()).strip()
    )


def _cms_sma_column_index(
    headers: list[str],
    keys: set[str],
    *,
    start: int = 0,
) -> int | None:
    for index, value in enumerate(headers[start:], start=start):
        if monolith_override("_cms_sma_header_key", _cms_sma_header_key)(value) in keys:
            return index
    return None


def _cms_sma_cell(row: list[str], index: int | None) -> str | None:
    if index is None or index >= len(row):
        return None
    return monolith_attr("_clean_text")(row[index])


@dataclass(frozen=True)
class _CmsSmaColumnIndex:
    state: int
    source_date: int | None
    production: int
    status: int
    capability: int | None
    public: int
    refresh: int | None
    version: int | None


@dataclass(frozen=True)
class _CmsSmaRowContext:
    state: str
    status: str | None
    public_value: str | None
    validation_status: str
    source_date: str | None
    refresh: str | None
    fhir_version: str | None


_DEFAULT_CMS_SMA_ENDPOINT_DIRECTORY_URL = (
    "https://raw.githubusercontent.com/CMSgov/SMA-Endpoint-Directory/main/SMAEndpointDirectory.csv"
)


def _cms_sma_columns(csv_rows: list[list[str]]) -> _CmsSmaColumnIndex | None:
    section_headers, field_headers = csv_rows[:2]
    header_key_fn = monolith_override("_cms_sma_header_key", _cms_sma_header_key)
    provider_start = next(
        (
            index
            for index, cell_value in enumerate(section_headers)
            if header_key_fn(cell_value) == "provider directory endpoint information"
        ),
        0,
    )
    column_index = monolith_override("_cms_sma_column_index", _cms_sma_column_index)
    state_idx = column_index(field_headers, {"state"})
    production_idx = column_index(field_headers, {"provider directory production base url"}, start=provider_start)
    status_idx = column_index(field_headers, {"status drop down list"}, start=provider_start)
    public_idx = column_index(field_headers, {"is the api public y n drop down list"}, start=provider_start)
    indices = monolith_override("_CmsSmaColumnIndex", _CmsSmaColumnIndex)(
        state=state_idx or 0,
        source_date=column_index(field_headers, {"information as of date date completing the survey"}),
        production=production_idx or 0,
        status=status_idx or 0,
        capability=column_index(field_headers, {"fhir capability statement link"}, start=provider_start),
        public=public_idx or 0,
        refresh=column_index(
            field_headers,
            {"data refresh frequency e g real time hourly daily weekly monthly"},
            start=provider_start,
        ),
        version=column_index(field_headers, {"fhir version drop down list"}, start=provider_start),
    )
    required_indices = (state_idx, production_idx, status_idx, public_idx)
    return indices if all(index is not None for index in required_indices) else None


def _cms_sma_row_context(csv_row: list[str], columns: _CmsSmaColumnIndex) -> _CmsSmaRowContext | None:
    state = monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.state)
    status = monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.status)
    public_value = monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.public)
    status_key = (status or "").strip().lower()
    if not state or status_key not in monolith_attr("CMS_SMA_TRACKED_PROVIDER_DIRECTORY_STATUSES"):
        return None
    if not (public_value or "").strip().lower().startswith("y"):
        return None
    validation_status = (
        monolith_attr("CMS_SMA_CATALOG_VALIDATION_STATUS")
        if status_key == "active"
        else monolith_attr("CMS_SMA_CATALOG_IN_DEVELOPMENT_STATUS")
    )
    return monolith_override("_CmsSmaRowContext", _CmsSmaRowContext)(
        state=state,
        status=status,
        public_value=public_value,
        validation_status=validation_status,
        source_date=monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.source_date),
        refresh=monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.refresh),
        fhir_version=monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.version),
    )


def _cms_sma_group_for(
    groups_by_base: dict[str, dict[str, Any]],
    api_base: str,
    capability_url_by_base: dict[str, str],
) -> dict[str, Any]:
    group = groups_by_base.setdefault(
        api_base,
        {
            "api_base": api_base,
            "endpoints": {},
            "equivalent_api_bases": [],
            "metadata_url": None,
        },
    )
    for capability_base, capability_url in capability_url_by_base.items():
        if monolith_override("_is_cms_sma_base_pair_related", _is_cms_sma_base_pair_related)(api_base, capability_base):
            group["metadata_url"] = group["metadata_url"] or capability_url
            monolith_attr("_append_unique")(group["equivalent_api_bases"], capability_base)
    return group


def _cms_sma_endpoint_groups(csv_row: list[str], columns: _CmsSmaColumnIndex) -> dict[str, dict[str, Any]]:
    production_urls = monolith_override("_extract_urls_from_text", _extract_urls_from_text)(
        monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.production)
    )
    capability_urls = monolith_override("_extract_urls_from_text", _extract_urls_from_text)(
        monolith_override("_cms_sma_cell", _cms_sma_cell)(csv_row, columns.capability)
    )
    capability_bases: list[str] = []
    capability_url_by_base: dict[str, str] = {}
    for capability_url in capability_urls:
        capability_base = monolith_override(
            "_provider_directory_base_from_metadata_url", _provider_directory_base_from_metadata_url
        )(capability_url)
        if capability_base:
            monolith_attr("_append_unique")(capability_bases, capability_base)
            capability_url_by_base.setdefault(capability_base, capability_url)
    groups_by_base: dict[str, dict[str, Any]] = {}
    for production_url in production_urls:
        production_base = monolith_override(
            "_provider_directory_base_from_catalog_url", _provider_directory_base_from_catalog_url
        )(production_url)
        if not production_base:
            continue
        api_base = monolith_override("_cms_sma_selected_api_base", _cms_sma_selected_api_base)(
            production_base, capability_bases
        )
        group = monolith_override("_cms_sma_group_for", _cms_sma_group_for)(
            groups_by_base, api_base, capability_url_by_base
        )
        monolith_attr("_append_unique")(group["equivalent_api_bases"], production_base)
        monolith_attr("_append_unique")(group["equivalent_api_bases"], production_url)
        resource_type = monolith_override(
            "_resource_type_from_provider_directory_url", _resource_type_from_provider_directory_url
        )(production_url)
        endpoint_field = monolith_attr("RESOURCE_ENDPOINT_FIELDS").get(resource_type or "")
        if endpoint_field and endpoint_field not in group["endpoints"]:
            group["endpoints"][endpoint_field] = production_url
    if groups_by_base:
        return groups_by_base
    for capability_base in capability_bases:
        group = monolith_override("_cms_sma_group_for", _cms_sma_group_for)(
            groups_by_base, capability_base, capability_url_by_base
        )
        group["metadata_url"] = group["metadata_url"] or capability_url_by_base.get(capability_base)
    return groups_by_base


def _cms_sma_catalog_record(
    context: _CmsSmaRowContext,
    group: dict[str, Any],
    source_url: str,
) -> dict[str, Any]:
    api_base = group["api_base"]
    state_key = monolith_override("re", re).sub(r"[^a-z0-9]+", "-", context.state.lower()).strip("-")
    digest = monolith_override("hashlib", hashlib).sha1(f"{context.state}|{api_base}".encode()).hexdigest()[:8]
    metadata = {
        "provider_directory_source_catalog": monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_SOURCE"),
        "provider_directory_confirmed_catalog_url": source_url,
        "provider_directory_catalog_status": context.status,
        "provider_directory_catalog_public": context.public_value,
        "provider_directory_equivalent_api_bases": group["equivalent_api_bases"],
    }
    if group["metadata_url"]:
        metadata["provider_directory_confirmed_metadata_url"] = group["metadata_url"]
    seed_row_by_field = {
        "id": f"cms-sma-{state_key}-{digest}",
        "org_name": f"State of {context.state}",
        "plan_name": f"{context.state} Medicaid Provider Directory",
        "api_base": api_base,
        "auth_type": "none",
        "last_validated_status": context.validation_status,
        "requires_registration": False,
        "fhir_version": context.fhir_version,
        "source": monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_SOURCE"),
        "source_detail": (f"CMS SMA Endpoint Directory public Provider Directory row state={context.state}"),
        "source_url": source_url,
        "source_date": context.source_date,
        "note": (
            "Catalog-discovered public Provider Directory endpoint from the CMS State "
            "Medicaid Agency Endpoint Directory; live probe validation controls "
            "resource import."
        ),
        "metadata_json": metadata,
        **group["endpoints"],
    }
    if context.refresh:
        seed_row_by_field["data_quality_checked"] = context.refresh
    return seed_row_by_field


def _cms_sma_seed_rows_from_csv(
    csv_text: str,
    *,
    source_query: str | None = None,
    source_url: str = _DEFAULT_CMS_SMA_ENDPOINT_DIRECTORY_URL,
) -> list[dict[str, Any]]:
    """Run the cms sma endpoint directory seed rows from csv step within provider-directory ingestion."""
    csv_rows = list(monolith_override("csv", csv).reader(monolith_override("io", io).StringIO(csv_text)))
    if len(csv_rows) < 2 or not (columns := monolith_override("_cms_sma_columns", _cms_sma_columns)(csv_rows)):
        return []
    seed_rows: list[dict[str, Any]] = []
    for csv_row in csv_rows[2:]:
        context = monolith_override("_cms_sma_row_context", _cms_sma_row_context)(csv_row, columns)
        if not context:
            continue
        for group in monolith_override("_cms_sma_endpoint_groups", _cms_sma_endpoint_groups)(csv_row, columns).values():
            seed_row_by_field = monolith_override("_cms_sma_catalog_record", _cms_sma_catalog_record)(
                context, group, source_url
            )
            if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(seed_row_by_field, source_query):
                seed_rows.append(seed_row_by_field)
    return seed_rows


def _cms_sma_seed_rows(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    catalog_path: str | None = None,
    catalog_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    url = (
        monolith_attr("_clean_text")(catalog_url)
        or monolith_attr("_clean_text")(
            monolith_override("os", os).getenv(monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_URL_ENV"))
        )
        or monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_URL")
    )
    text, source = monolith_override("_read_text_from_path_or_url", _read_text_from_path_or_url)(
        catalog_path, url, timeout=timeout
    )
    rows = monolith_override("_cms_sma_seed_rows_from_csv", _cms_sma_seed_rows_from_csv)(
        text,
        source_query=source_query,
        source_url=source,
    )
    return rows, {"source": source, "rows": len(rows)}
