# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory seed database, retest catalog, supplemental loader, and deduplication helpers."""

from __future__ import annotations

import os
import shutil
import sqlite3
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.candidate_seeds.catalog_parsers import (
    _seed_rows_from_amerihealth_caritas_catalog,
    _seed_rows_from_contra_costa_catalog,
)
from process.importers.provider_directory.candidate_seeds.cms_sma import _cms_sma_seed_rows
from process.importers.provider_directory.candidate_seeds.copy_upsert import _short_error
from process.importers.provider_directory.candidate_seeds.reviewed_seeds import (
    _reviewed_provider_directory_candidate_seed_rows,
)
from process.importers.provider_directory.candidate_seeds.seed_utils import (
    _has_recoverable_seed_base,
    _is_seed_row_query_match,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override

__all__ = (
    "_append_unique_metadata_value",
    "_dedupe_source_rows",
    "_download_retest_results",
    "_download_seed_db",
    "_loaded_supplemental_catalog",
    "_merge_skipped_source_row_metadata",
    "_read_provider_directory_retest_results",
    "_remote_supplemental_catalogs",
    "_resolve_retest_results",
    "_resolve_seed_db",
    "_seed_rows_from_retest_results",
    "_seed_rows_from_sqlite",
    "_seed_rows_from_supplemental_catalogs",
)


def _seed_rows_from_sqlite(
    path: Path, *, limit: int | None = None, source_query: str | None = None
) -> list[dict[str, Any]]:
    conn = monolith_override("sqlite3", sqlite3).connect(str(path))
    conn.row_factory = monolith_override("sqlite3", sqlite3).Row
    try:
        sql = "SELECT * FROM payers"
        params: list[Any] = []
        if source_query:
            sql += " WHERE lower(org_name) LIKE ? OR lower(plan_name) LIKE ?"
            needle = f"%{source_query.lower()}%"
            params.extend([needle, needle])
        sql += " ORDER BY id"
        if limit and limit > 0:
            sql += " LIMIT ?"
            params.append(limit)
        return [dict(row) for row in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _loaded_supplemental_catalog(
    loader: Callable[[], tuple[list[dict[str, Any]], dict[str, Any]]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    try:
        return loader()
    except Exception as failure:
        return [], {"rows": 0, "error": monolith_override("_short_error", _short_error)(failure)}


def _remote_supplemental_catalogs(
    *,
    source_query: str | None,
    timeout: int,
    amerihealth_catalog_path: str | None,
    amerihealth_catalog_url: str | None,
    contra_costa_catalog_path: str | None,
    contra_costa_catalog_url: str | None,
    cms_catalog_path: str | None,
    cms_catalog_url: str | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    remote_rows: list[dict[str, Any]] = []
    metrics_by_catalog: dict[str, Any] = {}
    loaders_by_catalog = {
        "amerihealth_caritas": lambda: monolith_override(
            "_seed_rows_from_amerihealth_caritas_catalog", _seed_rows_from_amerihealth_caritas_catalog
        )(
            source_query=source_query,
            timeout=timeout,
            catalog_path=amerihealth_catalog_path,
            catalog_url=amerihealth_catalog_url,
        ),
        "contra_costa": lambda: monolith_override(
            "_seed_rows_from_contra_costa_catalog", _seed_rows_from_contra_costa_catalog
        )(
            source_query=source_query,
            timeout=timeout,
            catalog_path=contra_costa_catalog_path,
            catalog_url=contra_costa_catalog_url,
        ),
        "cms_sma_endpoint_directory": lambda: monolith_override("_cms_sma_seed_rows", _cms_sma_seed_rows)(
            source_query=source_query,
            timeout=timeout,
            catalog_path=cms_catalog_path,
            catalog_url=cms_catalog_url,
        ),
    }
    for catalog_name, loader in loaders_by_catalog.items():
        catalog_rows, catalog_metrics = monolith_override("_loaded_supplemental_catalog", _loaded_supplemental_catalog)(
            loader
        )
        remote_rows.extend(catalog_rows)
        metrics_by_catalog[catalog_name] = catalog_metrics
    return remote_rows, metrics_by_catalog


def _seed_rows_from_supplemental_catalogs(
    *,
    source_query: str | None = None,
    timeout: int = 30,
    amerihealth_caritas_catalog_path: str | None = None,
    amerihealth_caritas_catalog_url: str | None = None,
    contra_costa_catalog_path: str | None = None,
    contra_costa_catalog_url: str | None = None,
    cms_sma_endpoint_directory_path: str | None = None,
    cms_sma_endpoint_directory_url: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build rows from supplemental catalogs used to seed provider-directory discovery."""
    supplemental_rows: list[dict[str, Any]] = []
    metrics_by_name: dict[str, Any] = {"catalogs": {}}
    candidate_rows = monolith_override(
        "_reviewed_provider_directory_candidate_seed_rows", _reviewed_provider_directory_candidate_seed_rows
    )(source_query=source_query)
    supplemental_rows.extend(candidate_rows)
    metrics_by_name["catalogs"]["reviewed_provider_directory_candidates"] = {
        "source": monolith_attr("REVIEWED_PROVIDER_DIRECTORY_CANDIDATE_SOURCE"),
        "rows": len(candidate_rows),
    }
    remote_rows, remote_metrics_by_catalog = monolith_override(
        "_remote_supplemental_catalogs", _remote_supplemental_catalogs
    )(
        source_query=source_query,
        timeout=timeout,
        amerihealth_catalog_path=amerihealth_caritas_catalog_path,
        amerihealth_catalog_url=amerihealth_caritas_catalog_url,
        contra_costa_catalog_path=contra_costa_catalog_path,
        contra_costa_catalog_url=contra_costa_catalog_url,
        cms_catalog_path=cms_sma_endpoint_directory_path,
        cms_catalog_url=cms_sma_endpoint_directory_url,
    )
    supplemental_rows.extend(remote_rows)
    metrics_by_name["catalogs"].update(remote_metrics_by_catalog)
    baked_rows, baked_metrics = monolith_override("source_selection", source_selection).baked_seed_rows(
        monolith_module(), source_query=source_query
    )
    supplemental_rows.extend(baked_rows)
    metrics_by_name["catalogs"].update(baked_metrics)
    metrics_by_name["rows"] = len(supplemental_rows)
    return supplemental_rows, metrics_by_name


def _read_provider_directory_retest_results(path: Path) -> tuple[Any, list[Any]]:
    return monolith_override("source_selection", source_selection).read_retest_results(path)


def _seed_rows_from_retest_results(path: Path, *, source_query: str | None = None) -> list[dict[str, Any]]:
    """Load normalized Provider Directory seed rows from a retest report."""
    retest_document, retest_results = monolith_override(
        "_read_provider_directory_retest_results", _read_provider_directory_retest_results
    )(path)
    seed_rows: list[dict[str, Any]] = []
    allowed_classifications = {"valid", "valid_non_fhir", "auth_required"}
    for index, result_record in enumerate(retest_results):
        if not isinstance(result_record, dict):
            continue
        classification = (monolith_attr("_clean_text")(result_record.get("classification")) or "").lower()
        api_base = monolith_attr("_clean_text")(result_record.get("api_base"))
        org_name = monolith_attr("_clean_text")(result_record.get("org_name"))
        if not api_base or not org_name:
            continue
        is_auth_required = classification == "auth_required"
        seed_by_field = {
            "id": monolith_attr("_clean_text")(result_record.get("payer_id")) or f"retest-{index}",
            "org_name": org_name,
            "plan_name": monolith_attr("_clean_text")(result_record.get("plan_name")) or "Provider Directory Retest",
            "api_base": api_base,
            "auth_type": (
                "open"
                if classification == "valid"
                else monolith_attr("_clean_text")(result_record.get("auth_type"))
                or ("OAuth2 Client Credentials" if is_auth_required else "none")
            ),
            "last_validated_status": classification,
            "requires_registration": is_auth_required,
            "fhir_version": monolith_attr("_clean_text")(result_record.get("fhir_version")),
            "source": "provider-directory-db-retest",
            "note": "Supplemental source from provider-directory-db retest_results.json",
            "source_detail": (
                f"retest classification={classification}; status_code={result_record.get('status_code')}"
            ),
            "source_url": monolith_attr("_clean_text")(result_record.get("url")),
            "source_date": (
                monolith_attr("_clean_text")(retest_document.get("tested_at"))
                if isinstance(retest_document, dict)
                else None
            ),
        }
        if classification not in allowed_classifications and not monolith_override(
            "_has_recoverable_seed_base", _has_recoverable_seed_base
        )(seed_by_field):
            continue
        if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(seed_by_field, source_query):
            seed_rows.append(seed_by_field)
    return seed_rows


def _append_unique_metadata_value(metadata: dict[str, Any], key: str, value: str | None) -> None:
    clean_value = monolith_attr("_clean_text")(value)
    if not clean_value:
        return
    values = metadata.get(key)
    if not isinstance(values, list):
        values = []
    if clean_value not in values:
        values.append(clean_value)
    metadata[key] = values


def _merge_skipped_source_row_metadata(target: dict[str, Any], skipped: dict[str, Any]) -> None:
    target_metadata_by_name = target.setdefault("metadata_json", {})
    if not isinstance(target_metadata_by_name, dict):
        target_metadata_by_name = {}
        target["metadata_json"] = target_metadata_by_name
    raw_skipped_metadata = skipped.get("metadata_json")
    skipped_metadata: dict[str, Any] = raw_skipped_metadata if isinstance(raw_skipped_metadata, dict) else {}
    target_base = monolith_attr("_canonical_base")(target.get("canonical_api_base") or target.get("api_base"))
    for raw_base in (
        skipped.get("api_base"),
        skipped.get("canonical_api_base"),
        skipped_metadata.get("provider_directory_previous_api_base"),
        skipped_metadata.get("provider_directory_confirmed_base"),
    ):
        base = monolith_attr("_canonical_base")(raw_base)
        if base and base != target_base:
            monolith_override("_append_unique_metadata_value", _append_unique_metadata_value)(
                target_metadata_by_name, "provider_directory_equivalent_api_bases", base
            )
    skipped_override = monolith_attr("_clean_text")(skipped_metadata.get("provider_directory_override"))
    if skipped_override:
        monolith_override("_append_unique_metadata_value", _append_unique_metadata_value)(
            target_metadata_by_name, "provider_directory_merged_overrides", skipped_override
        )


def _dedupe_source_rows(source_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    deduped_source_rows: list[dict[str, Any]] = []
    seen_source_ids: set[str] = set()
    seen_source_keys: set[tuple[str, str, str]] = set()
    seen_org_base_keys: set[tuple[str, str]] = set()
    rows_by_source_id: dict[str, dict[str, Any]] = {}
    rows_by_source_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    rows_by_org_base_key: dict[tuple[str, str], dict[str, Any]] = {}
    for source_row_by_field in source_rows:
        source_id = monolith_attr("_clean_text")(source_row_by_field.get("source_id"))
        org_name_key = (monolith_attr("_clean_text")(source_row_by_field.get("org_name")) or "").lower()
        plan_name_key = (monolith_attr("_clean_text")(source_row_by_field.get("plan_name")) or "").lower()
        api_base_key = (
            monolith_attr("_canonical_base")(
                source_row_by_field.get("canonical_api_base") or source_row_by_field.get("api_base")
            )
            or ""
        )
        source_key = (org_name_key, plan_name_key, api_base_key)
        org_base_key = (org_name_key, api_base_key)
        is_retest = source_row_by_field.get("seed_source") == "provider-directory-db-retest"
        if source_id and source_id in seen_source_ids:
            monolith_override("_merge_skipped_source_row_metadata", _merge_skipped_source_row_metadata)(
                rows_by_source_id[source_id], source_row_by_field
            )
            continue
        if is_retest and (source_key in seen_source_keys or org_base_key in seen_org_base_keys):
            # The duplicate-key guard guarantees one retained row.
            retained = rows_by_source_key.get(source_key) or rows_by_org_base_key[org_base_key]
            monolith_override("_merge_skipped_source_row_metadata", _merge_skipped_source_row_metadata)(
                retained, source_row_by_field
            )
            continue
        if source_id:
            seen_source_ids.add(source_id)
            rows_by_source_id[source_id] = source_row_by_field
        if is_retest:
            seen_source_keys.add(source_key)
            rows_by_source_key[source_key] = source_row_by_field
        if org_name_key and api_base_key:
            seen_org_base_keys.add(org_base_key)
            rows_by_org_base_key[org_base_key] = source_row_by_field
        deduped_source_rows.append(source_row_by_field)
    return deduped_source_rows


def _download_seed_db(seed_db_url: str, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    request = monolith_override("urllib", urllib).request.Request(
        seed_db_url, headers={"User-Agent": monolith_attr("USER_AGENT")}
    )
    tmp = destination.with_suffix(destination.suffix + ".tmp")
    with (
        monolith_override("urllib", urllib).request.urlopen(request, timeout=120) as response,
        tmp.open("wb") as handle,
    ):
        monolith_override("shutil", shutil).copyfileobj(response, handle)
    tmp.replace(destination)
    return destination


def _resolve_seed_db(
    seed_db_path: str | None, seed_db_url: str | None
) -> tuple[Path | None, tempfile.TemporaryDirectory | None]:
    if seed_db_path:
        return monolith_override("Path", Path)(seed_db_path), None
    if not seed_db_url:
        seed_db_url = monolith_override("os", os).getenv(
            "HLTHPRT_PROVIDER_DIRECTORY_SEED_DB_URL", monolith_attr("DEFAULT_SEED_DB_URL")
        )
    tmpdir = monolith_override("tempfile", tempfile).TemporaryDirectory()
    path = monolith_override("Path", Path)(tmpdir.name) / "provider_directory.db"
    return monolith_override("_download_seed_db", _download_seed_db)(seed_db_url, path), tmpdir


def _download_retest_results(retest_results_url: str, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    request = monolith_override("urllib", urllib).request.Request(
        retest_results_url, headers={"User-Agent": monolith_attr("USER_AGENT")}
    )
    tmp = destination.with_suffix(destination.suffix + ".tmp")
    with (
        monolith_override("urllib", urllib).request.urlopen(request, timeout=120) as response,
        tmp.open("wb") as handle,
    ):
        monolith_override("shutil", shutil).copyfileobj(response, handle)
    tmp.replace(destination)
    return destination


def _resolve_retest_results(
    retest_results_path: str | None,
    retest_results_url: str | None,
) -> tuple[Path | None, tempfile.TemporaryDirectory | None]:
    if retest_results_path:
        return monolith_override("Path", Path)(retest_results_path), None
    if not retest_results_url:
        retest_results_url = monolith_override("os", os).getenv("HLTHPRT_PROVIDER_DIRECTORY_RETEST_RESULTS_URL")
    if not retest_results_url:
        return None, None
    tmpdir = monolith_override("tempfile", tempfile).TemporaryDirectory()
    path = monolith_override("Path", Path)(tmpdir.name) / "retest_results.json"
    return monolith_override("_download_retest_results", _download_retest_results)(retest_results_url, path), tmpdir
