# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Portable, non-custody serving-epoch digests for read-cache invalidation."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import re
import time
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from db.procedure_taxonomy_signal_sql import (
    TAXONOMY_PUBLICATION_STATE,
    procedure_taxonomy_control_schema,
    procedure_taxonomy_publication_schema,
)
from db.registry_schema import registry_schema

SERVING_EPOCHS_VERSION = 1
SERVING_EPOCH_DOMAINS: tuple[str, ...] = (
    "npi",
    "address",
    "provider_directory",
    "network_catalog",
    "plans",
    "pricing_claims",
    "drug_claims",
    "quality",
    "site_intelligence",
    "fhir_formulary",
    "hospital_prices",
    "hospital_pricing_analytics",
    "pharmacies",
    "geo",
    "codes",
)

_CACHE_TTL_ENV = "HLTHPRT_SERVING_EPOCHS_CACHE_TTL_SECONDS"
_DEFAULT_CACHE_TTL_SECONDS = 5.0
_CACHE_MAX_ENTRIES = 16
_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
_POINTER_SCHEMA = "provider_directory_editions"
_FORMULARY_POINTER_SCHEMA = "formulary_editions"
_RX_ROLLUP_TABLE = "pricing_provider_rx_rollup"
_UTC_TS_FORMAT = 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
_NAIVE_TS_FORMAT = 'YYYY-MM-DD"T"HH24:MI:SS.US'

_PLANS_IMPORTERS = ("mrf", "plan-attributes", "plan-search-summary")
_PRICING_IMPORTERS = (
    "claims-pricing",
    "claims-procedures",
    "plan-pricing-code-projection",
    "plan-pricing-em-attribution",
    "plan-pricing-em-distance",
    "plan-pricing-prewarm",
    "plan-pricing-projection",
    "ptg-provider-membership-projection",
    "ptg2",
)
_DRUG_IMPORTERS = ("drug-claims",)
_QUALITY_IMPORTERS = ("provider-quality", "cms-star-ratings")
_CODES_IMPORTERS = (
    "clinical-reference",
    "code-sets",
    "label",
    "ms-drg",
    "nucc",
    "terminology-synonyms",
)
_TRACKED_IMPORTERS = tuple(
    sorted(
        {
            *_PLANS_IMPORTERS,
            *_PRICING_IMPORTERS,
            *_DRUG_IMPORTERS,
            *_QUALITY_IMPORTERS,
            *_CODES_IMPORTERS,
        }
    )
)

_DEFAULT_PRESENCE_TTL_SECONDS = 60.0
_DEGRADED_PRESENCE_TTL_SECONDS = 15.0
_DOMAIN_CACHE_MAX_ENTRIES = _CACHE_MAX_ENTRIES * len(SERVING_EPOCH_DOMAINS)
_CacheKey = tuple[int, str, str, str | None]
_EPOCH_CACHE: OrderedDict[_CacheKey, tuple[float, dict[str, str]]] = OrderedDict()
_DOMAIN_EPOCH_CACHE: OrderedDict[tuple[_CacheKey, str], tuple[float, str]] = OrderedDict()
_PRESENCE_CACHE: OrderedDict[_CacheKey, tuple[float, frozenset[str], frozenset[str]]] = OrderedDict()
_INFLIGHT_LOCKS_BY_KEY: OrderedDict[tuple[Any, ...], asyncio.Lock] = OrderedDict()

_REQUIRED_KEYS_BY_DOMAIN: Mapping[str, frozenset[str]] = {
    "npi": frozenset({"npi_gen"}),
    "address": frozenset({"addr_gen", "addr_alias"}),
    "provider_directory": frozenset({"pd_editions", "pd_profile_gen", "cms_npd_release", "ref_family"}),
    "network_catalog": frozenset({"net_control", "net_manifest", "reg_rev"}),
    "plans": frozenset({"ref_family", "plan_summary", "import_run"}),
    "pricing_claims": frozenset(
        {
            "writer_generations",
            "proc_tax_signal",
            "tax_pub_state",
            "ptg2_snapshot",
            "ptg2_source",
            "ptg2_plan_source",
            "import_run",
        }
    ),
    "drug_claims": frozenset({"writer_generations", "rx_rollup", "import_run"}),
    "quality": frozenset({"ref_family", "cms_care_compare", "import_run"}),
    "fhir_formulary": frozenset({"fhir_formulary", "fhir_formulary_editions"}),
    "hospital_prices": frozenset({"hospital_prices", "hospital_price_attempts"}),
    "hospital_pricing_analytics": frozenset({"hospital_pricing_analytics"}),
    "codes": frozenset(
        {"writer_generations", "code_sets_gen", "ms_drg_gen", "clinical_area", "ref_family", "import_run"}
    ),
    "geo": frozenset({"addr_gen", "addr_alias", "ref_family"}),
    "pharmacies": frozenset({"partd_snapshot", "license_snapshot", "ref_family", "addr_gen", "addr_alias"}),
    "site_intelligence": frozenset(
        {
            "addr_gen",
            "addr_alias",
            "ref_family",
            "partd_snapshot",
            "license_snapshot",
            "writer_generations",
            "proc_tax_signal",
            "tax_pub_state",
            "ptg2_snapshot",
            "ptg2_source",
            "ptg2_plan_source",
            "import_run",
        }
    ),
}
_IMPORTERS_BY_DOMAIN: Mapping[str, tuple[str, ...]] = {
    "plans": _PLANS_IMPORTERS,
    "pricing_claims": _PRICING_IMPORTERS,
    "drug_claims": _DRUG_IMPORTERS,
    "quality": _QUALITY_IMPORTERS,
    "codes": _CODES_IMPORTERS,
    "site_intelligence": _PRICING_IMPORTERS,
}


def _quote(identifier: str) -> str:
    if _IDENTIFIER_RE.fullmatch(identifier) is None:
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _qualified(schema: str, table: str) -> str:
    return f"{_quote(schema)}.{_quote(table)}"


def _db_schema() -> str:
    runtime = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy = os.getenv("DB_SCHEMA")
    if runtime and legacy and runtime != legacy:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must identify the same schema")
    schema = (runtime or legacy or "mrf").strip()
    if _IDENTIFIER_RE.fullmatch(schema) is None:
        raise ValueError("Database schema identifier is invalid")
    return schema


def _cache_ttl_seconds() -> float:
    raw = os.getenv(_CACHE_TTL_ENV)
    if raw is None:
        return _DEFAULT_CACHE_TTL_SECONDS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEFAULT_CACHE_TTL_SECONDS


def _session_bind_id(session: Any) -> int | None:
    get_bind = getattr(session, "get_bind", None)
    if not callable(get_bind):
        return None
    try:
        bind = get_bind()
    except Exception:
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved_bind = getattr(engine, "sync_engine", None) or engine
    return id(resolved_bind)


def _lru_put(cache: OrderedDict, key: Any, cached_entry: Any, *, max_entries: int = _CACHE_MAX_ENTRIES) -> None:
    cache[key] = cached_entry
    cache.move_to_end(key)
    while len(cache) > max_entries:
        cache.popitem(last=False)


def _inflight_lock(lock_key: tuple[Any, ...]) -> asyncio.Lock:
    loop_key = (id(asyncio.get_running_loop()), *lock_key)
    existing = _INFLIGHT_LOCKS_BY_KEY.get(loop_key)
    if existing is not None:
        _INFLIGHT_LOCKS_BY_KEY.move_to_end(loop_key)
        return existing
    created = asyncio.Lock()
    _INFLIGHT_LOCKS_BY_KEY[loop_key] = created
    while len(_INFLIGHT_LOCKS_BY_KEY) > _DOMAIN_CACHE_MAX_ENTRIES:
        oldest_key, oldest_lock = next(iter(_INFLIGHT_LOCKS_BY_KEY.items()))
        if oldest_lock.locked():
            break
        _INFLIGHT_LOCKS_BY_KEY.pop(oldest_key, None)
    return created


def _sqlstate(exc: BaseException) -> str | None:
    orig = getattr(exc, "orig", exc)
    code = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    return str(code) if code is not None else None


def _candidate_relations(
    db_schema: str,
    reg_schema: str,
    taxonomy_control_schema: str | None,
) -> dict[str, str]:
    relation_by_key = {
        "npi_gen": _qualified(db_schema, "npi_result_generation"),
        "addr_gen": _qualified(db_schema, "entity_address_result_generation"),
        "addr_alias": _qualified(db_schema, "address_alias_state_v1"),
        "pd_editions": _qualified(_POINTER_SCHEMA, "current_edition"),
        "pd_profile_gen": _qualified(db_schema, "provider_directory_profile_serving_generation"),
        "cms_npd_release": _qualified(db_schema, "cms_npd_release"),
        "ref_family": _qualified(db_schema, "reference_family_result_generation"),
        "net_control": _qualified(reg_schema, "network_serving_control"),
        "net_manifest": _qualified(reg_schema, "network_serving_manifest"),
        "reg_rev": _qualified(reg_schema, "registry_revision_control"),
        "plan_summary": _qualified(db_schema, "plan_search_summary"),
        "proc_tax_signal": _qualified(db_schema, "procedure_taxonomy_signal"),
        "ptg2_snapshot": _qualified(db_schema, "ptg2_current_snapshot"),
        "ptg2_source": _qualified(db_schema, "ptg2_current_source_snapshot"),
        "ptg2_plan_source": _qualified(db_schema, "ptg2_current_plan_source"),
        "rx_rollup": _qualified(db_schema, _RX_ROLLUP_TABLE),
        "fhir_formulary": _qualified(db_schema, "fhir_formulary_current"),
        "fhir_formulary_editions": _qualified(_FORMULARY_POINTER_SCHEMA, "current_edition"),
        "hospital_prices": _qualified(db_schema, "hospital_price_current"),
        "hospital_price_attempts": _qualified(db_schema, "hospital_price_import_attempt"),
        "hospital_pricing_analytics": _qualified(db_schema, "hospital_pricing_report_summary"),
        "cms_care_compare": _qualified(db_schema, "cms_care_compare_source_state"),
        "partd_snapshot": _qualified(db_schema, "partd_formulary_snapshot_v2"),
        "license_snapshot": _qualified(db_schema, "pharmacy_license_snapshot_v1"),
        "code_sets_gen": _qualified(db_schema, "code_sets_result_generation"),
        "ms_drg_gen": _qualified(db_schema, "ms_drg_result_generation"),
        "clinical_area": _qualified(db_schema, "clinical_area"),
        "import_run": _qualified(db_schema, "import_run"),
        "writer_generations": _qualified(db_schema, "catalog_writer_generation"),
    }
    if taxonomy_control_schema is not None:
        relation_by_key["tax_pub_state"] = _qualified(taxonomy_control_schema, TAXONOMY_PUBLICATION_STATE)
    return relation_by_key


def _utc_ts(column: str) -> str:
    return f"to_char({column} AT TIME ZONE 'UTC', '{_UTC_TS_FORMAT}')"


def _naive_ts(column: str) -> str:
    return f"to_char({column}, '{_NAIVE_TS_FORMAT}')"


_SUBQUERY_TEMPLATES: Mapping[str, str] = {
    "writer_generations": (
        "SELECT jsonb_object_agg(importer, generation)::text FROM {rel} "
        "WHERE generation IS NOT NULL AND importer IN ('claims-pricing', 'drug-claims', 'clinical-reference')"
    ),
    "npi_gen": (
        "SELECT jsonb_build_array("
        "origin_lineage_id::text, origin_generation, "
        "local_lineage_id::text, local_generation, "
        f"{_utc_ts('published_at')}, "
        "canonical_publication_ref, canonical_publication_generation"
        ")::text FROM {rel} WHERE singleton IS TRUE LIMIT 1"
    ),
    "addr_gen": (
        "SELECT jsonb_build_array("
        "origin_lineage_id::text, origin_generation, "
        "local_lineage_id::text, local_generation, "
        f"{_utc_ts('published_at')}"
        ")::text FROM {rel} WHERE singleton IS TRUE LIMIT 1"
    ),
    "addr_alias": "SELECT jsonb_build_array(generation)::text FROM {rel} WHERE singleton IS TRUE LIMIT 1",
    "pd_editions": (
        "SELECT coalesce(jsonb_agg("
        "jsonb_build_array(endpoint_id, dataset_id, schema_name) "
        "ORDER BY endpoint_id, dataset_id, schema_name"
        "), '[]'::jsonb)::text FROM {rel} WHERE catalog_schema = :db_schema"
    ),
    "pd_profile_gen": (
        "SELECT jsonb_build_array("
        "generation_id, control_generation, authority_revision, source_vector_hash"
        ")::text FROM {rel} WHERE singleton_key = 'global' LIMIT 1"
    ),
    "cms_npd_release": (
        "SELECT coalesce(jsonb_agg("
        f"jsonb_build_array(release_id, schema_name, {_utc_ts('published_at')}) "
        "ORDER BY release_id"
        "), '[]'::jsonb)::text FROM {rel} WHERE status = 'current'"
    ),
    "ref_family": (
        "SELECT coalesce(jsonb_object_agg(importer_id, jsonb_build_array("
        "origin_lineage_id::text, origin_generation, "
        "local_lineage_id::text, local_generation, "
        f"{_utc_ts('published_at')}"
        ")), '{{}}'::jsonb)::text FROM {rel}"
    ),
    "reg_rev": "SELECT jsonb_build_array(approved_revision)::text FROM {rel} WHERE id = 1 LIMIT 1",
    "plan_summary": f"SELECT jsonb_build_array(count(*), {_naive_ts('max(updated_at)')})::text FROM {{rel}}",
    "proc_tax_signal": (
        f"SELECT jsonb_build_array(count(*), {_naive_ts('max(updated_at)')}, "
        "max(source_relation_fingerprint))::text FROM {rel}"
    ),
    "ptg2_snapshot": (
        "SELECT coalesce(jsonb_agg("
        f"jsonb_build_array(slot, snapshot_id, {_naive_ts('updated_at')}) ORDER BY slot"
        "), '[]'::jsonb)::text FROM {rel}"
    ),
    "ptg2_source": (
        f"SELECT jsonb_build_array(count(*), {_naive_ts('max(updated_at)')}, "
        "coalesce(jsonb_agg(jsonb_build_array(source_key, snapshot_id) ORDER BY source_key), '[]'::jsonb)"
        ")::text FROM {rel}"
    ),
    "ptg2_plan_source": f"SELECT jsonb_build_array(count(*), {_naive_ts('max(updated_at)')})::text FROM {{rel}}",
    "tax_pub_state": (
        "SELECT jsonb_build_array(input_revision, current_table, current_revision)::text "
        "FROM {rel} WHERE singleton IS TRUE LIMIT 1"
    ),
    "rx_rollup": "SELECT jsonb_build_array(count(*), max(source_relation_fingerprint))::text FROM {rel}",
    "fhir_formulary": (
        "SELECT coalesce(jsonb_agg("
        f"jsonb_build_array(source_id, dataset_id, generation, {_utc_ts('published_at')}) "
        "ORDER BY source_id, dataset_id"
        "), '[]'::jsonb)::text FROM {rel}"
    ),
    "fhir_formulary_editions": (
        "SELECT coalesce(jsonb_agg("
        f"jsonb_build_array(source_id, dataset_id, schema_name, generation, {_utc_ts('published_at')}) "
        "ORDER BY source_id, dataset_id"
        "), '[]'::jsonb)::text FROM {rel} WHERE catalog_schema = :db_schema"
    ),
    "hospital_prices": (
        "SELECT jsonb_build_array(count(*), coalesce(sum(generation), 0)::text, "
        f"{_utc_ts('max(updated_at)')})::text FROM {{rel}}"
    ),
    "hospital_price_attempts": (
        "SELECT jsonb_build_array("
        "count(*), "
        "count(*) FILTER (WHERE status = 'running'), "
        "count(*) FILTER (WHERE status = 'verified'), "
        "count(*) FILTER (WHERE status = 'failed'), "
        f"{_utc_ts('max(started_at)')}, {_utc_ts('max(finished_at)')}, "
        "coalesce(max(error_code), '')"
        ")::text FROM {rel}"
    ),
    "hospital_pricing_analytics": (
        f"SELECT jsonb_build_array(count(*), {_utc_ts('max(updated_at)')})::text FROM {{rel}}"
    ),
    "cms_care_compare": (
        f"SELECT jsonb_build_array(count(*), {_utc_ts('max(published_at)')}, max(import_id))::text FROM {{rel}}"
    ),
    "partd_snapshot": (
        "SELECT coalesce(jsonb_agg("
        f"jsonb_build_array(snapshot_id, status, {_naive_ts('imported_at')}) ORDER BY snapshot_id"
        "), '[]'::jsonb)::text FROM {rel}"
    ),
    "license_snapshot": (
        "SELECT coalesce(jsonb_agg("
        f"jsonb_build_array(snapshot_id, status, {_naive_ts('imported_at')}) ORDER BY snapshot_id"
        "), '[]'::jsonb)::text FROM {rel}"
    ),
    "code_sets_gen": (
        "SELECT jsonb_build_array("
        "local_lineage_id::text, local_generation, "
        f"origin_lineage_id::text, origin_generation, {_utc_ts('published_at')}"
        ")::text FROM {rel} WHERE id = 1 LIMIT 1"
    ),
    "ms_drg_gen": (
        "SELECT jsonb_build_array("
        "local_lineage_id::text, local_generation, "
        f"origin_lineage_id::text, origin_generation, {_utc_ts('published_at')}"
        ")::text FROM {rel} WHERE id = 1 LIMIT 1"
    ),
    "clinical_area": f"SELECT jsonb_build_array(count(*), {_naive_ts('max(updated_at)')})::text FROM {{rel}}",
    "import_run": (
        "SELECT coalesce(jsonb_object_agg(latest.importer, jsonb_build_array("
        f"latest.run_id, {_naive_ts('latest.finished_at')}"
        ")), '{{}}'::jsonb)::text "
        "FROM unnest(CAST(:tracked_importers AS text[])) AS tracked(importer) "
        "CROSS JOIN LATERAL ("
        "SELECT importer, run_id, finished_at "
        "FROM {rel} "
        "WHERE status = 'succeeded' AND importer = tracked.importer "
        "ORDER BY finished_at DESC NULLS LAST, run_id DESC "
        "LIMIT 1"
        ") latest"
    ),
}


def _subquery_by_key(
    present_keys: frozenset[str],
    relation_by_key: Mapping[str, str],
) -> dict[str, str]:
    sql_by_key = {
        key: template.format(rel=relation_by_key[key])
        for key, template in _SUBQUERY_TEMPLATES.items()
        if key in present_keys
    }
    if "net_control" in present_keys and "net_manifest" in present_keys:
        sql_by_key["net_serving"] = (
            "SELECT jsonb_build_array("
            "c.generation_id, m.approved_custom_revision, c.metadata_generation, m.manifest_sha256"
            f")::text FROM {relation_by_key['net_control']} c "
            f"LEFT JOIN {relation_by_key['net_manifest']} m ON m.generation_id = c.generation_id "
            "WHERE c.id = 1 LIMIT 1"
        )
    elif "net_control" in present_keys:
        sql_by_key["net_serving"] = (
            "SELECT jsonb_build_array(generation_id, NULL, metadata_generation, NULL)::text "
            f"FROM {relation_by_key['net_control']} WHERE id = 1 LIMIT 1"
        )
    return sql_by_key


async def _probe_relation_presence(
    session: Any,
    relation_by_key: Mapping[str, str],
) -> frozenset[str]:
    columns = ", ".join(f"to_regclass(:rel_{key}) IS NOT NULL AS {key}" for key in relation_by_key)
    param_by_name = {f"rel_{key}": rel_name for key, rel_name in relation_by_key.items()}
    has_savepoint = hasattr(session, "begin_nested")
    try:
        async with session.begin_nested() if has_savepoint else contextlib.nullcontext():
            probe_row = (await session.execute(text(f"SELECT {columns}"), param_by_name)).mappings().one()
        return frozenset(key for key in relation_by_key if probe_row.get(key))
    except SQLAlchemyError as exc:
        if _sqlstate(exc) != "42501" or not has_savepoint:
            raise
    present_key_set: set[str] = set()
    for key, rel_name in relation_by_key.items():
        try:
            async with session.begin_nested():
                exists_value = (
                    await session.execute(text("SELECT to_regclass(:rel) IS NOT NULL"), {"rel": rel_name})
                ).scalar()
            if exists_value:
                present_key_set.add(key)
        except SQLAlchemyError as exc:
            if _sqlstate(exc) != "42501":
                raise
    return frozenset(present_key_set)


def _query_params_for_keys(
    keys: Mapping[str, str] | tuple[str, ...],
    db_schema: str,
    tracked_importers: tuple[str, ...] = _TRACKED_IMPORTERS,
) -> dict[str, Any]:
    param_by_name: dict[str, Any] = {}
    if "pd_editions" in keys or "fhir_formulary_editions" in keys:
        param_by_name["db_schema"] = db_schema
    if "import_run" in keys:
        param_by_name["tracked_importers"] = list(tracked_importers)
    return param_by_name


async def _fetch_raw_inputs_individually(
    session: Any,
    sql_by_key: Mapping[str, str],
    present_keys: frozenset[str],
    db_schema: str,
    tracked_importers: tuple[str, ...] = _TRACKED_IMPORTERS,
) -> tuple[dict[str, Any], frozenset[str]]:
    raw_by_key: dict[str, Any] = {}
    accessible_key_set = set(present_keys)
    for key, sql in sql_by_key.items():
        try:
            async with session.begin_nested():
                raw_by_key[key] = (
                    await session.execute(
                        text(f"SELECT ({sql})"),
                        _query_params_for_keys((key,), db_schema, tracked_importers),
                    )
                ).scalar()
        except SQLAlchemyError as exc:
            if _sqlstate(exc) not in {"42501", "42P01"}:
                raise
            if key == "net_serving":
                accessible_key_set.discard("net_control")
                accessible_key_set.discard("net_manifest")
            else:
                accessible_key_set.discard(key)
    return raw_by_key, frozenset(accessible_key_set)


async def _fetch_raw_inputs(
    session: Any,
    present_keys: frozenset[str],
    relation_by_key: Mapping[str, str],
    db_schema: str,
    tracked_importers: tuple[str, ...] = _TRACKED_IMPORTERS,
) -> tuple[dict[str, Any], frozenset[str]]:
    sql_by_key = _subquery_by_key(present_keys, relation_by_key)
    if not sql_by_key:
        return {}, present_keys
    projection = ", ".join(f"({sql}) AS {key}" for key, sql in sql_by_key.items())
    has_savepoint = hasattr(session, "begin_nested")
    try:
        async with session.begin_nested() if has_savepoint else contextlib.nullcontext():
            result_row = (
                (
                    await session.execute(
                        text(f"SELECT {projection}"),
                        _query_params_for_keys(sql_by_key, db_schema, tracked_importers),
                    )
                )
                .mappings()
                .one()
            )
        return dict(result_row), present_keys
    except SQLAlchemyError as exc:
        if _sqlstate(exc) not in {"42501", "42P01"} or not has_savepoint:
            raise
    return await _fetch_raw_inputs_individually(
        session,
        sql_by_key,
        present_keys,
        db_schema,
        tracked_importers,
    )


def _decode_json_cell(raw: Any) -> Any:
    if isinstance(raw, str):
        return json.loads(raw)
    return raw


def _subset(mapping: Any, keys: tuple[str, ...]) -> dict[str, Any]:
    if not isinstance(mapping, Mapping):
        return {key: None for key in keys}
    return {key: mapping.get(key) for key in keys}


def _digest(domain: str, payload: Any) -> str:
    canonical = json.dumps(
        {"domain": domain, "inputs": payload},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def hospital_pricing_analytics_epoch_digest(report_count: int, max_updated_at_utc: str | None) -> str:
    """Return the canonical 16-hex serving-epoch digest for hospital_pricing_analytics."""
    return _digest("hospital_pricing_analytics", {"reports": [int(report_count), max_updated_at_utc]})


def _attach_optional_domain_inputs(
    payload_by_domain: dict[str, dict[str, Any]],
    decoded_by_key: Mapping[str, Any],
) -> None:
    cms_care_compare = decoded_by_key.get("cms_care_compare")
    if cms_care_compare is not None:
        payload_by_domain["quality"]["cms_care_compare"] = cms_care_compare
    fhir_editions = decoded_by_key.get("fhir_formulary_editions")
    if fhir_editions is not None:
        payload_by_domain["fhir_formulary"]["editions"] = fhir_editions
    writers = decoded_by_key.get("writer_generations")
    if writers:
        # All three writers contribute to the shared code dictionary.
        payload_by_domain["codes"]["writer_generations"] = writers
        for importer, domain in (("claims-pricing", "pricing_claims"), ("drug-claims", "drug_claims")):
            if importer in writers:
                payload_by_domain[domain]["writer_generation"] = writers[importer]


def _base_domain_epochs(decoded_by_key: Mapping[str, Any], ref_families: Any, import_runs: Any) -> dict[str, str]:
    """Hash each base read domain with its independently swappable source generations."""
    payload_by_domain = {
        "npi": {"generation": decoded_by_key.get("npi_gen")},
        "address": {"generation": decoded_by_key.get("addr_gen"), "alias_state": decoded_by_key.get("addr_alias")},
        "provider_directory": {
            "current_editions": decoded_by_key.get("pd_editions"),
            "profile_generation": decoded_by_key.get("pd_profile_gen"),
            "cms_npd_release": decoded_by_key.get("cms_npd_release"),
            "reference_family": _subset(ref_families, ("cms-doctors",)),
        },
        "network_catalog": {
            "serving": decoded_by_key.get("net_serving"),
            "revision_control": decoded_by_key.get("reg_rev"),
        },
        "plans": {
            "reference_family": _subset(ref_families, ("mrf", "plan-attributes")),
            "search_summary": decoded_by_key.get("plan_summary"),
            "import_run": _subset(import_runs, _PLANS_IMPORTERS),
        },
        "pricing_claims": {
            "taxonomy_signal": decoded_by_key.get("proc_tax_signal"),
            "taxonomy_publication": decoded_by_key.get("tax_pub_state"),
            "ptg2_snapshot": decoded_by_key.get("ptg2_snapshot"),
            "ptg2_source_snapshot": decoded_by_key.get("ptg2_source"),
            "ptg2_plan_source": decoded_by_key.get("ptg2_plan_source"),
            "import_run": _subset(import_runs, _PRICING_IMPORTERS),
        },
        "drug_claims": {
            "rx_rollup": decoded_by_key.get("rx_rollup"),
            "import_run": _subset(import_runs, _DRUG_IMPORTERS),
        },
        "quality": {
            "reference_family": _subset(ref_families, ("provider-quality",)),
            "import_run": _subset(import_runs, _QUALITY_IMPORTERS),
        },
        "fhir_formulary": {"current": decoded_by_key.get("fhir_formulary")},
        "hospital_prices": {
            "current": decoded_by_key.get("hospital_prices"),
            "attempts": decoded_by_key.get("hospital_price_attempts"),
        },
        "hospital_pricing_analytics": {
            "reports": decoded_by_key.get("hospital_pricing_analytics"),
        },
        "codes": {
            "code_sets": decoded_by_key.get("code_sets_gen"),
            "ms_drg": decoded_by_key.get("ms_drg_gen"),
            "clinical_area": decoded_by_key.get("clinical_area"),
            "reference_family": _subset(ref_families, ("label", "nucc", "terminology-synonyms")),
            "import_run": _subset(import_runs, _CODES_IMPORTERS),
        },
    }
    _attach_optional_domain_inputs(payload_by_domain, decoded_by_key)
    return {domain: _digest(domain, domain_inputs) for domain, domain_inputs in payload_by_domain.items()}


def compute_domain_epochs(raw_inputs: Mapping[str, Any]) -> dict[str, str]:
    """Compute deterministic 16-hex serving digests for every domain."""

    decoded_by_key = {key: _decode_json_cell(cell) for key, cell in raw_inputs.items()}
    ref_families = decoded_by_key.get("ref_family")
    epoch_by_domain = _base_domain_epochs(decoded_by_key, ref_families, decoded_by_key.get("import_run"))
    address_digest = epoch_by_domain["address"]
    geo_digest = _digest(
        "geo",
        {
            "address": address_digest,
            "reference_family": _subset(ref_families, ("geo", "geo-census", "provider-quality", "tiger")),
        },
    )
    pharmacies_digest = _digest(
        "pharmacies",
        {
            "partd_snapshots": decoded_by_key.get("partd_snapshot"),
            "license_snapshots": decoded_by_key.get("license_snapshot"),
            "reference_family": _subset(ref_families, ("nucc", "pharmacy-economics")),
            "address": address_digest,
            "geo": geo_digest,
        },
    )
    site_digest = _digest(
        "site_intelligence",
        {
            "geo": geo_digest,
            "address": address_digest,
            "pharmacies": pharmacies_digest,
            "pricing_claims": epoch_by_domain["pricing_claims"],
            "reference_family": _subset(
                ref_families,
                ("facility-anchors", "lodes", "medicare-enrollment", "pharmacy-economics", "places-zcta"),
            ),
        },
    )
    epoch_by_domain.update({"geo": geo_digest, "pharmacies": pharmacies_digest, "site_intelligence": site_digest})
    return {domain: epoch_by_domain[domain] for domain in SERVING_EPOCH_DOMAINS}


def _epoch_cache_context(
    session: Any,
) -> tuple[str, str, str | None, _CacheKey | None, float]:
    db_schema = _db_schema()
    reg_schema = registry_schema()
    taxonomy_pub_schema = procedure_taxonomy_publication_schema()
    taxonomy_control_schema = (
        procedure_taxonomy_control_schema(taxonomy_pub_schema) if taxonomy_pub_schema is not None else None
    )
    bind_id = _session_bind_id(session)
    cache_key = (bind_id, db_schema, reg_schema, taxonomy_control_schema) if bind_id is not None else None
    return db_schema, reg_schema, taxonomy_control_schema, cache_key, _cache_ttl_seconds()


def _cached_full_epochs(cache_key: _CacheKey | None, ttl: float) -> dict[str, str] | None:
    if cache_key is None or ttl <= 0:
        return None
    entry = _EPOCH_CACHE.get(cache_key)
    if entry is None:
        return None
    expires_at, cached_by_domain = entry
    if time.monotonic() < expires_at:
        _EPOCH_CACHE.move_to_end(cache_key)
        return dict(cached_by_domain)
    _EPOCH_CACHE.pop(cache_key, None)
    return None


def _cached_domain_epoch(cache_key: _CacheKey | None, domain: str, ttl: float) -> str | None:
    full_by_domain = _cached_full_epochs(cache_key, ttl)
    if full_by_domain is not None:
        return full_by_domain[domain]
    if cache_key is None or ttl <= 0:
        return None
    domain_key = (cache_key, domain)
    entry = _DOMAIN_EPOCH_CACHE.get(domain_key)
    if entry is None:
        return None
    expires_at, cached_digest = entry
    if time.monotonic() < expires_at:
        _DOMAIN_EPOCH_CACHE.move_to_end(domain_key)
        return cached_digest
    _DOMAIN_EPOCH_CACHE.pop(domain_key, None)
    return None


async def _resolve_present_relations(
    session: Any,
    cache_key: _CacheKey | None,
    scoped_relations_by_key: Mapping[str, str],
) -> frozenset[str]:
    needed_keys = frozenset(scoped_relations_by_key)
    if not needed_keys:
        return frozenset()
    now = time.monotonic()
    probed_keys: frozenset[str] = frozenset()
    present_keys: frozenset[str] = frozenset()
    cached_entry = _PRESENCE_CACHE.get(cache_key) if cache_key is not None else None
    if cached_entry is not None:
        if now < cached_entry[0]:
            _PRESENCE_CACHE.move_to_end(cache_key)
            probed_keys, present_keys = cached_entry[1], cached_entry[2]
        else:
            _PRESENCE_CACHE.pop(cache_key, None)
    missing_probe_by_key = {
        key: rel_name for key, rel_name in scoped_relations_by_key.items() if key not in probed_keys
    }
    if missing_probe_by_key:
        newly_present = await _probe_relation_presence(session, missing_probe_by_key)
        probed_keys = probed_keys | frozenset(missing_probe_by_key)
        present_keys = present_keys | newly_present
        if cache_key is not None:
            is_complete = len(present_keys) == len(probed_keys)
            presence_ttl = _DEFAULT_PRESENCE_TTL_SECONDS if is_complete else _DEGRADED_PRESENCE_TTL_SECONDS
            _lru_put(_PRESENCE_CACHE, cache_key, (now + presence_ttl, probed_keys, present_keys))
    return present_keys & needed_keys


def _record_inaccessible_relations(
    cache_key: _CacheKey | None,
    probed_hint: frozenset[str],
    present_hint: frozenset[str],
    dropped_keys: frozenset[str],
) -> None:
    if cache_key is None or not dropped_keys:
        return
    cached_entry = _PRESENCE_CACHE.get(cache_key)
    probed_keys = cached_entry[1] if cached_entry is not None else probed_hint
    present_keys = cached_entry[2] if cached_entry is not None else present_hint
    _lru_put(
        _PRESENCE_CACHE,
        cache_key,
        (time.monotonic() + _DEGRADED_PRESENCE_TTL_SECONDS, probed_keys, present_keys - dropped_keys),
    )


async def _load_full_serving_epochs(
    session: Any,
    db_schema: str,
    relation_by_key: Mapping[str, str],
    cache_key: _CacheKey | None,
    ttl: float,
) -> dict[str, str]:
    present = await _resolve_present_relations(session, cache_key, relation_by_key)
    raw_by_key, accessible = await _fetch_raw_inputs(session, present, relation_by_key, db_schema)
    if accessible != present:
        _record_inaccessible_relations(cache_key, frozenset(relation_by_key), present, present - accessible)
    epoch_by_domain = compute_domain_epochs(raw_by_key)
    if cache_key is not None and ttl > 0:
        expires_at = time.monotonic() + ttl
        _lru_put(_EPOCH_CACHE, cache_key, (expires_at, dict(epoch_by_domain)))
        for domain, digest in epoch_by_domain.items():
            _lru_put(
                _DOMAIN_EPOCH_CACHE,
                (cache_key, domain),
                (expires_at, digest),
                max_entries=_DOMAIN_CACHE_MAX_ENTRIES,
            )
    return epoch_by_domain


async def get_serving_epochs(session: Any) -> dict[str, str]:
    """Return micro-cached portable serving-epoch digests for all read domains."""

    db_schema, reg_schema, taxonomy_control_schema, cache_key, ttl = _epoch_cache_context(session)
    cached_by_domain = _cached_full_epochs(cache_key, ttl)
    if cached_by_domain is not None:
        return cached_by_domain
    relation_by_key = _candidate_relations(db_schema, reg_schema, taxonomy_control_schema)
    if cache_key is None or ttl <= 0:
        return await _load_full_serving_epochs(session, db_schema, relation_by_key, cache_key, ttl)
    async with _inflight_lock(("full", cache_key)):
        cached_by_domain = _cached_full_epochs(cache_key, ttl)
        if cached_by_domain is not None:
            return cached_by_domain
        return await _load_full_serving_epochs(session, db_schema, relation_by_key, cache_key, ttl)


async def _load_domain_serving_epoch(
    session: Any,
    domain: str,
    db_schema: str,
    relation_by_key: Mapping[str, str],
    cache_key: _CacheKey | None,
    ttl: float,
) -> str:
    required_keys = _REQUIRED_KEYS_BY_DOMAIN[domain]
    scoped_relations_by_key = {key: rel_name for key, rel_name in relation_by_key.items() if key in required_keys}
    present = await _resolve_present_relations(session, cache_key, scoped_relations_by_key)
    raw_by_key, accessible = await _fetch_raw_inputs(
        session,
        present,
        scoped_relations_by_key,
        db_schema,
        tracked_importers=_IMPORTERS_BY_DOMAIN.get(domain, ()),
    )
    if accessible != present:
        _record_inaccessible_relations(cache_key, frozenset(scoped_relations_by_key), present, present - accessible)
    digest = compute_domain_epochs(raw_by_key)[domain]
    if cache_key is not None and ttl > 0:
        _lru_put(
            _DOMAIN_EPOCH_CACHE,
            (cache_key, domain),
            (time.monotonic() + ttl, digest),
            max_entries=_DOMAIN_CACHE_MAX_ENTRIES,
        )
    return digest


async def get_domain_serving_epoch(session: Any, domain: str) -> str:
    """Return the micro-cached portable epoch digest for a single domain."""

    if domain not in SERVING_EPOCH_DOMAINS:
        raise ValueError(f"Unknown serving epoch domain: {domain!r}")
    db_schema, reg_schema, taxonomy_control_schema, cache_key, ttl = _epoch_cache_context(session)
    cached_digest = _cached_domain_epoch(cache_key, domain, ttl)
    if cached_digest is not None:
        return cached_digest
    relation_by_key = _candidate_relations(db_schema, reg_schema, taxonomy_control_schema)
    if cache_key is None or ttl <= 0:
        return await _load_domain_serving_epoch(session, domain, db_schema, relation_by_key, cache_key, ttl)
    async with _inflight_lock(("domain", cache_key, domain)):
        cached_digest = _cached_domain_epoch(cache_key, domain, ttl)
        if cached_digest is not None:
            return cached_digest
        return await _load_domain_serving_epoch(session, domain, db_schema, relation_by_key, cache_key, ttl)


_CODE_EPOCH_ENV = "HLTHPRT_RUNTIME_IMAGE_IDENTITY"


def _serving_code_epoch() -> str | None:
    """Return an opaque digest of the deployed API release identity for read-cache busting."""

    raw_identity = str(os.getenv(_CODE_EPOCH_ENV) or "").strip()
    if not raw_identity:
        return None
    return hashlib.sha256(f"code_epoch:{raw_identity}".encode("utf-8")).hexdigest()[:16]


def serving_epochs_payload(epochs: Mapping[str, str]) -> dict[str, Any]:
    """Build the versioned JSON payload returned by GET /api/v1/serving-epochs."""

    payload: dict[str, Any] = {
        "version": SERVING_EPOCHS_VERSION,
        "epochs": {domain: epochs[domain] for domain in SERVING_EPOCH_DOMAINS},
    }
    code_epoch = _serving_code_epoch()
    if code_epoch is not None:
        payload["code_epoch"] = code_epoch
    return payload


def clear_serving_epochs_cache() -> None:
    """Clear in-process serving-epoch and relation-presence caches."""

    _EPOCH_CACHE.clear()
    _DOMAIN_EPOCH_CACHE.clear()
    _PRESENCE_CACHE.clear()
    _INFLIGHT_LOCKS_BY_KEY.clear()
