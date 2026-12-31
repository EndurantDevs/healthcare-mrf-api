# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Core serving errors, cache state, relation probes, and geo SQL primitives."""

from __future__ import annotations

import logging
import os
import re
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api import ptg2_geo_projection as geo_projection
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.compat import serving_override

logger = logging.getLogger(__name__)


class PTG2ProviderFilterScopeError(ValueError):
    """Reject an aggregate provider filter that cannot be applied exactly."""

    error_code = "ptg2_provider_filter_scope_required"


class PTG2LocationScopeError(PTG2ProviderFilterScopeError):
    """Reject a geographic scope that exceeds exact online expansion."""

    error_code = "ptg2_location_scope_too_broad"

    def __init__(
        self,
        message: str,
        *,
        allows_distance_retry: bool = False,
    ) -> None:
        super().__init__(message)
        self.allows_distance_retry = bool(allows_distance_retry)


class PTG2ProviderFilterUnsupportedError(ValueError):
    """Reject provider filter fields unsupported by PTG2 serving."""

    error_code = "ptg2_provider_filter_unsupported"


_UNSUPPORTED_PTG2_PROVIDER_FILTER_FIELDS = (
    "provider_type",
    "taxonomy_classification",
    "taxonomy_specialization",
    "taxonomy_section",
)


PTG2_MODE_EXACT_SOURCE = "exact_source"


PTG2_MODE_PRODUCT_SEARCH = "product_search"


PTG2_SCHEMA = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")


ADDRESS_SERVING_SOURCE_ENV = "HLTHPRT_ADDRESS_SERVING_SOURCE"


ADDRESS_SERVING_SOURCE_UNIFIED = "entity_address_unified"


_PTG2_MANIFEST_TAXONOMY_RATE_CANDIDATE_LIMIT = 25


_PTG2_MULTI_NETWORK_CONCURRENCY_ENV = "HLTHPRT_PTG2_MULTI_NETWORK_CONCURRENCY"


_PTG2_MULTI_NETWORK_CONCURRENCY_DEFAULT = 8


_PTG2_NETWORK_SERVING_TABLES_CACHE_MAX_ENTRIES = 512


_PTG2_NETWORK_SERVING_TABLES_CACHE: OrderedDict[
    str,
    PTG2ServingTables,
] = OrderedDict()


_PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES = 4096


_PTG2_V4_NPI_PREFIX_DIGEST_DOMAIN = b"PTG2V4NPI-PREFIX\x01"


_PTG2_PROVIDER_NPI_PREFIX_CACHE: OrderedDict[
    tuple[int | str, str],
    tuple[int, tuple[int, ...], bool],
] = OrderedDict()


_PTG2_FILTERED_PROVIDER_PREFIX_CACHE: OrderedDict[
    tuple[int | str, str, int, str],
    tuple[int, ...],
] = OrderedDict()


_PTG2_PROVIDER_SET_IDS_BY_NPI_CACHE: OrderedDict[
    tuple[int | str, int],
    tuple[str, ...],
] = OrderedDict()


_PTG2_NETWORK_SERVING_TABLES_REVALIDATION_SQL = f"""
    SELECT snapshot.snapshot_id,
           binding.snapshot_key,
           (layout.layout_manifest ? 'physical_binding' OR snapshot.manifest::jsonb ? 'physical_binding_contract')
               AS has_local_physical_binding,
           layout.generation AS storage_generation,
           layout.layout_manifest->'serving_index'->>'shared_snapshot_key'
               AS layout_snapshot_key,
           layout.layout_manifest->'serving_index'->>'coverage_scope_id'
               AS layout_coverage_scope_id,
           layout.layout_manifest->'serving_index'->>'code_count'
               AS layout_code_count,
           layout.layout_manifest->'serving_index'->>'source_count'
               AS layout_source_count,
           snapshot_scope.plan_id AS snapshot_plan_id,
           snapshot_scope.plan_market_type AS snapshot_plan_market_type,
           encode(snapshot_scope.coverage_scope_id, 'hex')
               AS snapshot_coverage_scope_id,
           attestation.source_key AS attested_source_key,
           encode(attestation.coverage_scope_id, 'hex')
               AS attested_coverage_scope_id,
           encode(attestation.source_set_digest, 'hex')
               AS attested_source_set_digest,
           encode(attestation.audit_sample_digest, 'hex')
               AS attested_audit_sample_digest
      FROM {PTG2_SCHEMA}.ptg2_snapshot snapshot
      JOIN {PTG2_SCHEMA}.ptg2_v3_snapshot_binding binding
        ON binding.snapshot_id = snapshot.snapshot_id
      JOIN {PTG2_SCHEMA}.ptg2_v3_snapshot_layout layout
        ON layout.snapshot_key = binding.snapshot_key
      JOIN {PTG2_SCHEMA}.ptg2_v3_snapshot_scope snapshot_scope
        ON snapshot_scope.snapshot_id = snapshot.snapshot_id
      JOIN {PTG2_SCHEMA}.ptg2_v3_candidate_audit_attestation attestation
        ON attestation.snapshot_id = snapshot.snapshot_id
       AND attestation.snapshot_key = binding.snapshot_key
       AND attestation.coverage_scope_id = snapshot_scope.coverage_scope_id
     WHERE snapshot.snapshot_id = ANY(CAST(:snapshot_ids AS text[]))
       AND snapshot.status = 'published'
       AND layout.state = 'sealed'
       AND layout.generation = ANY(CAST(:storage_generations AS text[]))
       AND attestation.contract = ANY(CAST(:attestation_contracts AS text[]))
       AND attestation.activated_at IS NOT NULL
       AND attestation.plan_id = snapshot_scope.plan_id
       AND attestation.plan_market_type = snapshot_scope.plan_market_type
"""


def _safe_table_name(value: Any, *, default_schema: str = PTG2_SCHEMA) -> str | None:
    """Validate an auxiliary PostgreSQL relation name before interpolation."""

    if not value:
        return None
    parts = str(value).strip().split(".", 1)
    schema_name, table_name = (default_schema, parts[0]) if len(parts) == 1 else parts
    identifier = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
    if not identifier.fullmatch(schema_name) or not identifier.fullmatch(table_name):
        return None
    return f"{schema_name}.{table_name}"


async def _is_relation_available(session: Any, table_name: str) -> bool:
    """Probe optional reference-data relations, never snapshot serving layouts."""
    from api.provider_profile_snapshot import snapshot_relation_available

    pinned = snapshot_relation_available(table_name)
    if pinned is not None:
        return bool(pinned)
    try:
        result = await session.execute(
            text("SELECT to_regclass(:table_name)"),
            {"table_name": table_name},
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:
        logger.warning(
            "ptg2 optional read failed: operation=is_relation_available error_type=%s",
            type(exc).__name__,
        )
        return False
    return bool(result.scalar())


@dataclass(frozen=True)
class _ManifestRateScope:
    group_ids: tuple[str, ...]
    group_id_bytes: frozenset[bytes]
    id_count: int


def _ptg2_geo_distance_miles_sql(lat_sql: str, long_sql: str) -> str:
    """Use the same native spherical distance as the indexed KNN order."""
    return f"(({_ptg2_geo_knn_meters_sql(lat_sql, long_sql)}) / 1609.344)"


def _ptg2_geo_dwithin_sql(lat_sql: str, long_sql: str) -> str:
    """Index nearby candidates, then enforce the exact displayed-mile radius."""
    request_lat = "CAST(:geo_lat AS double precision)"
    request_long = "CAST(:geo_long AS double precision)"
    # Only the index prefilter gets roundoff margin; the final radius stays exact.
    return (
        "(ST_DWithin("
        f"Geography(ST_MakePoint(({long_sql})::double precision, ({lat_sql})::double precision)), "
        f"Geography(ST_MakePoint({request_long}, {request_lat})), "
        "CAST(:geo_radius_miles AS double precision) * 1609.344 + 0.001, false"
        f") AND {_ptg2_geo_distance_miles_sql(lat_sql, long_sql)} "
        "<= CAST(:geo_radius_miles AS double precision))"
    )


def _ptg2_geo_knn_meters_sql(lat_sql: str, long_sql: str) -> str:
    """Return the PostGIS KNN expression matching the unified-address GiST index."""
    request_lat = "CAST(:geo_lat AS double precision)"
    request_long = "CAST(:geo_long AS double precision)"
    return (
        f"Geography(ST_MakePoint(({long_sql})::double precision, ({lat_sql})::double precision)) "
        f"<-> Geography(ST_MakePoint({request_long}, {request_lat}))"
    )


def _ptg2_address_zip5_sql(alias: str, *, unified: bool) -> str:
    """Return the zip5 expression that matches the hot address-serving index."""
    if unified:
        return f"{alias}.zip5"
    return f"LEFT(COALESCE({alias}.postal_code, ''), 5)"


def normalize_ptg2_mode(value: str | None) -> str:
    """Normalize and validate the requested PTG2 serving mode."""

    mode = str(value or PTG2_MODE_PRODUCT_SEARCH).strip().lower()
    if mode not in {PTG2_MODE_EXACT_SOURCE, PTG2_MODE_PRODUCT_SEARCH}:
        raise ValueError("mode must be exact_source or product_search")
    return mode


def _is_unified_address_requested() -> bool:
    return (
        os.getenv(ADDRESS_SERVING_SOURCE_ENV, ADDRESS_SERVING_SOURCE_UNIFIED).strip().lower()
        == ADDRESS_SERVING_SOURCE_UNIFIED
    )


def _is_unified_address_table(table_name: str | None) -> bool:
    return bool(table_name and table_name.endswith(".entity_address_unified"))


def _ptg2_address_location_source(address_table: str | None) -> str:
    return "entity_address_unified" if _is_unified_address_table(address_table) else "npi_address"


def _ptg2_address_location_hash_sql(alias: str, address_table: str | None) -> str:
    source = _ptg2_address_location_source(address_table)
    if _is_unified_address_table(address_table):
        # location_key is the collision-resistant canonical identity. The legacy
        # checksum is only a compact change detector and is not unique.
        return f"CONCAT('{source}:', {alias}.location_key)"
    return f"CONCAT('{source}:', {alias}.npi, ':', {alias}.type, ':', {alias}.checksum)"


def _ptg2_nullish_text_sql(value_sql: str) -> str:
    """Return SQL that never serializes null-like source text as a JSON string."""

    return (
        "CASE WHEN LOWER(BTRIM(COALESCE(("
        f"{value_sql}"
        ")::text, ''))) IN ('', 'null', 'none', 'undefined') "
        f"THEN NULL ELSE ({value_sql}) END"
    )


def _ptg2_independent_issuer_sql(issuer_array_sql: str) -> str:
    """Require two distinct, nonblank issuer identities."""

    return geo_projection.independent_issuer_sql(issuer_array_sql)


def _ptg2_nonblank_array_value_sql(array_sql: str) -> str:
    """Require one nonblank value without trusting raw array cardinality."""

    return geo_projection.nonblank_array_value_sql(array_sql)


def _ptg2_mrf_lineage_complete_sql(alias: str) -> str:
    """Require one MRF row to carry a truthful version and retrieval time."""

    return geo_projection.mrf_lineage_complete_sql(alias)


def _geo_evidence_level_case_sql(
    *,
    nppes_condition_sql: str,
    mrf_condition_sql: str,
    cms_condition_sql: str,
) -> str:
    """Classify one admitted address with stable evidence precedence."""

    return geo_projection.evidence_level_case_sql(
        nppes_condition_sql=nppes_condition_sql,
        mrf_condition_sql=mrf_condition_sql,
        cms_condition_sql=cms_condition_sql,
    )


def _ptg2_geo_evidence_level_sql(alias: str) -> str:
    """Return the record-level evidence class for one selected address."""

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    legacy_source_id_sql = geo_projection.legacy_evidence_source_id_sql(
        alias,
        schema_name=schema,
    )
    return geo_projection.projected_evidence_level_sql(
        alias,
        schema_name=schema,
        legacy_level_sql=geo_projection.evidence_level_from_source_id_sql(legacy_source_id_sql),
    )


def _geo_evidence_source_id_sql(evidence_level_sql: str) -> str:
    """Map one admitted evidence class to its originating source identity."""

    return f"""CASE ({evidence_level_sql})
        WHEN 'nppes_registry_address' THEN 1
        WHEN 'multi_issuer_marketplace_address' THEN 2
        WHEN 'cms_doctors_source_with_nppes_identity_anchor' THEN 3
        ELSE 0
    END::smallint"""


def _ptg2_geo_assured_address_sql(alias: str) -> str:
    """Require the same record-level evidence class returned to callers."""

    evidence_level_fn = serving_override("_ptg2_geo_evidence_level_sql", _ptg2_geo_evidence_level_sql)
    if evidence_level_fn is _ptg2_geo_evidence_level_sql:
        schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
        projected = geo_projection.projected_assured_address_sql(alias, schema_name=schema)
        if projected is not None:
            return projected
    return f"({evidence_level_fn(alias)}) IS NOT NULL"


def _ptg2_provider_name_sql(alias: str = "n") -> str:
    return (
        "COALESCE("
        f"NULLIF(BTRIM({alias}.provider_organization_name), ''), "
        f"NULLIF(BTRIM(CONCAT_WS(' ', {alias}.provider_first_name, {alias}.provider_middle_name, {alias}.provider_last_name)), ''), "
        "'TiC provider')"
    )


_DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_MULTIPLIER = 2


_DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_OVERFETCH_CAP = 100


_DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_FLOOR = 100


_DEFAULT_PTG2_MANIFEST_SQL_RATE_SCOPE_MAX_IDS = 10000


def _ptg2_manifest_location_candidate_multiplier() -> int:
    return _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_MULTIPLIER


def _location_candidate_overfetch_cap() -> int:
    return _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_OVERFETCH_CAP


def _ptg2_manifest_location_candidate_floor() -> int:
    return _DEFAULT_PTG2_MANIFEST_LOCATION_CANDIDATE_FLOOR


def _ptg2_sql_scope_limit() -> int:
    return _DEFAULT_PTG2_MANIFEST_SQL_RATE_SCOPE_MAX_IDS
