# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read-time public-office discovery for provider-only canonical network memberships."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from api.network_provider_only_location_policy import (
    DEFAULT_PROVIDER_ONLY_LOCATION_POLICY,
    ProviderOnlyLocationPolicy,
    combine_provider_only_location_policies,
    lookup_provider_only_location_policy,
    service_area_state_sql,
)
from process.network_address_projection import _identifier
from process.network_compact_layout import (
    OPTIONAL_ADDRESS_COLUMN_DEFAULTS,
    compact_identifier,
    with_optional_address_columns,
)
from process.network_provider_only_projection import TABLE_NAME as PROVIDER_ONLY_EVIDENCE_TABLE

PO_DISCOVERY_VERSION = "po-v2"
PO_RESERVED_PARAM_NAMES = frozenset(
    {"_po_pure_network_ids", "_po_mixed_network_ids", "_po_office_network_ids", "_po_service_area_states"}
)
_PUBLIC_ROW_ORIGINS_SQL = "('base','ptg_overlay')"
_NPI_REGEX_SQL = "'^[0-9]{10}$'"
_OPTIONAL_ADDRESS_COLUMN_NAMES = frozenset(name for name, _ in OPTIONAL_ADDRESS_COLUMN_DEFAULTS)
_POINT_CACHE_KEY = "_po_point_membership_cache"
_CATALOG_GENERATION_RE = re.compile(r"^[0-9a-f]{64}$")
_CATALOG_SCHEMA_RE = re.compile(r"^fhir_catalog_[0-9a-f]{32}$")
_SAFE_COLLATION_SQL_RE = re.compile(r'^"(?:[^"\x00]|"")+"(?:\."(?:[^"\x00]|"")+")?$')


@dataclass(frozen=True)
class NetworkProviderOnlyScope:
    """Verified provider-only classification for one pinned canonical network selection."""

    schema_name: str
    office_network_ids: tuple[int, ...]
    pure_po_network_ids: tuple[int, ...]
    mixed_network_ids: tuple[int, ...]
    base_schema: str
    base_table: str
    custom_schema: str | None = None
    custom_table: str | None = None
    is_factored_membership: bool = True
    uses_live_base: bool = False
    has_inferred_npi: bool = True
    location_policy: ProviderOnlyLocationPolicy = DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    po_raw_npi_upper_bound: int | None = None
    has_bbox_indexes: bool = False
    has_npi_score_index: bool = False
    has_npi_index: bool = False
    has_provider_c_set_index: bool = False
    membership_collation_sql: str = '"default"'

    def __post_init__(self) -> None:
        compact_identifier(self.schema_name)
        compact_identifier(self.base_schema)
        compact_identifier(self.base_table)
        if not _SAFE_COLLATION_SQL_RE.fullmatch(self.membership_collation_sql):
            raise ValueError("network_provider_only_collation_invalid")
        if (self.custom_schema is None) != (self.custom_table is None):
            raise ValueError("network_provider_only_custom_relation_invalid")
        if self.custom_schema is not None and self.custom_table is not None:
            compact_identifier(self.custom_schema)
            compact_identifier(self.custom_table)

    @property
    def evidence_relation_sql(self) -> str:
        """Schema-qualified provider-only evidence table in the pinned generation."""
        return f"ONLY {compact_identifier(self.schema_name)}.{compact_identifier(PROVIDER_ONLY_EVIDENCE_TABLE)}"

    @property
    def base_relation_sql(self) -> str:
        """Schema-qualified public base address heap for this generation."""
        return f"ONLY {compact_identifier(self.base_schema)}.{compact_identifier(self.base_table)}"

    @property
    def custom_relation_sql(self) -> str | None:
        """Schema-qualified custom address heap when the generation carries custom offices."""
        if self.custom_schema is None or self.custom_table is None:
            return None
        return f"ONLY {compact_identifier(self.custom_schema)}.{compact_identifier(self.custom_table)}"

    def effective_npi_expr(self, alias: str) -> str:
        """Return the effective NPI SQL expression compatible with the pinned heap columns."""
        return f"COALESCE({alias}.npi, {alias}.inferred_npi)" if self.has_inferred_npi else f"{alias}.npi"

    @property
    def has_provider_only(self) -> bool:
        """Whether at least one selected network has provider-only NPI evidence."""
        return bool(self.pure_po_network_ids or self.mixed_network_ids)

    @property
    def is_pure_provider_only(self) -> bool:
        """Whether every selected network with evidence has zero office-level edges."""
        return bool(self.pure_po_network_ids) and not self.office_network_ids and not self.mixed_network_ids

    @property
    def is_combined(self) -> bool:
        """Whether the selection combines office-backed networks and provider-only NPIs."""
        return bool(self.office_network_ids) and self.has_provider_only

    @property
    def all_po_network_ids(self) -> tuple[int, ...]:
        """Sorted union of pure provider-only and mixed network IDs."""
        return tuple(sorted((*self.pure_po_network_ids, *self.mixed_network_ids)))


def _qualified_regclass_name(schema_name: str, table_name: str) -> str:
    return f"{compact_identifier(schema_name)}.{compact_identifier(table_name)}"


async def _probe_po_readability(
    driver: Any,
    evidence_regclass: str,
    stats_regclass: str | None,
    catalog_regclass: str | None,
) -> tuple[bool, bool, bool]:
    """Check SELECT privileges for evidence, stats summary, and approved catalog tables."""
    if callable(getattr(driver, "fetchrow", None)):
        probe = await driver.fetchrow(
            "SELECT "
            "(to_regclass($1) IS NOT NULL AND COALESCE(has_table_privilege(to_regclass($1), 'SELECT'), false)) "
            "AS evidence_ok, "
            "($2::text IS NOT NULL AND to_regclass($2) IS NOT NULL "
            "AND COALESCE(has_table_privilege(to_regclass($2), 'SELECT'), false)) AS stats_ok, "
            "($3::text IS NOT NULL AND to_regclass($3) IS NOT NULL "
            "AND COALESCE(has_table_privilege(to_regclass($3), 'SELECT'), false)) AS catalog_ok",
            evidence_regclass,
            stats_regclass,
            catalog_regclass,
        )
        if not probe or not bool(probe["evidence_ok"]):
            return False, False, False
        return True, bool(probe["stats_ok"]), bool(probe["catalog_ok"])
    is_readable = await driver.fetchval(
        "SELECT to_regclass($1) IS NOT NULL AND COALESCE(has_table_privilege(to_regclass($1), 'SELECT'), false)",
        evidence_regclass,
    )
    return bool(is_readable), False, False


def _stats_classification_sql(layout: Any, evidence_sql: str, *, is_stats_readable: bool) -> tuple[str, str, str, str]:
    """Build JOIN and office/PO classification expressions preferring network_stats_summary."""
    ref_map_sql = (
        f"ONLY {compact_identifier(layout.ref_map.schema_name)}.{compact_identifier(layout.ref_map.table_name)}"
    )
    fallback_office_sql = (
        f"EXISTS (SELECT 1 FROM {ref_map_sql} ref WHERE ref.network_id = sel.network_id AND ref.row_count > 0)"
    )
    fallback_po_sql = (
        f"EXISTS (SELECT 1 FROM {evidence_sql} po WHERE po.network_id = sel.network_id AND po.provider_system = 'npi')"
    )
    stats_schema = getattr(layout, "network_stats_schema", None)
    if is_stats_readable and isinstance(stats_schema, str):
        stats_sql = f"ONLY {compact_identifier(stats_schema)}.network_stats_summary"
        stats_join = f"LEFT JOIN {stats_sql} _st ON _st.network_id = sel.network_id"
        raw_office_sql = (
            f"CASE WHEN _st.network_id IS NOT NULL THEN (_st.office_npi_count > 0) ELSE {fallback_office_sql} END"
        )
        raw_po_sql = (
            f"CASE WHEN _st.network_id IS NOT NULL THEN (_st.provider_only_npi_count > 0) ELSE {fallback_po_sql} END"
        )
        raw_po_upper_sql = (
            "CASE WHEN _st.network_id IS NOT NULL "
            "THEN (_st.office_npi_count::bigint + _st.provider_only_npi_count::bigint) "
            "ELSE NULL::bigint END"
        )
        return stats_join, raw_office_sql, raw_po_sql, raw_po_upper_sql
    return "", fallback_office_sql, fallback_po_sql, "NULL::bigint"


def _active_catalog_predicate_sql(
    approved_revision: Any,
    *,
    is_catalog_readable: bool,
    networks_sql: str | None,
    approved_schema: str | None,
    excluded_network_ids: tuple[int, ...] | None,
) -> tuple[str, list[Any]]:
    """Build active, non-archived, non-excluded catalog predicate and extra positional params."""
    if not isinstance(approved_revision, int):
        return "TRUE", []
    extra_params: list[Any] = [approved_revision, list(excluded_network_ids or ())]
    if networks_sql is not None:
        return (
            f"EXISTS (SELECT 1 FROM {networks_sql} _pn "
            "WHERE _pn.network_id = sel.network_id "
            "AND _pn.approved_revision = $2 "
            "AND NOT _pn.archived "
            "AND NOT (sel.network_id = ANY($3::integer[])))",
            extra_params,
        )
    if is_catalog_readable and isinstance(approved_schema, str):
        return (
            f"EXISTS (SELECT 1 FROM ONLY {compact_identifier(approved_schema)}.registry_approved_record _pn "
            "WHERE _pn.approved_revision = $2 "
            "AND _pn.record_kind = 'network' "
            "AND _pn.record_key = sel.network_id::text "
            "AND _pn.record_json->'archived' = 'false'::jsonb "
            "AND jsonb_typeof(_pn.record_json->'network_id') = 'number' "
            "AND _pn.record_json->>'network_id' = sel.network_id::text "
            "AND NOT (sel.network_id = ANY($3::integer[])))",
            extra_params,
        )
    return "TRUE", []


async def _resolve_po_location_policy(
    driver: Any,
    manifest: Any,
    approved_schema: str | None,
    po_network_ids: Sequence[int],
) -> ProviderOnlyLocationPolicy:
    """Resolve deterministic per-network location policies from the pinned FHIR catalog snapshot."""
    if not po_network_ids or not isinstance(approved_schema, str) or not callable(getattr(driver, "fetchrow", None)):
        return DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    source_generations = getattr(manifest, "source_generations", None)
    catalog_gen = source_generations.get("fhir_catalog") if isinstance(source_generations, Mapping) else None
    if not isinstance(catalog_gen, str) or _CATALOG_GENERATION_RE.fullmatch(catalog_gen) is None:
        return DEFAULT_PROVIDER_ONLY_LOCATION_POLICY

    snapshot_regclass = _qualified_regclass_name(approved_schema, "registry_fhir_catalog_snapshot")
    snapshot_ok = await driver.fetchval(
        "SELECT to_regclass($1) IS NOT NULL AND COALESCE(has_table_privilege(to_regclass($1), 'SELECT'), false)",
        snapshot_regclass,
    )
    if not snapshot_ok:
        return DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    snapshot_row = await driver.fetchrow(
        f"SELECT schema_name FROM ONLY {compact_identifier(approved_schema)}.registry_fhir_catalog_snapshot "
        "WHERE metadata_generation = $1 AND published_at IS NOT NULL",
        catalog_gen,
    )
    catalog_schema = snapshot_row["schema_name"] if snapshot_row else None
    if not isinstance(catalog_schema, str) or _CATALOG_SCHEMA_RE.fullmatch(catalog_schema) is None:
        return DEFAULT_PROVIDER_ONLY_LOCATION_POLICY

    binding_regclass = _qualified_regclass_name(catalog_schema, "registry_fhir_catalog_binding")
    binding_ok = await driver.fetchval(
        "SELECT to_regclass($1) IS NOT NULL AND COALESCE(has_table_privilege(to_regclass($1), 'SELECT'), false)",
        binding_regclass,
    )
    if not binding_ok:
        return DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    binding_rows = await driver.fetch(
        "SELECT network_id, source_id, document_json->>'source_key' AS source_key "
        f"FROM ONLY {compact_identifier(catalog_schema)}.registry_fhir_catalog_binding "
        "WHERE metadata_generation = $1 AND network_id = ANY($2::integer[])",
        catalog_gen,
        [int(nid) for nid in po_network_ids],
    )
    policies_by_network: dict[int, list[ProviderOnlyLocationPolicy]] = {}
    for binding_row in binding_rows:
        policy = lookup_provider_only_location_policy(binding_row["source_id"], binding_row["source_key"])
        if policy is not None:
            policies_by_network.setdefault(int(binding_row["network_id"]), []).append(policy)
    per_network_policies = [
        combine_provider_only_location_policies(policies_by_network[int(nid)])
        if int(nid) in policies_by_network
        else DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
        for nid in po_network_ids
    ]
    return combine_provider_only_location_policies(per_network_policies)


_PO_BBOX_INDEX_CACHE: dict[tuple[str, str], bool] = {}
_PO_BBOX_INDEX_CACHE_LIMIT = 64
_PO_BASE_INDEX_CAPABILITIES_CACHE: dict[tuple[str, str], tuple[bool, bool, bool]] = {}
_PO_MEMBERSHIP_C_INDEX_CACHE: dict[str, bool] = {}
_PO_EVIDENCE_PROBE_LIMIT = 15_000


@dataclass(frozen=True, slots=True)
class _PoScopeCapabilities:
    location_policy: ProviderOnlyLocationPolicy = DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    has_bbox_indexes: bool = False
    has_npi_score_index: bool = False
    has_npi_index: bool = False
    has_provider_c_set_index: bool = False
    membership_collation_sql: str = '"default"'
    probed_po_evidence_count: int | None = None


async def _has_po_bbox_indexes(driver: Any, base_schema: str, base_table: str) -> bool:
    """Verify the base heap has valid covering bbox and (address_key, npi) lookup indexes."""
    cache_key = (base_schema, base_table)
    is_retained_table = base_table != "entity_address_unified"
    if is_retained_table and cache_key in _PO_BBOX_INDEX_CACHE:
        return _PO_BBOX_INDEX_CACHE[cache_key]
    try:
        has_both = bool(
            await driver.fetchval(
                "SELECT COALESCE("
                "  bool_or("
                "    pg_get_indexdef(i.indexrelid) LIKE '%USING btree (lat, long) INCLUDE (npi, address_key, confidence_score)%'"
                "    AND pg_get_indexdef(i.indexrelid) LIKE '%city_zip%'"
                "    AND pg_get_indexdef(i.indexrelid) LIKE '%lat IS NOT NULL%'"
                "    AND pg_get_indexdef(i.indexrelid) LIKE '%long IS NOT NULL%'"
                "  ) AND bool_or("
                "    pg_get_indexdef(i.indexrelid) LIKE '%USING btree (address_key, npi)%'"
                "    AND pg_get_indexdef(i.indexrelid) LIKE '%address_key IS NOT NULL%'"
                "  ), false) "
                "FROM pg_index AS i "
                "JOIN pg_class AS t ON t.oid = i.indrelid "
                "JOIN pg_namespace AS n ON n.oid = t.relnamespace "
                "WHERE n.nspname = $1 AND t.relname = $2 AND i.indisvalid AND i.indisready",
                base_schema,
                base_table,
            )
        )
    except Exception:
        return False
    if is_retained_table:
        if len(_PO_BBOX_INDEX_CACHE) >= _PO_BBOX_INDEX_CACHE_LIMIT:
            _PO_BBOX_INDEX_CACHE.clear()
        _PO_BBOX_INDEX_CACHE[cache_key] = has_both
    return has_both


async def _resolve_po_base_index_capabilities(
    driver: Any, base_schema: str, base_table: str
) -> tuple[bool, bool, bool]:
    """Verify valid bbox, scored-NPI partial, and plain-NPI lookup indexes on the pinned base heap."""
    if not callable(getattr(driver, "fetchrow", None)):
        return await _has_po_bbox_indexes(driver, base_schema, base_table), False, False
    cache_key = (base_schema, base_table)
    is_retained_table = base_table != "entity_address_unified"
    if is_retained_table and cache_key in _PO_BASE_INDEX_CAPABILITIES_CACHE:
        return _PO_BASE_INDEX_CAPABILITIES_CACHE[cache_key]
    try:
        capability_record = await driver.fetchrow(
            "SELECT "
            "  COALESCE("
            "    bool_or("
            "      pg_get_indexdef(i.indexrelid) LIKE '%USING btree (lat, long) INCLUDE (npi, address_key, confidence_score)%'"
            "      AND pg_get_indexdef(i.indexrelid) LIKE '%city_zip%'"
            "      AND pg_get_indexdef(i.indexrelid) LIKE '%lat IS NOT NULL%'"
            "      AND pg_get_indexdef(i.indexrelid) LIKE '%long IS NOT NULL%'"
            "    ) AND bool_or("
            "      pg_get_indexdef(i.indexrelid) LIKE '%USING btree (address_key, npi)%'"
            "      AND pg_get_indexdef(i.indexrelid) LIKE '%address_key IS NOT NULL%'"
            "    ), false) AS has_bbox, "
            "  COALESCE("
            "    bool_or("
            "      pg_get_indexdef(i.indexrelid) LIKE '%USING btree (COALESCE(npi, inferred_npi))%'"
            "      AND pg_get_indexdef(i.indexrelid) LIKE '%confidence_score >= 45%'"
            "      AND pg_get_indexdef(i.indexrelid) LIKE '%primary%'"
            "    ), false) AS has_npi_score, "
            "  COALESCE("
            "    bool_or("
            "      pg_get_indexdef(i.indexrelid) LIKE '%USING btree (npi)%'"
            "      AND i.indpred IS NULL"
            "    ), false) AS has_npi "
            "FROM pg_index AS i "
            "JOIN pg_class AS t ON t.oid = i.indrelid "
            "JOIN pg_namespace AS n ON n.oid = t.relnamespace "
            "WHERE n.nspname = $1 AND t.relname = $2 AND i.indisvalid AND i.indisready",
            base_schema,
            base_table,
        )
        if not capability_record or "has_bbox" not in capability_record:
            return await _has_po_bbox_indexes(driver, base_schema, base_table), False, False
        capabilities = (
            bool(capability_record["has_bbox"]),
            bool(capability_record["has_npi_score"]),
            bool(capability_record["has_npi"]),
        )
    except Exception:
        return False, False, False
    if is_retained_table:
        if len(_PO_BASE_INDEX_CAPABILITIES_CACHE) >= _PO_BBOX_INDEX_CACHE_LIMIT:
            _PO_BASE_INDEX_CAPABILITIES_CACHE.clear()
        _PO_BASE_INDEX_CAPABILITIES_CACHE[cache_key] = capabilities
    return capabilities


async def _probe_po_evidence_upper_bound(
    driver: Any,
    manifest: Any,
    po_network_ids: list[int],
) -> int | None:
    """Bound raw provider-only evidence row count via an O(limit) index-only PK probe."""
    if not po_network_ids:
        return None
    evidence_sql = f"ONLY {compact_identifier(manifest.schema_name)}.{compact_identifier(PROVIDER_ONLY_EVIDENCE_TABLE)}"
    try:
        probed = await driver.fetchval(
            "SELECT COUNT(*)::bigint FROM ("
            f"SELECT 1 FROM {evidence_sql} _po "
            "WHERE _po.network_id = ANY($1::integer[]) AND _po.provider_system = 'npi' "
            f"LIMIT {_PO_EVIDENCE_PROBE_LIMIT + 1}"
            ") _bounded",
            po_network_ids,
        )
    except Exception:
        return None
    if type(probed) is not int or probed < 0:
        return None
    return probed


def _quote_pg_ident(raw: str) -> str:
    return '"' + raw.replace('"', '""') + '"'


async def _resolve_membership_collation_sql(driver: Any, manifest: Any) -> str:
    """Return the SQL COLLATE target matching network_office_membership.provider_id's actual collation."""
    if not bool(getattr(manifest, "is_factored_membership", False)):
        return '"default"'
    try:
        row = await driver.fetchrow(
            """SELECT a.attcollation = 'pg_catalog."default"'::regcollation AS is_default,
                      cn.nspname AS coll_schema,
                      co.collname AS coll_name
               FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
               JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
               LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
               LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
               WHERE n.nspname = $1
                 AND c.relname = 'network_office_membership'
                 AND a.attname = 'provider_id'
                 AND a.attnum > 0 AND NOT a.attisdropped""",
            manifest.schema_name,
        )
    except Exception:
        return '"default"'
    if not row or bool(row["is_default"]) or not row["coll_name"]:
        return '"default"'
    coll_name = str(row["coll_name"])
    coll_schema = str(row["coll_schema"]) if row["coll_schema"] else "pg_catalog"
    return f"{_quote_pg_ident(coll_schema)}.{_quote_pg_ident(coll_name)}"


async def _has_provider_c_set_index(driver: Any, manifest: Any) -> bool:
    """Verify factored network_office_membership has the covering COLLATE C provider->set index."""
    if not bool(getattr(manifest, "is_factored_membership", False)):
        return False
    schema_name = manifest.schema_name
    if schema_name in _PO_MEMBERSHIP_C_INDEX_CACHE:
        return _PO_MEMBERSHIP_C_INDEX_CACHE[schema_name]
    try:
        has_index = bool(
            await driver.fetchval(
                "SELECT COALESCE(bool_or("
                '  pg_get_indexdef(i.indexrelid) LIKE \'%USING btree (provider_system COLLATE "C", provider_id COLLATE "C", network_set_id)%\''
                "  AND i.indpred IS NULL"
                "), false) "
                "FROM pg_index AS i "
                "JOIN pg_class AS t ON t.oid = i.indrelid "
                "JOIN pg_namespace AS n ON n.oid = t.relnamespace "
                "WHERE n.nspname = $1 AND t.relname = 'network_office_membership' AND i.indisvalid AND i.indisready",
                schema_name,
            )
        )
    except Exception:
        return False
    if len(_PO_MEMBERSHIP_C_INDEX_CACHE) >= _PO_BBOX_INDEX_CACHE_LIMIT:
        _PO_MEMBERSHIP_C_INDEX_CACHE.clear()
    _PO_MEMBERSHIP_C_INDEX_CACHE[schema_name] = has_index
    return has_index


def _stats_po_upper_bound(classification_entries: Sequence[Mapping[str, Any]]) -> int | None:
    po_entries = [entry for entry in classification_entries if bool(entry["has_po"])]
    if not po_entries:
        return None
    po_upper_counts = [
        entry.get("po_total_npi_count") if hasattr(entry, "get") else entry["po_total_npi_count"]
        for entry in po_entries
        if ("po_total_npi_count" in entry)
    ]
    if len(po_upper_counts) != len(po_entries) or not all(count is not None for count in po_upper_counts):
        return None
    return sum(int(count) for count in po_upper_counts)


def _merge_po_upper_bound(stats_upper: int | None, probed_count: int | None) -> int | None:
    if probed_count is not None:
        return probed_count
    return stats_upper


def _build_po_scope_from_entries(
    manifest: Any,
    layout: Any,
    classification_entries: Sequence[Mapping[str, Any]],
    runtime_schema: str,
    *,
    capabilities: _PoScopeCapabilities = _PoScopeCapabilities(),
) -> NetworkProviderOnlyScope | None:
    """Build NetworkProviderOnlyScope from classified per-network office/PO rows."""
    office_ids = [int(entry["network_id"]) for entry in classification_entries if bool(entry["has_office"])]
    mixed_ids = [
        int(entry["network_id"])
        for entry in classification_entries
        if bool(entry["has_office"]) and bool(entry["has_po"])
    ]
    pure_po_ids = [
        int(entry["network_id"])
        for entry in classification_entries
        if not bool(entry["has_office"]) and bool(entry["has_po"])
    ]
    if not pure_po_ids and not mixed_ids:
        return None
    po_raw_npi_upper_bound = _merge_po_upper_bound(
        _stats_po_upper_bound(classification_entries), capabilities.probed_po_evidence_count
    )
    address_cols = getattr(manifest, "address_columns", None)
    return NetworkProviderOnlyScope(
        schema_name=manifest.schema_name,
        office_network_ids=tuple(sorted(office_ids)),
        pure_po_network_ids=tuple(sorted(pure_po_ids)),
        mixed_network_ids=tuple(sorted(mixed_ids)),
        base_schema=layout.base.schema_name,
        base_table=layout.base.table_name,
        custom_schema=layout.custom.schema_name if layout.custom is not None else None,
        custom_table=layout.custom.table_name if layout.custom is not None else None,
        is_factored_membership=bool(getattr(manifest, "is_factored_membership", False)),
        uses_live_base=(
            layout.base.schema_name == runtime_schema and layout.base.table_name == "entity_address_unified"
        ),
        has_inferred_npi=(address_cols is None or "inferred_npi" in address_cols),
        location_policy=capabilities.location_policy,
        po_raw_npi_upper_bound=po_raw_npi_upper_bound,
        has_bbox_indexes=capabilities.has_bbox_indexes,
        has_npi_score_index=capabilities.has_npi_score_index,
        has_npi_index=capabilities.has_npi_index,
        has_provider_c_set_index=capabilities.has_provider_c_set_index,
        membership_collation_sql=capabilities.membership_collation_sql,
    )


async def _fetch_po_classification_entries(
    driver: Any,
    manifest: Any,
    network_ids: tuple[int, ...],
    *,
    is_stats_readable: bool,
    is_catalog_readable: bool,
    networks_sql: str | None,
    approved_schema: str | None,
    excluded_network_ids: tuple[int, ...] | None,
) -> Sequence[Mapping[str, Any]]:
    evidence_sql = f"ONLY {compact_identifier(manifest.schema_name)}.{compact_identifier(PROVIDER_ONLY_EVIDENCE_TABLE)}"
    stats_join, raw_office_sql, raw_po_sql, raw_po_upper_sql = _stats_classification_sql(
        manifest.compact_layout, evidence_sql, is_stats_readable=is_stats_readable
    )
    active_sql, extra_params = _active_catalog_predicate_sql(
        getattr(manifest, "approved_custom_revision", None),
        is_catalog_readable=is_catalog_readable,
        networks_sql=networks_sql,
        approved_schema=approved_schema,
        excluded_network_ids=excluded_network_ids,
    )
    return await driver.fetch(
        f"SELECT sel.network_id, ({raw_office_sql}) AS has_office, (({active_sql}) AND ({raw_po_sql})) AS has_po, "
        f"({raw_po_upper_sql}) AS po_total_npi_count "
        f"FROM unnest($1::integer[]) AS sel(network_id) {stats_join}",
        list(network_ids),
        *extra_params,
    )


async def _resolve_po_scope_capabilities(
    driver: Any,
    manifest: Any,
    layout: Any,
    approved_schema: str | None,
    po_network_ids: list[int],
) -> _PoScopeCapabilities:
    if not po_network_ids:
        return _PoScopeCapabilities()
    location_policy = await _resolve_po_location_policy(driver, manifest, approved_schema, po_network_ids)
    has_bbox, has_npi_score, has_npi = await _resolve_po_base_index_capabilities(
        driver, layout.base.schema_name, layout.base.table_name
    )
    membership_collation_sql = await _resolve_membership_collation_sql(driver, manifest)
    has_provider_c_set_idx = await _has_provider_c_set_index(driver, manifest)
    probed_count = await _probe_po_evidence_upper_bound(driver, manifest, po_network_ids)
    return _PoScopeCapabilities(
        location_policy=location_policy,
        has_bbox_indexes=has_bbox,
        has_npi_score_index=has_npi_score,
        has_npi_index=has_npi,
        has_provider_c_set_index=has_provider_c_set_idx,
        membership_collation_sql=membership_collation_sql,
        probed_po_evidence_count=probed_count,
    )


async def resolve_network_provider_only_scope(
    driver: Any,
    manifest: Any,
    network_ids: tuple[int, ...] | None,
    *,
    runtime_schema: str = "mrf",
    networks_sql: str | None = None,
    approved_schema: str | None = None,
    excluded_network_ids: tuple[int, ...] | None = None,
) -> NetworkProviderOnlyScope | None:
    """Classify selected canonical networks by office and active provider-only evidence presence."""
    layout = getattr(manifest, "compact_layout", None)
    if (
        not network_ids
        or layout is None
        or not callable(getattr(driver, "fetchval", None))
        or not callable(getattr(driver, "fetch", None))
    ):
        return None

    stats_schema = getattr(layout, "network_stats_schema", None)
    is_evidence_ok, is_stats_readable, is_catalog_readable = await _probe_po_readability(
        driver,
        _qualified_regclass_name(manifest.schema_name, PROVIDER_ONLY_EVIDENCE_TABLE),
        _qualified_regclass_name(stats_schema, "network_stats_summary") if isinstance(stats_schema, str) else None,
        (
            _qualified_regclass_name(approved_schema, "registry_approved_record")
            if networks_sql is None and isinstance(approved_schema, str)
            else None
        ),
    )
    if not is_evidence_ok:
        return None

    classification_entries = await _fetch_po_classification_entries(
        driver,
        manifest,
        network_ids,
        is_stats_readable=is_stats_readable,
        is_catalog_readable=is_catalog_readable,
        networks_sql=networks_sql,
        approved_schema=approved_schema,
        excluded_network_ids=excluded_network_ids,
    )
    po_network_ids = sorted(int(entry["network_id"]) for entry in classification_entries if bool(entry["has_po"]))
    capabilities = await _resolve_po_scope_capabilities(
        driver,
        manifest,
        layout,
        approved_schema,
        po_network_ids,
    )
    return _build_po_scope_from_entries(
        manifest,
        layout,
        classification_entries,
        runtime_schema,
        capabilities=capabilities,
    )


def provider_only_parameters(po_scope: NetworkProviderOnlyScope) -> dict[str, list[Any]]:
    """Return reserved typed binds for provider-only membership SQL fragments."""
    params_by_name: dict[str, list[Any]] = {
        "_po_pure_network_ids": list(po_scope.pure_po_network_ids),
        "_po_mixed_network_ids": list(po_scope.mixed_network_ids),
        "_po_office_network_ids": list(po_scope.office_network_ids),
    }
    if po_scope.location_policy.service_area_states:
        params_by_name["_po_service_area_states"] = sorted(po_scope.location_policy.service_area_states)
    return params_by_name


def custom_shadow_exclusion_sql(po_scope: NetworkProviderOnlyScope, alias: str) -> str:
    """Exclude base rows shadowed by a custom-office row with the same location_key."""
    custom_rel = po_scope.custom_relation_sql
    if custom_rel is None:
        return ""
    return (
        f" AND NOT EXISTS (SELECT 1 FROM {custom_rel} _po_custom WHERE _po_custom.location_key = {alias}.location_key)"
    )


def public_base_address_relation_sql(
    po_scope: NetworkProviderOnlyScope,
    *,
    columns: Sequence[str] | None = None,
    include_payer_logits: bool = False,
) -> str:
    """Return the pinned public-only base address subquery matching EntityAddressUnified columns."""
    from db.models import EntityAddressUnified

    if columns is None:
        requested_columns = tuple(col.name for col in EntityAddressUnified.__table__.columns)
        if include_payer_logits and "payer_positive_logits" not in requested_columns:
            requested_columns = (*requested_columns, "payer_positive_logits")
    else:
        requested_columns = tuple(columns)
        if include_payer_logits and "payer_positive_logits" not in requested_columns:
            requested_columns = (*requested_columns, "payer_positive_logits")
    physical_names = tuple(name for name in requested_columns if name != "canonical_network_ids")
    # Leave optional columns unqualified so with_optional_address_columns resolves the heap first
    # and falls back to typed defaults on older base heaps that predate those columns.
    physical_cols = ",".join(
        compact_identifier(name) if name in _OPTIONAL_ADDRESS_COLUMN_NAMES else f"_po_base.{compact_identifier(name)}"
        for name in physical_names
    )
    shadow_guard = custom_shadow_exclusion_sql(po_scope, "_po_base")
    inner = (
        f"SELECT {physical_cols} FROM {po_scope.base_relation_sql} _po_base "
        "WHERE _po_base.row_origin <> 'network_custom' "
        f"AND _po_base.row_origin IN {_PUBLIC_ROW_ORIGINS_SQL}{shadow_guard}"
    )
    normalized = with_optional_address_columns(inner, requested_columns)
    if "canonical_network_ids" not in requested_columns:
        return f"({normalized})"
    projected = ",".join(
        "'{}'::integer[] AS \"canonical_network_ids\""
        if name == "canonical_network_ids"
        else f"_po_pub.{compact_identifier(name)}"
        for name in requested_columns
    )
    return f"(SELECT {projected} FROM ({normalized}) _po_pub)"


def pure_provider_only_npi_sql(po_scope: NetworkProviderOnlyScope) -> str:
    """Return distinct valid 10-digit NPIs for pure provider-only selected networks."""
    return (
        "SELECT DISTINCT "
        f"CASE WHEN _po.provider_id ~ {_NPI_REGEX_SQL} THEN _po.provider_id::bigint END AS npi "
        f"FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:_po_pure_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id ~ {_NPI_REGEX_SQL}"
    )


def pure_provider_only_npi_probe_sql(po_scope: NetworkProviderOnlyScope, *, npi_expr: str = "a.npi") -> str:
    """Return an O(log N) evidence-PK EXISTS probe for non-projected fallback nearby reads."""
    return (
        "EXISTS ("
        f"SELECT 1 FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:_po_pure_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id = lpad(({npi_expr})::text, 10, '0') COLLATE \"C\""
        ")"
    )


def _po_evidence_network_ids_expr(po_scope: NetworkProviderOnlyScope) -> str:
    if po_scope.pure_po_network_ids and po_scope.mixed_network_ids:
        return "CAST(:_po_pure_network_ids AS integer[]) || CAST(:_po_mixed_network_ids AS integer[])"
    if po_scope.mixed_network_ids:
        return "CAST(:_po_mixed_network_ids AS integer[])"
    return "CAST(:_po_pure_network_ids AS integer[])"


def provider_only_evidence_npis_sql(po_scope: NetworkProviderOnlyScope) -> str:
    """Return distinct valid 10-digit NPIs from provider-only evidence across pure and mixed networks."""
    return "SELECT DISTINCT " + provider_only_evidence_npi_rows_sql(po_scope).removeprefix("SELECT ")


def provider_only_evidence_npi_rows_sql(po_scope: NetworkProviderOnlyScope) -> str:
    """Return one valid 10-digit NPI per provider-only evidence row (not deduplicated) across selected networks."""
    network_ids_expr = _po_evidence_network_ids_expr(po_scope)
    return (
        "SELECT "
        f"CASE WHEN _po.provider_id ~ {_NPI_REGEX_SQL} THEN _po.provider_id::bigint END AS npi "
        f"FROM {po_scope.evidence_relation_sql} _po "
        f"WHERE _po.network_id = ANY({network_ids_expr}) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id ~ {_NPI_REGEX_SQL}"
    )


def provider_only_evidence_probe_sql(po_scope: NetworkProviderOnlyScope, *, npi_expr: str = "a.npi") -> str:
    """Return an O(log N) evidence-PK EXISTS pre-filter spanning pure and mixed selected PO networks."""
    network_ids_expr = _po_evidence_network_ids_expr(po_scope)
    return (
        "EXISTS ("
        f"SELECT 1 FROM {po_scope.evidence_relation_sql} _po "
        f"WHERE _po.network_id = ANY({network_ids_expr}) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id = lpad(({npi_expr})::text, 10, '0') COLLATE \"C\""
        ")"
    )


def _factored_mixed_office_exists_sql(
    po_scope: NetworkProviderOnlyScope,
    *,
    provider_id_expr: str,
    network_id_expr: str,
) -> str:
    """Check whether (network_id, npi) has an explicit office in a factored generation."""
    schema_sql = compact_identifier(po_scope.schema_name)
    coll = po_scope.membership_collation_sql
    npi_membership_exists = (
        "EXISTS ("
        f"SELECT 1 FROM ONLY {schema_sql}.network_office_membership _mo "
        f"JOIN ONLY {schema_sql}.network_set_dict _ms ON _ms.network_set_id = _mo.network_set_id "
        f"WHERE _mo.provider_system = 'npi' "
        f"AND _mo.provider_id = ({provider_id_expr} COLLATE {coll}) "
        f"AND _ms.network_ids @> ARRAY[{network_id_expr}]"
        ")"
    )
    custom_rel = po_scope.custom_relation_sql
    if custom_rel is None:
        return npi_membership_exists
    # Guard custom offices (manual or provider_directory) that carry an effective NPI.
    mc_npi = po_scope.effective_npi_expr("_mc")
    custom_membership_exists = (
        "EXISTS ("
        f"SELECT 1 FROM {custom_rel} _mc "
        f"JOIN ONLY {schema_sql}.provider_location_binding _mb "
        "ON _mb.location_key = _mc.location_key "
        "AND _mb.entity_type = _mc.entity_type "
        "AND _mb.entity_id = _mc.entity_id "
        f"JOIN ONLY {schema_sql}.network_office_membership _mco "
        "ON _mco.provider_system = _mb.provider_system "
        "AND _mco.provider_id = _mb.provider_id "
        "AND _mco.location_id = _mb.location_id "
        f"JOIN ONLY {schema_sql}.network_set_dict _mcs ON _mcs.network_set_id = _mco.network_set_id "
        f"WHERE {mc_npi} = "
        f"(CASE WHEN {provider_id_expr} ~ {_NPI_REGEX_SQL} THEN ({provider_id_expr})::bigint END) "
        "AND _mc.type IN ('primary','secondary','practice','site') "
        f"AND _mcs.network_ids @> ARRAY[{network_id_expr}]"
        ")"
    )
    return f"({npi_membership_exists} OR {custom_membership_exists})"


def _flat_mixed_office_exists_sql(
    po_scope: NetworkProviderOnlyScope,
    *,
    provider_id_expr: str,
    network_id_expr: str,
) -> str:
    """Check whether (network_id, npi) has an explicit office in a non-factored compact generation."""
    schema_sql = compact_identifier(po_scope.schema_name)
    npi_exists = (
        "EXISTS ("
        f"SELECT 1 FROM ONLY {schema_sql}.network_membership _mo "
        f"WHERE _mo.network_id = {network_id_expr} "
        'AND _mo.provider_system COLLATE "C" = \'npi\' COLLATE "C" '
        f'AND _mo.provider_id COLLATE "C" = ({provider_id_expr} COLLATE "C")'
        ")"
    )
    custom_rel = po_scope.custom_relation_sql
    if custom_rel is None:
        return npi_exists
    mc_npi = po_scope.effective_npi_expr("_mc")
    custom_exists = (
        "EXISTS ("
        f"SELECT 1 FROM {custom_rel} _mc "
        f"JOIN ONLY {schema_sql}.provider_location_binding _mb "
        "ON _mb.location_key = _mc.location_key "
        "AND _mb.entity_type = _mc.entity_type "
        "AND _mb.entity_id = _mc.entity_id "
        f"JOIN ONLY {schema_sql}.network_membership _mco "
        "ON _mco.provider_system = _mb.provider_system "
        "AND _mco.provider_id = _mb.provider_id "
        "AND _mco.location_id = _mb.location_id "
        f"WHERE {mc_npi} = "
        f"(CASE WHEN {provider_id_expr} ~ {_NPI_REGEX_SQL} THEN ({provider_id_expr})::bigint END) "
        "AND _mc.type IN ('primary','secondary','practice','site') "
        f"AND _mco.network_id = {network_id_expr}"
        ")"
    )
    return f"({npi_exists} OR {custom_exists})"


def _factored_mixed_custom_office_arm_sql(
    po_scope: NetworkProviderOnlyScope, schema_sql: str, pids_cte_name: str
) -> str:
    """Build bounded custom-office UNION arm driven by candidate NPIs and PK network_set_dict lookup."""
    custom_rel = po_scope.custom_relation_sql
    if custom_rel is None:
        return ""
    mc_npi = po_scope.effective_npi_expr("_mc")
    return (
        " UNION "
        'SELECT DISTINCT _mp.provider_id COLLATE "C" AS provider_id, '
        "_cu.network_id "
        f"FROM {pids_cte_name} _mp "
        f"JOIN {custom_rel} _mc ON {mc_npi} = _mp.npi "
        f"JOIN ONLY {schema_sql}.provider_location_binding _mb "
        "ON _mb.location_key = _mc.location_key "
        "AND _mb.entity_type = _mc.entity_type "
        "AND _mb.entity_id = _mc.entity_id "
        f"JOIN ONLY {schema_sql}.network_office_membership _mco "
        "ON _mco.provider_system = _mb.provider_system "
        "AND _mco.provider_id = _mb.provider_id "
        "AND _mco.location_id = _mb.location_id "
        f"JOIN ONLY {schema_sql}.network_set_dict _cms ON _cms.network_set_id = _mco.network_set_id "
        "CROSS JOIN LATERAL unnest(_cms.network_ids) AS _cu(network_id) "
        "WHERE _mc.type IN ('primary','secondary','practice','site') "
        "AND _cms.network_ids && CAST(:_po_mixed_network_ids AS integer[]) "
        "AND _cu.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[]))"
    )


def _factored_mixed_po_npi_sql(po_scope: NetworkProviderOnlyScope, schema_sql: str) -> str:
    """Build factored set-based mixed-network provider-only subtraction subquery."""
    custom_has_office = _factored_mixed_custom_office_arm_sql(po_scope, schema_sql, "_po_mixed_ev_pids")
    return (
        "SELECT _m_res.npi FROM ("
        "WITH _po_mixed_sets AS MATERIALIZED ("
        "SELECT _ms.network_set_id, _mu.network_id "
        f"FROM ONLY {schema_sql}.network_set_dict _ms "
        "CROSS JOIN LATERAL unnest(_ms.network_ids) AS _mu(network_id) "
        "WHERE _ms.network_ids && CAST(:_po_mixed_network_ids AS integer[]) "
        "AND _mu.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[]))"
        "), _po_mixed_ev AS MATERIALIZED ("
        "SELECT DISTINCT _po.network_id, _po.provider_id, "
        f"CASE WHEN _po.provider_id ~ {_NPI_REGEX_SQL} THEN _po.provider_id::bigint END AS npi "
        f"FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id ~ {_NPI_REGEX_SQL}"
        "), _po_mixed_ev_pids AS MATERIALIZED ("
        "SELECT DISTINCT provider_id, npi FROM _po_mixed_ev WHERE npi IS NOT NULL"
        "), _po_mixed_has_office AS MATERIALIZED ("
        'SELECT DISTINCT _mo.provider_id COLLATE "C" AS provider_id, _ms.network_id '
        "FROM _po_mixed_ev_pids _mp "
        f"JOIN ONLY {schema_sql}.network_office_membership _mo "
        "ON _mo.provider_system = 'npi' "
        f"AND _mo.provider_id = (_mp.provider_id COLLATE {po_scope.membership_collation_sql}) "
        "JOIN _po_mixed_sets _ms ON _ms.network_set_id = _mo.network_set_id"
        f"{custom_has_office}"
        ") "
        "SELECT DISTINCT _ev.npi "
        "FROM _po_mixed_ev _ev "
        "LEFT JOIN _po_mixed_has_office _ho "
        "ON _ho.provider_id = _ev.provider_id AND _ho.network_id = _ev.network_id "
        "WHERE _ho.provider_id IS NULL"
        ") _m_res WHERE _m_res.npi IS NOT NULL"
    )


def mixed_provider_only_npi_sql(po_scope: NetworkProviderOnlyScope) -> str:
    """Return distinct NPIs eligible for provider-only fallback across mixed selected networks.

    Performs per-(network_id, npi) subtraction BEFORE request filters so an NPI that
    already has an explicit office in network N is never broadened by N's provider-only
    evidence, while preserving union distributivity across distinct networks.
    """
    schema_sql = compact_identifier(po_scope.schema_name)
    if po_scope.is_factored_membership:
        return _factored_mixed_po_npi_sql(po_scope, schema_sql)
    office_exists = _flat_mixed_office_exists_sql(
        po_scope,
        provider_id_expr="_po.provider_id",
        network_id_expr="_po.network_id",
    )
    return (
        "SELECT DISTINCT "
        f"CASE WHEN _po.provider_id ~ {_NPI_REGEX_SQL} THEN _po.provider_id::bigint END AS npi "
        f"FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id ~ {_NPI_REGEX_SQL} "
        f"AND NOT {office_exists}"
    )


def eligible_provider_only_npi_sql(po_scope: NetworkProviderOnlyScope) -> str:
    """Return distinct eligible provider-only NPIs across all pure-PO and mixed selected networks."""
    arms: list[str] = []
    if po_scope.pure_po_network_ids:
        arms.append(pure_provider_only_npi_sql(po_scope))
    if po_scope.mixed_network_ids:
        arms.append(mixed_provider_only_npi_sql(po_scope))
    if not arms:
        return "SELECT NULL::bigint AS npi WHERE FALSE"
    if len(arms) == 1:
        return arms[0]
    return f"SELECT npi FROM (({arms[0]}) UNION ({arms[1]})) _po_union"


def _spatial_mixed_evidence_cte_sql(
    po_scope: NetworkProviderOnlyScope,
    *,
    hits_cte_name: str | None,
    pure_skip_clause: str,
) -> str:
    if hits_cte_name is not None:
        return (
            "_po_spatial_mixed_ev AS MATERIALIZED ("
            "SELECT DISTINCT _h.network_id, _sn.provider_id, _sn.npi "
            "FROM _po_spatial_npis _sn "
            f"JOIN {hits_cte_name} _h ON _h.npi = _sn.npi "
            f"WHERE _h.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])){pure_skip_clause})"
        )
    where_tail = f" WHERE {pure_skip_clause.removeprefix(' AND ')}" if pure_skip_clause else ""
    return (
        "_po_spatial_mixed_ev AS MATERIALIZED ("
        "SELECT DISTINCT _po.network_id, _po.provider_id, _sn.npi "
        "FROM _po_spatial_npis _sn "
        f"JOIN {po_scope.evidence_relation_sql} _po "
        "ON _po.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        f"AND _po.provider_id = _sn.provider_id{where_tail})"
    )


def _spatial_mixed_factored_ctes(
    po_scope: NetworkProviderOnlyScope,
    schema_sql: str,
    *,
    hits_cte_name: str | None = None,
    pure_skip_clause: str = "",
) -> tuple[list[str], str]:
    """Build factored CTEs and anti-join SELECT arm using candidate-driven deduplicated set PK lookups."""
    custom_has_office = _factored_mixed_custom_office_arm_sql(po_scope, schema_sql, "_po_spatial_mixed_pids")
    if po_scope.has_provider_c_set_index:
        membership_join = (
            'ON _mo.provider_system COLLATE "C" = \'npi\' COLLATE "C" AND _mo.provider_id COLLATE "C" = _mp.provider_id'
        )
    else:
        membership_join = (
            "ON _mo.provider_system = 'npi' "
            f"AND _mo.provider_id = (_mp.provider_id COLLATE {po_scope.membership_collation_sql})"
        )
    ctes = [
        _spatial_mixed_evidence_cte_sql(po_scope, hits_cte_name=hits_cte_name, pure_skip_clause=pure_skip_clause),
        "_po_spatial_mixed_pids AS MATERIALIZED (SELECT DISTINCT provider_id, npi FROM _po_spatial_mixed_ev)",
        "_po_spatial_used_sets AS MATERIALIZED ("
        'SELECT DISTINCT _mo.provider_id COLLATE "C" AS provider_id, _mo.network_set_id '
        "FROM _po_spatial_mixed_pids _mp "
        f"JOIN ONLY {schema_sql}.network_office_membership _mo {membership_join})",
        "_po_spatial_matched_sets AS MATERIALIZED ("
        "SELECT _ms.network_set_id, _ms.network_ids "
        "FROM (SELECT DISTINCT network_set_id FROM _po_spatial_used_sets) _us "
        f"JOIN ONLY {schema_sql}.network_set_dict _ms ON _ms.network_set_id = _us.network_set_id "
        "WHERE _ms.network_ids && CAST(:_po_mixed_network_ids AS integer[]))",
        "_po_spatial_has_office AS MATERIALIZED ("
        "SELECT DISTINCT _uo.provider_id, _mu.network_id "
        "FROM _po_spatial_used_sets _uo "
        "JOIN _po_spatial_matched_sets _ms ON _ms.network_set_id = _uo.network_set_id "
        "CROSS JOIN LATERAL unnest(_ms.network_ids) AS _mu(network_id) "
        f"WHERE _mu.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])){custom_has_office})",
    ]
    arm = (
        "SELECT DISTINCT _ev.npi "
        "FROM _po_spatial_mixed_ev _ev "
        "LEFT JOIN _po_spatial_has_office _ho "
        "ON _ho.provider_id = _ev.provider_id AND _ho.network_id = _ev.network_id "
        "WHERE _ho.provider_id IS NULL"
    )
    return ctes, arm


def _spatial_pure_arm_sql(po_scope: NetworkProviderOnlyScope, *, hits_cte_name: str | None) -> str:
    if hits_cte_name is not None:
        return (
            "SELECT DISTINCT _sn.npi "
            "FROM _po_spatial_npis _sn "
            f"JOIN {hits_cte_name} _h ON _h.npi = _sn.npi "
            "WHERE _h.network_id = ANY(CAST(:_po_pure_network_ids AS integer[]))"
        )
    return (
        "SELECT DISTINCT _sn.npi "
        "FROM _po_spatial_npis _sn "
        f"WHERE EXISTS (SELECT 1 FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:_po_pure_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        "AND _po.provider_id = _sn.provider_id)"
    )


def _spatial_flat_mixed_arm_sql(
    po_scope: NetworkProviderOnlyScope,
    *,
    hits_cte_name: str | None,
    pure_skip_clause: str,
) -> str:
    office_exists = _flat_mixed_office_exists_sql(
        po_scope,
        provider_id_expr="_sn.provider_id" if hits_cte_name is not None else "_po.provider_id",
        network_id_expr="_h.network_id" if hits_cte_name is not None else "_po.network_id",
    )
    if hits_cte_name is not None:
        return (
            "SELECT DISTINCT _sn.npi "
            "FROM _po_spatial_npis _sn "
            f"JOIN {hits_cte_name} _h ON _h.npi = _sn.npi "
            "WHERE _h.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[]))"
            f"{pure_skip_clause} AND NOT {office_exists}"
        )
    return (
        "SELECT DISTINCT _sn.npi "
        "FROM _po_spatial_npis _sn "
        f"JOIN {po_scope.evidence_relation_sql} _po "
        "ON _po.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        "AND _po.provider_id = _sn.provider_id "
        f"WHERE NOT {office_exists}{pure_skip_clause}"
    )


def spatial_eligible_po_npis_ctes_sql(
    po_scope: NetworkProviderOnlyScope,
    *,
    spatial_cte_name: str,
    npi_column: str = "npi_code",
    output_cte_name: str = "_po_eligible_spatial_npis",
    hits_cte_name: str | None = None,
) -> str:
    """Filter already-spatially-narrowed candidate NPIs by pure and mixed PO eligibility.

    Evaluates the mixed-network office anti-join strictly on NPIs surviving the spatial
    and address-quality filters that are not already authorized by a pure-PO network.
    """
    schema_sql = compact_identifier(po_scope.schema_name)
    ctes: list[str] = [
        f"_po_spatial_npis AS MATERIALIZED ("
        f"SELECT DISTINCT {npi_column} AS npi, "
        f"lpad({npi_column}::text, 10, '0') COLLATE \"C\" AS provider_id "
        f"FROM {spatial_cte_name} WHERE {npi_column} IS NOT NULL)"
    ]
    union_arms: list[str] = []
    pure_skip_clause = ""
    if po_scope.pure_po_network_ids:
        pure_arm = _spatial_pure_arm_sql(po_scope, hits_cte_name=hits_cte_name)
        if po_scope.mixed_network_ids:
            ctes.append(f"_po_spatial_pure_npis AS MATERIALIZED ({pure_arm})")
            union_arms.append("SELECT npi FROM _po_spatial_pure_npis")
            pure_skip_clause = " AND _sn.npi NOT IN (SELECT npi FROM _po_spatial_pure_npis)"
        else:
            union_arms.append(pure_arm)
    if po_scope.mixed_network_ids:
        if po_scope.is_factored_membership:
            mixed_ctes, mixed_arm = _spatial_mixed_factored_ctes(
                po_scope, schema_sql, hits_cte_name=hits_cte_name, pure_skip_clause=pure_skip_clause
            )
            ctes.extend(mixed_ctes)
            union_arms.append(mixed_arm)
        else:
            union_arms.append(
                _spatial_flat_mixed_arm_sql(po_scope, hits_cte_name=hits_cte_name, pure_skip_clause=pure_skip_clause)
            )
    body = " UNION ".join(union_arms) if union_arms else "SELECT NULL::bigint AS npi WHERE FALSE"
    ctes.append(f"{output_cte_name} AS MATERIALIZED ({body})")
    return ",\n".join(ctes)


def _po_eligibility_probe_sql(po_scope: NetworkProviderOnlyScope, npi_expr: str) -> str:
    """Return a point-NPI EXISTS eligibility predicate across pure and mixed selected PO networks."""
    pid_expr = f"lpad(({npi_expr})::text, 10, '0') COLLATE \"C\""
    po_probes: list[str] = []
    if po_scope.pure_po_network_ids:
        po_probes.append(pure_provider_only_npi_probe_sql(po_scope, npi_expr=npi_expr))
    if po_scope.mixed_network_ids:
        office_exists = _mixed_office_exists_sql(po_scope)
        po_probes.append(
            "EXISTS ("
            f"SELECT 1 FROM {po_scope.evidence_relation_sql} _po "
            "WHERE _po.network_id = ANY(CAST(:_po_mixed_network_ids AS integer[])) "
            "AND _po.provider_system = 'npi' "
            f"AND _po.provider_id = {pid_expr} "
            f"AND NOT {office_exists}"
            ")"
        )
    return " OR ".join(po_probes) if po_probes else "FALSE"


def combined_point_hydration_address_relation_sql(
    office_lookup_relation_sql: str,
    po_scope: NetworkProviderOnlyScope,
    *,
    has_inferred_npi: bool = True,
    npi_ref: str = "pn.npi",
    apply_po_service_area: bool = False,
) -> str:
    """Build a bounded point-NPI combined relation for lateral page hydration without nationwide scans."""
    public_base = public_base_address_relation_sql(po_scope)
    po_npi_expr = "COALESCE(_hyd_po.npi, _hyd_po.inferred_npi)" if has_inferred_npi else "_hyd_po.npi"
    off_npi_expr = "COALESCE(_hyd_off.npi, _hyd_off.inferred_npi)" if has_inferred_npi else "_hyd_off.npi"
    po_guard = _po_eligibility_probe_sql(po_scope, npi_ref)
    service_area_clause = (
        f" AND {service_area_state_sql('_hyd_po', has_state_code=False)}"
        if apply_po_service_area and po_scope.location_policy.service_area_states
        else ""
    )
    is_single_mixed_only = not po_scope.pure_po_network_ids and len(po_scope.office_network_ids) == 1
    dup_clause = ""
    if not is_single_mixed_only:
        dup_clause = (
            f" AND NOT EXISTS (SELECT 1 FROM {office_lookup_relation_sql} _hyd_dup "
            f"WHERE _hyd_dup.location_key = _hyd_po.location_key)"
        )
    return (
        f"(SELECT _hyd_off.* FROM {office_lookup_relation_sql} _hyd_off "
        f"WHERE {off_npi_expr} = {npi_ref} "
        "UNION ALL "
        f"SELECT _hyd_po.* FROM {public_base} _hyd_po "
        f"WHERE {po_npi_expr} = {npi_ref} AND ({po_guard}){service_area_clause}{dup_clause})"
    )


def combined_discovery_address_relation_sql(
    office_relation_sql: str,
    po_scope: NetworkProviderOnlyScope,
    *,
    has_inferred_npi: bool = True,
    office_lookup_relation_sql: str | None = None,
) -> str:
    """Build a discovery-only union of explicit office rows and provider-only public base rows.

    Explicit office rows always take precedence over public base rows with the same location_key.
    Uses point-NPI EXISTS eligibility probing so state/zip/limit list reads stay bounded without
    materializing nationwide mixed-network office sets.
    """
    public_base = public_base_address_relation_sql(po_scope)
    npi_expr = "COALESCE(_disc_po.npi, _disc_po.inferred_npi)" if has_inferred_npi else "_disc_po.npi"
    po_guard = _po_eligibility_probe_sql(po_scope, npi_expr)
    is_single_mixed_only = not po_scope.pure_po_network_ids and len(po_scope.office_network_ids) == 1
    dup_clause = ""
    if not is_single_mixed_only:
        probe_relation = office_lookup_relation_sql or office_relation_sql
        dup_clause = (
            f" AND NOT EXISTS (SELECT 1 FROM {probe_relation} _disc_dup "
            "WHERE _disc_dup.location_key = _disc_po.location_key)"
        )
    return (
        f"(SELECT * FROM {office_relation_sql} _disc_office "
        "UNION ALL "
        f"SELECT _disc_po.* FROM {public_base} _disc_po "
        f"WHERE ({po_guard}){dup_clause})"
    )


def _parse_npi_provider_ids(provider_ids: Sequence[Any]) -> set[int]:
    """Convert valid 10-digit string provider IDs into integer NPIs."""
    return {int(pid) for pid in provider_ids if isinstance(pid, str) and len(pid) == 10 and pid.isdigit()}


def _mixed_office_exists_sql(po_scope: NetworkProviderOnlyScope) -> str:
    """Return the factored or flat office-existence predicate for mixed-network probes."""
    if po_scope.is_factored_membership:
        return _factored_mixed_office_exists_sql(
            po_scope, provider_id_expr="_po.provider_id", network_id_expr="_po.network_id"
        )
    return _flat_mixed_office_exists_sql(po_scope, provider_id_expr="_po.provider_id", network_id_expr="_po.network_id")


async def _query_point_pure_po_npis(
    session: Any, po_scope: NetworkProviderOnlyScope, provider_ids: list[str]
) -> set[int]:
    """Query pure provider-only network evidence for a bounded set of 10-digit NPIs."""
    pure_stmt = text(
        f"SELECT DISTINCT _po.provider_id FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:pure_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        'AND _po.provider_id = ANY(CAST(:pids AS text[]) COLLATE "C")'
    )
    pure_rows = (
        (await session.execute(pure_stmt, {"pure_ids": list(po_scope.pure_po_network_ids), "pids": provider_ids}))
        .scalars()
        .all()
    )
    return _parse_npi_provider_ids(pure_rows)


async def _query_point_mixed_po_npis(
    session: Any, po_scope: NetworkProviderOnlyScope, remaining_pids: list[str]
) -> set[int]:
    """Query mixed-network provider-only evidence excluding NPIs with explicit offices."""
    mixed_stmt = text(
        f"SELECT DISTINCT _po.provider_id FROM {po_scope.evidence_relation_sql} _po "
        "WHERE _po.network_id = ANY(CAST(:mixed_ids AS integer[])) "
        "AND _po.provider_system = 'npi' "
        'AND _po.provider_id = ANY(CAST(:pids AS text[]) COLLATE "C") '
        f"AND NOT {_mixed_office_exists_sql(po_scope)}"
    )
    mixed_rows = (
        (await session.execute(mixed_stmt, {"mixed_ids": list(po_scope.mixed_network_ids), "pids": remaining_pids}))
        .scalars()
        .all()
    )
    return _parse_npi_provider_ids(mixed_rows)


async def resolve_point_provider_only_npis(
    session: Any,
    po_scope: NetworkProviderOnlyScope,
    npis: Sequence[int],
) -> frozenset[int]:
    """Return the subset of ``npis`` verified as true provider-only members in O(log N) per NPI."""
    valid_npis = sorted({int(npi) for npi in npis if isinstance(npi, int) and 0 <= npi <= 9_999_999_999})
    if not valid_npis or not po_scope.has_provider_only:
        return frozenset()

    session_info = getattr(session, "info", None)
    cache_by_npi: dict[int, bool] | None = None
    if isinstance(session_info, dict):
        buckets_by_scope = session_info.setdefault(_POINT_CACHE_KEY, {})
        cache_by_npi = buckets_by_scope.setdefault(po_scope, {})

    uncached_npis = [npi for npi in valid_npis if cache_by_npi is None or npi not in cache_by_npi]
    if uncached_npis:
        matched_npis: set[int] = set()
        if po_scope.pure_po_network_ids:
            matched_npis.update(
                await _query_point_pure_po_npis(session, po_scope, [f"{npi:010d}" for npi in uncached_npis])
            )
        remaining_pids = [f"{npi:010d}" for npi in uncached_npis if npi not in matched_npis]
        if po_scope.mixed_network_ids and remaining_pids:
            matched_npis.update(await _query_point_mixed_po_npis(session, po_scope, remaining_pids))
        if cache_by_npi is None:
            return frozenset(matched_npis)
        for npi in uncached_npis:
            cache_by_npi[npi] = npi in matched_npis

    assert cache_by_npi is not None
    return frozenset(npi for npi in valid_npis if cache_by_npi.get(npi) is True)


def _active_networks_cte_sql(networks_sql: str | None) -> str:
    """Materialize active non-archived non-excluded selected PO networks once per page."""
    if networks_sql is not None:
        return (
            "_po_active_networks AS MATERIALIZED ("
            "SELECT _pn.network_id "
            "FROM unnest(CAST(:verify_candidates AS integer[])) AS _cand(network_id) "
            f"JOIN LATERAL (SELECT network_id, archived, approved_revision FROM {networks_sql} _sel "
            "WHERE _sel.network_id = _cand.network_id OFFSET 0) _pn ON TRUE "
            "WHERE _pn.approved_revision = :verify_revision "
            "AND NOT _pn.archived "
            "AND NOT (_pn.network_id = ANY(CAST(:verify_excluded AS integer[])))"
            ")"
        )
    from db.registry_schema import registry_schema

    control_sql = _identifier(registry_schema())
    return (
        "_po_active_networks AS MATERIALIZED ("
        "SELECT _cand.network_id "
        "FROM unnest(CAST(:verify_candidates AS integer[])) AS _cand(network_id) "
        f"JOIN ONLY {control_sql}.registry_approved_record _pn "
        "ON _pn.approved_revision = :verify_revision "
        "AND _pn.record_kind = 'network' "
        "AND _pn.record_key = _cand.network_id::text "
        "WHERE _pn.record_json->'archived' = 'false'::jsonb "
        "AND jsonb_typeof(_pn.record_json->'network_id') = 'number' "
        "AND _pn.record_json->>'network_id' = _cand.network_id::text "
        "AND NOT (_cand.network_id = ANY(CAST(:verify_excluded AS integer[])))"
        ")"
    )


async def _query_verified_po_npis(
    session: Any,
    po_scope: NetworkProviderOnlyScope,
    active_cte: str,
    common_params_by_name: Mapping[str, Any],
    *,
    candidate_ids: tuple[int, ...],
    provider_ids: list[str],
    extra_where_sql: str = "",
) -> set[int]:
    """Execute one fail-closed active-network provider-only verification query."""
    stmt = text(
        f"WITH {active_cte} "
        "SELECT DISTINCT _po.provider_id "
        f"FROM {po_scope.evidence_relation_sql} _po "
        "JOIN _po_active_networks _an ON _an.network_id = _po.network_id "
        "WHERE _po.provider_system = 'npi' "
        'AND _po.provider_id = ANY(CAST(:pids AS text[]) COLLATE "C")'
        f"{extra_where_sql}"
    )
    matched_pids = (
        (
            await session.execute(
                stmt,
                {**common_params_by_name, "verify_candidates": list(candidate_ids), "pids": provider_ids},
            )
        )
        .scalars()
        .all()
    )
    return _parse_npi_provider_ids(matched_pids)


async def _collect_verified_po_npis(
    session: Any,
    po_scope: NetworkProviderOnlyScope,
    active_cte: str,
    common_params_by_name: Mapping[str, Any],
    unique_npis: list[int],
) -> set[int]:
    """Return the subset of unique_npis verified as active provider-only members."""
    verified_npis: set[int] = set()
    if po_scope.pure_po_network_ids:
        verified_npis.update(
            await _query_verified_po_npis(
                session,
                po_scope,
                active_cte,
                common_params_by_name,
                candidate_ids=po_scope.pure_po_network_ids,
                provider_ids=[f"{npi:010d}" for npi in unique_npis],
            )
        )
    remaining_pids = [f"{npi:010d}" for npi in unique_npis if npi not in verified_npis]
    if po_scope.mixed_network_ids and remaining_pids:
        verified_npis.update(
            await _query_verified_po_npis(
                session,
                po_scope,
                active_cte,
                common_params_by_name,
                candidate_ids=po_scope.mixed_network_ids,
                provider_ids=remaining_pids,
                extra_where_sql=f" AND NOT {_mixed_office_exists_sql(po_scope)}",
            )
        )
    return verified_npis


def _verified_office_custom_arm_sql(po_scope: NetworkProviderOnlyScope, schema_sql: str, *, is_factored: bool) -> str:
    """Build optional custom-office UNION arm for active explicit-office NPI verification."""
    custom_rel = po_scope.custom_relation_sql
    if custom_rel is None:
        return ""
    mc_npi = po_scope.effective_npi_expr("_mc")
    membership_join = (
        f"JOIN ONLY {schema_sql}.network_office_membership _mco "
        "ON _mco.provider_system = _mb.provider_system AND _mco.provider_id = _mb.provider_id "
        "AND _mco.location_id = _mb.location_id "
        "JOIN _po_office_sets _cms ON _cms.network_set_id = _mco.network_set_id "
        if is_factored
        else (
            f"JOIN ONLY {schema_sql}.network_membership _mco "
            "ON _mco.provider_system = _mb.provider_system AND _mco.provider_id = _mb.provider_id "
            "AND _mco.location_id = _mb.location_id "
            "JOIN _po_active_networks _an ON _an.network_id = _mco.network_id "
        )
    )
    return (
        " UNION "
        f"SELECT DISTINCT lpad(({mc_npi})::text, 10, '0') COLLATE \"C\" AS provider_id "
        f"FROM {custom_rel} _mc "
        f"JOIN ONLY {schema_sql}.provider_location_binding _mb "
        "ON _mb.location_key = _mc.location_key AND _mb.entity_type = _mc.entity_type "
        "AND _mb.entity_id = _mc.entity_id "
        f"{membership_join}"
        f"WHERE {mc_npi} = ANY(CAST(:npis AS bigint[])) "
        "AND _mc.type IN ('primary','secondary','practice','site')"
    )


async def _query_verified_office_npis(
    session: Any,
    po_scope: NetworkProviderOnlyScope,
    active_cte: str,
    common_params_by_name: Mapping[str, Any],
    remaining_npis: list[int],
) -> set[int]:
    """Verify NPIs holding at least one active explicit-office membership in office_network_ids."""
    schema_sql = compact_identifier(po_scope.schema_name)
    custom_arm = _verified_office_custom_arm_sql(po_scope, schema_sql, is_factored=po_scope.is_factored_membership)
    if po_scope.is_factored_membership:
        coll = po_scope.membership_collation_sql
        stmt = text(
            f"WITH {active_cte}, _po_office_sets AS MATERIALIZED ("
            f"SELECT _ms.network_set_id FROM ONLY {schema_sql}.network_set_dict _ms "
            "WHERE _ms.network_ids && ARRAY(SELECT network_id FROM _po_active_networks)) "
            'SELECT DISTINCT _mo.provider_id COLLATE "C" AS provider_id '
            f"FROM ONLY {schema_sql}.network_office_membership _mo "
            "JOIN _po_office_sets _ms ON _ms.network_set_id = _mo.network_set_id "
            "WHERE _mo.provider_system = 'npi' "
            f"AND _mo.provider_id = ANY(CAST(:pids AS text[]) COLLATE {coll}){custom_arm}"
        )
    else:
        stmt = text(
            f"WITH {active_cte} "
            'SELECT DISTINCT _nm.provider_id COLLATE "C" AS provider_id '
            f"FROM ONLY {schema_sql}.network_membership _nm "
            "JOIN _po_active_networks _an ON _an.network_id = _nm.network_id "
            'WHERE _nm.provider_system COLLATE "C" = \'npi\' COLLATE "C" '
            f'AND _nm.provider_id COLLATE "C" = ANY(CAST(:pids AS text[]) COLLATE "C"){custom_arm}'
        )
    params_by_name = {
        **common_params_by_name,
        "verify_candidates": list(po_scope.office_network_ids),
        "pids": [f"{npi:010d}" for npi in remaining_npis],
        "npis": remaining_npis,
    }
    matched_pids = (await session.execute(stmt, params_by_name)).scalars().all()
    return _parse_npi_provider_ids(matched_pids)


async def has_verified_provider_only_npis(
    session: Any,
    scope: Any,
    npis: Sequence[int],
) -> bool:
    """Fail-closed verifier proving every NPI is a true active PO member in the selected scope."""
    po_scope = getattr(scope, "provider_only", None)
    if po_scope is None or not po_scope.has_provider_only or not npis:
        return False

    from process.registry_effective_network_catalog import current_catalog_networks_sql

    unique_npis = sorted({int(npi) for npi in npis})
    active_cte = _active_networks_cte_sql(current_catalog_networks_sql())
    common_params_by_name: dict[str, Any] = {
        "verify_revision": scope.manifest.approved_custom_revision,
        "verify_excluded": list(scope.excluded_network_ids or ()),
    }
    verified_npis = await _collect_verified_po_npis(session, po_scope, active_cte, common_params_by_name, unique_npis)
    return len(verified_npis) == len(unique_npis)


async def has_verified_zero_address_members(
    session: Any,
    scope: Any,
    npis: Sequence[int],
) -> bool:
    """Verify zero-address rows are either active PO members or active office members whose offices were paged/filtered."""
    po_scope = getattr(scope, "provider_only", None)
    if po_scope is None or not po_scope.has_provider_only or not npis:
        return False
    if not po_scope.office_network_ids:
        return await has_verified_provider_only_npis(session, scope, npis)

    from process.registry_effective_network_catalog import current_catalog_networks_sql

    unique_npis = sorted({int(npi) for npi in npis})
    active_cte = _active_networks_cte_sql(current_catalog_networks_sql())
    common_params_by_name: dict[str, Any] = {
        "verify_revision": scope.manifest.approved_custom_revision,
        "verify_excluded": list(scope.excluded_network_ids or ()),
    }
    verified_npis = await _collect_verified_po_npis(session, po_scope, active_cte, common_params_by_name, unique_npis)
    remaining_npis = [npi for npi in unique_npis if npi not in verified_npis]
    if remaining_npis:
        verified_npis.update(
            await _query_verified_office_npis(session, po_scope, active_cte, common_params_by_name, remaining_npis)
        )
    return len(verified_npis) == len(unique_npis)


def _normalize_office_tuples(
    unmatched_offices: Sequence[tuple[int, str] | tuple[int, str, str | None]],
) -> list[tuple[int, str, str | None]]:
    """Normalize and deterministically sort unmatched office tuples for fail-closed verification."""
    normalized_offices: set[tuple[int, str, str | None]] = set()
    for entry in unmatched_offices:
        if len(entry) == 3:
            npi_val, addr_val, loc_val = entry
            loc_clean = str(loc_val).strip() if loc_val not in (None, "") else None
            normalized_offices.add((int(npi_val), str(addr_val).lower(), loc_clean))
        else:
            npi_val, addr_val = entry
            normalized_offices.add((int(npi_val), str(addr_val).lower(), None))
    return sorted(normalized_offices, key=lambda office: (office[0], office[1], office[2] or ""))


async def has_verified_provider_only_offices(
    session: Any,
    scope: Any,
    unmatched_offices: Sequence[tuple[int, str] | tuple[int, str, str | None]],
) -> bool:
    """Fail-closed verifier proving unmatched offices are valid PO public base offices.

    Every ``(npi, address_key[, location_key])`` must satisfy BOTH:
      1. ``npi`` is a true provider-only member of at least one active, non-archived,
         non-excluded selected network in ``scope.network_ids``; AND
      2. ``(npi, address_key)`` (and exact ``location_key`` when provided) exists in
         ``po_scope.base_relation_sql`` with ``row_origin IN ('base', 'ptg_overlay')``
         and is not shadowed by a custom row.
    """
    po_scope = getattr(scope, "provider_only", None)
    if po_scope is None or not po_scope.has_provider_only or not unmatched_offices:
        return False

    unique_offices = _normalize_office_tuples(unmatched_offices)
    unique_npis = sorted({npi for npi, _, _ in unique_offices})
    if not await has_verified_provider_only_npis(session, scope, unique_npis):
        return False

    shadow_guard = custom_shadow_exclusion_sql(po_scope, "_pub")
    address_cols = getattr(scope.manifest, "address_columns", None)
    pub_npi_expr = (
        "_pub.npi"
        if (not po_scope.has_inferred_npi or (address_cols is not None and "inferred_npi" not in address_cols))
        else "COALESCE(_pub.npi, _pub.inferred_npi)"
    )
    office_stmt = text(
        "SELECT COUNT(*) FROM ("
        "SELECT req.npi, req.address_key, req.location_key "
        "FROM unnest("
        "CAST(:verify_npis AS bigint[]), "
        "CAST(:verify_keys AS uuid[]), "
        "CAST(:verify_location_keys AS text[])"
        ") AS req(npi, address_key, location_key) "
        "WHERE EXISTS ("
        f"SELECT 1 FROM {po_scope.base_relation_sql} _pub "
        f"WHERE {pub_npi_expr} = req.npi "
        "AND _pub.address_key = req.address_key "
        "AND (req.location_key IS NULL OR _pub.location_key = req.location_key) "
        f"AND _pub.row_origin IN {_PUBLIC_ROW_ORIGINS_SQL}"
        f"{shadow_guard}"
        ")"
        ") AS _verified_offices"
    )
    verified_office_count = (
        await session.execute(
            office_stmt,
            {
                "verify_npis": [npi for npi, _, _ in unique_offices],
                "verify_keys": [key for _, key, _ in unique_offices],
                "verify_location_keys": [loc for _, _, loc in unique_offices],
            },
        )
    ).scalar()
    return int(verified_office_count or 0) == len(unique_offices)


def scoped_public_base_statement(
    statement: Any,
    po_scope: NetworkProviderOnlyScope,
    *,
    include_payer_logits: bool = False,
) -> Any:
    """Replace EntityAddressUnified in a SQLAlchemy SELECT with the pinned public base relation."""
    from sqlalchemy import column
    from sqlalchemy.dialects.postgresql import JSONB
    from sqlalchemy.sql import visitors

    from db.models import EntityAddressUnified

    original = EntityAddressUnified.__table__
    seen_keys: list[str] = []
    seen_set: set[str] = set()
    for element in visitors.iterate(statement):
        element_key = getattr(element, "key", None)
        if getattr(element, "table", None) is original and isinstance(element_key, str) and element_key in original.c:
            if element_key not in seen_set:
                seen_set.add(element_key)
                seen_keys.append(element_key)
    requested = tuple(seen_keys) if seen_keys else tuple(col.name for col in original.columns)
    relation_sql = public_base_address_relation_sql(
        po_scope,
        columns=requested,
        include_payer_logits=include_payer_logits,
    )
    sa_columns = [column(original.c[key].name, original.c[key].type) for key in requested]
    if include_payer_logits and "payer_positive_logits" not in requested:
        sa_columns.append(column("payer_positive_logits", JSONB))
    public_relation = text(relation_sql[1:-1]).columns(*sa_columns).subquery("entity_address_unified")

    def _replace_address(element: Any) -> Any:
        if element._deannotate() is original:
            return public_relation
        if getattr(element, "table", None) is original:
            return public_relation.c[element.key]
        return None

    traverse_fn: Any = visitors.replacement_traverse
    rewritten = traverse_fn(statement, {}, _replace_address)
    if include_payer_logits and "payer_positive_logits" not in requested:
        rewritten = rewritten.add_columns(public_relation.c.payer_positive_logits)
    return rewritten


def merge_address_rows_by_location(
    office_rows: Sequence[Mapping[str, Any]],
    public_rows: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Merge explicit-office rows with public fallback rows; explicit offices win on duplicates.

    Explicit office rows suppress overlapping public rows on ``location_key`` or ``address_key``,
    while distinct public variants sharing an ``address_key`` are preserved so downstream
    ranking and score-owner merging stay deterministic.
    """
    merged_rows: list[dict[str, Any]] = []
    office_location_keys: set[str] = set()
    office_address_keys: set[str] = set()
    for office_entry in office_rows:
        copied_by_field = dict(office_entry)
        loc_key = str(copied_by_field.get("location_key") or "").strip().lower()
        addr_key = str(copied_by_field.get("address_key") or "").strip().lower()
        if loc_key:
            office_location_keys.add(loc_key)
        if addr_key:
            office_address_keys.add(addr_key)
        merged_rows.append(copied_by_field)

    seen_public_location_keys: set[str] = set()
    for public_entry in public_rows:
        copied_by_field = dict(public_entry)
        loc_key = str(copied_by_field.get("location_key") or "").strip().lower()
        addr_key = str(copied_by_field.get("address_key") or "").strip().lower()
        if loc_key and (loc_key in office_location_keys or loc_key in seen_public_location_keys):
            continue
        if addr_key and addr_key in office_address_keys:
            continue
        if loc_key:
            seen_public_location_keys.add(loc_key)
        merged_rows.append(copied_by_field)
    return merged_rows
