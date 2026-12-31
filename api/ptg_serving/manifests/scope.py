# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Manifest identifier encoding, reported code filters, and shared V3 scope SQL."""

from __future__ import annotations

import hashlib
from collections.abc import (
    Callable,
    Iterable,
    Mapping,
)
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from api.code_systems import (
    canonical_catalog_code,
    catalog_code_lookup_values,
    catalog_code_system_lookup_values,
)
from api.ptg2_code_filters import (
    INTERNAL_PROCEDURE_CODE_SYSTEM,
    _normalize_code,
    _normalize_code_system,
)
from api.ptg2_serving_utils import _row_mapping
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.contact import _coerce_str_list_payload
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import PTG2_SCHEMA
from api.ptg_serving.compat import serving_override
from process.ptg_parts.ptg2_code_dict import resolve_shared_v3_code_relation
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_NPI_PREFIX_TABLE


def _ptg2_manifest_id_bytes(value: Any) -> bytes:
    manifest_id = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)(value)
    if len(manifest_id) != 32:
        return b""
    try:
        return bytes.fromhex(manifest_id)
    except ValueError:
        return b""


def _deduplicate_ptg2_manifest_ids(values: list[Any] | tuple[Any, ...]) -> tuple[str, ...]:
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    return tuple(dict.fromkeys(hex_value for value in values if (hex_value := manifest_id_fn(value))))


def _ptg2_reported_code_lookup_values(code_system: Any, code: Any) -> tuple[str, ...]:
    if code_system:
        return serving_override("catalog_code_lookup_values", catalog_code_lookup_values)(code_system, code)
    value = str(code or "").strip()
    return (value,) if value else ()


def _append_reported_code_value_filter(
    filters: list[str],
    params: dict[str, Any],
    *,
    column: str,
    param_name: str,
    values: tuple[str, ...],
) -> None:
    if not values:
        return
    params[param_name] = values[0]
    if len(values) == 1:
        filters.append(f"{column} = :{param_name}")
        return
    placeholders = [f":{param_name}"]
    for idx, value in enumerate(values[1:], start=1):
        key = f"{param_name}_{idx}"
        params[key] = value
        placeholders.append(f":{key}")
    filters.append(f"{column} IN ({', '.join(placeholders)})")


def _append_reported_code_system_filter(
    filters: list[str],
    params: dict[str, Any],
    *,
    column: str,
    code_system: Any,
) -> None:
    if not code_system:
        filters.append(f"{column} IS NULL")
        return
    _append_reported_code_value_filter(
        filters,
        params,
        column=column,
        param_name="reported_code_system",
        values=serving_override("catalog_code_system_lookup_values", catalog_code_system_lookup_values)(code_system),
    )


def _canonical_code_metadata_row(
    row: Any,
    *,
    normalize_code_system_fn: Callable[[Any], str | None] | None = None,
) -> dict[str, Any]:
    """Normalize persisted code-system aliases before response shaping."""

    code_metadata = _row_mapping(row)
    normalizer = (
        normalize_code_system_fn
        if normalize_code_system_fn is not None
        else serving_override("_normalize_code_system", _normalize_code_system)
    )
    code_metadata["reported_code_system"] = normalizer(code_metadata.get("reported_code_system"))
    return code_metadata


def _external_catalog_lookup_pairs(code_context: Mapping[str, Any] | None) -> set[tuple[str, str]]:
    """Expand resolved external codes into compatible persisted lookup pairs."""

    normalize_code_system_fn = serving_override("_normalize_code_system", _normalize_code_system)
    system_lookup_fn = serving_override("catalog_code_system_lookup_values", catalog_code_system_lookup_values)
    code_lookup_fn = serving_override("catalog_code_lookup_values", catalog_code_lookup_values)
    external_pairs: set[tuple[str, str]] = set()
    for resolved_code in (code_context or {}).get("resolved_codes") or []:
        resolved_system = normalize_code_system_fn(resolved_code.get("code_system"))
        if not resolved_system or resolved_system == INTERNAL_PROCEDURE_CODE_SYSTEM:
            continue
        lookup_systems = system_lookup_fn(resolved_system)
        lookup_values = code_lookup_fn(resolved_system, resolved_code.get("code"))
        external_pairs.update(
            (lookup_system, lookup_value)
            for lookup_system in lookup_systems
            for lookup_value in lookup_values
            if lookup_value
        )
    return external_pairs


def _append_manifest_reported_code_filter(
    filters: list[str],
    params: dict[str, Any],
    *,
    code: Any,
    code_system: Any,
    code_context: dict[str, Any] | None = None,
) -> None:
    normalize_code_system_fn = serving_override("_normalize_code_system", _normalize_code_system)
    requested_system = normalize_code_system_fn(code_system)
    requested_code = (
        serving_override("canonical_catalog_code", canonical_catalog_code)(requested_system, code)
        if requested_system
        else _normalize_code(code)
    )
    if not requested_code:
        return
    external_pairs = serving_override("_external_catalog_lookup_pairs", _external_catalog_lookup_pairs)(code_context)
    if not external_pairs and requested_system and requested_system != INTERNAL_PROCEDURE_CODE_SYSTEM:
        system_lookup_fn = serving_override("catalog_code_system_lookup_values", catalog_code_system_lookup_values)
        code_lookup_fn = serving_override("catalog_code_lookup_values", catalog_code_lookup_values)
        external_pairs.update(
            (reported_system, reported_value)
            for reported_system in system_lookup_fn(requested_system)
            for reported_value in code_lookup_fn(requested_system, code)
        )
    if not external_pairs and not requested_system:
        params["reported_code"] = requested_code
        filters.append("reported_code = :reported_code")
        return
    if not external_pairs:
        filters.append("FALSE")
        return
    clauses: list[str] = []
    ordered_pairs = sorted(
        external_pairs,
        key=lambda pair: (
            normalize_code_system_fn(pair[0]) != pair[0],
            pair,
        ),
    )
    for idx, (reported_system, reported_value) in enumerate(ordered_pairs):
        system_key = f"reported_code_system_{idx}"
        code_key = f"reported_code_{idx}"
        params[system_key] = reported_system
        params[code_key] = reported_value
        clauses.append(f"(reported_code_system = :{system_key} AND reported_code = :{code_key})")
    filters.append("(" + " OR ".join(clauses) + ")")


def _require_strict_shared_v3(serving_tables: PTG2ServingTables) -> None:
    if not serving_tables.uses_shared_blocks:
        raise PTG2ManifestArtifactError(
            "only postgres_binary_v3 with the strict shared-block contract is supported; reimport the snapshot"
        )


def _required_shared_snapshot_key(serving_tables: PTG2ServingTables) -> int:
    if not serving_tables.uses_shared_blocks or serving_tables.shared_snapshot_key is None:
        raise PTG2ManifestArtifactError(
            "PTG2 postgres_binary_v3 snapshot is missing the strict shared-block contract; reimport the snapshot"
        )
    return int(serving_tables.shared_snapshot_key)


def _required_source_count(serving_tables: PTG2ServingTables) -> int:
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if serving_tables.source_count is None:
        raise PTG2ManifestArtifactError(
            "PTG2 postgres_binary_v3 snapshot is missing source_count; reimport the snapshot"
        )
    return int(serving_tables.source_count)


def _required_logical_snapshot_id(serving_tables: PTG2ServingTables) -> str:
    snapshot_id = str(serving_tables.snapshot_id or "").strip()
    if not snapshot_id:
        raise PTG2ManifestArtifactError(
            "PTG2 postgres_binary_v3 snapshot is missing its logical snapshot id; reimport the snapshot"
        )
    return snapshot_id


def _payload_schema(serving_tables: PTG2ServingTables, *, default_schema: str | None = None) -> str:
    """Use the authenticated physical family, leaving reference schemas unchanged."""

    binding = getattr(serving_tables, "physical_binding", None)
    if binding is not None:
        return binding.schema_name
    return serving_override("PTG2_SCHEMA", PTG2_SCHEMA) if default_schema is None else default_schema


def _shared_v3_code_table(serving_tables: PTG2ServingTables | None = None) -> str:
    return resolve_shared_v3_code_relation(
        serving_tables,
        default_schema=serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
    )


def _shared_v3_snapshot_scope_table() -> str:
    return f"{serving_override('PTG2_SCHEMA', PTG2_SCHEMA)}.ptg2_v3_snapshot_scope"


def _shared_plan_scope_table() -> str:
    return f"{serving_override('PTG2_SCHEMA', PTG2_SCHEMA)}.ptg2_v3_snapshot_plan_scope"


def _normalized_plan_market_type(value: Any) -> str:
    return str(value or "").strip().lower()


def _shared_v3_code_scope_sql(
    serving_tables: PTG2ServingTables,
    *,
    requested_plan: str = "",
    plan_market_type: str = "",
    code_alias: str = "code_metadata",
    scope_alias: str = "logical_scope",
) -> tuple[str, list[str], dict[str, Any], str]:
    """Join physical code metadata to this snapshot's logical plan mappings."""

    query_params_by_name: dict[str, Any] = {
        "logical_snapshot_id": _required_logical_snapshot_id(serving_tables),
    }
    plan_filters: list[str] = []
    normalized_plan = str(requested_plan or "").strip()
    normalized_market_type = _normalized_plan_market_type(plan_market_type)
    scope_relation, plan_relation = _shared_v3_snapshot_scope_table(), _shared_plan_scope_table()
    if normalized_plan:
        plan_filters.append("plan_scope.plan_id = :plan_id")
        query_params_by_name["plan_id"] = normalized_plan
    if normalized_market_type:
        plan_filters.append("plan_scope.plan_market_type = :plan_market_type")
        query_params_by_name["plan_market_type"] = normalized_market_type
    plan_filter_sql = " AND " + " AND ".join(plan_filters) if plan_filters else ""
    join_sql = f"""
        JOIN {scope_relation} physical_scope
          ON physical_scope.snapshot_id = :logical_snapshot_id
         AND physical_scope.coverage_scope_id = {code_alias}.coverage_scope_id
        JOIN LATERAL (
            SELECT plan_scope.plan_id, plan_scope.plan_market_type
              FROM {plan_relation} plan_scope
             WHERE plan_scope.snapshot_id = :logical_snapshot_id
               {plan_filter_sql}
             ORDER BY plan_scope.plan_id, plan_scope.plan_market_type
             LIMIT 1
        ) {scope_alias} ON TRUE
    """
    filters: list[str] = []
    order_sql = f"{scope_alias}.plan_id, {scope_alias}.plan_market_type"
    return join_sql, filters, query_params_by_name, order_sql


def _shared_v3_provider_set_table(serving_tables: PTG2ServingTables | None = None) -> str:
    binding = getattr(serving_tables, "physical_binding", None)
    return (
        binding.relation("ptg2_v3_provider_set")
        if binding
        else f"{serving_override('PTG2_SCHEMA', PTG2_SCHEMA)}.ptg2_v3_provider_set"
    )


def _shared_v3_provider_group_table(serving_tables: PTG2ServingTables | None = None) -> str:
    binding = getattr(serving_tables, "physical_binding", None)
    return (
        binding.relation("ptg2_v3_provider_group")
        if binding
        else f"{serving_override('PTG2_SCHEMA', PTG2_SCHEMA)}.ptg2_v3_provider_group"
    )


def _shared_v3_price_attr_table(serving_tables: PTG2ServingTables | None = None) -> str:
    binding = getattr(serving_tables, "physical_binding", None)
    return (
        binding.relation("ptg2_v3_price_attr")
        if binding
        else f"{serving_override('PTG2_SCHEMA', PTG2_SCHEMA)}.ptg2_v3_price_attr"
    )


def _append_shared_snapshot_filter(
    serving_tables: PTG2ServingTables,
    filters: list[str],
    params: dict[str, Any],
    *,
    column: str = "snapshot_key",
) -> None:
    filters.append(f"{column} = :shared_snapshot_key")
    params["shared_snapshot_key"] = serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
        serving_tables
    )


def _ptg2_manifest_serving_content_hash(
    code_key: Any,
    provider_set_key: Any,
    price_set_global_id: Any,
) -> str:
    price_set_id = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)(price_set_global_id)
    return hashlib.md5(f"{int(code_key)}:{int(provider_set_key)}:{price_set_id}".encode()).hexdigest()


async def _provider_set_ids_for_keys(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_keys: Iterable[int],
) -> dict[int, str]:
    keys = sorted({int(provider_key) for provider_key in provider_set_keys if provider_key is not None})
    if not keys:
        return {}
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    query_parameters_by_name = {
        "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        "provider_set_keys": keys,
    }
    provider_set_rows = await session.execute(
        text(
            f"""
            SELECT provider_set_key, provider_set_global_id_128
            FROM {serving_override("_shared_v3_provider_set_table", _shared_v3_provider_set_table)(serving_tables)}
            WHERE snapshot_key = :shared_snapshot_key
              AND provider_set_key = ANY(CAST(:provider_set_keys AS integer[]))
            """
        ),
        query_parameters_by_name,
    )
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    return {
        int(provider_set_key): manifest_id
        for provider_by_field in (_row_mapping(provider_row) for provider_row in provider_set_rows)
        if (provider_set_key := provider_by_field.get("provider_set_key")) is not None
        and (manifest_id := manifest_id_fn(provider_by_field.get("provider_set_global_id_128")))
    }


async def _hydrate_provider_set_network_names(
    session,
    serving_tables: PTG2ServingTables,
    provider_rows: Iterable[dict[str, Any]],
) -> None:
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_entries = list(provider_rows)
    provider_set_ids = sorted(
        {
            provider_set_id
            for provider_entry in provider_entries
            if (provider_set_id := manifest_id_fn(provider_entry.get("provider_set_global_id_128")))
        }
    )
    if not provider_set_ids:
        return
    network_metadata_query = await session.execute(
        text(
            f"""
            SELECT encode(provider_set_global_id_128, 'hex') AS provider_set_id,
                   network_names
              FROM {serving_override("_shared_v3_provider_set_table", _shared_v3_provider_set_table)(serving_tables)}
             WHERE snapshot_key = :shared_snapshot_key
               AND provider_set_global_id_128 = ANY(CAST(:provider_set_ids AS bytea[]))
            """
        ),
        {
            "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
                serving_tables
            ),
            "provider_set_ids": [bytes.fromhex(provider_set_id) for provider_set_id in provider_set_ids],
        },
    )
    network_names_by_id = {
        str(network_metadata.get("provider_set_id") or ""): _coerce_str_list_payload(
            network_metadata.get("network_names")
        )
        for network_metadata in (
            _row_mapping(network_metadata_record) for network_metadata_record in network_metadata_query
        )
    }
    if set(network_names_by_id) != set(provider_set_ids):
        raise PTG2ManifestArtifactError("PTG2 v3 provider-set network metadata is incomplete")
    for provider_entry in provider_entries:
        provider_set_id = manifest_id_fn(provider_entry.get("provider_set_global_id_128"))
        if provider_set_id:
            provider_entry["network_names"] = network_names_by_id[provider_set_id]


@dataclass(frozen=True)
class _ProviderSetGraphMetadata:
    """Authenticated dictionary and sparse hot-prefix metadata for one set."""

    provider_set_key: int
    provider_count: int
    prefix_member_count: int | None = None
    prefix_member_digest: bytes | None = None


def _v4_prefix_query_fragments(
    serving_tables: PTG2ServingTables,
) -> tuple[str, str]:
    if not serving_tables.uses_v4_graph:
        return "", ""
    return (
        """
                   , prefix.member_count AS prefix_member_count
                   , prefix.member_digest AS prefix_member_digest
        """,
        f"""
              LEFT JOIN {serving_override("_payload_schema", _payload_schema)(serving_tables)}.{PTG2_V4_NPI_PREFIX_TABLE} AS prefix
                ON prefix.snapshot_key = provider_set.snapshot_key
               AND prefix.provider_set_key = provider_set.provider_set_key
        """,
    )


def _provider_set_metadata_from_fields(
    record_fields: Mapping[str, Any],
    *,
    manifest_id_fn: Callable[[Any], str] | None = None,
) -> tuple[str, _ProviderSetGraphMetadata] | None:
    resolver = (
        manifest_id_fn if manifest_id_fn is not None else serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    )
    provider_set_id = resolver(record_fields.get("provider_set_global_id_128"))
    if provider_set_id is None or record_fields.get("provider_set_key") is None:
        return None
    provider_count = int(record_fields.get("provider_count") or 0)
    if provider_count < 0:
        raise PTG2ManifestArtifactError("PTG2 provider-set dictionary has a negative provider count")
    raw_prefix_count = record_fields.get("prefix_member_count")
    raw_prefix_digest = record_fields.get("prefix_member_digest")
    if (raw_prefix_count is None) != (raw_prefix_digest is None):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix metadata is incomplete")
    prefix_member_count = None if raw_prefix_count is None else int(raw_prefix_count)
    prefix_member_digest = None if raw_prefix_digest is None else bytes(raw_prefix_digest)
    if prefix_member_count is not None and (
        prefix_member_count < 0 or prefix_member_digest is None or len(prefix_member_digest) != 32
    ):
        raise PTG2ManifestArtifactError("PTG2 V4 sparse NPI prefix metadata is invalid")
    return (
        provider_set_id,
        _ProviderSetGraphMetadata(
            provider_set_key=int(record_fields["provider_set_key"]),
            provider_count=provider_count,
            prefix_member_count=prefix_member_count,
            prefix_member_digest=prefix_member_digest,
        ),
    )


async def _provider_set_metadata_for_ids(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: Iterable[str],
) -> dict[str, _ProviderSetGraphMetadata]:
    """Load authenticated provider-set cardinality and sparse-prefix metadata."""

    normalized_ids = list(_deduplicate_ptg2_manifest_ids(tuple(provider_set_ids)))
    if not normalized_ids:
        return {}
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    prefix_projection, prefix_join = _v4_prefix_query_fragments(serving_tables)
    query_parameters_by_name = {
        "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        "provider_set_ids": [bytes.fromhex(provider_set_id) for provider_set_id in normalized_ids],
    }
    query_result = await session.execute(
        text(
            f"""
            SELECT provider_set.provider_set_key,
                   provider_set.provider_set_global_id_128,
                   provider_set.provider_count
                   {prefix_projection}
              FROM {serving_override("_shared_v3_provider_set_table", _shared_v3_provider_set_table)(serving_tables)} AS provider_set
              {prefix_join}
             WHERE provider_set.snapshot_key = :shared_snapshot_key
               AND provider_set.provider_set_global_id_128
                   = ANY(CAST(:provider_set_ids AS bytea[]))
            """
        ),
        query_parameters_by_name,
    )
    metadata_from_fields_fn = serving_override("_provider_set_metadata_from_fields", _provider_set_metadata_from_fields)
    manifest_id_fn = (
        serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
        if metadata_from_fields_fn is _provider_set_metadata_from_fields
        else None
    )
    metadata_by_id: dict[str, _ProviderSetGraphMetadata] = {}
    for query_record in query_result:
        metadata_entry = (
            metadata_from_fields_fn(_row_mapping(query_record), manifest_id_fn=manifest_id_fn)
            if manifest_id_fn is not None
            else metadata_from_fields_fn(_row_mapping(query_record))
        )
        if metadata_entry is None:
            continue
        provider_set_id, provider_metadata = metadata_entry
        if provider_set_id in metadata_by_id:
            raise PTG2ManifestArtifactError("PTG2 provider-set dictionary returned a duplicate identity")
        metadata_by_id[provider_set_id] = provider_metadata
    return metadata_by_id


async def _provider_set_keys_for_ids(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_ids: Iterable[str],
) -> dict[str, int]:
    """Return dense keys while sharing the exact provider-set metadata query."""

    metadata_by_id = await serving_override("_provider_set_metadata_for_ids", _provider_set_metadata_for_ids)(
        session,
        serving_tables,
        provider_set_ids,
    )
    return {provider_set_id: metadata.provider_set_key for provider_set_id, metadata in metadata_by_id.items()}


_PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT = 64
