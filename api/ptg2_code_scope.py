# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read exact sealed code metadata under the existing logical plan authority."""

from collections import OrderedDict
from typing import Any

from sqlalchemy import text

from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_SEALED_CODE_ROWS_CACHE_MAX = 4_096
_SEALED_CODE_ROWS_CACHE: OrderedDict[tuple[Any, ...], tuple[dict[str, Any], ...]] = OrderedDict()


def _sealed_code_cache_key(
    session: Any,
    serving_tables: Any,
    *,
    code_relation: str,
    shared_snapshot_key: int,
    requested_plan: str,
    plan_market_type: str,
    system: str | None,
    reported_code_values: tuple[str, ...],
) -> tuple[Any, ...] | None:
    info = getattr(session, "info", None)
    if (
        not isinstance(info, dict)
        or info.get("api_reader_verified") is not True
        or getattr(serving_tables, "physical_binding", None) is not None
    ):
        return None
    from process.ptg_parts.ptg2_candidate_audit_cache import _session_bind_identity

    bind_token = _session_bind_identity(session)
    if bind_token is None:
        return None
    return (
        bind_token,
        code_relation,
        int(shared_snapshot_key),
        str(getattr(serving_tables, "snapshot_id", "") or ""),
        requested_plan,
        str(plan_market_type or "").strip().lower(),
        system or "",
        reported_code_values,
    )


def _store_sealed_code_rows_cache(cache_key: tuple[Any, ...], code_rows: list[dict[str, Any]]) -> None:
    """Retain immutable sealed code metadata rows in a bounded LRU."""
    _SEALED_CODE_ROWS_CACHE[cache_key] = tuple(dict(row) for row in code_rows)
    _SEALED_CODE_ROWS_CACHE.move_to_end(cache_key)
    while len(_SEALED_CODE_ROWS_CACHE) > _SEALED_CODE_ROWS_CACHE_MAX:
        _SEALED_CODE_ROWS_CACHE.popitem(last=False)


async def _query_sealed_code_rows(
    session: Any,
    serving_tables: Any,
    *,
    code_relation: str,
    shared_snapshot_key: int,
    requested_plan: str,
    plan_market_type: str,
    system: str | None,
    reported_code_values: tuple[str, ...],
) -> list[dict[str, Any]]:
    """Query sealed code metadata rows from PostgreSQL."""
    from api import ptg2_serving as serving

    scope_join, predicates, code_parameters_by_name, plan_order = serving._shared_v3_code_scope_sql(
        serving_tables,
        requested_plan=requested_plan,
        plan_market_type=plan_market_type,
    )
    predicates.append("code_metadata.snapshot_key = :shared_snapshot_key")
    code_parameters_by_name["shared_snapshot_key"] = shared_snapshot_key
    serving._append_reported_code_system_filter(
        predicates, code_parameters_by_name, column="code_metadata.reported_code_system", code_system=system
    )
    serving._append_reported_code_value_filter(
        predicates,
        code_parameters_by_name,
        column="code_metadata.reported_code",
        param_name="reported_code",
        values=reported_code_values,
    )
    code_query_result = await session.execute(
        text(f"""
        SELECT code_metadata.code_key, logical_scope.plan_id, logical_scope.plan_market_type,
               code_metadata.reported_code_system, code_metadata.reported_code,
               code_metadata.negotiation_arrangement, code_metadata.billing_code_type_version,
               code_metadata.source_name, code_metadata.source_description, code_metadata.rate_count
          FROM {code_relation} code_metadata {scope_join}
         WHERE {" AND ".join(predicates)}
         ORDER BY {plan_order}, CASE WHEN code_metadata.reported_code = :reported_code THEN 0 ELSE 1 END,
                  code_metadata.code_key
    """),
        code_parameters_by_name,
    )
    code_rows = [serving._canonical_code_metadata_row(code_record) for code_record in code_query_result]
    if any(code_record.get("code_key") is None for code_record in code_rows):
        raise PTG2ManifestArtifactError("PTG2 shared code dictionary contains an invalid key")
    return code_rows


async def load_sealed_code_rows(session, serving_tables, args):
    """Preserve native plan, market, snapshot, and compatible-code predicates."""

    from api import ptg2_serving as serving

    system = serving._normalize_code_system(args.get("code_system") or args.get("reported_code_system"))
    raw_code = args.get("code") or args.get("reported_code")
    code = serving.canonical_catalog_code(system, raw_code) if system else str(raw_code or "").strip()
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    plan_market_type = args.get("plan_market_type") or args.get("market_type") or ""
    reported_code_values = tuple(serving._ptg2_reported_code_lookup_values(system, code))
    if not reported_code_values:
        return []
    shared_snapshot_key = serving._required_shared_snapshot_key(serving_tables)
    code_relation = serving._shared_v3_code_table(serving_tables)
    cache_key = _sealed_code_cache_key(
        session,
        serving_tables,
        code_relation=code_relation,
        shared_snapshot_key=shared_snapshot_key,
        requested_plan=requested_plan,
        plan_market_type=plan_market_type,
        system=system,
        reported_code_values=reported_code_values,
    )
    if cache_key is not None:
        cached = _SEALED_CODE_ROWS_CACHE.get(cache_key)
        if cached is not None:
            _SEALED_CODE_ROWS_CACHE.move_to_end(cache_key)
            return [dict(row) for row in cached]
    code_rows = await _query_sealed_code_rows(
        session,
        serving_tables,
        code_relation=code_relation,
        shared_snapshot_key=shared_snapshot_key,
        requested_plan=requested_plan,
        plan_market_type=plan_market_type,
        system=system,
        reported_code_values=reported_code_values,
    )
    if cache_key is not None and code_rows:
        _store_sealed_code_rows_cache(cache_key, code_rows)
    return code_rows
