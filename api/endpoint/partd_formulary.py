# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import datetime
import re
from dataclasses import dataclass
from typing import Any

from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage, NotFound
from sqlalchemy import and_, func, select, text

from api.endpoint.pagination import parse_pagination
from db.models import (
    CodeCrosswalk,
    PartDFormularySnapshot,
    PartDImportRun,
    PartDMedicationCost,
    PartDPharmacyActivity,
    PharmacyLicenseRecord,
)

blueprint = Blueprint("partd_formulary", url_prefix="/formulary/partd", version=1)

DEFAULT_PAGE_SIZE = 25
MAX_PAGE_SIZE = 200
_NON_DIGIT = re.compile(r"[^0-9]+")


def _get_session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def _parse_date_param(value: str | None, param_name: str) -> datetime.date | None:
    if value in (None, "", "null"):
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.date.fromisoformat(text)
    except ValueError as exc:
        raise InvalidUsage(f"Parameter '{param_name}' must be a valid ISO date (YYYY-MM-DD)") from exc


def _parse_int_param(value: str | None, param_name: str) -> int | None:
    if value in (None, "", "null"):
        return None
    try:
        return int(str(value).strip())
    except ValueError as exc:
        raise InvalidUsage(f"Parameter '{param_name}' must be an integer") from exc


def _parse_npi(npi: str) -> int:
    try:
        parsed = int(str(npi).strip())
    except ValueError as exc:
        raise InvalidUsage("NPI must be numeric") from exc
    if parsed <= 0:
        raise InvalidUsage("NPI must be positive")
    return parsed


def _parse_plan_ids(raw: str | None) -> list[str]:
    if raw in (None, "", "null"):
        return []
    items = []
    for value in str(raw).split(","):
        normalized = value.strip()
        if normalized:
            items.append(normalized[:32])
    return sorted(set(items))


def _normalize_code(code_system: str, code: str) -> tuple[str, str]:
    normalized_system = str(code_system or "").strip().lower()
    if normalized_system not in {"rxnorm", "rxcui", "ndc"}:
        raise InvalidUsage("code_system must be one of: rxnorm, rxcui, ndc")
    normalized_code = _NON_DIGIT.sub("", str(code or "").strip())
    if not normalized_code:
        raise InvalidUsage("code must contain at least one digit")
    if normalized_system in {"rxnorm", "rxcui"}:
        return "RXNORM", normalized_code
    return "NDC", normalized_code


def _qualified_table_name(table) -> str:
    schema = table.schema or "mrf"
    return f"{schema}.{table.name}"


def _bind_in_clause(prefix: str, values: list[str], params: dict[str, Any]) -> str:
    placeholders: list[str] = []
    for idx, value in enumerate(values):
        key = f"{prefix}_{idx}"
        params[key] = value
        placeholders.append(f":{key}")
    if not placeholders:
        return "NULL"
    return ", ".join(placeholders)


async def _is_table_available(session, table) -> bool:
    qualified = _qualified_table_name(table)
    result = await session.execute(text("SELECT to_regclass(:name)"), {"name": qualified})
    return bool(result.scalar())


def _empty_state_license_summary() -> dict[str, Any]:
    """Return an independent empty state-license summary."""
    return {
        "has_active_state_license": False,
        "active_license_count": 0,
        "active_states": [],
        "disciplinary_flag_any": False,
        "license_checked_at": None,
    }


def _state_license_summary_payload(license_summary_row: Any) -> dict[str, Any]:
    """Normalize one aggregate state-license row for the public response."""
    active_states = sorted({str(state).upper() for state in (license_summary_row.get("active_states") or []) if state})
    latest_verified = license_summary_row.get("latest_verified_at")
    return {
        "has_active_state_license": bool(license_summary_row.get("active_count") or 0),
        "active_license_count": int(license_summary_row.get("active_count") or 0),
        "active_states": active_states,
        "disciplinary_flag_any": bool(license_summary_row.get("disciplinary_flag_any")),
        "license_checked_at": latest_verified.isoformat() if latest_verified else None,
    }


async def _fetch_state_license_summary(session, npi: int, as_of: datetime.date) -> dict[str, Any]:
    """Return one pharmacy's active-license summary at the requested date."""

    table = PharmacyLicenseRecord.__table__
    if not await _is_table_available(session, table):
        return _empty_state_license_summary()

    table_name = _qualified_table_name(table)
    license_summary_row = (
        (
            await session.execute(
                text(
                    f"""
                SELECT
                    COUNT(*)::int AS total_count,
                    COUNT(*) FILTER (
                        WHERE license_status = 'active'
                          AND (license_expiration_date IS NULL OR license_expiration_date >= :as_of)
                    )::int AS active_count,
                    ARRAY_REMOVE(
                        ARRAY_AGG(
                            DISTINCT CASE
                                WHEN license_status = 'active'
                                     AND (license_expiration_date IS NULL OR license_expiration_date >= :as_of)
                                THEN state_code
                                ELSE NULL
                            END
                        ),
                        NULL
                    ) AS active_states,
                    BOOL_OR(COALESCE(disciplinary_flag, FALSE)) AS disciplinary_flag_any,
                    MAX(last_verified_at) AS latest_verified_at
                FROM {table_name}
                WHERE npi = :npi;
                """
                ),
                {"npi": npi, "as_of": as_of},
            )
        )
        .mappings()
        .first()
    )

    if not license_summary_row:
        return _empty_state_license_summary()
    return _state_license_summary_payload(license_summary_row)


@blueprint.get("/import/status")
async def get_partd_import_status(request):
    """Return Part D import status."""
    session = _get_session(request)
    run_id = request.args.get("run_id")

    run_table = PartDImportRun.__table__
    if run_id:
        run_stmt = select(run_table).where(run_table.c.run_id == run_id)
    else:
        run_stmt = select(run_table).order_by(run_table.c.started_at.desc().nullslast()).limit(1)

    run_row = (await session.execute(run_stmt)).first()
    if run_row is None:
        raise NotFound("No Part D imports found")

    run_dict = dict(run_row._mapping)
    snapshot_table = PartDFormularySnapshot.__table__
    run_snapshots = (
        await session.execute(
            select(
                func.count().label("snapshot_count"),
                func.coalesce(func.sum(snapshot_table.c.row_count_activity), 0).label("activity_rows"),
                func.coalesce(func.sum(snapshot_table.c.row_count_pricing), 0).label("pricing_rows"),
            ).where(snapshot_table.c.run_id == run_dict["run_id"])
        )
    ).first()
    snapshot_map = run_snapshots._mapping if run_snapshots else {}

    return response.json(
        {
            "run_id": run_dict.get("run_id"),
            "import_id": run_dict.get("import_id"),
            "status": run_dict.get("status"),
            "started_at": run_dict.get("started_at").isoformat() if run_dict.get("started_at") else None,
            "finished_at": run_dict.get("finished_at").isoformat() if run_dict.get("finished_at") else None,
            "source_summary": run_dict.get("source_summary") or {},
            "error_text": run_dict.get("error_text"),
            "snapshots": {
                "count": int(snapshot_map.get("snapshot_count") or 0),
                "activity_rows": int(snapshot_map.get("activity_rows") or 0),
                "pricing_rows": int(snapshot_map.get("pricing_rows") or 0),
            },
        }
    )


def _partd_snapshot_item(snapshot_row: Any) -> dict[str, Any]:
    """Serialize one Part D snapshot row for the public response."""
    mapping = snapshot_row._mapping
    release_date = mapping.get("release_date")
    cutoff_month = mapping.get("cutoff_month")
    imported_at = mapping.get("imported_at")
    return {
        "snapshot_id": mapping.get("snapshot_id"),
        "run_id": mapping.get("run_id"),
        "source_type": mapping.get("source_type"),
        "source_url": mapping.get("source_url"),
        "artifact_name": mapping.get("artifact_name"),
        "release_date": release_date.isoformat() if release_date else None,
        "cutoff_month": cutoff_month.isoformat() if cutoff_month else None,
        "status": mapping.get("status"),
        "row_count_activity": int(mapping.get("row_count_activity") or 0),
        "row_count_pricing": int(mapping.get("row_count_pricing") or 0),
        "imported_at": imported_at.isoformat() if imported_at else None,
        "metadata": mapping.get("metadata_json") or {},
    }


@blueprint.get("/snapshots")
async def list_partd_snapshots(request):
    """List Part D snapshots."""
    session = _get_session(request)
    args = request.args
    args.get("page")
    args.get("page_size")
    pagination = parse_pagination(
        args,
        default_limit=DEFAULT_PAGE_SIZE,
        max_limit=MAX_PAGE_SIZE,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )

    source_type = request.args.get("source_type")
    run_id = request.args.get("run_id")
    snapshot_table = PartDFormularySnapshot.__table__
    filters = []
    if source_type:
        filters.append(snapshot_table.c.source_type == source_type.lower())
    if run_id:
        filters.append(snapshot_table.c.run_id == run_id)

    where_clause = and_(*filters) if filters else None

    count_stmt = select(func.count()).select_from(snapshot_table)
    if where_clause is not None:
        count_stmt = count_stmt.where(where_clause)
    total = (await session.execute(count_stmt)).scalar() or 0

    data_stmt = select(snapshot_table)
    if where_clause is not None:
        data_stmt = data_stmt.where(where_clause)
    data_stmt = (
        data_stmt.order_by(
            snapshot_table.c.release_date.desc().nullslast(),
            snapshot_table.c.snapshot_id.desc(),
        )
        .offset(pagination.offset)
        .limit(pagination.limit)
    )

    snapshot_rows = (await session.execute(data_stmt)).all()
    snapshot_items = [_partd_snapshot_item(snapshot_row) for snapshot_row in snapshot_rows]

    return response.json(
        {
            "page": pagination.page,
            "page_size": pagination.limit,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "total": total,
            "items": snapshot_items,
        }
    )


@dataclass(frozen=True)
class _MedicationCostQuery:
    parsed_npi: int
    code_system: str
    code: str
    normalized_system: str
    normalized_code: str
    year: int | None
    month_date: datetime.date | None
    requested_plan_ids: list[str]


def _isoformat_or_none(temporal_value: Any) -> str | None:
    return temporal_value.isoformat() if temporal_value else None


async def _fetch_pharmacy_activity_rows(
    session,
    parsed_npi: int,
    as_of: datetime.date,
    limit: int,
) -> list[Any]:
    activity_table_name = _qualified_table_name(PartDPharmacyActivity.__table__)
    return (
        (
            await session.execute(
                text(
                    f"""
                SELECT
                    a.snapshot_id,
                    p.plan_id,
                    NULLIF(split_part(p.plan_id, '-', 1), '') AS contract_id,
                    NULLIF(split_part(p.plan_id, '-', 3), '') AS segment_id,
                    a.year,
                    a.medicare_active,
                    a.pharmacy_name,
                    a.pharmacy_type,
                    a.mail_order,
                    a.dispensing_fee_brand_30,
                    a.dispensing_fee_brand_60,
                    a.dispensing_fee_brand_90,
                    a.dispensing_fee_generic_30,
                    a.dispensing_fee_generic_60,
                    a.dispensing_fee_generic_90,
                    a.dispensing_fee_selected_drug_30,
                    a.dispensing_fee_selected_drug_60,
                    a.dispensing_fee_selected_drug_90,
                    a.effective_from,
                    a.effective_to,
                    a.source_type
                FROM {activity_table_name} a
                CROSS JOIN LATERAL unnest(a.plan_ids)
                    AS p(plan_id)
                WHERE a.npi = :npi
                  AND a.effective_from <= :as_of
                  AND (a.effective_to IS NULL OR a.effective_to >= :as_of)
                ORDER BY a.effective_from DESC, p.plan_id ASC
                LIMIT :limit;
                """
                ),
                {"npi": parsed_npi, "as_of": as_of, "limit": limit},
            )
        )
        .mappings()
        .all()
    )


def _serialize_activity_entry(mapping: Any, *, is_active: bool) -> dict[str, Any]:
    return {
        "snapshot_id": mapping.get("snapshot_id"),
        "plan_id": mapping.get("plan_id"),
        "contract_id": mapping.get("contract_id"),
        "segment_id": mapping.get("segment_id"),
        "year": mapping.get("year"),
        "medicare_active": is_active,
        "pharmacy_name": mapping.get("pharmacy_name"),
        "pharmacy_type": mapping.get("pharmacy_type"),
        "mail_order": mapping.get("mail_order"),
        "dispensing_fee_brand_30": mapping.get("dispensing_fee_brand_30"),
        "dispensing_fee_brand_60": mapping.get("dispensing_fee_brand_60"),
        "dispensing_fee_brand_90": mapping.get("dispensing_fee_brand_90"),
        "dispensing_fee_generic_30": mapping.get("dispensing_fee_generic_30"),
        "dispensing_fee_generic_60": mapping.get("dispensing_fee_generic_60"),
        "dispensing_fee_generic_90": mapping.get("dispensing_fee_generic_90"),
        "dispensing_fee_selected_drug_30": mapping.get("dispensing_fee_selected_drug_30"),
        "dispensing_fee_selected_drug_60": mapping.get("dispensing_fee_selected_drug_60"),
        "dispensing_fee_selected_drug_90": mapping.get("dispensing_fee_selected_drug_90"),
        "effective_from": _isoformat_or_none(mapping.get("effective_from")),
        "effective_to": _isoformat_or_none(mapping.get("effective_to")),
        "source_type": mapping.get("source_type"),
    }


def _build_activity_response(
    parsed_npi: int,
    as_of: datetime.date,
    activity_rows: list[Any],
    state_license_summary: dict[str, Any],
) -> dict[str, Any]:
    if not activity_rows:
        return {
            "npi": parsed_npi,
            "as_of": as_of.isoformat(),
            "medicare_active": False,
            "medicare_active_as_of": None,
            "source_type": None,
            "plan_ids": [],
            "items": [],
            "state_license_summary": state_license_summary,
        }

    activity_items: list[dict[str, Any]] = []
    is_medicare_active = False
    source_type = None
    for mapping in activity_rows:
        if source_type is None and mapping.get("source_type"):
            source_type = mapping.get("source_type")
        is_entry_active = bool(mapping.get("medicare_active"))
        is_medicare_active = is_medicare_active or is_entry_active
        activity_items.append(_serialize_activity_entry(mapping, is_active=is_entry_active))

    plan_ids = sorted({entry["plan_id"] for entry in activity_items if entry.get("plan_id")})
    return {
        "npi": parsed_npi,
        "as_of": as_of.isoformat(),
        "medicare_active": is_medicare_active,
        "medicare_active_as_of": as_of.isoformat() if is_medicare_active else None,
        "source_type": source_type,
        "plan_ids": plan_ids,
        "items": activity_items,
        "state_license_summary": state_license_summary,
    }


@blueprint.get("/pharmacies/<npi>/activity")
async def get_pharmacy_partd_activity(request, npi):
    """Return pharmacy Part D activity."""
    session = _get_session(request)
    parsed_npi = _parse_npi(npi)
    as_of = _parse_date_param(request.args.get("as_of"), "as_of") or datetime.date.today()
    limit = _parse_int_param(request.args.get("limit"), "limit") or 50
    limit = max(1, min(limit, MAX_PAGE_SIZE))
    state_license_summary = await _fetch_state_license_summary(session, parsed_npi, as_of)
    activity_rows = await _fetch_pharmacy_activity_rows(session, parsed_npi, as_of, limit)
    return response.json(_build_activity_response(parsed_npi, as_of, activity_rows, state_license_summary))


async def _resolve_effective_plan_ids(
    session,
    parsed_npi: int,
    requested_plan_ids: list[str],
    month_date: datetime.date | None,
) -> list[str]:
    if requested_plan_ids:
        return requested_plan_ids
    activity_table_name = _qualified_table_name(PartDPharmacyActivity.__table__)
    as_of = month_date or datetime.date.today()
    plan_rows = (
        (
            await session.execute(
                text(
                    f"""
                SELECT DISTINCT p.plan_id
                FROM {activity_table_name} a
                CROSS JOIN LATERAL unnest(a.plan_ids) AS p(plan_id)
                WHERE a.npi = :npi
                  AND a.medicare_active IS TRUE
                  AND a.effective_from <= :as_of
                  AND (a.effective_to IS NULL OR a.effective_to >= :as_of)
                ORDER BY p.plan_id ASC;
                """
                ),
                {"npi": parsed_npi, "as_of": as_of},
            )
        )
        .mappings()
        .all()
    )
    return sorted({plan_row.get("plan_id") for plan_row in plan_rows if plan_row.get("plan_id")})


async def _fetch_rxnorm_crosswalk_ndcs(session, normalized_code: str) -> list[str]:
    crosswalk_table = CodeCrosswalk.__table__
    direct_ndc_rows = (
        await session.execute(
            select(crosswalk_table.c.to_code).where(
                and_(
                    func.upper(crosswalk_table.c.from_system).in_(["RXNORM", "RXCUI"]),
                    crosswalk_table.c.from_code == normalized_code,
                    func.upper(crosswalk_table.c.to_system) == "NDC",
                )
            )
        )
    ).all()
    reverse_ndc_rows = (
        await session.execute(
            select(crosswalk_table.c.from_code).where(
                and_(
                    func.upper(crosswalk_table.c.to_system).in_(["RXNORM", "RXCUI"]),
                    crosswalk_table.c.to_code == normalized_code,
                    func.upper(crosswalk_table.c.from_system) == "NDC",
                )
            )
        )
    ).all()
    return sorted(
        {
            _NON_DIGIT.sub("", str(crosswalk_row[0] or "").strip())
            for crosswalk_row in (direct_ndc_rows + reverse_ndc_rows)
            if _NON_DIGIT.sub("", str(crosswalk_row[0] or "").strip())
        }
    )


async def _build_medication_code_filter(
    session,
    normalized_system: str,
    normalized_code: str,
    query_parameter_map: dict[str, Any],
) -> str:
    if normalized_system != "RXNORM":
        return "((c.code_system = 'NDC' AND c.code = :normalized_code) OR c.ndc11 = :normalized_code)"
    crosswalk_ndcs = await _fetch_rxnorm_crosswalk_ndcs(session, normalized_code)
    code_clauses = [
        "(c.code_system = 'RXNORM' AND c.code = :normalized_code)",
        "c.rxnorm_id = :normalized_code",
    ]
    if crosswalk_ndcs:
        ndc_in = _bind_in_clause("crosswalk_ndc", crosswalk_ndcs, query_parameter_map)
        code_clauses.append(f"c.ndc11 IN ({ndc_in})")
    return f"({' OR '.join(code_clauses)})"


def _append_cost_scope_filters(
    where_parts: list[str],
    query_parameter_map: dict[str, Any],
    effective_plan_ids: list[str],
    year: int | None,
    month_date: datetime.date | None,
) -> None:
    plan_in = _bind_in_clause("plan_id", effective_plan_ids, query_parameter_map)
    where_parts.append(f"c.plan_ids && ARRAY[{plan_in}]::varchar[]")
    where_parts.append(f"p.plan_id IN ({plan_in})")
    if year is not None:
        query_parameter_map["year"] = year
        where_parts.append("c.year = :year")
    if month_date is not None:
        query_parameter_map["month_date"] = month_date
        where_parts.append("c.effective_from <= :month_date")
        where_parts.append("(c.effective_to IS NULL OR c.effective_to >= :month_date)")


async def _count_medication_costs(
    session,
    cost_table_name: str,
    where_sql: str,
    query_parameter_map: dict[str, Any],
) -> int:
    return (
        await session.execute(
            text(
                f"""
                SELECT COUNT(*) AS total
                FROM {cost_table_name} c
                CROSS JOIN LATERAL unnest(c.plan_ids)
                    AS p(plan_id)
                WHERE {where_sql};
                """
            ),
            query_parameter_map,
        )
    ).scalar() or 0


async def _fetch_medication_cost_rows(
    session,
    cost_table_name: str,
    where_sql: str,
    query_parameter_map: dict[str, Any],
    pagination: Any,
) -> list[Any]:
    data_parameter_map = dict(query_parameter_map)
    data_parameter_map["offset"] = pagination.offset
    data_parameter_map["limit"] = pagination.limit
    return (
        (
            await session.execute(
                text(
                    f"""
                SELECT
                    c.snapshot_id,
                    c.plan_ids,
                    p.plan_id,
                    NULLIF(split_part(p.plan_id, '-', 1), '') AS contract_id,
                    NULLIF(split_part(p.plan_id, '-', 3), '') AS segment_id,
                    c.year,
                    c.code_system,
                    c.code,
                    c.normalized_code,
                    c.rxnorm_id,
                    c.ndc11,
                    c.days_supply,
                    c.drug_name,
                    c.tier,
                    c.pharmacy_type,
                    c.mail_order,
                    c.cost_type,
                    c.cost_amount,
                    c.effective_from,
                    c.effective_to,
                    c.source_type
                FROM {cost_table_name} c
                CROSS JOIN LATERAL unnest(c.plan_ids)
                    AS p(plan_id)
                WHERE {where_sql}
                ORDER BY p.plan_id ASC, c.cost_type ASC, c.effective_from DESC NULLS LAST
                OFFSET :offset
                LIMIT :limit;
                """
                ),
                data_parameter_map,
            )
        )
        .mappings()
        .all()
    )


async def _query_medication_costs(
    session,
    where_parts: list[str],
    query_parameter_map: dict[str, Any],
    pagination: Any,
) -> tuple[int, list[Any]]:
    cost_table_name = _qualified_table_name(PartDMedicationCost.__table__)
    where_sql = " AND ".join(where_parts)
    total = await _count_medication_costs(session, cost_table_name, where_sql, query_parameter_map)
    cost_rows = await _fetch_medication_cost_rows(session, cost_table_name, where_sql, query_parameter_map, pagination)
    return total, cost_rows


def _serialize_medication_cost_entry(mapping: Any) -> dict[str, Any]:
    return {
        "snapshot_id": mapping.get("snapshot_id"),
        "plan_id": mapping.get("plan_id"),
        "plan_ids": mapping.get("plan_ids") or [],
        "contract_id": mapping.get("contract_id"),
        "segment_id": mapping.get("segment_id"),
        "year": mapping.get("year"),
        "code_system": mapping.get("code_system"),
        "code": mapping.get("code"),
        "normalized_code": mapping.get("normalized_code"),
        "rxnorm_id": mapping.get("rxnorm_id"),
        "ndc11": mapping.get("ndc11"),
        "days_supply": mapping.get("days_supply"),
        "drug_name": mapping.get("drug_name"),
        "tier": mapping.get("tier"),
        "pharmacy_type": mapping.get("pharmacy_type"),
        "mail_order": mapping.get("mail_order"),
        "cost_type": mapping.get("cost_type"),
        "cost_amount": mapping.get("cost_amount"),
        "effective_from": _isoformat_or_none(mapping.get("effective_from")),
        "effective_to": _isoformat_or_none(mapping.get("effective_to")),
        "source_type": mapping.get("source_type"),
    }


def _build_medication_cost_response(
    cost_query: _MedicationCostQuery,
    effective_plan_ids: list[str],
    pagination: Any,
    total: int,
    cost_items: list[dict[str, Any]],
) -> dict[str, Any]:
    has_effective_plans = bool(effective_plan_ids)
    match_strategy = (
        ("plan_level_ndc" if cost_query.normalized_system == "NDC" else "plan_level_rxnorm")
        if has_effective_plans
        else "no_active_plans_for_pharmacy"
    )
    plans_by_field: dict[str, Any] = {
        "requested_plan_ids": cost_query.requested_plan_ids,
        "effective_plan_ids": effective_plan_ids,
        "selection_mode": "requested" if cost_query.requested_plan_ids else "pharmacy_active_medicare_plans",
    }
    if has_effective_plans:
        plans_by_field["pricing_level"] = "plan"
    return {
        "npi": cost_query.parsed_npi,
        "query": {
            "input_code_system": cost_query.code_system,
            "input_code": cost_query.code,
            "normalized_code_system": cost_query.normalized_system,
            "normalized_code": cost_query.normalized_code,
            "match_strategy": match_strategy,
            "year": cost_query.year,
            "month": _isoformat_or_none(cost_query.month_date),
        },
        "plans": plans_by_field,
        "page": pagination.page,
        "page_size": pagination.limit,
        "limit": pagination.limit,
        "offset": pagination.offset,
        "total": total,
        "items": cost_items,
    }


@blueprint.get("/pharmacies/<npi>/medications/<code_system>/<code>/costs")
async def get_pharmacy_medication_costs(request, npi, code_system, code):
    """Return pharmacy medication costs."""
    session = _get_session(request)
    parsed_npi = _parse_npi(npi)
    normalized_system, normalized_code = _normalize_code(code_system, code)
    args = request.args
    args.get("page")
    args.get("page_size")
    pagination = parse_pagination(
        args,
        default_limit=DEFAULT_PAGE_SIZE,
        max_limit=MAX_PAGE_SIZE,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    year = _parse_int_param(request.args.get("year"), "year")
    month_date = _parse_date_param(request.args.get("month"), "month")
    if month_date is not None:
        month_date = datetime.date(month_date.year, month_date.month, 1)
    requested_plan_ids = _parse_plan_ids(request.args.get("plan_ids"))
    cost_query = _MedicationCostQuery(
        parsed_npi=parsed_npi,
        code_system=code_system,
        code=code,
        normalized_system=normalized_system,
        normalized_code=normalized_code,
        year=year,
        month_date=month_date,
        requested_plan_ids=requested_plan_ids,
    )
    effective_plan_ids = await _resolve_effective_plan_ids(session, parsed_npi, requested_plan_ids, month_date)
    query_parameter_map: dict[str, Any] = {"normalized_code": normalized_code}
    where_parts = [
        await _build_medication_code_filter(session, normalized_system, normalized_code, query_parameter_map)
    ]
    if not effective_plan_ids:
        return response.json(_build_medication_cost_response(cost_query, [], pagination, 0, []))

    _append_cost_scope_filters(where_parts, query_parameter_map, effective_plan_ids, year, month_date)
    total, cost_rows = await _query_medication_costs(session, where_parts, query_parameter_map, pagination)
    cost_items = [_serialize_medication_cost_entry(mapping) for mapping in cost_rows]
    return response.json(_build_medication_cost_response(cost_query, effective_plan_ids, pagination, total, cost_items))
