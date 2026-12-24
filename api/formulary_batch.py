# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Set-based multi-plan, multi-drug formulary coverage lookup."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sanic.exceptions import InvalidUsage
from sqlalchemy import and_, func, select

from api.provider_detail_sql import any_string_filter
from api.tier_utils import normalize_drug_tier_slug
from db.models import Plan, PlanDrugRaw, PlanDrugStats

MAX_BATCH_PLAN_IDS = 50
MAX_BATCH_RXNORM_IDS = 40
MAX_RAW_ARRAY_MULTIPLIER = 4
MAX_ID_LENGTH = 64
MIN_BATCH_YEAR = 1900
MAX_BATCH_YEAR = 2200


@dataclass(frozen=True)
class BatchPlanDrugRequest:
    """Validated bounded batch formulary coverage request."""

    plan_ids: list[str]
    rxnorm_ids: list[str]
    year: int | None


def _dedupe_bounded_ids(raw_values: Any, field_name: str, *, max_items: int, allow_int: bool = False) -> list[str]:
    if not isinstance(raw_values, list):
        raise InvalidUsage(f"Field '{field_name}' must be a non-empty array of strings")
    if len(raw_values) > max_items * MAX_RAW_ARRAY_MULTIPLIER:
        raise InvalidUsage(f"Field '{field_name}' contains too many entries")
    ordered_values: list[str] = []
    seen_values: set[str] = set()
    for raw_item in raw_values:
        if isinstance(raw_item, bool):
            raise InvalidUsage(f"Field '{field_name}' entries must be strings")
        if isinstance(raw_item, int) and allow_int:
            cleaned = str(raw_item)
        elif isinstance(raw_item, str):
            cleaned = raw_item.strip()
        else:
            raise InvalidUsage(f"Field '{field_name}' entries must be strings")
        if "\x00" in cleaned or len(cleaned) > MAX_ID_LENGTH:
            raise InvalidUsage(f"Field '{field_name}' contains an invalid identifier")
        if not cleaned or cleaned in seen_values:
            continue
        seen_values.add(cleaned)
        ordered_values.append(cleaned)
        if len(ordered_values) > max_items:
            raise InvalidUsage(f"Field '{field_name}' supports at most {max_items} unique values per request")
    if not ordered_values:
        raise InvalidUsage(f"Field '{field_name}' cannot be empty")
    return ordered_values


def _parse_optional_batch_year(raw_year: Any) -> int | None:
    if raw_year in (None, "", "null"):
        return None
    if isinstance(raw_year, bool) or isinstance(raw_year, float):
        raise InvalidUsage(f"Field 'year' must be an integer between {MIN_BATCH_YEAR} and {MAX_BATCH_YEAR}")
    if isinstance(raw_year, str):
        text_year = raw_year.strip()
        if not text_year.isdigit():
            raise InvalidUsage(f"Field 'year' must be an integer between {MIN_BATCH_YEAR} and {MAX_BATCH_YEAR}")
        year_val = int(text_year)
    elif isinstance(raw_year, int):
        year_val = raw_year
    else:
        raise InvalidUsage(f"Field 'year' must be an integer between {MIN_BATCH_YEAR} and {MAX_BATCH_YEAR}")
    if year_val < MIN_BATCH_YEAR or year_val > MAX_BATCH_YEAR:
        raise InvalidUsage(f"Field 'year' must be an integer between {MIN_BATCH_YEAR} and {MAX_BATCH_YEAR}")
    return year_val


def parse_batch_plan_drug_request(body: Any) -> BatchPlanDrugRequest:
    """Validate JSON body for POST /api/v1/formulary/plan-drugs/batch."""
    if not isinstance(body, dict):
        raise InvalidUsage("Request body must be a JSON object")
    plan_ids = _dedupe_bounded_ids(body.get("plan_ids"), "plan_ids", max_items=MAX_BATCH_PLAN_IDS, allow_int=False)
    rxnorm_ids = _dedupe_bounded_ids(
        body.get("rxnorm_ids"), "rxnorm_ids", max_items=MAX_BATCH_RXNORM_IDS, allow_int=True
    )
    year = _parse_optional_batch_year(body.get("year"))
    return BatchPlanDrugRequest(plan_ids=plan_ids, rxnorm_ids=rxnorm_ids, year=year)


def _format_iso(raw_dt: Any) -> str | None:
    if raw_dt is None:
        return None
    return raw_dt.isoformat() if hasattr(raw_dt, "isoformat") else str(raw_dt)


def _row_mapping(row: Any) -> dict[str, Any]:
    if isinstance(row, dict):
        return row
    mapping = getattr(row, "_mapping", None)
    return dict(mapping) if mapping is not None else {}


async def _fetch_existing_plan_years(
    session: Any, query: BatchPlanDrugRequest
) -> tuple[dict[str, int], dict[str, int]]:
    plan_table = Plan.__table__
    plan_stmt = select(plan_table.c.plan_id, plan_table.c.year).where(
        any_string_filter(plan_table.c.plan_id, query.plan_ids, "batch_plan_ids")
    )
    years_by_plan: dict[str, set[int]] = {}
    for plan_row in (await session.execute(plan_stmt)).all():
        row_map = _row_mapping(plan_row)
        pid = row_map.get("plan_id") if row_map else plan_row[0]
        yr = row_map.get("year") if row_map else plan_row[1]
        if pid and yr is not None:
            years_by_plan.setdefault(str(pid), set()).add(int(yr))
    matched_year_by_plan: dict[str, int] = {}
    latest_year_by_plan: dict[str, int] = {}
    for pid, available_years in years_by_plan.items():
        latest_year = max(available_years)
        latest_year_by_plan[pid] = latest_year
        if query.year is None:
            matched_year_by_plan[pid] = latest_year
        elif query.year in available_years:
            matched_year_by_plan[pid] = query.year
    return matched_year_by_plan, latest_year_by_plan


async def _probe_unverified_loaded_plans(session: Any, drug_table: Any, unverified_plan_ids: list[str]) -> set[str]:
    if not unverified_plan_ids:
        return set()
    probe_stmt = (
        select(drug_table.c.plan_id)
        .where(any_string_filter(drug_table.c.plan_id, unverified_plan_ids, "batch_probe_plan_ids"))
        .distinct()
    )
    loaded_set: set[str] = set()
    for probe_row in (await session.execute(probe_stmt)).all():
        row_map = _row_mapping(probe_row)
        pid = str(row_map.get("plan_id") if row_map else probe_row[0] or "")
        if pid:
            loaded_set.add(pid)
    return loaded_set


async def _fetch_plan_drug_stats_map(
    session: Any, stats_table: Any, existing_plan_ids: list[str]
) -> dict[str, dict[str, Any]]:
    stats_stmt = select(
        stats_table.c.plan_id,
        func.coalesce(stats_table.c.total_drugs, 0).label("total_drugs"),
        stats_table.c.last_updated_on,
    ).where(any_string_filter(stats_table.c.plan_id, existing_plan_ids, "batch_stats_plan_ids"))
    stats_by_plan: dict[str, dict[str, Any]] = {}
    for stats_row in (await session.execute(stats_stmt)).all():
        row_map = _row_mapping(stats_row)
        pid = str(row_map.get("plan_id") or "")
        if pid:
            stats_by_plan[pid] = {
                "drug_count": int(row_map.get("total_drugs") or 0),
                "last_updated": _format_iso(row_map.get("last_updated_on")),
            }
    return stats_by_plan


async def _fetch_plan_drug_stats_and_matches(
    session: Any, existing_plan_ids: list[str], rxnorm_ids: list[str]
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, dict[str, Any]]], set[str]]:
    """Load PlanDrugStats summaries, matched PlanDrugRaw rows, and existence probes for stats-less plans."""
    stats_by_plan = await _fetch_plan_drug_stats_map(session, PlanDrugStats.__table__, existing_plan_ids)
    drug_table = PlanDrugRaw.__table__
    drugs_stmt = (
        select(
            drug_table.c.plan_id,
            drug_table.c.rxnorm_id,
            drug_table.c.drug_name,
            drug_table.c.drug_tier,
            drug_table.c.prior_authorization,
            drug_table.c.step_therapy,
            drug_table.c.quantity_limit,
            drug_table.c.last_updated_on,
        )
        .where(
            and_(
                any_string_filter(drug_table.c.plan_id, existing_plan_ids, "batch_drug_plan_ids"),
                any_string_filter(drug_table.c.rxnorm_id, rxnorm_ids, "batch_rxnorm_ids"),
            )
        )
        .order_by(drug_table.c.plan_id.asc(), drug_table.c.rxnorm_id.asc())
    )
    matches_by_plan: dict[str, dict[str, dict[str, Any]]] = {pid: {} for pid in existing_plan_ids}
    for drug_row in (await session.execute(drugs_stmt)).all():
        row_map = _row_mapping(drug_row)
        pid = str(row_map.get("plan_id") or "")
        rxcui = str(row_map.get("rxnorm_id") or "")
        if pid not in matches_by_plan or not rxcui:
            continue
        tier = row_map.get("drug_tier")
        matches_by_plan[pid][rxcui] = {
            "rxnorm_id": rxcui,
            "drug_name": row_map.get("drug_name"),
            "drug_tier": tier,
            "drug_tier_slug": normalize_drug_tier_slug(tier),
            "prior_authorization": row_map.get("prior_authorization"),
            "step_therapy": row_map.get("step_therapy"),
            "quantity_limit": row_map.get("quantity_limit"),
            "last_updated": _format_iso(row_map.get("last_updated_on")),
        }

    unverified_plan_ids = [
        pid for pid in existing_plan_ids if pid not in stats_by_plan and not matches_by_plan.get(pid)
    ]
    loaded_without_stats = await _probe_unverified_loaded_plans(session, drug_table, unverified_plan_ids)
    return stats_by_plan, matches_by_plan, loaded_without_stats


async def fetch_batch_plan_drug_coverage(session: Any, query: BatchPlanDrugRequest) -> dict[str, Any]:
    """Resolve plan existence, formulary load status, and matched drug tiers in bounded set-based queries."""
    year_by_plan, latest_year_by_plan = await _fetch_existing_plan_years(session, query)
    existing_plan_ids = [pid for pid in query.plan_ids if pid in year_by_plan]
    missing_plan_ids = [pid for pid in query.plan_ids if pid not in year_by_plan]
    if not existing_plan_ids:
        return {"plans": [], "missing_plan_ids": missing_plan_ids, "formulary_year_scoped": False}

    stats_by_plan, matches_by_plan, loaded_without_stats = await _fetch_plan_drug_stats_and_matches(
        session, existing_plan_ids, query.rxnorm_ids
    )
    plan_entries: list[dict[str, Any]] = []
    has_non_latest_year = False
    for pid in existing_plan_ids:
        plan_year = year_by_plan[pid]
        if query.year is not None and latest_year_by_plan.get(pid) not in (None, plan_year):
            has_non_latest_year = True
        stats = stats_by_plan.get(pid)
        matched_map = matches_by_plan[pid]
        if stats is not None:
            drug_count: int | None = max(stats["drug_count"], len(matched_map))
            is_loaded = drug_count > 0
            last_updated = stats["last_updated"]
        elif matched_map or pid in loaded_without_stats:
            drug_count = None
            is_loaded = True
            last_updated = None
        else:
            drug_count = 0
            is_loaded = False
            last_updated = None
        plan_entries.append(
            {
                "plan_id": pid,
                "year": plan_year,
                "formulary_id": f"{pid}:{plan_year}",
                "formulary_uri": f"{pid}/{plan_year}",
                "formulary_loaded": is_loaded,
                "drug_count": drug_count,
                "last_updated": last_updated,
                "matched_drugs": matched_map,
            }
        )
    response_map: dict[str, Any] = {
        "plans": plan_entries,
        "missing_plan_ids": missing_plan_ids,
        "formulary_year_scoped": False,
    }
    if has_non_latest_year:
        response_map["warnings"] = [
            "Formulary drug tables are keyed by plan_id without historical per-year snapshots; "
            "coverage reflects the active formulary loaded for each plan_id."
        ]
    return response_map
