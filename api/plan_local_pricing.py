# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Set-based local rating-area pricing, age-band matching, and issuer-ranking helpers for ACA plan search."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Callable

import sanic.exceptions
from sqlalchemy import Float, String, and_, case, cast, func, literal, or_, select

from api.provider_detail_sql import any_string_filter

MAX_VALID_ACA_RATE = 9999.0
MAX_TOP_PLANS_PER_ISSUER = 50
MIN_VALID_AGE = 0
MAX_VALID_AGE = 125
MIN_VALID_YEAR = 1900
MAX_VALID_YEAR = 2200
MAX_INT32 = 2_147_483_647
FAMILY_TIER_RATE_COLUMNS = (
    "couple",
    "primary_subscriber_and_one_dependent",
    "primary_subscriber_and_two_dependents",
    "primary_subscriber_and_three_or_more_dependents",
    "couple_and_one_dependent",
    "couple_and_two_dependents",
    "couple_and_three_or_more_dependents",
)
_TOBACCO_ONLY_LABELS = ("tobacco user", "yes", "true")
_NULLS_LAST_ORDER_KEYS = frozenset({"deductible", "moop", "premium_min", "premium_max", "issuer_id"})


@dataclass(frozen=True)
class LocalPriceScope:
    """Validated local geographic, age, and tobacco scope for set-based plan pricing."""

    rating_area: str | None = None
    zip_rating_areas_by_state: dict[str, list[str]] | None = None
    zip_states: list[str] | None = None
    age: int | None = None
    state: str | None = None
    year: int | None = None
    is_tobacco: bool = False
    as_of_date: date | None = None

    @property
    def has_local_scope(self) -> bool:
        """Return True when the caller provided any geographic area or enrollee age constraint."""
        return bool(self.rating_area or self.zip_rating_areas_by_state or self.age is not None)


@dataclass(frozen=True)
class PlanSearchExtras:
    """Validated plan-search controls for tobacco pricing, issuer exclusion, and per-issuer ranking."""

    is_tobacco: bool
    has_tobacco_param: bool
    exclude_issuer_ids: list[int]
    top_plans_per_issuer: int | None


def parse_bounded_int(
    raw_val: Any,
    param_name: str,
    *,
    min_value: int,
    max_value: int,
    error_message: str | None = None,
) -> int:
    """Parse an integer within [min_value, max_value], rejecting booleans, floats, and out-of-range inputs."""
    if isinstance(raw_val, bool) or isinstance(raw_val, float):
        raise sanic.exceptions.BadRequest(error_message or f"{param_name} must be an integer")
    text_val = str(raw_val).strip()
    try:
        parsed = int(text_val)
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.BadRequest(error_message or f"{param_name} must be an integer") from exc
    if parsed < min_value or parsed > max_value:
        raise sanic.exceptions.BadRequest(error_message or f"{param_name} must be between {min_value} and {max_value}")
    return parsed


def _parse_optional_bounded_int(raw_val: Any, param_name: str, *, min_value: int, max_value: int) -> int | None:
    if raw_val in (None, "", "null"):
        return None
    return parse_bounded_int(raw_val, param_name, min_value=min_value, max_value=max_value)


def parse_find_plan_extras(
    args: Any,
    *,
    parse_bool: Callable[[Any, str], bool | None],
    get_list_param: Callable[[Any, str], list[str]],
) -> PlanSearchExtras:
    """Parse and validate tobacco, exclude_issuer_ids, and per-issuer ranking parameters."""
    parsed_tobacco = parse_bool(args.get("tobacco"), "tobacco")
    excluded_ids = [
        parse_bounded_int(
            raw_id,
            "exclude_issuer_ids",
            min_value=1,
            max_value=MAX_INT32,
            error_message="exclude_issuer_ids must be valid 32-bit positive integers",
        )
        for raw_id in get_list_param(args, "exclude_issuer_ids")
    ]
    top_per_issuer = _parse_optional_bounded_int(
        args.get("top_plans_per_issuer"), "top_plans_per_issuer", min_value=1, max_value=MAX_TOP_PLANS_PER_ISSUER
    )
    per_issuer_alias = _parse_optional_bounded_int(
        args.get("per_issuer_limit"), "per_issuer_limit", min_value=1, max_value=MAX_TOP_PLANS_PER_ISSUER
    )
    if top_per_issuer is not None and per_issuer_alias is not None and top_per_issuer != per_issuer_alias:
        raise sanic.exceptions.BadRequest("top_plans_per_issuer and per_issuer_limit must match when both are supplied")
    return PlanSearchExtras(
        is_tobacco=bool(parsed_tobacco),
        has_tobacco_param=parsed_tobacco is not None,
        exclude_issuer_ids=sorted(set(excluded_ids)),
        top_plans_per_issuer=top_per_issuer if top_per_issuer is not None else per_issuer_alias,
    )


def build_plan_query_text_clause(plan_table: Any, issuer_table: Any, query_text: str) -> Any:
    """Match free-text plan queries against plan marketing name or issuer display/legal names."""
    pattern = f"%{query_text}%"
    issuer_match = (
        select(issuer_table.c.issuer_id)
        .where(
            and_(
                issuer_table.c.issuer_id == plan_table.c.issuer_id,
                or_(
                    issuer_table.c.issuer_name.ilike(pattern),
                    issuer_table.c.issuer_marketing_name.ilike(pattern),
                ),
            )
        )
        .exists()
    )
    return or_(plan_table.c.marketing_name.ilike(pattern), issuer_match)


def effective_age_band_clause(plan_prices_table: Any, age: int) -> Any:
    """Match rows covering age, including terminal 64+ bands stored as min_age=64, max_age=64."""
    direct_band = and_(plan_prices_table.c.min_age <= age, plan_prices_table.c.max_age >= age)
    if age < 64:
        return direct_band
    terminal_band = and_(plan_prices_table.c.min_age == 64, plan_prices_table.c.max_age == 64)
    return or_(direct_band, terminal_band)


def _age_band_specificity_expr(plan_prices_table: Any, age: int) -> Any:
    is_wide_family = and_(plan_prices_table.c.min_age == 0, plan_prices_table.c.max_age >= 120)
    is_direct = and_(plan_prices_table.c.min_age <= age, plan_prices_table.c.max_age >= age)
    is_direct_specific = and_(is_direct, ~is_wide_family)
    if age >= 64:
        is_terminal_64 = and_(plan_prices_table.c.min_age == 64, plan_prices_table.c.max_age == 64)
        return case((is_direct_specific, 1), (is_terminal_64, 2), else_=3)
    return case((is_direct_specific, 1), else_=2)


def filter_age_specific_price_rows(price_rows: list[dict[str, Any]], age: int | None) -> list[dict[str, Any]]:
    """Prefer specific age bands over terminal 64/64 fallback or 0..125 family-option rows per plan/year/area."""
    if age is None or not price_rows:
        return price_rows

    def _row_tier(row_map: dict[str, Any]) -> int:
        min_age = row_map.get("min_age")
        max_age = row_map.get("max_age")
        if not isinstance(min_age, int) or not isinstance(max_age, int):
            return 3
        is_wide = min_age == 0 and max_age >= 120
        if min_age <= age <= max_age and not is_wide:
            return 1
        if age >= 64 and min_age == 64 and max_age == 64:
            return 2
        return 3

    best_tier_by_scope: dict[tuple[Any, Any, str], int] = {}
    for row_map in price_rows:
        scope_key = (row_map.get("plan_id"), row_map.get("year"), str(row_map.get("rating_area_id") or "").strip())
        tier = _row_tier(row_map)
        previous_tier = best_tier_by_scope.get(scope_key)
        if previous_tier is None or tier < previous_tier:
            best_tier_by_scope[scope_key] = tier
    return [
        row_map
        for row_map in price_rows
        if _row_tier(row_map)
        == best_tier_by_scope[
            (row_map.get("plan_id"), row_map.get("year"), str(row_map.get("rating_area_id") or "").strip())
        ]
    ]


def _valid_rate_case(column: Any) -> Any:
    return case(
        (and_(column.isnot(None), column > 0, column < MAX_VALID_ACA_RATE), cast(column, Float)),
        else_=None,
    )


def _is_tobacco_only_sql(plan_prices_table: Any) -> Any:
    tobacco_col = plan_prices_table.c.tobacco
    return and_(
        tobacco_col.isnot(None),
        func.lower(func.trim(tobacco_col)).in_(_TOBACCO_ONLY_LABELS),
    )


def _is_not_tobacco_only_sql(plan_prices_table: Any) -> Any:
    tobacco_col = plan_prices_table.c.tobacco
    return or_(
        tobacco_col.is_(None),
        func.lower(func.trim(tobacco_col)).notin_(_TOBACCO_ONLY_LABELS),
    )


def scoped_individual_rate_expr(plan_prices_table: Any, *, is_tobacco: bool = False) -> Any:
    """Return a SQL expression yielding valid individual monthly rates without tobacco/family mixing."""
    valid_individual = _valid_rate_case(plan_prices_table.c.individual_rate)
    if is_tobacco:
        valid_tobacco = _valid_rate_case(plan_prices_table.c.individual_tobacco_rate)
        tobacco_only_indiv = case((_is_tobacco_only_sql(plan_prices_table), valid_individual), else_=None)
        return func.coalesce(valid_tobacco, tobacco_only_indiv)
    return case((_is_not_tobacco_only_sql(plan_prices_table), valid_individual), else_=None)


def _family_tier_rate_bounds(plan_prices_table: Any, *, is_tobacco: bool = False) -> tuple[Any, Any]:
    min_sentinel = 10**12
    max_sentinel = -(10**12)
    row_guard = literal(True) if is_tobacco else _is_not_tobacco_only_sql(plan_prices_table)
    valid_cols = [
        case((row_guard, _valid_rate_case(plan_prices_table.c[col_name])), else_=None)
        for col_name in FAMILY_TIER_RATE_COLUMNS
    ]
    min_expr = func.nullif(func.least(*[func.coalesce(col, min_sentinel) for col in valid_cols]), min_sentinel)
    max_expr = func.nullif(func.greatest(*[func.coalesce(col, max_sentinel) for col in valid_cols]), max_sentinel)
    return min_expr, max_expr


def _local_price_scope_conditions(
    plan_prices_table: Any,
    scope: LocalPriceScope,
    *,
    paired_rating_area_clause: Callable[..., Any],
) -> list[Any]:
    conditions: list[Any] = [plan_prices_table.c.plan_id.isnot(None)]
    if scope.year is not None:
        conditions.append(plan_prices_table.c.year == scope.year)
    if scope.state:
        conditions.append(plan_prices_table.c.state == scope.state)
    elif scope.zip_states:
        conditions.append(any_string_filter(plan_prices_table.c.state, scope.zip_states, "local_cte_zip_states"))
    if scope.rating_area:
        conditions.append(plan_prices_table.c.rating_area_id == scope.rating_area)
    elif scope.zip_rating_areas_by_state:
        conditions.append(
            paired_rating_area_clause(
                plan_prices_table.c.state,
                scope.zip_rating_areas_by_state,
                "local_cte_ra",
                all_states=scope.zip_states,
            )
        )
    if scope.age is not None:
        conditions.append(effective_age_band_clause(plan_prices_table, scope.age))
    return conditions


def build_active_effective_date_exprs(plan_prices_table: Any, as_of_date: date) -> tuple[Any, Any]:
    """Build SQL window expressions selecting the active effective date as of as_of_date, or nearest upcoming."""
    partition = (plan_prices_table.c.plan_id, plan_prices_table.c.year, plan_prices_table.c.rating_area_id)
    eff_col = plan_prices_table.c.rate_effective_date
    exp_col = plan_prices_table.c.rate_expiration_date
    active_eff = func.max(
        case((and_(eff_col <= as_of_date, or_(exp_col.is_(None), exp_col >= as_of_date)), eff_col), else_=None)
    ).over(partition_by=partition)
    future_eff = func.min(case((eff_col > as_of_date, eff_col), else_=None)).over(partition_by=partition)
    latest_eff = func.max(eff_col).over(partition_by=partition)
    chosen_eff = func.coalesce(active_eff, future_eff, latest_eff)
    return eff_col, chosen_eff


def _local_price_min_max_exprs(windowed: Any, scope: LocalPriceScope) -> tuple[Any, Any]:
    if scope.is_tobacco:
        indiv_min = func.coalesce(func.min(windowed.c.explicit_tobacco_rate), func.min(windowed.c.non_tobacco_rate))
        indiv_max = func.coalesce(func.max(windowed.c.explicit_tobacco_rate), func.max(windowed.c.non_tobacco_rate))
    else:
        indiv_min = func.min(windowed.c.non_tobacco_rate)
        indiv_max = func.max(windowed.c.non_tobacco_rate)
    if scope.age is not None:
        return cast(indiv_min, Float), cast(indiv_max, Float)
    return (
        cast(func.coalesce(indiv_min, func.min(windowed.c.tier_min)), Float),
        cast(func.coalesce(indiv_max, func.max(windowed.c.tier_max)), Float),
    )


def _build_local_price_windowed_subquery(
    plan_prices_table: Any,
    scope: LocalPriceScope,
    *,
    paired_rating_area_clause: Callable[..., Any],
    candidate_plans: Any | None,
) -> Any:
    as_of = scope.as_of_date or date.today()
    conditions = _local_price_scope_conditions(
        plan_prices_table, scope, paired_rating_area_clause=paired_rating_area_clause
    )
    eff_col, chosen_eff = build_active_effective_date_exprs(plan_prices_table, as_of)
    tier_min, tier_max = _family_tier_rate_bounds(plan_prices_table, is_tobacco=scope.is_tobacco)
    partition = (plan_prices_table.c.plan_id, plan_prices_table.c.year, plan_prices_table.c.rating_area_id)
    age_tier = _age_band_specificity_expr(plan_prices_table, scope.age) if scope.age is not None else literal(1)
    min_age_tier = func.min(age_tier).over(partition_by=partition) if scope.age is not None else literal(1)
    source_from = (
        plan_prices_table.join(
            candidate_plans,
            and_(
                plan_prices_table.c.plan_id == candidate_plans.c.plan_id,
                plan_prices_table.c.year == candidate_plans.c.year,
            ),
        )
        if candidate_plans is not None
        else plan_prices_table
    )
    return (
        select(
            plan_prices_table.c.plan_id.label("plan_id"),
            plan_prices_table.c.year.label("year"),
            eff_col.label("rate_effective_date"),
            chosen_eff.label("chosen_rate_effective_date"),
            age_tier.label("age_tier"),
            min_age_tier.label("min_age_tier"),
            scoped_individual_rate_expr(plan_prices_table, is_tobacco=False).label("non_tobacco_rate"),
            scoped_individual_rate_expr(plan_prices_table, is_tobacco=True).label("explicit_tobacco_rate"),
            tier_min.label("tier_min"),
            tier_max.label("tier_max"),
        )
        .select_from(source_from)
        .where(and_(*conditions))
        .subquery("local_price_windowed")
    )


def build_local_price_stats_cte(
    plan_prices_table: Any,
    scope: LocalPriceScope,
    *,
    paired_rating_area_clause: Callable[..., Any],
    candidate_plans: Any | None = None,
) -> Any:
    """Build a set-based CTE aggregating active-window local per-plan monthly premiums for candidate plans."""
    windowed = _build_local_price_windowed_subquery(
        plan_prices_table,
        scope,
        paired_rating_area_clause=paired_rating_area_clause,
        candidate_plans=candidate_plans,
    )
    selected_window = and_(
        or_(
            windowed.c.chosen_rate_effective_date.is_(None),
            windowed.c.rate_effective_date == windowed.c.chosen_rate_effective_date,
        ),
        windowed.c.age_tier == windowed.c.min_age_tier,
    )
    local_min, local_max = _local_price_min_max_exprs(windowed, scope)
    return (
        select(
            windowed.c.plan_id.label("plan_id"),
            windowed.c.year.label("year"),
            local_min.label("local_premium_min"),
            local_max.label("local_premium_max"),
        )
        .where(selected_window)
        .group_by(windowed.c.plan_id, windowed.c.year)
        .cte("local_price_stats")
    )


def build_plan_order_expressions(
    *,
    order_by: str,
    order: str,
    plan_table: Any,
    summary_table: Any,
    local_price_cte: Any | None,
) -> tuple[Any, list[Any]]:
    """Return primary and deterministic tie-breaker ORDER BY expressions for plan search."""
    prem_min_col = local_price_cte.c.local_premium_min if local_price_cte is not None else summary_table.c.premium_min
    prem_max_col = local_price_cte.c.local_premium_max if local_price_cte is not None else summary_table.c.premium_max
    order_col_by_name = {
        "plan_id": plan_table.c.plan_id,
        "marketing_name": plan_table.c.marketing_name,
        "state": plan_table.c.state,
        "year": plan_table.c.year,
        "issuer_id": plan_table.c.issuer_id,
        "deductible": summary_table.c.deductible_inn_individual,
        "moop": summary_table.c.moop_inn_individual,
        "premium_min": prem_min_col,
        "premium_max": prem_max_col,
    }
    selected_col = order_col_by_name.get(order_by, plan_table.c.plan_id)
    primary_expr = selected_col.desc() if order == "desc" else selected_col.asc()
    if order_by in _NULLS_LAST_ORDER_KEYS:
        primary_expr = primary_expr.nullslast()
    secondary_exprs: list[Any] = []
    if selected_col is not plan_table.c.plan_id:
        secondary_exprs.append(plan_table.c.plan_id.asc())
    if selected_col is not plan_table.c.year:
        secondary_exprs.append(plan_table.c.year.desc())
    return primary_expr, secondary_exprs


def build_per_issuer_ranked_cte(
    filtered_plans: Any,
    *,
    plan_table: Any,
    summary_table: Any,
    local_price_cte: Any | None,
    primary_order: Any,
    secondary_order: list[Any],
    top_plans_per_issuer: int,
) -> Any:
    """Rank filtered plans per issuer and year using ROW_NUMBER() before pagination and total counting."""
    join_from = plan_table.join(
        filtered_plans,
        and_(plan_table.c.plan_id == filtered_plans.c.plan_id, plan_table.c.year == filtered_plans.c.year),
    ).join(
        summary_table,
        and_(summary_table.c.plan_id == filtered_plans.c.plan_id, summary_table.c.year == filtered_plans.c.year),
    )
    if local_price_cte is not None:
        join_from = join_from.outerjoin(
            local_price_cte,
            and_(
                local_price_cte.c.plan_id == filtered_plans.c.plan_id,
                local_price_cte.c.year == filtered_plans.c.year,
            ),
        )
    issuer_partition_key = func.coalesce(cast(plan_table.c.issuer_id, String), plan_table.c.plan_id)
    issuer_rank = func.row_number().over(
        partition_by=(issuer_partition_key, plan_table.c.year),
        order_by=(primary_order, *secondary_order),
    )
    ranked_subq = (
        select(
            filtered_plans.c.plan_id.label("plan_id"),
            filtered_plans.c.year.label("year"),
            issuer_rank.label("issuer_rank"),
        )
        .select_from(join_from)
        .subquery("issuer_ranked_plans")
    )
    return (
        select(ranked_subq.c.plan_id.label("plan_id"), ranked_subq.c.year.label("year"))
        .where(ranked_subq.c.issuer_rank <= top_plans_per_issuer)
        .cte("top_per_issuer_plans")
    )


def _valid_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    if parsed <= 0.0 or parsed >= MAX_VALID_ACA_RATE:
        return None
    return round(parsed, 2)


def _is_tobacco_only_row(row_map: dict[str, Any]) -> bool:
    tobacco_text = str(row_map.get("tobacco") or "").strip().lower()
    return tobacco_text in _TOBACCO_ONLY_LABELS


def _parse_row_date(raw_date: Any) -> date | None:
    if raw_date is None:
        return None
    if isinstance(raw_date, datetime):
        return raw_date.date()
    if isinstance(raw_date, date):
        return raw_date
    text_val = str(raw_date).strip()[:10]
    if not text_val:
        return None
    try:
        return date.fromisoformat(text_val)
    except ValueError:
        return None


def _chosen_effective_date_for_group(group_rows: list[dict[str, Any]], as_of: date) -> date | None:
    active_dates: list[date] = []
    future_dates: list[date] = []
    all_dates: list[date] = []
    for row_map in group_rows:
        eff = _parse_row_date(row_map.get("rate_effective_date"))
        if eff is None:
            continue
        exp = _parse_row_date(row_map.get("rate_expiration_date"))
        all_dates.append(eff)
        if eff <= as_of and (exp is None or exp >= as_of):
            active_dates.append(eff)
        elif eff > as_of:
            future_dates.append(eff)
    if active_dates:
        return max(active_dates)
    if future_dates:
        return min(future_dates)
    return max(all_dates) if all_dates else None


def _filter_active_effective_rows(
    rows: list[dict[str, Any]], *, as_of_date: date | None = None
) -> list[dict[str, Any]]:
    as_of = as_of_date or date.today()
    rows_by_area: dict[tuple[str, Any, str], list[dict[str, Any]]] = {}
    for row_map in rows:
        plan_id = row_map.get("plan_id")
        plan_year = row_map.get("year")
        if not plan_id or plan_year is None:
            continue
        area_key = (plan_id, plan_year, str(row_map.get("rating_area_id") or "").strip())
        rows_by_area.setdefault(area_key, []).append(row_map)
    kept_rows: list[dict[str, Any]] = []
    for group_rows in rows_by_area.values():
        chosen_eff = _chosen_effective_date_for_group(group_rows, as_of)
        if chosen_eff is None:
            kept_rows.extend(group_rows)
            continue
        for row_map in group_rows:
            if _parse_row_date(row_map.get("rate_effective_date")) == chosen_eff:
                kept_rows.append(row_map)
    return kept_rows


def _accumulate_price_row(bucket: dict[str, Any], row_map: dict[str, Any], *, is_tobacco: bool) -> None:
    area_val = str(row_map.get("rating_area_id") or "").strip()
    if area_val:
        bucket["rating_areas"].add(area_val)
    indiv_val = _valid_float(row_map.get("individual_rate"))
    tobacco_val = _valid_float(row_map.get("individual_tobacco_rate"))
    is_tob_only = _is_tobacco_only_row(row_map)
    if tobacco_val is not None:
        bucket["tobacco_values"].append(tobacco_val)
    elif is_tob_only and indiv_val is not None:
        bucket["tobacco_values"].append(indiv_val)
    if indiv_val is not None and not is_tob_only:
        bucket["non_tobacco_values"].append(indiv_val)
    if is_tobacco or not is_tob_only:
        for tier_col in FAMILY_TIER_RATE_COLUMNS:
            tier_val = _valid_float(row_map.get(tier_col))
            if tier_val is not None:
                bucket["tier_values"].append(tier_val)


def collect_scoped_price_bounds(
    query_result: Any,
    *,
    row_to_dict: Callable[[Any], dict[str, Any]],
    result_rows: Callable[[Any], list[Any]],
    is_tobacco: bool = False,
    age: int | None = None,
    as_of_date: date | None = None,
) -> dict[tuple[str, Any], dict[str, Any]]:
    """Aggregate active-window clean non-tobacco individual bounds, tobacco bounds, and rating areas."""
    raw_maps = [row_to_dict(raw_row) for raw_row in result_rows(query_result)]
    active_maps = _filter_active_effective_rows(raw_maps, as_of_date=as_of_date)
    scoped_maps = filter_age_specific_price_rows(active_maps, age)
    accum_by_key: dict[tuple[str, Any], dict[str, Any]] = {}
    for row_map in scoped_maps:
        plan_key = (row_map["plan_id"], row_map["year"])
        bucket = accum_by_key.setdefault(
            plan_key,
            {"non_tobacco_values": [], "tobacco_values": [], "tier_values": [], "rating_areas": set()},
        )
        _accumulate_price_row(bucket, row_map, is_tobacco=is_tobacco)

    bounds_by_plan: dict[tuple[str, Any], dict[str, Any]] = {}
    for plan_key, bucket in accum_by_key.items():
        if is_tobacco and bucket["tobacco_values"]:
            primary_values = bucket["tobacco_values"]
            rate_basis = "individual_tobacco"
        elif bucket["non_tobacco_values"]:
            primary_values = bucket["non_tobacco_values"]
            rate_basis = "individual_non_tobacco"
        elif bucket["tier_values"]:
            primary_values = bucket["tier_values"]
            rate_basis = "family_tier"
        else:
            continue
        entry_map: dict[str, Any] = {
            "min": min(primary_values),
            "max": max(primary_values),
            "rate_basis": rate_basis,
            "rating_area_ids": sorted(bucket["rating_areas"]),
        }
        if bucket["tobacco_values"]:
            entry_map["tobacco_min"] = min(bucket["tobacco_values"])
            entry_map["tobacco_max"] = max(bucket["tobacco_values"])
        bounds_by_plan[plan_key] = entry_map
    return bounds_by_plan


def resolve_row_rating_area(
    plan_state: Any,
    *,
    explicit_rating_area: str | None,
    zip_rating_areas_by_state: dict[str, list[str]],
    price_rating_areas: list[str] | None = None,
) -> str | None:
    """Return a deterministic single rating_area_id for one plan row, or None when ambiguous."""
    if explicit_rating_area:
        return explicit_rating_area
    state_code = str(plan_state or "").strip().upper()
    state_areas = zip_rating_areas_by_state.get(state_code, []) if state_code else []
    if len(state_areas) == 1:
        return state_areas[0]
    if price_rating_areas and len(price_rating_areas) == 1:
        return price_rating_areas[0]
    return None


def resolved_rating_area_list(
    explicit_rating_area: str | None,
    zip_rating_areas_by_state: dict[str, list[str]],
) -> list[str]:
    """Return sorted deduplicated rating area identifiers resolved for the current search request."""
    if explicit_rating_area:
        return [explicit_rating_area]
    area_set = {area for area_list in zip_rating_areas_by_state.values() for area in area_list if area}
    return sorted(area_set)


def apply_scoped_price_bounds(
    result_lookup: dict[tuple[str, Any], dict[str, Any]],
    price_bounds_by_plan: dict[tuple[str, Any], dict[str, Any]],
    *,
    scope: LocalPriceScope,
) -> None:
    """Attach clean scoped price_range, rating_area_id, local_monthly_premium, and tobacco_price_range."""
    zip_areas = scope.zip_rating_areas_by_state or {}
    for plan_key, plan_dict in result_lookup.items():
        price_info = price_bounds_by_plan.get(plan_key)
        row_area = resolve_row_rating_area(
            plan_dict.get("state"),
            explicit_rating_area=scope.rating_area,
            zip_rating_areas_by_state=zip_areas,
            price_rating_areas=price_info.get("rating_area_ids") if price_info else None,
        )
        if row_area is not None:
            plan_dict["rating_area_id"] = row_area
        if not price_info:
            continue
        plan_dict["price_range"] = {"min": price_info["min"], "max": price_info["max"]}
        plan_dict["rate_basis"] = price_info["rate_basis"]
        if (
            scope.has_local_scope
            and scope.age is not None
            and price_info["rate_basis"] != "family_tier"
            and price_info["min"] == price_info["max"]
        ):
            plan_dict["local_monthly_premium"] = price_info["min"]
        if "tobacco_min" in price_info:
            plan_dict["tobacco_price_range"] = {
                "min": price_info["tobacco_min"],
                "max": price_info["tobacco_max"],
            }


FIND_PLAN_SUMMARY_FIELD_NAMES = (
    "market_coverage",
    "is_on_exchange",
    "is_off_exchange",
    "is_hsa",
    "is_dental_only",
    "is_catastrophic",
    "deductible_inn_individual",
    "moop_inn_individual",
    "has_adult_dental",
    "has_child_dental",
    "has_adult_vision",
    "has_child_vision",
    "telehealth_supported",
    "premium_min",
    "premium_max",
    "plan_type",
    "metal_level",
    "csr_variation",
)


def hydrate_find_plan_rows(
    plans_rows: list[Any],
    *,
    row_to_dict: Callable[[Any], dict[str, Any]],
    normalize_attributes: Callable[[Any], dict[str, Any]],
    summary_attributes_to_dict: Callable[[Any], dict[str, Any]],
    summary_benefits_to_dict: Callable[[Any], dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[tuple[str, Any]], dict[tuple[str, Any], dict[str, Any]]]:
    """Hydrate paginated plan search rows from Plan + PlanSearchSummary query output."""
    plan_results: list[dict[str, Any]] = []
    plan_keys: list[tuple[str, Any]] = []
    result_lookup: dict[tuple[str, Any], dict[str, Any]] = {}
    for row in plans_rows:
        row_dict = row_to_dict(row)
        plan_id = row_dict.get("plan_id")
        if not plan_id:
            continue
        plan_dict = {key: value for key, value in row_dict.items() if key not in {"attributes", "plan_benefits"}}
        plan_dict["attributes"] = normalize_attributes(summary_attributes_to_dict(row_dict.get("attributes")))
        plan_dict["plan_benefits"] = summary_benefits_to_dict(row_dict.get("plan_benefits"))
        plan_dict["price_range"] = {
            "min": row_dict.get("premium_min"),
            "max": row_dict.get("premium_max"),
        }
        plan_results.append(plan_dict)
        plan_key = (plan_dict["plan_id"], plan_dict["year"])
        plan_keys.append(plan_key)
        result_lookup[plan_key] = plan_dict
    return plan_results, plan_keys, result_lookup


def _variant_priority(entry: Any) -> int:
    if not isinstance(entry, dict):
        return 0
    full_id = str(entry.get("full_plan_id") or "").strip()
    if full_id.endswith("-01"):
        return 2
    if full_id.endswith("-00"):
        return 1
    return 0


def sort_entries_standard_variant_last(entries: list[Any]) -> list[Any]:
    """Order summary JSON entries so off-exchange -00 and standard -01 variants overwrite CSR variants."""
    return sorted(entries, key=_variant_priority)


@dataclass(frozen=True)
class PlanSearchCteInputs:
    """Bundled table handles, filters, and pricing scope for building plan-search CTEs."""

    plan_table: Any
    summary_table: Any
    plan_prices_table: Any
    plan_filters: list[Any]
    summary_filters: list[Any]
    price_scope: LocalPriceScope
    wants_local_price_cte: bool
    has_narrow_scope: bool
    premium_min: float | None
    premium_max: float | None
    paired_rating_area_clause: Callable[..., Any]


def _price_range_clauses(
    summary_table: Any, local_price_cte: Any | None, premium_min: float | None, premium_max: float | None
) -> list[Any]:
    clauses: list[Any] = []
    if premium_min is not None:
        target = local_price_cte.c.local_premium_min if local_price_cte is not None else summary_table.c.premium_min
        clauses.append(target >= premium_min)
    if premium_max is not None:
        target = local_price_cte.c.local_premium_max if local_price_cte is not None else summary_table.c.premium_max
        clauses.append(target <= premium_max)
    return clauses


def build_plan_search_ctes(inputs: PlanSearchCteInputs) -> tuple[Any, Any | None, list[dict[str, str]]]:
    """Build candidate, scoped local-price, and filtered plan CTEs without unbounded nationwide scans."""
    extra_warnings: list[dict[str, str]] = []
    if inputs.wants_local_price_cte and not inputs.has_narrow_scope:
        extra_warnings.append(
            {
                "code": "local_pricing_scope_required",
                "message": "Specify state, zip_code, rating_area, issuer_id, or plan_id to filter or sort by exact local premiums; using plan summary premiums.",
            }
        )
    join_condition = and_(
        inputs.plan_table.c.plan_id == inputs.summary_table.c.plan_id,
        inputs.plan_table.c.year == inputs.summary_table.c.year,
    )
    base_join = inputs.plan_table.join(inputs.summary_table, join_condition)
    pre_price_filters = inputs.plan_filters + inputs.summary_filters
    candidate_stmt = select(
        inputs.plan_table.c.plan_id.label("plan_id"), inputs.plan_table.c.year.label("year")
    ).select_from(base_join)
    if pre_price_filters:
        candidate_stmt = candidate_stmt.where(and_(*pre_price_filters))

    local_price_cte = (
        build_local_price_stats_cte(
            inputs.plan_prices_table,
            inputs.price_scope,
            paired_rating_area_clause=inputs.paired_rating_area_clause,
            candidate_plans=candidate_stmt.distinct().cte("candidate_plans"),
        )
        if (inputs.wants_local_price_cte and inputs.has_narrow_scope)
        else None
    )
    price_range_filters = _price_range_clauses(
        inputs.summary_table, local_price_cte, inputs.premium_min, inputs.premium_max
    )
    if price_range_filters and local_price_cte is not None:
        filtered_join = base_join.outerjoin(
            local_price_cte,
            and_(
                local_price_cte.c.plan_id == inputs.plan_table.c.plan_id,
                local_price_cte.c.year == inputs.plan_table.c.year,
            ),
        )
        filtered_plan_stmt = (
            select(inputs.plan_table.c.plan_id.label("plan_id"), inputs.plan_table.c.year.label("year"))
            .select_from(filtered_join)
            .where(and_(*(pre_price_filters + price_range_filters)))
        )
    elif price_range_filters:
        filtered_plan_stmt = candidate_stmt.where(and_(*price_range_filters))
    else:
        filtered_plan_stmt = candidate_stmt
    return filtered_plan_stmt.distinct().cte("filtered_plans"), local_price_cte, extra_warnings


def build_find_plan_response_body(
    *,
    total: int,
    pagination: tuple[int, int, int],
    results: list[dict[str, Any]],
    issuers: list[dict[str, Any]],
    facets: dict[str, Any],
    applied_filters: dict[str, Any],
    warnings: list[dict[str, str]],
    resolved_areas: list[str] | None,
) -> dict[str, Any]:
    """Assemble the final JSON response envelope for GET /api/v1/plan/search."""
    page, limit, offset = pagination
    response_map: dict[str, Any] = {
        "total": total,
        "page": page,
        "limit": limit,
        "offset": offset,
        "results": results,
        "issuers": issuers,
        "facets": facets,
        "applied_filters": applied_filters,
        "warnings": warnings,
    }
    if resolved_areas is not None:
        response_map["resolved_rating_areas"] = resolved_areas
    return response_map
