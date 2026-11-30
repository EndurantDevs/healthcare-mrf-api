# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Sweep Ameritas dental network search windows across all US jurisdictions."""

import math
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from process.ameritas_directory_normalization import (
    NETWORK_SLUGS,
    SPECIALTY_CODES,
    clean_field_text,
)
from process.ameritas_directory_store import sanitize_provider_row
from process.delta_dental_directory_capture import _capture_parallel
from process.guardian_directory_geography import JURISDICTIONS, validate_region_coverage
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import GeoTile, distance_miles
from process.vsp_directory_http import strict_json

RADII = (1, 2, 5, 10, 20, 50, 100, 150, 200)
_CARD_LIMIT = 200
_ROW_LIMIT = 400
_MAX_CONCURRENCY = 128
_MAX_PLAN_BYTES = 8 * 1024 * 1024

_NETWORK_BY_LABEL = {
    "Classic (PPO)": ("classic-ppo", "Classic (PPO)", "isClassic"),
    "Classic": ("classic-ppo", "Classic (PPO)", "isClassic"),
    "Classic (PPO) & Plus": ("classic-ppo-plus", "Classic (PPO) & Plus", "isClassicPlus"),
    "Classic & Plus": ("classic-ppo-plus", "Classic (PPO) & Plus", "isClassicPlus"),
    "Platinum (Coinsurance)": ("platinum-coinsurance", "Platinum (Coinsurance)", "isPlatinumCoinsurance"),
    "Value": ("value", "Value", "isValue"),
    "Prime Classic (PPO)": ("prime-classic-ppo", "Prime Classic (PPO)", "isPrimeClassic"),
    "Platinum (Copay)": ("platinum-copay", "Platinum (Copay)", "isPlatinumCopay"),
    "Gold": ("gold", "Gold", "isGold"),
}
_FLAG_BY_API_NETWORK = {api_net: flag for _slug, api_net, flag in _NETWORK_BY_LABEL.values()}


@dataclass(frozen=True)
class SearchRegion:
    state: str
    zip_code: str
    tile: GeoTile


@dataclass(frozen=True)
class SearchPlan:
    root: Path
    regions: tuple[SearchRegion, ...]
    networks: tuple[str, ...]
    requests_per_second: float
    max_origin_requests: int
    identity: str
    max_concurrency: int = 1


def _parse_region(entry_by_field):
    if not isinstance(entry_by_field, dict) or entry_by_field.keys() != {"state", "zip_code", "bounds"}:
        raise ValueError("ameritas_directory_region_invalid")
    state, zip_code, bounds = entry_by_field["state"], entry_by_field["zip_code"], entry_by_field["bounds"]
    if not isinstance(state, str) or state not in JURISDICTIONS:
        raise ValueError("ameritas_directory_region_invalid")
    if not isinstance(zip_code, str) or re.fullmatch(r"[0-9]{5}", zip_code) is None:
        raise ValueError("ameritas_directory_region_invalid")
    if type(bounds) is not list or len(bounds) != 4:
        raise ValueError("ameritas_directory_region_invalid")
    return SearchRegion(state, zip_code, GeoTile(*bounds))


def _parse_networks(entries):
    if not isinstance(entries, list) or not entries:
        raise ValueError("ameritas_directory_networks_invalid")
    allowed_slugs = set(NETWORK_SLUGS)
    slugs = []
    for slug in entries:
        if type(slug) is not str or slug not in allowed_slugs:
            raise ValueError("ameritas_directory_networks_invalid")
        slugs.append(slug)
    if len(set(slugs)) != len(slugs):
        raise ValueError("ameritas_directory_networks_duplicate")
    return tuple(slugs)


def load_plan(path, root):
    """Validate the bounded worker plan and require complete 56-jurisdiction coverage."""
    with path.open("rb") as stream:
        raw_bytes = stream.read(_MAX_PLAN_BYTES + 1)
    if len(raw_bytes) > _MAX_PLAN_BYTES:
        raise ValueError("ameritas_directory_plan_too_large")
    plan_by_field = strict_json(raw_bytes)
    if type(plan_by_field) is not dict or plan_by_field.keys() - {"max_concurrency"} != {
        "regions",
        "networks",
        "requests_per_second",
        "max_origin_requests",
    }:
        raise ValueError("ameritas_directory_plan_invalid")
    concurrency = plan_by_field.get("max_concurrency", 1)
    if type(concurrency) is not int or not 1 <= concurrency <= _MAX_CONCURRENCY:
        raise ValueError("ameritas_directory_concurrency_invalid")
    rate = plan_by_field["requests_per_second"]
    budget = plan_by_field["max_origin_requests"]
    region_entries = plan_by_field["regions"]
    if type(rate) not in (int, float) or not math.isfinite(rate) or not 0 < rate <= 100:
        raise ValueError("ameritas_directory_rate_invalid")
    if not isinstance(region_entries, list) or not region_entries:
        raise ValueError("ameritas_directory_regions_missing")
    regions = tuple(_parse_region(entry) for entry in region_entries)
    if len(set(regions)) != len(regions) or {region.state for region in regions} != JURISDICTIONS:
        raise ValueError("ameritas_directory_jurisdiction_coverage_incomplete")
    networks = _parse_networks(plan_by_field["networks"])
    if type(budget) is not int or budget < len(regions) + len(JURISDICTIONS) + 1:
        raise ValueError("ameritas_directory_budget_invalid")
    validate_region_coverage(regions)
    return SearchPlan(root, regions, networks, float(rate), budget, canonical_json(plan_by_field), concurrency)


def _extent(tile):
    lat_c, lon_c = tile.center
    return max(
        distance_miles(lat_c, lon_c, corner_lat, corner_lon)
        for corner_lat in (tile.south, tile.north)
        for corner_lon in (tile.west, tile.east)
    )


def _offset_point(center, east_miles, north_miles):
    lat_rad, lon_rad = map(math.radians, center)
    delta = math.hypot(east_miles, north_miles) / 3958.7613
    if delta == 0.0:
        return round(center[0], 6), round(center[1], 6)
    bearing = math.atan2(east_miles, north_miles)
    target_lat = math.asin(
        math.sin(lat_rad) * math.cos(delta) + math.cos(lat_rad) * math.sin(delta) * math.cos(bearing)
    )
    target_lon = lon_rad + math.atan2(
        math.sin(bearing) * math.sin(delta) * math.cos(lat_rad),
        math.cos(delta) - math.sin(lat_rad) * math.sin(target_lat),
    )
    return round(math.degrees(target_lat), 6), round((math.degrees(target_lon) + 180.0) % 360.0 - 180.0, 6)


def search_query(region, center, radius, api_network, extra_by_field=None):
    """Build deterministic query parameters for /api/search/public."""
    lat_val, lon_val = center
    query_by_field = {
        "searchType": "distance",
        "network": api_network,
        "distance": str(int(radius)),
        "latitude": f"{lat_val:.6f}",
        "longitude": f"{lon_val:.6f}",
        "state": region.state,
        "zipCode": region.zip_code,
        "optOut": "false",
    }
    if extra_by_field:
        query_by_field.update(extra_by_field)
    return query_by_field


def _verified_row_position(cleaned_by_field, center, radius):
    lat_raw, lon_raw = cleaned_by_field.get("latitude"), cleaned_by_field.get("longitude")
    if type(lat_raw) not in (int, float, str) or type(lon_raw) not in (int, float, str):
        return None
    try:
        lat_val, lon_val = float(lat_raw), float(lon_raw)
    except ValueError, OverflowError:
        return None
    if not (-90.0 <= lat_val <= 90.0 and -180.0 <= lon_val <= 180.0):
        return None
    if distance_miles(center[0], center[1], lat_val, lon_val) <= radius * 1.02 + 0.15:
        return (cleaned_by_field["ain"], lat_val, lon_val)
    return None


def parse_search_response(response_by_field, center, radius):
    """Validate one /api/search/public payload and flatten top-level + grouped rows."""
    if not isinstance(response_by_field, dict):
        raise ValueError("ameritas_directory_search_response_invalid")
    avail = response_by_field.get("availableProvidersCount")
    final_cnt = response_by_field.get("finalProvidersCount")
    cards = response_by_field.get("providers")
    if avail == 0 and cards is None:
        cards = []
    if (
        type(avail) is not int
        or avail < 0
        or type(final_cnt) is not int
        or final_cnt < 0
        or not isinstance(cards, list)
        or len(cards) > _CARD_LIMIT
        or (avail == 0 and (final_cnt != 0 or len(cards) != 0))
    ):
        raise ValueError("ameritas_directory_search_response_invalid")
    cleaned_rows = []
    positions = []
    seen_ains = set()
    for card in cards:
        if not isinstance(card, dict):
            raise ValueError("ameritas_directory_search_card_invalid")
        grouped = card.get("groupedProviders") or []
        if not isinstance(grouped, list):
            raise ValueError("ameritas_directory_grouped_providers_invalid")
        for raw_member in (card, *grouped):
            cleaned_by_field = sanitize_provider_row(raw_member)
            ain = cleaned_by_field["ain"]
            if ain in seen_ains:
                continue
            seen_ains.add(ain)
            cleaned_rows.append(cleaned_by_field)
            pos = _verified_row_position(cleaned_by_field, center, radius)
            if pos is not None:
                positions.append(pos)
    return avail, final_cnt, len(cards), cleaned_rows, positions


def _is_response_complete(avail, final_cnt, card_count, cleaned_rows, positions):
    if avail == 0 and final_cnt == 0 and card_count == 0:
        return True
    return (
        card_count < _CARD_LIMIT
        and final_cnt < _ROW_LIMIT
        and len(cleaned_rows) == avail
        and final_cnt == avail
        and len(positions) == len(cleaned_rows)
    )


def _active_api_networks_for_state(rules_by_field, selected_slugs):
    rule_body = rules_by_field.get("businessRule") if isinstance(rules_by_field, dict) else None
    raw_networks = rule_body.get("networks") if isinstance(rule_body, dict) else None
    if not isinstance(raw_networks, list):
        raise ValueError("ameritas_directory_business_rules_invalid")
    slug_set = set(selected_slugs)
    api_by_slug = {}
    for label in raw_networks:
        if not isinstance(label, str) or label.strip() not in _NETWORK_BY_LABEL:
            raise ValueError("ameritas_directory_network_unknown")
        slug, api_network, _flag = _NETWORK_BY_LABEL[label.strip()]
        if slug in slug_set:
            api_by_slug[slug] = api_network
    if "classic-ppo-plus" in api_by_slug and "classic-ppo" in api_by_slug:
        del api_by_slug["classic-ppo"]
    return tuple(api_by_slug[slug] for slug in NETWORK_SLUGS if slug in api_by_slug)


async def _run_limited(work_items, limit, request, operation):
    failures = []

    async def guarded_request(kind, fields_by_name):
        """Stop queued origin work once any lane has failed."""
        if failures:
            raise failures[0]
        return await request(kind, fields_by_name)

    async def run_one(work_item, _worker_id):
        """Retain the first failure while already admitted work drains."""
        if failures:
            raise failures[0]
        try:
            await operation(work_item, guarded_request)
        except Exception as error:
            if not failures:
                failures.append(error)
            raise failures[0]

    async for _ in _capture_parallel(work_items, limit, run_one):
        continue


@dataclass(frozen=True)
class _UnitWindowContext:
    capture: object
    region: SearchRegion
    api_network: str
    parent_scope: str
    request: object


async def _probe_specialty_filter(unit_ctx, spec_code, center, extra_by_field, spec_scope):
    merged_by_field = {"specialties": spec_code, **(extra_by_field or {})}
    query_by_field = search_query(unit_ctx.region, center, 1, unit_ctx.api_network, merged_by_field)
    avail, final_cnt, card_count, cleaned_rows, positions = parse_search_response(
        await unit_ctx.request("search", query_by_field), center, 1
    )
    unit_ctx.capture.record_providers(unit_ctx.parent_scope, cleaned_rows, positions)
    unit_ctx.capture.record_providers(spec_scope, (), positions)
    is_complete = _is_response_complete(avail, final_cnt, card_count, cleaned_rows, positions)
    return avail, is_complete, {entry["ain"] for entry in cleaned_rows}


def _dense_refinement_probes(center):
    probes = [
        (center, {"genders": "M"}),
        (center, {"genders": "F"}),
        (center, {"isOpenWeekends": "true"}),
    ]
    for east, north in ((-0.45, -0.45), (-0.45, 0.45), (0.45, -0.45), (0.45, 0.45)):
        pt = _offset_point(center, east, north)
        probes.append((pt, {"genders": "M"}))
        probes.append((pt, {"genders": "F"}))
    for step in range(12):
        angle = math.tau * step / 12.0
        pt = _offset_point(center, 1.30 * math.sin(angle), 1.30 * math.cos(angle))
        probes.append((pt, {"genders": "M"}))
        probes.append((pt, {"genders": "F"}))
    return probes


async def _can_reconcile_dense_specialty(unit_ctx, spec_code, center, spec_avail, spec_ains, spec_scope):
    if unit_ctx.capture.is_count_reconciled(spec_scope, center, 1, spec_ains, spec_avail):
        return True
    for pt, extra_by_field in _dense_refinement_probes(center):
        await _probe_specialty_filter(unit_ctx, spec_code, pt, extra_by_field, spec_scope)
        if unit_ctx.capture.is_count_reconciled(spec_scope, center, 1, spec_ains, spec_avail):
            return True
    await _probe_additional_office_providers(unit_ctx, spec_code, center, spec_scope)
    return unit_ctx.capture.is_count_reconciled(spec_scope, center, 1, spec_ains, spec_avail)


async def _probe_additional_office_providers(unit_ctx, spec_code, center, spec_scope):
    flag_field = _FLAG_BY_API_NETWORK[unit_ctx.api_network]
    for office_query_by_field in unit_ctx.capture.multi_dentist_offices_in_circle(center, 1.02):
        raw_list = await unit_ctx.request("additional", office_query_by_field)
        if not isinstance(raw_list, list):
            raise ValueError("ameritas_directory_additional_response_invalid")
        cleaned_entries = []
        parent_positions = []
        spec_positions = []
        for raw_member in raw_list:
            cleaned_by_field = sanitize_provider_row(raw_member)
            cleaned_entries.append(cleaned_by_field)
            pos = _verified_row_position(cleaned_by_field, center, 1.05)
            if pos is not None and cleaned_by_field.get(flag_field):
                parent_positions.append(pos)
                if clean_field_text(cleaned_by_field, "specialtyCode").upper() == spec_code:
                    spec_positions.append(pos)
        unit_ctx.capture.record_providers(unit_ctx.parent_scope, cleaned_entries, parent_positions)
        if spec_positions:
            unit_ctx.capture.record_providers(spec_scope, (), spec_positions)


async def _reconcile_unit_window(
    capture, region, api_network, tile, parent_avail, parent_direct_ains, request, counts_by_outcome
):
    parent_scope = canonical_json([region.state, api_network])
    unit_ctx = _UnitWindowContext(capture, region, api_network, parent_scope, request)
    center = tile.center
    reconciled_ains = set(parent_direct_ains)
    is_all_reconciled = True
    for spec_code in SPECIALTY_CODES:
        spec_scope = canonical_json([region.state, api_network, spec_code])
        spec_avail, is_spec_complete, spec_ains = await _probe_specialty_filter(
            unit_ctx, spec_code, center, None, spec_scope
        )
        if is_spec_complete:
            reconciled_ains.update(spec_ains)
            capture.add_circle(spec_scope, center, (1.0 - 0.05) / 1.01)
            continue
        is_spec_ok = await _can_reconcile_dense_specialty(
            unit_ctx, spec_code, center, spec_avail, spec_ains, spec_scope
        )
        if is_spec_ok:
            reconciled_ains.update(spec_ains)
            capture.add_circle(spec_scope, center, (1.0 - 0.05) / 1.01)
        else:
            is_all_reconciled = False
    if is_all_reconciled and capture.is_count_reconciled(parent_scope, center, 1, reconciled_ains, parent_avail):
        capture.add_circle(parent_scope, center, (1.0 - 0.05) / 1.01)
        capture.clear_gap([parent_scope, tile.bounds])
        counts_by_outcome["reconciled_windows"] += 1
        return
    if capture.covers_tile(parent_scope, tile.center, _extent(tile)):
        capture.clear_gap([parent_scope, tile.bounds])
        counts_by_outcome["covered_by_prior_circle"] += 1
        return
    capture.record_gap([parent_scope, tile.bounds], parent_scope, "unresolved_result_cap", parent_avail)


async def _sweep_tile(capture, region, api_network, tile, request, counts_by_outcome):
    scope = canonical_json([region.state, api_network])
    if capture.is_tile_subtree_covered(scope, tile, _extent):
        counts_by_outcome["covered_by_prior_circle"] += 1
        return
    extent = _extent(tile)
    radius = next((miles for miles in RADII if miles >= extent * 1.01 + 0.05), None)
    if radius is None:
        for child in tile.split():
            await _sweep_tile(capture, region, api_network, child, request, counts_by_outcome)
        return
    query_by_field = search_query(region, tile.center, radius, api_network)
    avail, final_cnt, card_count, cleaned_rows, positions = parse_search_response(
        await request("search", query_by_field), tile.center, radius
    )
    capture.record_providers(scope, cleaned_rows, positions)
    if _is_response_complete(avail, final_cnt, card_count, cleaned_rows, positions):
        capture.add_circle(scope, tile.center, (radius - 0.05) / 1.01)
        counts_by_outcome["complete_windows"] += 1
        return
    counts_by_outcome["capped_windows"] += 1
    direct_ains = {entry["ain"] for entry in cleaned_rows}
    verified_parent_ains = direct_ains if len(positions) == len(cleaned_rows) else set()
    if verified_parent_ains and capture.is_count_reconciled(scope, tile.center, radius, verified_parent_ains, avail):
        capture.add_circle(scope, tile.center, (radius - 0.05) / 1.01)
        counts_by_outcome["reconciled_windows"] += 1
        return
    if radius > 1 or (extent > 0.35 and tile.depth < 20):
        for child in tile.split():
            await _sweep_tile(capture, region, api_network, child, request, counts_by_outcome)
            if verified_parent_ains and capture.is_count_reconciled(
                scope, tile.center, radius, verified_parent_ains, avail
            ):
                capture.add_circle(scope, tile.center, (radius - 0.05) / 1.01)
                counts_by_outcome["reconciled_windows"] += 1
                break
        return
    await _reconcile_unit_window(
        capture, region, api_network, tile, avail, verified_parent_ains, request, counts_by_outcome
    )


async def _discover_state_networks(plan, request):
    networks_by_state = {}

    async def fetch_state(state, guarded_request):
        """Resolve active network selectors for one US state or territory."""
        rules_by_field = await guarded_request("rules", {"state": state, "optOut": "false"})
        networks_by_state[state] = _active_api_networks_for_state(rules_by_field, plan.networks)

    await _run_limited(sorted(JURISDICTIONS), plan.max_concurrency, request, fetch_state)
    return networks_by_state


async def capture_directory(capture, plan, request, cancel_check, progress):
    """Execute the full multi-network Ameritas sweep across all 56 jurisdictions."""
    init_by_field = await request("initialize", {"isPartner": "false"})
    last_updated = clean_field_text(init_by_field, "lastUpdatedDate") if isinstance(init_by_field, dict) else ""
    if not last_updated:
        raise ValueError("ameritas_directory_initialize_invalid")
    capture.set_last_updated(last_updated)

    networks_by_state = await _discover_state_networks(plan, request)
    work_pairs = [
        (region, api_network) for region in plan.regions for api_network in networks_by_state.get(region.state, ())
    ]
    counts_by_outcome = {
        "complete_windows": 0,
        "capped_windows": 0,
        "covered_by_prior_circle": 0,
        "reconciled_windows": 0,
    }
    pair_progress = Counter()

    async def run_pair(pair, guarded_request):
        """Sweep one region and network selector pair in deterministic tile order."""
        region, api_network = pair
        await cancel_check()
        await _sweep_tile(capture, region, api_network, region.tile, guarded_request, counts_by_outcome)
        pair_progress["completed"] += 1
        if pair_progress["completed"] % 15 == 0 or pair_progress["completed"] == len(work_pairs):
            await progress(
                {
                    "ameritas_search": dict(counts_by_outcome),
                    "ameritas_pairs_completed": pair_progress["completed"],
                    "ameritas_pairs_total": len(work_pairs),
                    "jurisdiction": region.state,
                    **capture.progress(),
                }
            )

    await _run_limited(work_pairs, plan.max_concurrency, request, run_pair)
    if capture.has_gaps():
        raise ValueError("ameritas_directory_coverage_incomplete")
    return {
        "coverage_scope": "ameritas_first_party_configured_jurisdiction_bounds",
        "jurisdictions": sorted(JURISDICTIONS),
        "region_count": len(plan.regions),
        "selected_networks": list(plan.networks),
        "state_network_pair_count": len(work_pairs),
        "coverage": counts_by_outcome,
        "requested_concurrency": plan.max_concurrency,
    }
