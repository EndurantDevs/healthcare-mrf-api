# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reconcile the public finder's geographic search windows before publishing an edition."""

import math
import re
import string
from collections import Counter
from dataclasses import dataclass
from itertools import islice
from pathlib import Path
from urllib.parse import urlsplit

from process.delta_dental_directory_capture import _capture_parallel
from process.guardian_directory_facility import facility_observation, uses_facility_name, verify_facility
from process.guardian_directory_geography import JURISDICTIONS, validate_region_coverage
from process.guardian_directory_normalization import (
    GuardianDetailDataError,
    GuardianPractitionerConflict,
    normalize_guardian_detail,
)
from process.guardian_directory_reconcile import is_capped_search_page, is_complete_search_page
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import GeoTile, distance_miles
from process.vsp_directory_http import strict_json

RADII = (2, 5, 10, 20, 50, 100, 150, 200)
_UNIT_RADIUS = 1
_CARD_LIMIT = 150
_MAX_CONCURRENCY = 128
_DETAIL_BATCH_SIZE = 2000
_ALPHA_PREFIXES = tuple(string.ascii_lowercase)
_ALNUM_PREFIXES = tuple(string.ascii_lowercase + string.digits)


@dataclass(frozen=True)
class SearchRegion:
    state: str
    zip_code: str
    tile: GeoTile


@dataclass(frozen=True)
class DetailRecovery:
    """One operator-selected exchange within an existing acquisition."""

    root_run_id: str
    key_sha256: str
    charged_count: int

    @classmethod
    def from_manifest(cls, entry):
        """Require a complete, exact reference to a previously charged detail."""
        if type(entry) is not dict or entry.keys() != {"root_run_id", "key_sha256", "charged_count"}:
            raise ValueError("guardian_detail_recovery_invalid")
        root, digest, count = entry["root_run_id"], entry["key_sha256"], entry["charged_count"]
        if (
            type(root) is not str
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root)
            or type(digest) is not str
            or not re.fullmatch(r"[a-f0-9]{64}", digest)
            or type(count) is not int
            or count < 1
        ):
            raise ValueError("guardian_detail_recovery_invalid")
        return cls(root, digest, count)


@dataclass(frozen=True)
class SearchPlan:
    root: Path
    regions: tuple[SearchRegion, ...]
    requests_per_second: float
    max_origin_requests: int
    identity: str
    selectors: tuple[tuple[str, str], ...]
    max_concurrency: int = 1
    recover_unresolved_detail: DetailRecovery | None = None


def _region(record):
    if not isinstance(record, dict) or record.keys() != {"state", "zip_code", "bounds"}:
        raise ValueError("guardian_region_invalid")
    state, location, bounds = record["state"], record["zip_code"], record["bounds"]
    if not isinstance(state, str) or state not in JURISDICTIONS:
        raise ValueError("guardian_region_invalid")
    if not isinstance(location, str) or re.fullmatch("[0-9]{5}", location) is None:
        raise ValueError("guardian_region_invalid")
    if type(bounds) is not list or len(bounds) != 4:
        raise ValueError("guardian_region_invalid")
    return SearchRegion(state, location, GeoTile(*bounds))


def _search_selectors(entries):
    """Read the exact plan and optional client identifiers for this edition."""
    if not isinstance(entries, list) or not entries:
        raise ValueError("guardian_selectors_invalid")
    selectors = []
    for entry in entries:
        if not isinstance(entry, dict) or entry.keys() - {"clientType"} != {"planType"}:
            raise ValueError("guardian_selector_invalid")
        if any(type(code) is not str or not re.fullmatch(r"[A-Za-z0-9._-]{1,100}", code) for code in entry.values()):
            raise ValueError("guardian_selector_invalid")
        selectors.append((entry["planType"], entry.get("clientType", "")))
    if len(set(selectors)) != len(selectors):
        raise ValueError("guardian_selectors_duplicate")
    return tuple(selectors)


def load_plan(path, root):
    """Validate the bounded worker manifest and every required jurisdiction."""
    with path.open("rb") as stream:
        raw = stream.read(8 * 1024 * 1024 + 1)
    if len(raw) > 8 * 1024 * 1024:
        raise ValueError("guardian_manifest_too_large")
    plan = strict_json(raw)
    if type(plan) is not dict or plan.keys() - {"max_concurrency", "recover_unresolved_detail"} != {
        "regions",
        "selectors",
        "requests_per_second",
        "max_origin_requests",
    }:
        raise ValueError("guardian_manifest_invalid")
    concurrency = plan.get("max_concurrency", 1)
    if type(concurrency) is not int or not 1 <= concurrency <= _MAX_CONCURRENCY:
        raise ValueError("guardian_request_concurrency_invalid")
    rate, budget, region_entries = plan["requests_per_second"], plan["max_origin_requests"], plan["regions"]
    if type(rate) not in (int, float) or not math.isfinite(rate) or rate <= 0:
        raise ValueError("guardian_request_rate_invalid")
    if not isinstance(region_entries, list) or not region_entries:
        raise ValueError("guardian_regions_missing")
    regions = tuple(_region(entry) for entry in region_entries)
    if len(set(regions)) != len(regions) or {region.state for region in regions} != JURISDICTIONS:
        raise ValueError("guardian_jurisdiction_coverage_incomplete")
    selectors = _search_selectors(plan["selectors"])
    if type(budget) is not int or budget < len(regions) * len(selectors):
        raise ValueError("guardian_request_budget_invalid")
    validate_region_coverage(regions)
    recovery = (
        DetailRecovery.from_manifest(plan.pop("recover_unresolved_detail"))
        if "recover_unresolved_detail" in plan
        else None
    )
    return SearchPlan(root, regions, rate, budget, canonical_json(plan), selectors, concurrency, recovery)


def _extent(tile):
    lat, lon = tile.center
    return max(
        distance_miles(lat, lon, corner_lat, corner_lon)
        for corner_lat in (tile.south, tile.north)
        for corner_lon in (tile.west, tile.east)
    )


def search_payload(region, center, radius, selector, filters):
    """Build the publisher search form for one verified selector and center."""
    plan_type, client = selector
    latitude, longitude = center
    return {
        "searchParams": {
            "planType": plan_type,
            "location": region.zip_code,
            "state": region.state,
            "miles": str(radius),
            "latitude": latitude,
            "longitude": longitude,
            **({"clientType": client} if client else {}),
        },
        "filters": filters,
        "memberType": "",
        "previouslySearched": True,
        "previouslyReturnedAtLeastOneResult": False,
        "previouslyReturnedNoResults": False,
        "sortField": "Distance",
        "langauge": "en",
    }


def _detail_key(card):
    if type(card) is not dict or card.get("cardType") not in {"F", "P"}:
        raise ValueError("guardian_search_card_invalid")
    identity_by_field = {}
    for field in ("denMastId", "cardType", "planType", "practiceId"):
        value = card.get(field)
        if type(value) not in (int, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,100}", str(value)):
            raise ValueError("guardian_search_card_identity_invalid")
        identity_by_field[field] = value
    return identity_by_field


def _check_coordinates(card, center, radius):
    latitude = card.get("latitude")
    longitude = card.get("longitude")
    reported = card.get("distance")
    if not all(type(value) in (float, int) for value in (latitude, longitude, reported)):
        return None, None
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180 and reported >= 0):
        return None, None
    distance = distance_miles(*center, latitude, longitude)
    tolerance = 0.1 + distance * 0.01
    if distance <= radius * 1.01 + 0.1 and distance - tolerance <= reported <= distance + tolerance:
        return latitude, longitude
    return None, None


def _delegated_destination(result):
    destination = result.get("redirectURL")
    if (
        type(destination) is not str
        or len(destination) > 8192
        or any(char.isspace() or ord(char) < 32 or char == "\\" for char in destination)
    ):
        raise ValueError("guardian_redirect_invalid")
    parsed = urlsplit(destination)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or type(result.get("totalResults")) is not int
        or result["totalResults"] != 0
        or "providers" not in result
        or result["providers"] not in (None, [])
    ):
        raise ValueError("guardian_redirect_invalid")
    return destination


def _search_result(result):
    if type(result) is not dict or type(result.get("redirect")) is not bool:
        raise ValueError("guardian_search_response_invalid")
    if result["redirect"]:
        return _delegated_destination(result)
    count, cards = result.get("totalResults"), result.get("providers")
    if count == 0 and "providers" in result and cards is None:
        cards = []
    if (
        result.get("redirectURL")
        or type(count) is not int
        or count < 0
        or type(cards) is not list
        or len(cards) > _CARD_LIMIT
    ):
        raise ValueError("guardian_search_count_mismatch")
    return count, cards


def _validated_detail(key, detail, bindings=None, direct_bindings=None):
    if type(detail) is not dict:
        raise ValueError("guardian_detail_invalid")
    if bindings is not None:
        practices = verify_facility(key, detail, bindings)
        return normalize_guardian_detail(detail, facility_practices=practices)
    if any(detail.get(k) != key[k] for k in ("cardType", "practiceId", "planType")):
        raise ValueError("guardian_detail_identity_changed")
    # A facility detail identifies its practice and may replace the search's clinician key with a sentinel.
    if detail.get("denMastId") != key["denMastId"] and not (
        key["cardType"] == "F" and detail.get("denMastId") in ("0", "-1")
    ):
        raise ValueError("guardian_detail_identity_changed")
    if key["cardType"] == "P" and direct_bindings and direct_bindings.by_npi:
        return normalize_guardian_detail(
            detail, direct_identity=lambda person: direct_bindings.resolve(key, detail, person)
        )
    return normalize_guardian_detail(detail)


async def _run_limited(items, limit, request, operation):
    """Drain outstanding requests and stop issuing new work after the first failure."""
    failures = []

    async def guarded_request(kind, fields):
        """Stop queued origin work once any lane has failed."""
        if failures:
            raise failures[0]
        return await request(kind, fields)

    async def run_item(item, _worker_id):
        """Retain the first failure while already admitted work drains."""
        if failures:
            raise failures[0]
        try:
            await operation(item, guarded_request)
        except Exception as error:
            if not failures:
                failures.append(error)
            raise failures[0]

    async for _ in _capture_parallel(items, limit, run_item):
        continue


class _DetailQueue:
    """Project retained and pending details under one acquisition's limits."""

    def __init__(self, capture, request, cancel_check, progress, limit=1):
        self.capture = capture
        self.request = request
        self.cancel_check = cancel_check
        self.progress = progress
        self.limit = limit
        self.completed = capture.projected_count()
        self.held_masters_by_key = {}
        self.new_masters = set()
        self.issues_by_reason = Counter()

    async def _project_detail(self, detail_row, guarded_request):
        """Commit the normalized detail under its unique publisher request key."""
        await self.cancel_check()
        key = detail_row[0]
        fields = strict_json(key)
        bindings = self.capture.facility_bindings(key) if uses_facility_name(fields) else None
        detail = await guarded_request("detail", fields)
        if detail is None:
            return
        try:
            resources = _validated_detail(fields, detail, bindings, self.capture.direct_people)
            self.capture.project(
                key,
                resources,
                unattributed_facility_npi=fields["cardType"] == "F"
                and str(detail.get("npi") or "").strip().casefold() not in {"", "no information available"},
            )
        except GuardianDetailDataError as error:
            self.issues_by_reason[str(error)] += 1
            return
        except GuardianPractitionerConflict as error:
            if error.master and error.master not in self.held_masters_by_key.values():
                self.new_masters.add(error.master)
            self.held_masters_by_key[key] = error.master
            return
        self.capture.supersede_covered_elite_detail(fields, detail)
        self.held_masters_by_key.pop(key, None)
        self.completed += 1

    async def run_batch(self, batch_rows, *, recheck=False):
        """Drain the batch, then consult pending direct evidence for newly encountered conflicts."""
        if not batch_rows:
            return
        self.new_masters.clear()
        admitted_rows = [entry for entry in batch_rows if recheck or entry[0] not in self.held_masters_by_key]
        await _run_limited(admitted_rows, self.limit, self.request, self._project_detail)
        if self.new_masters:
            priority = self.capture.pending_practitioner_details(self.new_masters, self.limit)
            await _run_limited(priority, self.limit, self.request, self._project_detail)
        await self.progress(
            {
                "guardian_details_completed": self.completed,
                "guardian_detail_issues": dict(self.issues_by_reason),
                "guardian_practitioner_conflicts_held": len(self.held_masters_by_key),
            }
        )

    async def _drain_received(self):
        """Project already-retained detail bodies before issuing pending lookups."""
        received = self.capture.received_detail_batch(_DETAIL_BATCH_SIZE)
        while received:
            await self.run_batch(received, recheck=True)
            next_received = self.capture.received_detail_batch(_DETAIL_BATCH_SIZE)
            if next_received == received:
                break
            received = next_received

    async def _drain_pending_tier(self, *, elite_only):
        """Drain pending details in keyset order for one plan priority tier."""
        cursor = ""
        batch = self.capture.pending_detail_batch(cursor, _DETAIL_BATCH_SIZE, elite_only=elite_only)
        while batch:
            await self.run_batch(batch, recheck=False)
            cursor = batch[-1][0]
            batch = self.capture.pending_detail_batch(cursor, _DETAIL_BATCH_SIZE, elite_only=elite_only)

    async def capture_pending(self, after="", *, one_batch=False):
        """Drain received details, then PPO/MDC details, then any remaining uncovered ELITE details."""
        self.issues_by_reason.clear()
        if one_batch:
            batch = self.capture.detail_batch(after, 100)
            if not batch and after:
                batch = self.capture.detail_batch("", 100)
            if batch:
                await self.run_batch(batch, recheck=False)
                return batch[-1][0]
            return ""
        await self._drain_received()
        await self._drain_pending_tier(elite_only=False)
        await self._drain_pending_tier(elite_only=True)
        return ""


def _name(card, field):
    text = card.get(field)
    return text if type(text) is str and 3 <= len(text) <= 200 and text.isprintable() else None


def _observe(capture, scope, cards, center, radius, *, admit_positions=True, allow_presentation_dupes=False):
    """Retain direct identities even when the page cannot support geographic extrapolation."""
    observations_by_key = {}
    fields_by_key = {}
    facilities = set()
    occurrences = Counter()
    for card in cards:
        fields = _detail_key(card)
        key = canonical_json(fields)
        if uses_facility_name(fields):
            facilities.add(facility_observation(card, fields))
        else:
            fields_by_key[key] = fields
        occurrences[key] += 1
        position = _check_coordinates(card, center, radius)
        office, dentist = _name(card, "ddsPracticeName"), _name(card, "ddsLastName")
        if key in observations_by_key:
            _, lat, lon, prior_office, prior_dentist = observations_by_key[key]
            if (lat, lon) != position:
                position = (None, None)
            office = office if office == prior_office else None
            dentist = dentist if dentist == prior_dentist else None
        observations_by_key[key] = (key, *position, office, dentist)
    capture.enqueue_details(fields_by_key.values(), facilities)
    if not admit_positions:
        return occurrences, False
    capture.observe(scope, observations_by_key.values())
    has_unique_rows = allow_presentation_dupes or len(occurrences) == len(cards)
    return occurrences, has_unique_rows and capture.has_locations_for_all_keys(scope, occurrences)


def _observed_span(cards, radius):
    """Use available display distances only for prioritizing other probes."""
    distances = (card.get("distance") for card in cards)
    valid_distances = (d for d in distances if type(d) in (int, float) and 0 <= d <= radius)
    return max(valid_distances, default=radius)


@dataclass(frozen=True)
class _TileOutcome:
    region: SearchRegion
    selector: tuple[str, str]
    tile: GeoTile
    radius: int
    window_parts: list
    count: int
    cards: list
    keys: Counter
    is_located: bool


async def _sweep(capture, region, selector, tile, request, counts_by_outcome):
    scope = canonical_json([region.state, region.zip_code, *selector])
    extent = _extent(tile)
    if capture.covers_tile(scope, tile.center, extent):
        counts_by_outcome["covered_by_prior_circle"] += 1
        return
    radius = next((miles for miles in RADII if miles >= extent * 1.01 + 0.1), None)
    if radius is None:
        for child in tile.split():
            await _sweep(capture, region, selector, child, request, counts_by_outcome)
        return
    window_parts = [scope, tile.bounds]
    query = search_payload(region, tile.center, radius, selector, {})
    search_page = _search_result(await request("search", query))
    if isinstance(search_page, str):
        capture.record_delegation(query, window_parts, search_page)
        return
    count, cards = search_page
    distinct_count = len({canonical_json(_detail_key(card)) for card in cards})
    is_complete = is_complete_search_page(count, cards, distinct_count, _CARD_LIMIT)
    is_capped = not is_complete and is_capped_search_page(count, cards, distinct_count, _CARD_LIMIT)
    is_presentation_dup = is_complete and len(cards) > count
    keys, is_located = _observe(
        capture,
        scope,
        cards,
        tile.center,
        radius,
        admit_positions=is_complete or is_capped,
        allow_presentation_dupes=is_presentation_dup,
    )
    if is_complete:
        if is_located:
            capture.add_circle(scope, tile.center, (radius - 0.1) / 1.01)
        return
    if not is_capped:
        capture.record_gap(window_parts, "search_cardinality_mismatch", count, keys, _observed_span(cards, radius))
        if radius > RADII[0] and tile.depth < 24:
            for child in tile.split():
                await _sweep(capture, region, selector, child, request, counts_by_outcome)
            capture.clear_gap(window_parts)
        return
    outcome = _TileOutcome(region, selector, tile, radius, window_parts, count, cards, keys, is_located)
    await _handle_capped_tile(capture, outcome, request, counts_by_outcome)


async def _handle_capped_tile(capture, outcome, request, counts_by_outcome):
    """Reconcile or subdivide a search tile that reached the publisher's page limit."""
    scope = outcome.window_parts[0]
    counts_by_outcome["capped"] += 1
    if outcome.is_located and capture.is_count_reconciled(
        scope, outcome.tile.center, outcome.radius, outcome.keys, outcome.count
    ):
        capture.add_circle(scope, outcome.tile.center, (outcome.radius - 0.1) / 1.01)
        counts_by_outcome["reconciled_to_total"] += 1
        return
    if outcome.radius == RADII[0] or outcome.tile.depth == 24:
        reason = "unresolved_result_cap" if outcome.is_located else "direct_only_result_cap"
        capture.record_gap(
            outcome.window_parts, reason, outcome.count, outcome.keys, _observed_span(outcome.cards, outcome.radius)
        )
        return
    for child in outcome.tile.split():
        await _sweep(capture, outcome.region, outcome.selector, child, request, counts_by_outcome)
        if (
            outcome.is_located
            and capture.has_locations_for_all_keys(scope, outcome.keys)
            and capture.is_count_reconciled(scope, outcome.tile.center, outcome.radius, outcome.keys, outcome.count)
        ):
            capture.add_circle(scope, outcome.tile.center, (outcome.radius - 0.1) / 1.01)
            counts_by_outcome["reconciled_to_total"] += 1
            break


async def capture_directory(capture, plan, request, cancel_check, progress):
    """Acquire selected scopes and known details before deciding whether the edition can be published."""
    counts_by_outcome = {"capped": 0, "covered_by_prior_circle": 0, "reconciled_to_total": 0}
    work_pairs = [(region, selector) for region in plan.regions for selector in plan.selectors]
    pair_counts = Counter()

    async def sweep_pair(pair, guarded_request):
        """Sweep one region and selector pair while keeping its tile subdivisions ordered."""
        region, selector = pair
        await cancel_check()
        await _sweep(capture, region, selector, region.tile, guarded_request, counts_by_outcome)
        pair_counts["completed"] += 1
        if pair_counts["completed"] % 10 == 0 or pair_counts["completed"] == len(work_pairs):
            await progress(
                {
                    "guardian_search": dict(counts_by_outcome),
                    "guardian_pairs_completed": pair_counts["completed"],
                    "guardian_pairs_total": len(work_pairs),
                    "jurisdiction": region.state,
                    **capture.progress(),
                }
            )

    details = _DetailQueue(capture, request, cancel_check, progress, plan.max_concurrency)
    await details.run_batch(capture.received_detail_batch(_DETAIL_BATCH_SIZE))
    while True:
        capture.coverage_invalidated = False
        pair_counts["completed"] = 0
        await _run_limited(work_pairs, plan.max_concurrency, request, sweep_pair)
        await _reconcile_gaps(capture, request, cancel_check, progress, counts_by_outcome, plan.max_concurrency)
        if not capture.coverage_invalidated:
            break
    await details.capture_pending()
    if capture.has_gaps():
        raise ValueError("guardian_directory_coverage_incomplete")
    if capture.ambiguous_facility_count():
        raise ValueError("guardian_facility_lookup_coverage_incomplete")
    if capture.detail_batch("", 1):
        raise ValueError("guardian_detail_coverage_incomplete")
    return {
        "coverage_scope": "guardian_first_party_configured_jurisdiction_bounds",
        "jurisdictions": sorted(JURISDICTIONS),
        "region_count": len(plan.regions),
        "search_selector_count": len(plan.selectors),
        "coverage": counts_by_outcome,
        "requested_concurrency": plan.max_concurrency,
        "search_worker_limit": min(plan.max_concurrency, len(work_pairs)) if work_pairs else 0,
        "detail_worker_limit": plan.max_concurrency,
    }


def _specialty_names(options):
    if type(options) is not list or not 0 < len(options) <= 128:
        raise ValueError("guardian_specialty_response_invalid")
    names = []
    for option in options:
        if type(option) is not dict or not isinstance(option.get("specialtyName"), str):
            raise ValueError("guardian_specialty_response_invalid")
        name = option["specialtyName"].strip()
        if not name or len(name) > 160 or name in names:
            raise ValueError("guardian_specialty_response_invalid")
        names.append(name)
    return names


def _neighbor_centers(center):
    """Sample two rings of overlapping minimum-radius searches without assuming nearest-first truncation."""
    for distance, count in ((1.5, 8), (0.75, 4)):
        for step in range(count):
            bearing = math.tau * step / count
            yield _offset(center, distance * math.sin(bearing), distance * math.cos(bearing))


def _is_gap_closed(capture, window_parts, count, keys, reason, *, radius=RADII[0], is_gap_persisted=True):
    scope, bounds = window_parts
    tile = GeoTile(*bounds)
    if reason == "search_cardinality_mismatch":
        if capture.covers_tile(scope, tile.center, _extent(tile)):
            if is_gap_persisted:
                capture.clear_gap(window_parts)
            return True
        return False
    observed = keys.total()
    distinct_count = len(keys)
    if observed > count and distinct_count > count:
        return False
    if (
        observed != distinct_count
        or reason == "direct_only_result_cap"
        or not capture.has_locations_for_all_keys(scope, keys)
    ):
        if observed == count or distinct_count == count:
            if is_gap_persisted:
                capture.clear_gap(window_parts)
            return True
        return False
    if capture.is_count_reconciled(scope, tile.center, radius, keys, count):
        capture.add_circle(scope, tile.center, (radius - 0.1) / 1.01)
    if capture.covers_tile(scope, tile.center, _extent(tile)):
        if is_gap_persisted:
            capture.clear_gap(window_parts)
        return True
    return False


def _offset(center, east, north):
    lat, lon = map(math.radians, center)
    delta = math.hypot(east, north) / 3958.7613
    angle = math.atan2(east, north)
    target = math.asin(math.sin(lat) * math.cos(delta) + math.cos(lat) * math.sin(delta) * math.cos(angle))
    longitude = lon + math.atan2(
        math.sin(angle) * math.sin(delta) * math.cos(lat), math.cos(delta) - math.sin(lat) * math.sin(target)
    )
    return round(math.degrees(target), 7), round((math.degrees(longitude) + 180) % 360 - 180, 7)


def _next_center(center, spans):
    """Prioritize locations far from previously observed cards. Distances here never certify completeness."""
    candidates = (
        _offset(center, east / 10, north / 10)
        for east in range(-20, 21, 2)
        for north in range(-20, 21, 2)
        if math.hypot(east, north) <= 20
    )
    return max(
        (min(distance_miles(*point, *seen) - width for seen, width in spans.items()), point)
        for point in candidates
        if point not in spans
    )[1]


def _is_qualifier_match(card, field, name):
    if not isinstance(card, dict):
        return False
    needle = name.casefold()
    if field == "officeName":
        return needle in str(card.get("ddsPracticeName") or "").casefold()
    haystack = f"{card.get('ddsLastName') or ''} {card.get('ddsFirstName') or ''}".casefold()
    return needle in haystack


@dataclass
class DenseWindow:
    cells: list
    region: SearchRegion
    selector: tuple
    total: int
    keys: Counter
    parent_span: float
    reason: str = "unresolved_result_cap"
    radius: int = RADII[0]
    is_gap_persisted: bool = True

    @property
    def center(self):
        """Return the original publisher census center."""
        return self.region.tile.center

    async def probe_detail(self, capture, request, center, filters, *, qualifier=None):
        """Execute one filtered or offset probe and report span, usability, and cap state."""
        query = search_payload(self.region, center, self.radius, self.selector, filters)
        if qualifier:
            field, name = qualifier
            query["searchParams"][field] = name
        page = _search_result(await request("search", query))
        if isinstance(page, str):
            capture.record_delegation(query, self.cells, page)
            return 0.0, True, False, 0
        reported, cards = page
        scope = self.cells[0]
        distinct_count = len({canonical_json(_detail_key(card)) for card in cards})
        is_complete = is_complete_search_page(reported, cards, distinct_count, _CARD_LIMIT)
        is_capped = not is_complete and is_capped_search_page(reported, cards, distinct_count, _CARD_LIMIT)
        is_usable = is_complete or is_capped
        if self.reason == "search_cardinality_mismatch":
            is_usable = reported == len(cards) < _CARD_LIMIT and distinct_count == reported
        if qualifier:
            field, name = qualifier
            is_usable = is_usable and all(_is_qualifier_match(card, field, name) for card in cards)
        extra, is_located = _observe(
            capture,
            scope,
            cards,
            center,
            self.radius,
            admit_positions=is_usable,
            allow_presentation_dupes=is_complete and len(cards) > reported,
        )
        if not is_usable:
            return self.radius, False, is_capped, reported
        if center == self.center and (filters or qualifier):
            # Overlapping filters prove at most the largest simultaneous multiplicity for each detail key.
            self.keys |= extra
            if self.is_gap_persisted:
                capture.record_gap(self.cells, self.reason, self.total, self.keys, self.parent_span)
        elif not (filters or qualifier) and is_located and is_complete:
            capture.add_circle(scope, center, (self.radius - 0.1) / 1.01)
        span = self.radius if is_complete else _observed_span(cards, self.radius)
        return span, True, is_capped, reported

    async def probe(self, capture, request, center, filters, *, qualifier=None):
        """Admit concrete returned card identities and preserve the original geographic scope."""
        span, _usable, _capped, _reported = await self.probe_detail(
            capture, request, center, filters, qualifier=qualifier
        )
        return span

    def is_closed(self, capture):
        """Require a trusted covering circle or reconcile the parent's own reported occurrences."""
        return _is_gap_closed(
            capture,
            self.cells,
            self.total,
            self.keys,
            self.reason,
            radius=self.radius,
            is_gap_persisted=self.is_gap_persisted,
        )

    async def has_covering_neighbor(self, capture, request):
        """Try only centers whose trusted minimum-radius circle can contain the original tile."""
        extent = _extent(self.region.tile)
        trusted_radius = (self.radius - 0.1) / 1.01
        step = (trusted_radius - extent) / 2
        if step <= 0:
            return False
        for east, north in ((step, 0), (-step, 0), (0, step), (0, -step)):
            point = _offset(self.center, east, north)
            if point == self.center or distance_miles(*point, *self.center) + extent >= trusted_radius:
                continue
            await self.probe(capture, request, point, {})
            if self.is_closed(capture):
                return True
        return False


def _unit_subtiles(tile, *, max_splits=2):
    """Partition a capped minimum-radius tile into sub-tiles small enough for 1-mile coverage."""
    subtiles = [tile]
    for _ in range(max_splits):
        if all(_extent(item) * 1.01 + 0.1 <= _UNIT_RADIUS for item in subtiles):
            break
        subtiles = [child for item in subtiles for child in item.split()]
    return subtiles


async def _partition_prefix(dense_window, capture, request, field, prefixes, parent_total, depth=1, *, max_depth=2):
    """Partition a dense center by name prefix, recursing only when the server honors the filter."""
    is_all_uncapped = True
    reported_total = 0
    for prefix in prefixes:
        _span, is_usable, is_capped, reported = await dense_window.probe_detail(
            capture, request, dense_window.center, {}, qualifier=(field, prefix)
        )
        if dense_window.is_closed(capture):
            return True, True, reported_total + reported
        if not is_usable:
            return False, False, reported_total
        reported_total += reported
        if is_capped:
            if depth < max_depth and reported < parent_total:
                is_sub_closed, is_sub_uncapped, sub_reported_total = await _partition_prefix(
                    dense_window,
                    capture,
                    request,
                    field,
                    tuple(prefix + ch for ch in _ALPHA_PREFIXES),
                    reported,
                    depth + 1,
                    max_depth=max_depth,
                )
                if is_sub_closed:
                    return True, True, reported_total
                is_all_uncapped = is_all_uncapped and is_sub_uncapped and sub_reported_total == reported
            else:
                is_all_uncapped = False
    return False, is_all_uncapped, reported_total


async def _probe_specialties(dense_window, capture, request, plan_type, specialties_by_plan):
    """Probe each configured specialty filter at the dense center and report whether every filter was uncapped."""
    specialty_key = "DHMO" if plan_type == "MDC" else "PPO"
    if specialty_key not in specialties_by_plan:
        specialties_by_plan[specialty_key] = _specialty_names(await request("specialty", {"planType": specialty_key}))
    is_all_uncapped = True
    reported_total = 0
    for name in specialties_by_plan[specialty_key]:
        _span, is_usable, is_capped, reported = await dense_window.probe_detail(
            capture, request, dense_window.center, {"specialties": [name]}
        )
        is_all_uncapped = is_all_uncapped and is_usable and not is_capped
        if is_usable:
            reported_total += reported
        if dense_window.is_closed(capture):
            return True, True, reported_total
    return False, is_all_uncapped, reported_total


async def _can_reconcile_partitions(capture, dense_window, request, specialties_by_plan):
    """Reconcile a capped dense window only when uncapped partitions account for its reported total."""
    plan_type = dense_window.selector[0]
    is_closed, is_specialties_uncapped, specialty_total = await _probe_specialties(
        dense_window, capture, request, plan_type, specialties_by_plan
    )
    if is_closed:
        return True
    if (
        is_specialties_uncapped
        and specialty_total >= dense_window.total
        and len(dense_window.keys) >= dense_window.total
    ):
        return True
    is_closed, is_dentists_uncapped, dentist_total = await _partition_prefix(
        dense_window, capture, request, "dentistName", _ALPHA_PREFIXES, dense_window.total, max_depth=3
    )
    if is_closed:
        return True
    if is_dentists_uncapped and dentist_total >= dense_window.total and len(dense_window.keys) >= dense_window.total:
        return True
    is_closed, is_offices_uncapped, office_total = await _partition_prefix(
        dense_window, capture, request, "officeName", _ALNUM_PREFIXES, dense_window.total, max_depth=1
    )
    if is_closed:
        return True
    has_full_count = len(dense_window.keys) >= dense_window.total
    has_accounted_total = (
        is_dentists_uncapped and is_offices_uncapped and dentist_total + office_total >= dense_window.total
    ) or (is_dentists_uncapped and is_specialties_uncapped and dentist_total + specialty_total >= dense_window.total)
    return has_full_count and has_accounted_total


async def _can_cover_unit_tile(capture, parent_window, sub_tile, request, specialties_by_plan):
    """Cover one 1-mile sub-tile directly or via filtered partitions at radius 1."""
    scope = parent_window.cells[0]
    if capture.covers_tile(scope, sub_tile.center, _extent(sub_tile)):
        return True
    region = SearchRegion(parent_window.region.state, parent_window.region.zip_code, sub_tile)
    query = search_payload(region, sub_tile.center, _UNIT_RADIUS, parent_window.selector, {})
    page = _search_result(await request("search", query))
    if isinstance(page, str):
        capture.record_delegation(query, parent_window.cells, page)
        return True
    reported, cards = page
    distinct_count = len({canonical_json(_detail_key(card)) for card in cards})
    is_complete = is_complete_search_page(reported, cards, distinct_count, _CARD_LIMIT)
    is_capped = not is_complete and is_capped_search_page(reported, cards, distinct_count, _CARD_LIMIT)
    keys, is_located = _observe(
        capture,
        scope,
        cards,
        sub_tile.center,
        _UNIT_RADIUS,
        admit_positions=is_complete or is_capped,
        allow_presentation_dupes=is_complete and len(cards) > reported,
    )
    if is_complete:
        if is_located:
            capture.add_circle(scope, sub_tile.center, (_UNIT_RADIUS - 0.1) / 1.01)
        return True
    if not is_capped:
        return False
    sub_reason = "unresolved_result_cap" if is_located else "direct_only_result_cap"
    sub_window = DenseWindow(
        [scope, sub_tile.bounds],
        region,
        parent_window.selector,
        reported,
        keys,
        _observed_span(cards, _UNIT_RADIUS),
        sub_reason,
        radius=_UNIT_RADIUS,
        is_gap_persisted=False,
    )
    return await _can_reconcile_partitions(capture, sub_window, request, specialties_by_plan)


async def _can_cover_with_unit_tiles(capture, dense_window, request, specialties_by_plan):
    """Try covering a capped 2-mile gap tile with 1-mile sub-tiles before wider 2-mile scans."""
    for sub_tile in _unit_subtiles(dense_window.region.tile):
        if not await _can_cover_unit_tile(capture, dense_window, sub_tile, request, specialties_by_plan):
            return False
    capture.clear_gap(dense_window.cells)
    return True


async def _can_reconcile_gap(capture, window_parts, count, keys, request, parent_span, reason, specialties_by_plan):
    scope, bounds = window_parts
    state, location, plan_type, client = strict_json(scope)
    dense_window = DenseWindow(
        window_parts,
        SearchRegion(state, location, GeoTile(*bounds)),
        (plan_type, client),
        count,
        keys,
        parent_span,
        reason,
    )
    if reason == "search_cardinality_mismatch":
        return await dense_window.has_covering_neighbor(capture, request)
    if await _can_cover_with_unit_tiles(capture, dense_window, request, specialties_by_plan):
        return True
    span_by_center = {dense_window.center: parent_span}
    for point in islice(_neighbor_centers(dense_window.center), 0, 8, 2):
        span_by_center[point] = await dense_window.probe(capture, request, point, {})
        if dense_window.is_closed(capture):
            return True
    if await _can_reconcile_partitions(capture, dense_window, request, specialties_by_plan):
        capture.clear_gap(window_parts)
        return True
    return await _can_close_via_fallback_probes(capture, dense_window, request, span_by_center, scope, count)


async def _can_close_via_fallback_probes(capture, dense_window, request, span_by_center, scope, count):
    """Probe remaining boundary names and uncovered offsets when prefix filtering is unavailable."""
    tried_names = set()
    for _ in range(18):
        qualifiers = capture.boundary_names(scope, dense_window.center, RADII[0], dense_window.keys, count)
        qualifier = next((candidate_name for candidate_name in qualifiers if candidate_name not in tried_names), None)
        if qualifier:
            tried_names.add(qualifier)
            await dense_window.probe(capture, request, dense_window.center, {}, qualifier=qualifier)
        else:
            point = _next_center(dense_window.center, span_by_center)
            span_by_center[point] = await dense_window.probe(capture, request, point, {})
        if dense_window.is_closed(capture):
            return True
    return False


async def _reconcile_gaps(capture, request, cancel_check, progress, counts_by_outcome, limit=1):
    """Use neighboring retained evidence first, then refine outstanding dense windows in parallel."""
    specialties_by_plan = {}

    async def reconcile_one(gap_entry, guarded_request):
        """Close one outstanding gap from retained observations or targeted refinement probes."""
        window_parts, count, keys, parent_span, reason = gap_entry
        await cancel_check()
        is_resolved = _is_gap_closed(capture, window_parts, count, keys, reason)
        if not is_resolved and refine:
            is_resolved = await _can_reconcile_gap(
                capture, window_parts, count, keys, guarded_request, parent_span, reason, specialties_by_plan
            )
        if is_resolved:
            counts_by_outcome["reconciled_to_total"] += 1

    for refine in (False, True, False):
        open_gaps = [entry for scope in capture.gap_scopes() for entry in capture.gap_batches(scope)]
        if open_gaps:
            await _run_limited(open_gaps, limit, request, reconcile_one)
        await progress({"guardian_search": dict(counts_by_outcome), **capture.progress()})
