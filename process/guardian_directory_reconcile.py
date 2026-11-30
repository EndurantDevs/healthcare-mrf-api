# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reconcile retained Guardian captures across normalization, selector, and coverage upgrades."""

import zlib

from process.guardian_directory_facility import uses_facility_name
from process.guardian_directory_normalization import (
    GuardianDetailDataError,
    GuardianPractitionerConflict,
    _id,
    _labels,
    _text,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import GeoTile
from process.vsp_directory_http import strict_json

_CARD_LIMIT = 150
_LEGACY_FACILITY_OFFICE_PREFIX = "guardian-facility-office-"
_FACILITY_OFFICE_PREFIX = "guardian-fac-office-"


def _site_identity(card):
    """Identify a card by its clinician/facility master and canonical office address."""
    return (
        card.get("cardType"),
        str(card.get("denMastId", "")),
        card.get("planType"),
        _text(card, "address1"),
        _text(card, "city"),
        _text(card, "state"),
        _text(card, "zip"),
    )


def _has_matching_distinct_sites(cards, count):
    """Accept presentation variants only when every repeated card stays at the same site."""
    try:
        sites = {_site_identity(card) for card in cards}
    except ValueError:
        return False
    return len(sites) == count


def is_complete_search_page(count, cards, distinct_key_count, card_limit=_CARD_LIMIT):
    """Return whether an under-cap or presentation-duplicate page accounts for every reported result."""
    if len(cards) == count and len(cards) <= card_limit:
        return True
    if len(cards) <= card_limit and count < card_limit:
        if distinct_key_count == count:
            return True
        if len(cards) < card_limit and distinct_key_count > count and _has_matching_distinct_sites(cards, count):
            return True
    return False


def is_capped_search_page(count, cards, distinct_key_count, card_limit=_CARD_LIMIT):
    """Return whether a page hit the raw card limit with additional unreported identities."""
    return len(cards) == card_limit and (count > card_limit or distinct_key_count < count)


def has_local_elite_network(detail):
    """Return whether a retained detail explicitly declares Local Elite membership."""
    if not isinstance(detail, dict):
        return False
    raw_networks = detail.get("networks")
    if not isinstance(raw_networks, str):
        return False
    return "Local Elite" in _labels(raw_networks)


def elite_counterpart_key(fields):
    """Return the canonical ELITE detail key matching a direct PPO clinician request."""
    if fields.get("cardType") != "P" or fields.get("planType") != "PPO":
        return None
    return canonical_json({**fields, "planType": "ELITE"})


def _migrate_circle_scopes(capture):
    """Collapse ZIP-partitioned circle proofs to state-and-selector scopes without losing coverage."""
    existing_circles = capture.db.execute("SELECT scope,lat,lon,radius FROM circle").fetchall()
    updated_circles = []
    for scope, latitude, longitude, radius in existing_circles:
        normalized_scope = capture.circle_scope(scope)
        if normalized_scope != scope:
            updated_circles.append((scope, normalized_scope, latitude, longitude, radius))
    if not updated_circles:
        return
    with capture.db:
        for old_scope, new_scope, latitude, longitude, radius in updated_circles:
            capture.db.execute(
                "INSERT INTO circle VALUES (?,?,?,?) ON CONFLICT(scope,lat,lon) DO UPDATE "
                "SET radius=MAX(radius,excluded.radius)",
                (new_scope, latitude, longitude, radius),
            )
            capture.db.execute(
                "DELETE FROM circle WHERE scope=? AND lat=? AND lon=?",
                (old_scope, latitude, longitude),
            )


def _prune_inactive_selector_gaps(capture, active_selectors):
    """Drop open coverage windows for selectors no longer in the configured search set."""
    if not active_selectors:
        return
    allowed_selectors = set(active_selectors)
    stale_windows = []
    for window_key, scope in capture.db.execute("SELECT window,scope FROM gap").fetchall():
        parts = strict_json(scope)
        if isinstance(parts, list) and len(parts) == 4 and (parts[2], parts[3]) not in allowed_selectors:
            stale_windows.append((window_key,))
    if stale_windows:
        with capture.db:
            capture.db.executemany("DELETE FROM gap WHERE window=?", stale_windows)


def _reconcile_cardinality_gaps(capture):
    """Clear provably complete presentation-duplicate mismatches using retained search bytes."""
    from process.guardian_directory_sweep import RADII, SearchRegion, _extent, _observe, _search_result, search_payload

    mismatch_entries = capture.db.execute(
        "SELECT window,scope,reported,keys,observed_span FROM gap WHERE reason='search_cardinality_mismatch'"
    ).fetchall()
    for window_key, scope, _reported, _keys_json, observed_span in mismatch_entries:
        parts = strict_json(scope)
        bounds = strict_json(window_key)[1]
        tile = GeoTile(*bounds)
        radius = next((miles for miles in RADII if miles >= _extent(tile) * 1.01 + 0.1), None)
        if radius is None:
            continue
        query = search_payload(SearchRegion(parts[0], parts[1], tile), tile.center, radius, (parts[2], parts[3]), {})
        raw = capture.lookup("search", canonical_json(query))
        if raw is None:
            continue
        parsed = _search_result(strict_json(raw))
        if isinstance(parsed, str):
            capture.clear_gap([scope, bounds])
            continue
        count, cards = parsed
        keys, is_located = _observe(
            capture, scope, cards, tile.center, radius, admit_positions=True, allow_presentation_dupes=True
        )
        if is_complete_search_page(count, cards, len(keys)):
            if is_located:
                capture.add_circle(scope, tile.center, (radius - 0.1) / 1.01)
            capture.clear_gap([scope, bounds])
        elif is_capped_search_page(count, cards, len(keys)):
            new_reason = "unresolved_result_cap" if is_located else "direct_only_result_cap"
            with capture.db:
                capture.db.execute(
                    "UPDATE gap SET reason=?, reported=?, keys=?, observed_span=? WHERE window=?",
                    (new_reason, count, canonical_json(sorted(keys.elements())), observed_span, window_key),
                )


def _needs_v4_reprojection(capture):
    """Only re-project retained details when upgrading a capture that holds MDC or received rows."""
    has_mdc_or_held = capture.db.execute(
        "SELECT 1 FROM request WHERE kind='detail' AND body IS NOT NULL "
        "AND (status='received' OR json_extract(payload,'$.planType')='MDC') LIMIT 1"
    ).fetchone()
    return has_mdc_or_held is not None


def _validated_retained_entries(capture, retained_entries):
    """Parse and validate every retained detail before mutating any projection table."""
    from process.guardian_directory_sweep import _validated_detail

    validated_entries = []
    for detail_key, body in retained_entries:
        fields = strict_json(detail_key)
        detail_map = strict_json(zlib.decompress(body))
        bindings = capture.facility_bindings(detail_key) if uses_facility_name(fields) else None
        try:
            resources = _validated_detail(fields, detail_map, bindings, None)
        except GuardianDetailDataError, GuardianPractitionerConflict:
            continue
        has_facility_npi = fields["cardType"] == "F" and str(detail_map.get("npi") or "").strip().casefold() not in {
            "",
            "no information available",
        }
        validated_entries.append((detail_key, resources, has_facility_npi))
    return validated_entries


def _project_in_savepoint(capture, detail_key, resources, has_facility_npi):
    """Commit one detail inside a nested savepoint so a practitioner conflict only holds that detail."""
    capture.db.execute("SAVEPOINT guardian_v4_detail")
    try:
        if has_facility_npi:
            capture.db.execute("INSERT OR IGNORE INTO facility_npi VALUES (?)", (detail_key,))
        for resource in resources:
            capture._merge_resource(resource)
        capture.db.execute(
            "UPDATE request SET status='projected' WHERE kind='detail' AND payload=? AND status='received'",
            (detail_key,),
        )
    except GuardianPractitionerConflict:
        capture.db.execute("ROLLBACK TO SAVEPOINT guardian_v4_detail")
    finally:
        capture.db.execute("RELEASE SAVEPOINT guardian_v4_detail")


def _reproject_retained_details(capture):
    """Rebuild normalized resources atomically from retained bytes under plan-family isolation."""
    if capture.db.execute("PRAGMA user_version").fetchone()[0] >= 4:
        return
    if not _needs_v4_reprojection(capture):
        with capture.db:
            capture.db.execute("PRAGMA user_version=4")
        return
    retained_entries = capture.db.execute(
        "SELECT payload,body FROM request WHERE kind='detail' AND status IN ('received','projected') "
        "AND body IS NOT NULL ORDER BY json_extract(payload,'$.cardType') DESC, payload"
    ).fetchall()
    validated_entries = _validated_retained_entries(capture, retained_entries)
    prior_by_npi = dict(capture.direct_people.by_npi)
    prior_masters = set(capture.direct_people.masters)
    capture.direct_people.by_npi.clear()
    capture.direct_people.masters.clear()
    capture.db.execute("SAVEPOINT guardian_v4_reproject")
    try:
        capture.db.execute("DELETE FROM resource")
        capture.db.execute("DELETE FROM ambiguous_site_position")
        capture.db.execute("DELETE FROM facility_npi")
        capture.db.execute("DELETE FROM guardian_direct_person")
        capture.db.execute("UPDATE request SET status='received' WHERE kind='detail' AND status='projected'")
        for detail_key, resources, has_facility_npi in validated_entries:
            _project_in_savepoint(capture, detail_key, resources, has_facility_npi)
        capture.db.execute("PRAGMA user_version=4")
    except BaseException:
        capture.db.execute("ROLLBACK TO SAVEPOINT guardian_v4_reproject")
        capture.db.execute("RELEASE SAVEPOINT guardian_v4_reproject")
        capture.direct_people.by_npi.update(prior_by_npi)
        capture.direct_people.masters.update(prior_masters)
        raise
    capture.db.execute("RELEASE SAVEPOINT guardian_v4_reproject")
    capture.db.commit()


def _supersede_projected_elite_details(capture):
    """Mark pending ELITE details superseded when an already-projected PPO detail proves Local Elite."""
    pending_elite_keys = {
        key
        for (key,) in capture.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND status='pending' "
            "AND json_extract(payload,'$.cardType')='P' AND json_extract(payload,'$.planType')='ELITE'"
        )
    }
    if not pending_elite_keys:
        return
    covered_keys = []
    projected_ppo = capture.db.execute(
        "SELECT payload,body FROM request WHERE kind='detail' AND status='projected' AND body IS NOT NULL "
        "AND json_extract(payload,'$.cardType')='P' AND json_extract(payload,'$.planType')='PPO'"
    )
    for detail_key, body in projected_ppo:
        counterpart = elite_counterpart_key(strict_json(detail_key))
        if counterpart in pending_elite_keys and has_local_elite_network(strict_json(zlib.decompress(body))):
            covered_keys.append((counterpart,))
    if covered_keys:
        with capture.db:
            capture.db.executemany(
                "UPDATE request SET status='superseded' WHERE kind='detail' AND payload=? "
                "AND status='pending' AND body IS NULL",
                covered_keys,
            )


def _single_reference_id(entries, prefix):
    if not (isinstance(entries, list) and len(entries) == 1 and isinstance(entries[0], dict)):
        raise ValueError("guardian_resource_payload_conflict")
    reference = entries[0].get("reference")
    if not isinstance(reference, str) or not reference.startswith(prefix):
        raise ValueError("guardian_resource_payload_conflict")
    return reference.removeprefix(prefix)


def _rewritten_facility_affiliation(old_id, raw_payload):
    """Rewrite one retained facility affiliation to the 60-character facility-office organization ID."""
    resource = strict_json(raw_payload)
    part_org = resource.get("participatingOrganization")
    reference = part_org.get("reference") if isinstance(part_org, dict) else None
    if not isinstance(reference, str) or not reference.startswith("Organization/" + _LEGACY_FACILITY_OFFICE_PREFIX):
        return None
    old_org_id = reference.removeprefix("Organization/")
    new_org_id = _FACILITY_OFFICE_PREFIX + old_org_id.removeprefix(_LEGACY_FACILITY_OFFICE_PREFIX)
    site_id = _single_reference_id(resource.get("location"), "Location/")
    networks = resource.get("network")
    network_id = None if networks is None else _single_reference_id(networks, "Organization/")
    if old_id != _id("aff", old_org_id, site_id, network_id):
        raise ValueError("guardian_resource_payload_conflict")
    new_aff_id = _id("aff", new_org_id, site_id, network_id)
    updated_map = {
        **resource,
        "id": new_aff_id,
        "participatingOrganization": {"reference": "Organization/" + new_org_id},
    }
    return old_id, updated_map


def _rewritten_facility_organization(old_id, raw_payload):
    resource = strict_json(raw_payload)
    if resource.get("id") != old_id:
        raise ValueError("guardian_resource_payload_conflict")
    new_id = _FACILITY_OFFICE_PREFIX + old_id.removeprefix(_LEGACY_FACILITY_OFFICE_PREFIX)
    if len(new_id) > 64:
        raise ValueError("guardian_resource_id_too_long")
    return old_id, {**resource, "id": new_id}


def _migrate_facility_office_ids(capture):
    """Shorten retained 65-character facility-office IDs to valid FHIR logical IDs atomically."""
    if capture.db.execute("PRAGMA user_version").fetchone()[0] >= 5:
        return
    org_entries = capture.db.execute(
        "SELECT id,payload FROM resource WHERE family='Organization' AND id LIKE ?",
        (_LEGACY_FACILITY_OFFICE_PREFIX + "%",),
    ).fetchall()
    aff_entries = capture.db.execute(
        "SELECT id,payload FROM resource WHERE family='OrganizationAffiliation' AND payload LIKE ?",
        ("%Organization/" + _LEGACY_FACILITY_OFFICE_PREFIX + "%",),
    ).fetchall()
    if not org_entries and not aff_entries:
        with capture.db:
            capture.db.execute("PRAGMA user_version=5")
        return
    rewritten_orgs = [_rewritten_facility_organization(old_id, raw) for old_id, raw in org_entries]
    rewritten_affs = [
        rewritten_entry
        for old_id, raw in aff_entries
        if (rewritten_entry := _rewritten_facility_affiliation(old_id, raw)) is not None
    ]
    capture.db.execute("SAVEPOINT guardian_v5_facility_office_ids")
    try:
        for family, entries in (("Organization", rewritten_orgs), ("OrganizationAffiliation", rewritten_affs)):
            for old_id, _updated in entries:
                capture.db.execute("DELETE FROM resource WHERE family=? AND id=?", (family, old_id))
            for _old_id, updated in entries:
                capture._merge_resource(updated)
        capture.db.execute("PRAGMA user_version=5")
    except BaseException:
        capture.db.execute("ROLLBACK TO SAVEPOINT guardian_v5_facility_office_ids")
        capture.db.execute("RELEASE SAVEPOINT guardian_v5_facility_office_ids")
        raise
    capture.db.execute("RELEASE SAVEPOINT guardian_v5_facility_office_ids")
    capture.db.commit()


def reconcile_retained_edition(capture, active_selectors=()):
    """Upgrade an existing capture cleanly without repeating completed origin requests."""
    capture.release_interrupted_sends()
    _migrate_circle_scopes(capture)
    _prune_inactive_selector_gaps(capture, active_selectors)
    _reconcile_cardinality_gaps(capture)
    _reproject_retained_details(capture)
    _migrate_facility_office_ids(capture)
    _supersede_projected_elite_details(capture)
