# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reuse a published policy date only while all date-dependent inputs retain their meaning."""

from datetime import date, timedelta

import asyncpg

from db.plan_release_storage import storage_identifier
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.registry_fhir_catalog_enrichment import _is_source_bound_current
from process.registry_fhir_catalog_registry_reader import fhir_catalog_registry_connection
from process.registry_imported_source_inventory import is_practitioner_enrichment
from process.registry_imported_source_reuse import is_compatible_typed_recipe
from process.registry_native_network_catalog import native_catalog_descriptor
from process.registry_source_recipe_store import RegistrySourceRecipeError, resolve_retained_registry_source_recipes


def _coerce_catalog_date(value) -> date | None:
    if type(value) is date:
        return value
    if type(value) is str:
        try:
            parsed = date.fromisoformat(value)
        except ValueError:
            return None
        return parsed if parsed.isoformat() == value else None
    return None


_SAFE_ISO_BOUND_PATTERN = (
    r"^[1-9][0-9]{3}-"
    r"((0[1-9]|1[0-2])-(0[1-9]|1[0-9]|2[0-8])|(0[13-9]|1[0-2])-(29|30)|(0[13578]|1[02])-31)"
    r"(T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\.[0-9]{1,6})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9]))?$"
)


def _is_catalog_bound_stable(bound_text, previous_as_of: date, target_as_of: date, is_start: bool) -> bool:
    if bound_text is None:
        return True
    if len(bound_text) > 64:
        return False
    is_previous_current = _is_source_bound_current(bound_text, previous_as_of, is_start)
    is_target_current = _is_source_bound_current(bound_text, target_as_of, is_start)
    if is_previous_current is None or is_target_current is None:
        return False
    return is_previous_current == is_target_current


def _safe_catalog_date_window(previous_as_of: date, target_as_of: date) -> tuple[str, str]:
    low_date, high_date = (
        (previous_as_of, target_as_of) if previous_as_of <= target_as_of else (target_as_of, previous_as_of)
    )
    window_low = (low_date - timedelta(days=2)).isoformat() if low_date > date(1000, 1, 3) else "0000-01-01"
    window_high = (high_date + timedelta(days=2)).isoformat() if high_date < date(9999, 12, 29) else "9999-12-31"
    return window_low, window_high


async def _has_stable_approved_catalog_periods(
    connection, control_schema, approved_revision, previous_as_of: date, target_as_of: date
) -> bool:
    control = storage_identifier(control_schema)
    period_rows = await connection.fetch(
        f"""SELECT DISTINCT left(a->>'valid_from',65) AS start_at,left(a->>'valid_to',65) AS end_at
          FROM {control}.registry_approved_record r
          CROSS JOIN LATERAL jsonb_array_elements(
            coalesce(r.record_json->'identifier_assertions','[]') || coalesce(r.record_json->'group_assertions','[]')
          ) a
          WHERE r.approved_revision=$1 AND r.record_kind='company'
            AND (a->>'valid_from' IS NOT NULL OR a->>'valid_to' IS NOT NULL)""",
        approved_revision,
    )
    for period in period_rows:
        if not _is_catalog_bound_stable(
            period["start_at"], previous_as_of, target_as_of, True
        ) or not _is_catalog_bound_stable(period["end_at"], previous_as_of, target_as_of, False):
            return False
    return True


async def resolve_stable_catalog_period_generations(
    connection, control_schema, previous, target_as_of, candidate_generations
) -> set[str]:
    """Return candidate source generations whose organization identifier periods stay unchanged across target_as_of."""
    candidates = set(candidate_generations)
    if not candidates or previous is None:
        return set()
    previous_as_of = _coerce_catalog_date(previous.get("as_of"))
    coerced_target = _coerce_catalog_date(target_as_of)
    if previous_as_of is None or coerced_target is None:
        return set()
    if previous_as_of == coerced_target:
        return candidates
    if not await _has_stable_approved_catalog_periods(
        connection, control_schema, previous["metadata_approved_revision"], previous_as_of, coerced_target
    ):
        return set()
    catalog = storage_identifier(previous["schema_name"])
    window_low, window_high = _safe_catalog_date_window(previous_as_of, coerced_target)
    period_rows = await connection.fetch(
        f"""WITH raw_bounds AS (
          SELECT o.source_generation,
                 CASE WHEN i ? 'period_start' THEN i->>'period_start' ELSE i#>>'{{period,start}}' END AS start_at,
                 CASE WHEN i ? 'period_end' THEN i->>'period_end' ELSE i#>>'{{period,end}}' END AS end_at
          FROM {catalog}.registry_fhir_catalog_observation o
          CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(o.document_json->'identifiers')='array'
              THEN o.document_json->'identifiers' ELSE '[]'::jsonb END
          ) i
          WHERE o.source_generation=ANY($1::text[])
            AND o.resource_type='Organization'
            AND o.observation_kind='organization'
        )
        SELECT DISTINCT source_generation,left(start_at,65) AS start_at,left(end_at,65) AS end_at
        FROM raw_bounds
        WHERE (
          start_at IS NOT NULL AND NOT (
            char_length(start_at)<=64
            AND start_at ~ $4
            AND (left(start_at,10) COLLATE "C"<$2 OR left(start_at,10) COLLATE "C">$3)
          )
        ) OR (
          end_at IS NOT NULL AND NOT (
            char_length(end_at)<=64
            AND end_at ~ $4
            AND (left(end_at,10) COLLATE "C"<$2 OR left(end_at,10) COLLATE "C">$3)
          )
        )""",
        sorted(candidates),
        window_low,
        window_high,
        _SAFE_ISO_BOUND_PATTERN,
    )
    unstable_generations = {
        period["source_generation"]
        for period in period_rows
        if not _is_catalog_bound_stable(period["start_at"], previous_as_of, coerced_target, True)
        or not _is_catalog_bound_stable(period["end_at"], previous_as_of, coerced_target, False)
    }
    return candidates - unstable_generations


async def _has_stable_catalog_periods(loader, control, previous, today):
    previous_as_of = _coerce_catalog_date(previous.get("as_of"))
    target_as_of = _coerce_catalog_date(today)
    if previous_as_of is None or target_as_of is None:
        return False
    catalog = storage_identifier(previous["schema_name"])
    periods = loader.cursor(
        f"""WITH bounds AS (
          SELECT a->>'valid_from' AS start_at,a->>'valid_to' AS end_at
          FROM {storage_identifier(control)}.registry_approved_record r
          CROSS JOIN LATERAL jsonb_array_elements(
            coalesce(r.record_json->'identifier_assertions','[]') || coalesce(r.record_json->'group_assertions','[]')
          ) a WHERE r.approved_revision=$1 AND r.record_kind='company'
          UNION ALL
          SELECT CASE WHEN i ? 'period_start' THEN i->>'period_start' ELSE i#>>'{{period,start}}' END,
                 CASE WHEN i ? 'period_end' THEN i->>'period_end' ELSE i#>>'{{period,end}}' END
          FROM {catalog}.registry_fhir_catalog_observation o
          CROSS JOIN LATERAL jsonb_array_elements(
            CASE WHEN jsonb_typeof(o.document_json->'identifiers')='array'
              THEN o.document_json->'identifiers' ELSE '[]'::jsonb END
          ) i
          WHERE o.observation_kind='organization'
        ) SELECT DISTINCT left(start_at,65) AS start_at,left(end_at,65) AS end_at FROM bounds
          WHERE start_at IS NOT NULL OR end_at IS NOT NULL""",
        previous["metadata_approved_revision"],
    )
    async for period in periods:
        for field, is_start in (("start_at", True), ("end_at", False)):
            bound_text = period[field]
            if bound_text is not None and len(bound_text) > 64:
                return False
            if _is_source_bound_current(bound_text, previous_as_of, is_start) != _is_source_bound_current(
                bound_text, target_as_of, is_start
            ):
                return False
    return True


async def can_reuse_imported_capture_date(connection, capture, effective_date):
    """Check role start and inclusive end dates for an undated source's frozen graph."""
    graph = capture["graph"]
    captured_on = graph["membership_as_of"]
    if graph["origin"]["semantic_projection_as_of"] is not None or effective_date == captured_on:
        return True
    if effective_date < captured_on:
        return False
    # Both graph producers evaluate role bounds using the first ten characters of ISO date/times.
    is_v7_capture = capture.get("descriptor_version") == 7 or "period_bounds" in capture.get("tables", {})
    query = (
        f"SELECT EXISTS(SELECT FROM {storage_identifier(capture['schema_name'])}.source_period_bounds "
        'WHERE (period_start_date COLLATE "C">$1 AND period_start_date COLLATE "C"<=$2) OR '
        '(period_end_date COLLATE "C">=$1 AND period_end_date COLLATE "C"<$2))'
        if is_v7_capture
        else f"SELECT EXISTS(SELECT FROM {storage_identifier(capture['schema_name'])}.source_cells "
        "WHERE resource_type IN ('PractitionerRole','OrganizationAffiliation') AND "
        '((left(period_start,10) COLLATE "C">$1 AND left(period_start,10) COLLATE "C"<=$2) OR '
        '(left(period_end,10) COLLATE "C">=$1 AND left(period_end,10) COLLATE "C"<$2)))'
    )
    try:
        async with connection.transaction():
            crossed = await connection.fetchval(query, captured_on, effective_date)
    except (
        asyncpg.UndefinedTableError,
        asyncpg.UndefinedColumnError,
        asyncpg.InvalidSchemaNameError,
        asyncpg.InsufficientPrivilegeError,
    ):
        return False
    return crossed is False


async def _has_stable_membership_periods(reader, control, manifest, inventory, today):
    recipes = await resolve_retained_registry_source_recipes(reader, manifest, control_schema=control)
    descriptors = [
        item
        for item in (*inventory.fhir_descriptors, *inventory.carried_fhir_descriptors)
        if not is_practitioner_enrichment(item)
    ]
    descriptors.extend(native_catalog_descriptor(source) for source in inventory.native_sources)
    descriptors_by_coordinates = {RegistryNetworkSourceCoordinates(**item["coordinates"]): item for item in descriptors}
    if not descriptors_by_coordinates or len(descriptors_by_coordinates) != len(descriptors):
        return False
    for recipe in recipes:
        coordinates = recipe.binding_coordinates
        descriptor = descriptors_by_coordinates.pop(coordinates, None)
        if descriptor is None:
            return False
        if coordinates.source_system == "fhir" and (
            not is_compatible_typed_recipe(recipe, descriptor, None)
            or not await can_reuse_imported_capture_date(reader, recipe.source_pin.capture, today.isoformat())
        ):
            return False
    return not descriptors_by_coordinates


def has_same_dated_catalog_inputs(previous, expected, inventory):
    """Compare all catalog inputs using the previous snapshot's persisted date and inventory token."""
    from process.registry_fhir_catalog_validation import metadata_generation
    from process.registry_imported_catalog_preparation import imported_catalog_accounting

    dated = inventory.at_date(previous["as_of"].isoformat())
    expected_by_field = {**expected, "as_of": previous["as_of"], "accounting_json": imported_catalog_accounting(dated)}
    return metadata_generation(expected_by_field) == previous["metadata_generation"]


async def published_date_accounting(loader, grant, manifest, previous, expected, inventory):
    """Return preparation accounting for an exact or date-equivalent serving snapshot."""
    if previous is None:
        return None
    if previous["metadata_generation"] == expected["metadata_generation"]:
        return {}
    if (
        inventory is None
        or manifest is None
        or previous["published_at"] is None
        or previous["as_of"] >= expected["as_of"]
        or not has_same_dated_catalog_inputs(previous, expected, inventory)
    ):
        return None
    if not await _has_stable_catalog_periods(loader, grant.control_schema, previous, expected["as_of"]):
        return None
    reader = await fhir_catalog_registry_connection(loader)
    try:
        async with reader.transaction():
            if await _has_stable_membership_periods(
                reader, grant.control_schema, manifest, inventory, expected["as_of"]
            ):
                return {"resumed_snapshot_as_of": previous["as_of"].isoformat()}
    except RegistrySourceRecipeError:
        # A historical generation without a complete readable recipe inventory needs normal preparation.
        return None
    return None
