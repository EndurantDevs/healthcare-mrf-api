# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Kaiser Permanente public Provider Directory: sparse offset windows, _include crawl and reference repair."""

from sqlalchemy import Text, and_, case, func, literal, or_
from sqlalchemy.dialects.postgresql import JSONB, array

from process import provider_directory_uhc_scan as uhc_scan

API_BASE = "https://kpx-service-bus.kp.org/service/hp/mhpo/healthplanproviderv1rc"
PAGE_COUNT = 250
CRAWLED_RESOURCES = ("PractitionerRole", "OrganizationAffiliation", "InsurancePlan")
NODE_RESOURCES = ("Practitioner", "Organization", "Location", "HealthcareService")
# Second hop: nodes that only included resources point to.
NODE_REFERENCE_FIELDS = {
    "HealthcareService": {"Organization": ("provided_by_ref",), "Location": ("location_refs",)},
    "Location": {"Organization": ("managing_organization_ref",)},
    "Organization": {"Organization": ("part_of_ref",)},
}
# Lower bound per crawled type to reject truncated runs while allowing catalog turnover.
MINIMUM_ROWS = {"PractitionerRole": 176_663, "OrganizationAffiliation": 350_000, "InsurancePlan": 300_000}
TOTAL_DRIFT_RATIO = 0.01
REPAIR_BATCH_SIZE = 50
REPAIR_CONCURRENCY = 8
REPAIR_ROUNDS = 4
TOTAL_DRIFT_ERROR = "kaiser_advertised_total_drift"
ROWS_BELOW_MINIMUM_ERROR = "kaiser_rows_below_previous_edition"
REFERENCE_REPAIR_ERROR = "kaiser_reference_repair_incomplete"
# Activation evidence of the retired manual census; its database guard pins the row's sealed metadata.
REVIEWED_SUBSET_ACTIVATION_KEYS = (
    "provider_directory_reviewed_subset_activation_v1",
    "provider_directory_reviewed_subset_activation_v2",
)
_TOTALS = {}
_STORED_INCLUDES = {}


def is_source(directory, source_record):
    """Match the one public Kaiser base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


RETIRED_CENSUS_KEYS = (
    *REVIEWED_SUBSET_ACTIVATION_KEYS,
    "provider_directory_acquisition_blocked_reason",
    "provider_directory_candidate_status",
    "provider_directory_override",
    "provider_directory_reviewed_root_policy_v1",
    "provider_directory_server_issued_subset_resources",
    "provider_directory_verification_campaign_id",
    *(
        f"provider_directory_current_version_census_{name}"
        for name in (
            "canonicalization_version",
            "completion_scopes",
            "continuation_strategy",
            "contract_version",
            "page_count",
            "start_urls",
            "strategy",
            "strategy_version",
            "traversal_version",
        )
    ),
)


def _retired_census_row_sql(target_metadata, incoming_metadata):
    """An activated manual census row whose seed is now an ordinary acquisition."""
    activated = " OR ".join(
        f"pg_catalog.jsonb_typeof({target_metadata} -> '{key}') = 'object'" for key in REVIEWED_SUBSET_ACTIVATION_KEYS
    )
    return f"(({activated}) AND {incoming_metadata} ->> 'provider_directory_manual_only' = 'false')"


def _retired_census_row_expression(target_metadata, incoming_metadata):
    """Expression twin of _retired_census_row_sql for VALUES upserts."""
    return and_(
        or_(
            *(
                func.jsonb_typeof(target_metadata.op("->")(literal(key))) == literal("object")
                for key in REVIEWED_SUBSET_ACTIVATION_KEYS
            )
        ),
        incoming_metadata.op("->>")(literal("provider_directory_manual_only")) == literal("false"),
    )


def retired_metadata_sql(target_metadata, incoming_metadata, otherwise):
    """A retired census or institutional-snapshot row drops old state and takes the seed metadata."""
    from process import provider_directory_excellus as excellus

    keys = ", ".join(f"'{key}'" for key in RETIRED_CENSUS_KEYS)
    retired = f"({target_metadata} - ARRAY[{keys}]::text[]) || {incoming_metadata}"
    excellus_cond = excellus.retired_snapshot_condition_sql(target_metadata, incoming_metadata)
    excellus_retired = excellus.retired_metadata_value_sql(target_metadata, incoming_metadata)
    return (
        f"CASE WHEN {excellus_cond} THEN {excellus_retired} "
        f"WHEN {_retired_census_row_sql(target_metadata, incoming_metadata)} THEN {retired} "
        f"ELSE {otherwise} END"
    )


def retired_metadata_expression(target_metadata, incoming_metadata, otherwise):
    """Expression twin of retired_metadata_sql for VALUES upserts."""
    from process import provider_directory_excellus as excellus

    retired = target_metadata.op("-")(array(RETIRED_CENSUS_KEYS, type_=Text)).op("||")(incoming_metadata)
    return case(
        (
            excellus.retired_snapshot_condition_expression(target_metadata, incoming_metadata),
            excellus.retired_metadata_value_expression(target_metadata, incoming_metadata),
        ),
        (_retired_census_row_expression(target_metadata, incoming_metadata), retired),
        else_=otherwise,
    )


def retired_endpoint_sql(target_prefix, incoming_prefix):
    """A retired census or institutional-snapshot row moves to the seed endpoint."""
    from process import provider_directory_excellus as excellus

    target_meta = f'{target_prefix}."metadata_json"::jsonb'
    incoming_meta = f'{incoming_prefix}."metadata_json"::jsonb'
    row = _retired_census_row_sql(target_meta, incoming_meta)
    excellus_row = excellus.retired_snapshot_condition_sql(target_meta, incoming_meta)
    incoming = f'{incoming_prefix}."endpoint_id"'
    return f'CASE WHEN ({row} OR {excellus_row}) THEN {incoming} ELSE COALESCE({target_prefix}."endpoint_id", {incoming}) END'


def retired_endpoint_expression(table, excluded):
    """Expression twin of retired_endpoint_sql for VALUES upserts."""
    from process import provider_directory_excellus as excellus

    target_meta = table.c.metadata_json.cast(JSONB)
    incoming_meta = excluded.metadata_json.cast(JSONB)
    row = _retired_census_row_expression(target_meta, incoming_meta)
    excellus_row = excellus.retired_snapshot_condition_expression(target_meta, incoming_meta)
    return case(
        (or_(row, excellus_row), excluded.endpoint_id),
        else_=func.coalesce(table.c.endpoint_id, excluded.endpoint_id),
    )


def seed_rows():
    """Keep the reviewed identity fields so the source id stays stable."""
    resources = list(CRAWLED_RESOURCES)
    return [
        {
            "id": "kaiser",
            "org_name": "Kaiser Permanente",
            "plan_name": "Kaiser Permanente Provider Directory",
            "api_base": API_BASE,
            "auth_type": "none",
            "requires_registration": False,
            "source": "healthporta-reviewed-provider-directory-candidate",
            "source_url": API_BASE,
            "fhir_version": "4.0.1",
            "note": "Three link collections crawled with _include=*; referenced resources are repaired by _id.",
            "metadata_json": {
                "provider_directory_confirmed_base": API_BASE,
                "provider_directory_confirmed_catalog_url": API_BASE,
                "provider_directory_confirmed_metadata_url": API_BASE + "/metadata",
                "provider_directory_supported_resources": resources,
                "provider_directory_fully_enumerable_resources": resources,
                "provider_directory_expected_nonempty_resources": resources,
                "provider_directory_resource_fetch_order": resources,
                "provider_directory_resource_page_count_caps": dict.fromkeys(resources, PAGE_COUNT),
                "provider_directory_coverage_mode": "full",
                "provider_directory_manual_only": False,
                "provider_directory_acquisition_enabled": True,
            },
        }
    ]


def start_url(directory, source_record, url):
    """Crawled link types bring their referenced nodes on the same page."""
    return directory._url_with_replaced_query_item(url, "_include", "*") if is_source(directory, source_record) else url


async def page_entries(directory, source_record, resource_type, response_payload, page_url, persist, run_id):
    """Store included resources under their own type once per run and return only the page's matches."""
    entries = directory._bundle_entries(response_payload)
    if not is_source(directory, source_record):
        return entries
    run_key = (source_record["source_id"], run_id)
    if isinstance(response_payload.get("total"), int):
        _TOTALS.setdefault((*run_key, resource_type), response_payload["total"])
    stored_keys = _STORED_INCLUDES.setdefault(run_key, set())
    matches, included_by_model = [], {}
    for entry in entries:
        resource = entry["resource"]
        if resource.get("resourceType") == resource_type:
            matches.append(entry)
            continue
        key = f"{resource.get('resourceType')}/{resource.get('id')}"
        if persist is None or key in stored_keys:
            continue
        parsed = directory.parse_fhir_resource(
            source_record["source_id"],
            resource,
            resource_url=directory._clean_text(entry.get("fullUrl")),
            acquisition=directory._rest_bundle_acquisition(entry, page_url, source_record),
            run_id=run_id,
            normalize_location_contacts=False,
        )
        if parsed:
            stored_keys.add(key)
            included_by_model.setdefault(parsed[0], []).append(parsed[1])
    for model, resource_rows in included_by_model.items():
        await persist(model, resource_rows)
    return matches


async def _advertised_total(directory, source_record, resource_type, timeout):
    url = f"{API_BASE}/{resource_type}?_summary=count"
    status, count_bundle, error, _elapsed = await directory._fetch_source_json(source_record, url, timeout=timeout)
    total = count_bundle.get("total") if status == 200 and not error and isinstance(count_bundle, dict) else None
    return total if isinstance(total, int) else None


async def _stored_count(directory, dataset_id, resource_type):
    return (await uhc_scan.stored_resource_counts(directory, dataset_id, (resource_type,))).get(resource_type, 0)


_DEFAULT_STORED_COUNT = _stored_count


async def _repair_references(directory, source_record, persist, dataset_id, *, timeout, run_id):
    """Read by _id every node a stored resource points to until nothing new is missing; return unresolved keys."""
    reader = uhc_scan._ReferenceReader(
        directory,
        source_record,
        persist,
        timeout=timeout,
        run_id=run_id,
        use_batches=True,
        concurrency=REPAIR_CONCURRENCY,
    ).use_types(dict.fromkeys(NODE_RESOURCES, REPAIR_BATCH_SIZE), authoritative_batches=True)
    all_resources = {*CRAWLED_RESOURCES, *NODE_RESOURCES}
    fields_by_source = uhc_scan.reference_fields(directory, all_resources, CRAWLED_RESOURCES, NODE_RESOURCES)
    fields_by_source |= NODE_REFERENCE_FIELDS
    from process.provider_directory_stage2_progress import emit_stage2_progress

    attempted_keys = set()
    watermark = None
    for repair_round in range(REPAIR_ROUNDS + 1):
        await emit_stage2_progress(
            f"reference_closure:round={repair_round + 1}",
            is_forced=True,
            counters_by_name={"reference_closure_round": repair_round + 1},
        )
        stored_missing, watermark = await uhc_scan.missing_references_since(
            directory, dataset_id, fields_by_source, watermark=watermark
        )
        # A 404 stays missing in storage; it is counted once and never read again.
        missing_keys = [key for key in stored_missing if key not in attempted_keys]
        if not missing_keys or repair_round == REPAIR_ROUNDS:
            return reader, missing_keys
        attempted_keys.update(missing_keys)
        await emit_stage2_progress(
            f"reference_closure:round={repair_round + 1}:fetch={len(missing_keys)}",
            is_forced=True,
            counters_by_name={
                "reference_closure_round": repair_round + 1,
                "reference_closure_attempted": len(attempted_keys),
            },
        )
        if failed_keys := await reader.read(missing_keys):
            return reader, failed_keys


async def close_references(directory, source_record, persist, diagnostics_by_type, count_by_type, *, timeout, run_id):
    """Repair references, then gate the crawl on advertised-total drift and the previous edition's row counts."""
    crawled_diagnostics = [diagnostics_by_type.get(resource_type) for resource_type in CRAWLED_RESOURCES]
    if not all(diagnostic and uhc_scan._is_scan_complete(directory, diagnostic) for diagnostic in crawled_diagnostics):
        return
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required():
        for diagnostic in crawled_diagnostics:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR
        return
    reader, unresolved_keys = await _repair_references(
        directory, source_record, persist, dataset_id, timeout=timeout, run_id=run_id
    )
    run_key = (source_record["source_id"], run_id)
    _STORED_INCLUDES.pop(run_key, None)
    all_resource_types = (*CRAWLED_RESOURCES, *NODE_RESOURCES)
    stored_by_type = (
        await uhc_scan.stored_resource_counts(directory, dataset_id, all_resource_types)
        if _stored_count is _DEFAULT_STORED_COUNT
        else {rt: await _stored_count(directory, dataset_id, rt) for rt in all_resource_types}
    )
    count_by_type.update({resource_type: stored_by_type[resource_type] for resource_type in NODE_RESOURCES})
    for resource_type, diagnostic in zip(CRAWLED_RESOURCES, crawled_diagnostics):
        before = _TOTALS.pop((*run_key, resource_type), None)
        after = await _advertised_total(directory, source_record, resource_type, timeout)
        diagnostic["kaiser_acquisition"] = {
            "advertised_total_before": before,
            "advertised_total_after": after,
            "rows_stored": stored_by_type[resource_type],
            "node_rows_stored": {node_type: stored_by_type[node_type] for node_type in NODE_RESOURCES},
            "reference_repair": reader.counts_by_type,
            "unresolved_references": len(unresolved_keys),
        }
        if unresolved_keys:
            diagnostic["error"] = REFERENCE_REPAIR_ERROR
        elif before is not None and (after is None or abs(after - before) > before * TOTAL_DRIFT_RATIO):
            diagnostic["error"] = TOTAL_DRIFT_ERROR
        elif stored_by_type[resource_type] < MINIMUM_ROWS[resource_type]:
            diagnostic["error"] = ROWS_BELOW_MINIMUM_ERROR
