# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Postal ZIP+4 descent, transport shaping and reference closure for the capped UHC FHIR search."""

import asyncio
import hashlib
import re
import time
import urllib.parse
from contextlib import aclosing
from dataclasses import replace
from functools import lru_cache, partial
from itertools import batched, islice

from db.plan_release_storage import storage_relation
from process import geo_import
from process import provider_directory_optum_pages as optum_pages
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_resource_hash import RESOURCE_TRANSPORT_PAYLOAD_FIELDS
from process.provider_directory_zip_inventory import national_zip_codes

POSTAL_SEARCH_PARAMS = {
    "PractitionerRole": "location.address-postalcode",
    "OrganizationAffiliation": "location.address-postalcode",
    "Location": "address-postalcode",
}
BEST_EFFORT_TYPES = frozenset({"Practitioner", "Organization"})
BARE_ZIP_ERROR = "uhc_bare_zip_postal_codes_unverified"
REFERENCE_CLOSURE_ERROR = "uhc_reference_closure_incomplete"
REFERENCE_SOURCE_TYPES = ("InsurancePlan", "PractitionerRole", "OrganizationAffiliation")
REFERENCE_TARGET_TYPES = ("Practitioner", "Organization", "Location")
REFERENCE_BATCH_SIZE = {"Practitioner": 15, "Organization": 15, "Location": 10}
ROLE_LINK_FIELDS = {"Practitioner": "practitioner_ref", "Organization": "organization_ref", "Location": "location_refs"}
LEAF_RETRY_DELAYS_SECONDS = (5.0, 30.0, 120.0, 300.0)
RETRY_ROUNDS = 2
RETRY_DELAY_SECONDS = 2.0
BLOCKED_STATUS_CODES = frozenset({401, 403})
BLOCKED_ABORT_THRESHOLD = 8
REFERENCE_FLUSH_ROWS = 500
REFERENCE_PREFILL_DISCOVERY_SECONDS = 10.0
_DIGITS = "0123456789"
_ZIP5 = re.compile(r"[0-9]{5}")
_PARTIAL_ZIP4 = re.compile(r"[0-9]{5}-[0-9]{1,3}")
_OPTUM_RESOURCE_ID_TAG = "http://optum.com/fhir/wm/system/2021/07/resourceid"


def is_source(directory, source_record):
    """Match the public Optum Flex base, which caps every search at 10,000 rows."""
    base = source_record.get("canonical_api_base") or source_record.get("api_base")
    return directory._canonical_base(base) == directory.UHC_PROVIDER_DIRECTORY_BASE


def _resource_id_tag_index(tags):
    """Identify one ordinary provider transport coding inside FHIR metadata."""
    if not isinstance(tags, list):
        return None
    matches = [
        index for index, tag in enumerate(tags) if isinstance(tag, dict) and tag.get("system") == _OPTUM_RESOURCE_ID_TAG
    ]
    if len(matches) != 1:
        return None
    tag = tags[matches[0]]
    code = tag.get("code")
    if tag.keys() == {"system", "code"} and isinstance(code, str) and code:
        return matches[0]
    return None


def has_ambiguous_resource_id_tag(payload):
    """Return whether a payload carries duplicate or malformed Optum resourceid tags."""
    metadata_by_field = payload.get("fhir_meta")
    if not isinstance(metadata_by_field, dict):
        return False
    tags = metadata_by_field.get("tag")
    if not isinstance(tags, list):
        return False
    matching_tags = [tag for tag in tags if isinstance(tag, dict) and tag.get("system") == _OPTUM_RESOURCE_ID_TAG]
    if not matching_tags:
        return False
    if len(matching_tags) != 1:
        return True
    tag_by_field = matching_tags[0]
    code = tag_by_field.get("code")
    return not (tag_by_field.keys() == {"system", "code"} and isinstance(code, str) and bool(code))


def _is_optum_resource_observation(payload, api_base, resource_url):
    """Require the importer-recorded fetch location as well as the supplied full URL."""
    fetch_url = payload.get("fhir_fetch_url")
    return (
        payload.get("resource_url") == resource_url
        and isinstance(fetch_url, str)
        and (fetch_url == api_base or fetch_url.startswith(f"{api_base}/"))
    )


def align_replayed_resource_id_tag(directory, resource_type, previous, incoming):
    """Keep the complete incoming provenance while comparing Optum replayed content."""
    previous_meta = previous.get("fhir_meta")
    incoming_meta = incoming.get("fhir_meta")
    if not isinstance(previous_meta, dict) or not isinstance(incoming_meta, dict):
        return previous
    previous_tags = previous_meta.get("tag")
    incoming_tags = incoming_meta.get("tag")
    previous_index = _resource_id_tag_index(previous_tags)
    incoming_index = _resource_id_tag_index(incoming_tags)
    if previous_index is None or incoming_index is None:
        return previous
    api_base = directory.UHC_PROVIDER_DIRECTORY_BASE
    resource_url = f"{api_base}/{resource_type}/{incoming.get('resource_id')}"
    if not all(
        _is_optum_resource_observation(observation, api_base, resource_url) for observation in (previous, incoming)
    ):
        return previous
    if previous_tags[previous_index] == incoming_tags[incoming_index]:
        return previous
    aligned_tags = previous_tags.copy()
    aligned_tags[previous_index] = incoming_tags[incoming_index]
    metadata_by_field = {field: field_value for field, field_value in previous_meta.items() if field != "lastUpdated"}
    metadata_by_field["tag"] = aligned_tags
    if "lastUpdated" in incoming_meta:
        metadata_by_field["lastUpdated"] = incoming_meta["lastUpdated"]
    payload_by_field = {
        field: field_value for field, field_value in previous.items() if field not in RESOURCE_TRANSPORT_PAYLOAD_FIELDS
    }
    payload_by_field.update(
        {field: incoming[field] for field in RESOURCE_TRANSPORT_PAYLOAD_FIELDS if field in incoming}
    )
    return {**payload_by_field, "fhir_meta": metadata_by_field}


def postal_child_prefixes(prefix):
    """Split a capped prefix: digits to five, then `<zip5>-<digit>`, then digits to the full ZIP+4."""
    if _ZIP5.fullmatch(prefix):
        return [f"{prefix}-{digit}" for digit in _DIGITS]
    if len(prefix) < 5 or _PARTIAL_ZIP4.fullmatch(prefix):
        return [prefix + digit for digit in _DIGITS]
    return []


@lru_cache(maxsize=1)
def location_zip_codes():
    """Freeze the national and geographic reference ZIPs shipped with this worker."""
    codes = set(national_zip_codes())
    for values in geo_import._geo_rows(geo_import.DEFAULT_SOURCE):
        if _ZIP5.fullmatch(values["zip_code"]):
            codes.add(values["zip_code"])
    return tuple(sorted(codes))


def _has_postal_filter(start_url):
    return "address-postalcode" in urllib.parse.parse_qs(urllib.parse.urlsplit(start_url).query, keep_blank_values=True)


@lru_cache(maxsize=1)
def _location_zip_digest():
    return hashlib.sha256("\n".join(location_zip_codes()).encode("ascii")).hexdigest()


def location_plan_identity(directory, source_record):
    """Bind unrestricted Location checkpoints to the image's exact ZIP plan."""
    start_url = directory._resource_start_url(source_record, "Location", page_count=1)
    return _location_zip_digest() if start_url and not _has_postal_filter(start_url) else None


async def resolve_retained_checkpoint_context(directory, source_records, dataset_resources, checkpoint_context):
    """Fall back to a pre-ZIP-plan UHC checkpoint scope only when it proves a retained retry."""
    if (
        checkpoint_context is None
        or not checkpoint_context.retry_of_run_id
        or checkpoint_context.canonical_api_base != directory.UHC_PROVIDER_DIRECTORY_BASE
    ):
        return checkpoint_context
    endpoint_id = directory._endpoint_id_for_source_records(source_records)
    selected_resources = tuple(sorted(set(dataset_resources)))
    if not endpoint_id or not selected_resources:
        return checkpoint_context
    if (
        await directory._checkpoint_candidate_dataset_id(checkpoint_context, endpoint_id, selected_resources)
        is not None
    ):
        return checkpoint_context
    source_id_values = sorted(source_record["source_id"] for source_record in source_records)
    checkpoint_source_record = directory._scoped_partition_source_record(source_records, source_id_values)
    legacy_identity = directory._pagination_checkpoint_scope_identity(
        checkpoint_source_record,
        source_id_values,
        include_location_zip_plan=False,
    )
    if legacy_identity is None or legacy_identity[1] == checkpoint_context.source_scope_hash:
        return checkpoint_context
    legacy_context = replace(checkpoint_context, source_scope_hash=legacy_identity[1])
    if await directory._checkpoint_candidate_dataset_id(legacy_context, endpoint_id, selected_resources) is not None:
        return legacy_context
    return checkpoint_context


async def location_start_urls(directory, source_record, page_count):
    """Check the live reference at initial intake, then reuse the worker's immutable ZIP plan."""
    start_url = directory._resource_start_url(source_record, "Location", page_count=page_count)
    if not start_url:
        return []
    if _has_postal_filter(start_url):
        return [start_url]
    codes = location_zip_codes()
    context = source_record.get("_pagination_checkpoint_context")
    if context and context.retry_of_run_id:
        if not context.lineage_verified:
            raise RuntimeError("provider_directory_uhc_location_zip_retry_unverified")
    else:
        relation = storage_relation(directory._schema(), "geo_zip_lookup")
        zip_rows = await directory.db.all(
            f"SELECT DISTINCT zip_code FROM {relation} WHERE zip_code ~ '^[0-9]{{5}}$' ORDER BY zip_code"
        )
        if not zip_rows:
            raise RuntimeError("provider_directory_uhc_location_zip_inventory_empty")
        if {row[0] for row in zip_rows}.difference(codes):
            raise RuntimeError("provider_directory_uhc_location_zip_inventory_changed")
    return [directory._url_with_query_item(start_url, "address-postalcode", code) for code in codes]


def location_partition_predicate_error(directory, source_record, resource_type, url, bundle):
    """Fail a Location partition if a returned address falls outside its search."""
    if resource_type != "Location" or not is_source(directory, source_record):
        return None
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True))
    state = directory._clean_text(query_by_name.get("address-state"))
    city = directory._uhc_query_prefix(query_by_name, "address-city") if state else None
    postal = directory._uhc_query_prefix(query_by_name, "address-postalcode")
    if not state and not postal:
        return None
    for entry in directory._bundle_entries(bundle):
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != "Location":
            continue
        address = resource.get("address")
        address = address if isinstance(address, dict) else {}
        if state and (directory._clean_text(address.get("state")) or "").casefold() != state.casefold():
            return "uhc_location_address_state_predicate_rejected"
        if city and not (directory._clean_text(address.get("city")) or "").casefold().startswith(city.casefold()):
            return "uhc_location_address_city_predicate_rejected"
        if postal and not (directory._clean_text(address.get("postalCode")) or "").startswith(postal):
            return "uhc_location_address_postal_predicate_rejected"
    return None


def unenumerable_residual(directory, source_record, resource_type, start_urls):
    """State what postal partitions cannot reach: rows whose location has no postal code to search by."""
    search_param = POSTAL_SEARCH_PARAMS.get(resource_type)
    if not search_param or not is_source(directory, source_record):
        return None
    if not any(search_param in urllib.parse.parse_qs(urllib.parse.urlsplit(url).query) for url in start_urls):
        return None
    if resource_type == "Location":
        return {"unenumerable_residual": "location_outside_known_zip_inventory"}
    # `:missing` is ignored and unfiltered totals clamp at the cap, so this residual cannot be counted or listed.
    return {"unenumerable_residual": "location_without_postal_code"}


def request_concurrency(directory, source_records):
    """Let the partition setting bound in-flight requests only when every source is this endpoint."""
    if source_records and all(is_source(directory, source_record) for source_record in source_records):
        return min(100, directory._partition_fetch_concurrency())
    return 1


def resource_batch_size(directory, runner, source_record):
    """Share the row-buffer budget across postal families in the wave."""
    size = runner.options.stream_batch_size
    if (
        runner.is_streaming
        and runner.effective_concurrency > 1
        and directory._is_uhc_role_postal_partition_enabled(source_record)
    ):
        return max(1, size // runner.effective_concurrency)
    return size


def enter_proxy_cursor(directory, source_record, resource_type, request_url):
    """Keep one partition on one proxy route while spreading partitions across the pool."""
    identity = directory._uhc_partition_identity(source_record, resource_type, request_url)
    return source_proxy.PARTITION_CURSOR_KEY.set(f"{resource_type}:{identity}" if identity else None)


async def _location_total(directory, source_record, postal_prefix, timeout):
    url = directory._url_with_query_params(
        f"{directory.UHC_PROVIDER_DIRECTORY_BASE}/Location",
        {"address-postalcode": postal_prefix, "_summary": "count"},
    )
    status_code, payload, fetch_error, _elapsed = await directory._fetch_source_json(
        source_record, url, timeout=timeout
    )
    if status_code != 200 or fetch_error or not isinstance(payload, dict):
        return None
    return directory._bundle_total(payload)


async def split_guard_error(directory, request):
    """Fail closed when a split ZIP holds Locations whose code does not start `<zip5>-`."""
    search_param = POSTAL_SEARCH_PARAMS.get(request.resource_type)
    if not search_param or not is_source(directory, request.source_record):
        return None
    query_by_name = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(request.current_url).query))
    prefix = query_by_name.get(search_param) or ""
    if not _ZIP5.fullmatch(prefix):
        return None
    timeout = request.fetch_options.timeout
    bare_total = await _location_total(directory, request.source_record, prefix, timeout)
    dashed_total = await _location_total(directory, request.source_record, f"{prefix}-", timeout)
    # Re-read the bare total so a change between the two reads cannot pass as equal.
    recheck_total = await _location_total(directory, request.source_record, prefix, timeout)
    if bare_total is None or not bare_total == dashed_total == recheck_total:
        return BARE_ZIP_ERROR
    if bare_total >= directory.UHC_ADAPTIVE_PARTITION_TOTAL_CAP:
        return BARE_ZIP_ERROR
    return None


def _rollback_deferred_unreadable_counts(request):
    """Revert tentative per-leaf unreadable counts before an in-run leaf re-walk."""
    if not request.unreadable_page_counts:
        return
    reverted_pages = len(request.unreadable_page_counts)
    reverted_slots = sum(request.unreadable_page_counts)
    state = request.state
    state.unreadable_optum_page_count = max(0, state.unreadable_optum_page_count - reverted_pages)
    state.unreadable_optum_slot_count = max(0, state.unreadable_optum_slot_count - reverted_slots)
    state.partition_error_count = max(0, state.partition_error_count - reverted_pages)
    if state.partition_error_count == 0:
        state.error_message = None
    elif state.error_message and state.error_message.startswith("partition_errors_"):
        parts = state.error_message.split("_", 3)
        if len(parts) == 4:
            state.error_message = f"partition_errors_{state.partition_error_count}_{parts[3]}"
    request.unreadable_page_counts.clear()


def defer_failed_leaf(directory, request, fetch_error):
    """Queue the whole leaf for a later in-run retry and forget its page identities so the re-walk is not a loop."""
    if request.is_residual_only:
        # shortcut: a name parent's residual walk is a best-effort bulk pass; by-id closure reads referenced rows.
        return
    _rollback_deferred_unreadable_counts(request)
    for page_identity in request.page_identities:
        request.state.seen_urls.discard(page_identity)
    request.state.retry_leaf_urls[request.partition_start_url] = fetch_error


async def retry_failed_leaves(directory, source_record, resource_type, start_url_queue, state, fetch_options):
    """Re-walk leaves whose pages still failed after transport retries, then record what remains."""
    for delay_seconds in LEAF_RETRY_DELAYS_SECONDS:
        if not state.retry_leaf_urls or state.stop_event.is_set():
            break
        deadline_at = fetch_options.deadline_at
        if deadline_at is not None:
            remaining_seconds = deadline_at - time.monotonic()
            if remaining_seconds <= 0.0:
                break
            delay_seconds = min(delay_seconds, remaining_seconds)
        await asyncio.sleep(delay_seconds)
        retry_urls = list(state.retry_leaf_urls)
        state.retry_leaf_urls.clear()
        if isinstance(start_url_queue, asyncio.LifoQueue):
            retry_urls.reverse()
        for request_url in retry_urls:
            start_url_queue.put_nowait(request_url)
        await directory._execute_partition_fetch_workers(
            source_record,
            resource_type,
            start_url_queue,
            state,
            fetch_options,
            directory._partition_fetch_concurrency(),
        )
    for fetch_error in state.retry_leaf_urls.values():
        await directory._mark_partition_fetch_error(state, fetch_error)
    state.retry_leaf_urls.clear()


async def _stored_rows(directory, dataset_id, resource_type):
    """Stream one acquired family from isolated candidate storage."""
    from process.provider_directory_generic_source_adapters import _source_family_rows

    async with aclosing(_source_family_rows(directory, dataset_id, (resource_type,))) as stored_rows:
        async for stored_row in stored_rows:
            yield stored_row["payload_json"]


_DEFAULT_STORED_ROWS = _stored_rows


def _can_use_fast_stored_query(directory):
    from process import provider_directory_generic_source_adapters as adapters
    from process import provider_directory_generic_source_policy as policy_scope

    has_source_authority = policy_scope._PUBLISHER.get() is not None or policy_scope._FACTORY.get() is not None
    return (
        _stored_rows is _DEFAULT_STORED_ROWS
        and adapters._source_family_rows is adapters._DEFAULT_SOURCE_FAMILY_ROWS
        and getattr(directory, "db", None) is not None
        and has_source_authority
    )


async def stored_resource_counts(directory, dataset_id, resource_types):
    """Count distinct active resource IDs per family without reconstructing payloads when eligible."""
    requested_types = tuple(dict.fromkeys(resource_types))
    if not requested_types:
        return {}
    if _can_use_fast_stored_query(directory):
        from process.provider_directory_reference_closure import source_family_distinct_counts

        fast_counts_by_type = await source_family_distinct_counts(directory, dataset_id, requested_types)
        if fast_counts_by_type is not None:
            return fast_counts_by_type
    count_by_type = {}
    for resource_type in requested_types:
        total = 0
        async for _stored_row in _stored_rows(directory, dataset_id, resource_type):
            total += 1
        count_by_type[resource_type] = total
    return count_by_type


def reference_fields(
    directory, resource_types, source_types=REFERENCE_SOURCE_TYPES, target_types=REFERENCE_TARGET_TYPES
):
    """Map each acquired source family to the reference fields of its acquired target families."""
    return {
        source_type: {
            target_type: fields
            for target_type, fields in directory.LINKED_REFERENCE_FIELDS.get(source_type, {}).items()
            if target_type in target_types and target_type in resource_types
        }
        for source_type in source_types
        if source_type in resource_types
    }


async def _missing_references_streaming(directory, dataset_id, fields_by_source):
    acquired_ids_by_type = {
        target_type: set() for fields_by_target in fields_by_source.values() for target_type in fields_by_target
    }
    for target_type, acquired_ids in acquired_ids_by_type.items():
        async for resource_row in _stored_rows(directory, dataset_id, target_type):
            acquired_ids.add(resource_row.get("resource_id"))

    @lru_cache(maxsize=16_384)
    def missing_key(target_type, reference):
        """Reuse the parsed key against the fixed acquired-ID snapshot."""
        key = directory._reference_resource_key(reference, target_type)
        return key if key and key[1] not in acquired_ids_by_type[target_type] else None

    missing_keys = set()
    for source_type, fields_by_target in fields_by_source.items():
        async for resource_row in _stored_rows(directory, dataset_id, source_type):
            for target_type, reference, _field in directory._row_linked_reference_candidates(
                resource_row, fields_by_target
            ):
                if key := missing_key(target_type, reference):
                    missing_keys.add(key)
    return sorted(missing_keys)


async def missing_references(directory, dataset_id, fields_by_source):
    """Hold only ids: acquired targets, then the references the source families make to them."""
    if _can_use_fast_stored_query(directory):
        from process.provider_directory_reference_closure import source_missing_reference_ids

        fast_result = await source_missing_reference_ids(directory, dataset_id, fields_by_source)
        if fast_result is not None:
            return fast_result[0]
    return await _missing_references_streaming(directory, dataset_id, fields_by_source)


_DEFAULT_MISSING_REFERENCES = missing_references


async def missing_references_since(directory, dataset_id, fields_by_source, *, watermark=None):
    """Find newly introduced missing references since watermark, honoring monkeypatched hooks."""
    if missing_references is not _DEFAULT_MISSING_REFERENCES:
        return await missing_references(directory, dataset_id, fields_by_source), None
    if _can_use_fast_stored_query(directory):
        from process.provider_directory_reference_closure import source_missing_reference_ids

        fast_result = await source_missing_reference_ids(directory, dataset_id, fields_by_source, watermark=watermark)
        if fast_result is not None:
            return fast_result
    return await _missing_references_streaming(directory, dataset_id, fields_by_source), None


def _api_base(directory, source_record):
    return directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))


async def _read_by_id(directory, source_record, resource_key, timeout, run_id):
    """Read one referenced resource; 404/410 means the reference is dangling, not a run failure."""
    resource_type, resource_id = resource_key
    url = f"{_api_base(directory, source_record)}/{resource_type}/{urllib.parse.quote(resource_id, safe='')}"
    status_code, payload, fetch_error, _elapsed = await directory._fetch_source_json(
        source_record, url, timeout=directory._source_resource_timeout(source_record, resource_type, timeout)
    )
    if status_code in {404, 410}:
        return "missing", None
    if status_code in BLOCKED_STATUS_CODES:
        return "blocked", None
    if status_code != 200 or fetch_error or not isinstance(payload, dict):
        return "failed", None
    parsed = _parse_reference(directory, source_record, resource_key, payload, url, "rest_read", run_id)
    return ("fetched", parsed) if parsed is not None else ("failed", None)


def _parse_reference(directory, source_record, resource_key, payload, fetch_url, mode, run_id):
    resource_type, resource_id = resource_key
    url = f"{_api_base(directory, source_record)}/{resource_type}/{urllib.parse.quote(resource_id, safe='')}"
    if payload.get("resourceType") != resource_type or payload.get("id") != resource_id:
        return None
    acquisition = directory.FHIRAcquisitionContext(
        self_url=url,
        fetch_url=fetch_url,
        fetch_mode=mode,
        semantic_projection_as_of=directory._source_semantic_projection_as_of(source_record),
    )
    parsed = directory.parse_fhir_resource(
        source_record["source_id"], payload, resource_url=url, acquisition=acquisition, run_id=run_id
    )
    if (
        not parsed
        or directory.RESOURCE_TYPES_BY_MODEL.get(parsed[0]) != resource_type
        or parsed[1].get("resource_id") != resource_id
    ):
        return None
    return parsed


def _is_authoritative_id_batch(bundle, expected_count):
    advertised_total = bundle.get("total")
    return bundle.get("type") == "searchset" and (
        advertised_total is None or (type(advertised_total) is int and 0 <= advertised_total <= expected_count)
    )


async def _read_id_batch(directory, source_record, resource_keys, timeout, run_id):
    resource_type = resource_keys[0][0]
    expected_ids = {resource_id for _, resource_id in resource_keys}
    if not all(re.fullmatch(r"[A-Za-z0-9.-]{1,64}", resource_id) for resource_id in expected_ids):
        return False, False, {}
    url = directory._url_with_query_params(
        f"{_api_base(directory, source_record)}/{resource_type}",
        {"_id": ",".join(resource_id for _, resource_id in resource_keys), "_count": len(resource_keys)},
    )
    status, bundle, error, _elapsed = await directory._fetch_source_json(
        source_record, url, timeout=directory._source_resource_timeout(source_record, resource_type, timeout)
    )
    if status in BLOCKED_STATUS_CODES:
        return "blocked"
    if directory._is_transient_source_fetch_failure(status, error):
        return None
    if status != 200 or error or not directory._is_bundle_payload(bundle) or directory._next_link(bundle):
        return True, False, {}
    parsed_by_key = {}
    for entry in directory._bundle_entries(bundle):
        resource_payload = entry.get("resource")
        resource_id = resource_payload.get("id") if isinstance(resource_payload, dict) else None
        resource_key = (resource_type, resource_id)
        if not isinstance(resource_id, str) or resource_id not in expected_ids or resource_key in parsed_by_key:
            return True, False, {}
        parsed = _parse_reference(directory, source_record, resource_key, resource_payload, url, "rest_bundle", run_id)
        if parsed is None:
            return True, False, {}
        parsed_by_key[resource_key] = parsed
    return True, _is_authoritative_id_batch(bundle, len(resource_keys)), parsed_by_key


class _ReferenceReader:
    """Read missing references concurrently and persist them in bounded batches."""

    def __init__(self, directory, source_record, persist, *, timeout, run_id, use_batches=False, concurrency=None):
        self.directory, self.source_record, self.persist = directory, source_record, persist
        self.timeout, self.run_id = timeout, run_id
        self.use_batches = use_batches
        self.authoritative_batches = False
        self.concurrency = concurrency or directory._partition_fetch_concurrency()
        self.rows_by_model = {}
        self._reset_block_state()
        self.use_types(REFERENCE_BATCH_SIZE)

    def _reset_block_state(self):
        self._consecutive_blocked = 0
        self._aborted = False
        self._reset_round_flags()

    def _reset_round_flags(self):
        self._round_blocked = False
        self._round_unblocked = False

    def _record_response(self, *, blocked):
        if blocked:
            self._round_blocked = True
            self._consecutive_blocked += 1
            if self._consecutive_blocked >= BLOCKED_ABORT_THRESHOLD:
                self._aborted = True
            return
        self._round_unblocked = True
        self._consecutive_blocked = 0

    def use_types(self, batch_size_by_type, *, authoritative_batches=False):
        """Read and count only these target families, in _id lists of the given sizes."""
        self.batch_size_by_type = batch_size_by_type
        self.authoritative_batches = authoritative_batches
        self.counts_by_type = {
            resource_type: {"fetched": 0, "missing": 0, "failed": 0} for resource_type in batch_size_by_type
        }
        self.written_by_type = dict.fromkeys(batch_size_by_type, 0)
        return self

    async def _flush(self, model, minimum_rows=1):
        if len(self.rows_by_model.get(model, ())) < minimum_rows:
            return
        resource_rows = self.rows_by_model.pop(model)
        written = await self.persist(model, resource_rows)
        resource_type = self.directory.RESOURCE_TYPES_BY_MODEL[model]
        self.written_by_type[resource_type] += written

    async def _resolve_key(self, resource_key, staged_by_key, is_authoritative):
        if (parsed := staged_by_key.get(resource_key)) is not None:
            return "fetched", parsed
        if self.authoritative_batches and is_authoritative:
            return "missing", None
        return await _read_by_id(self.directory, self.source_record, resource_key, self.timeout, self.run_id)

    async def _process_key_batch(self, resource_keys, failed_keys, parsed_rows):
        if self._aborted:
            failed_keys.extend(resource_keys)
            return
        batch_outcome = (
            await _read_id_batch(self.directory, self.source_record, resource_keys, self.timeout, self.run_id)
            if len(resource_keys) > 1
            else (False, False, {})
        )
        if batch_outcome == "blocked":
            self._record_response(blocked=True)
            failed_keys.extend(resource_keys)
            return
        if batch_outcome is None:
            self._record_response(blocked=False)
            failed_keys.extend(resource_keys)
            return
        request_sent, is_authoritative, staged_by_key = batch_outcome
        if request_sent:
            self._record_response(blocked=False)
        for index, resource_key in enumerate(resource_keys):
            if self._aborted:
                failed_keys.extend(resource_keys[index:])
                return
            outcome, parsed = await self._resolve_key(resource_key, staged_by_key, is_authoritative)
            if outcome == "blocked":
                self._record_response(blocked=True)
                failed_keys.append(resource_key)
                continue
            self._record_response(blocked=False)
            if outcome == "failed":
                failed_keys.append(resource_key)
                continue
            self.counts_by_type[resource_key[0]][outcome] += 1
            if parsed:
                await parsed_rows.put(parsed)

    async def _worker(self, worker_index, key_queue, failed_keys, parsed_rows):
        """Fetch and parse only; writes stay in the task that owns the transaction binding."""
        while not key_queue.empty():
            resource_keys = key_queue.get_nowait()
            cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(f"{resource_keys[0][0]}:read:{worker_index}")
            try:
                await self._process_key_batch(resource_keys, failed_keys, parsed_rows)
            finally:
                source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)
        await parsed_rows.put(None)

    async def _persist_parsed(self, parsed_rows, worker_count):
        while worker_count:
            parsed = await parsed_rows.get()
            if parsed is None:
                worker_count -= 1
                continue
            self.rows_by_model.setdefault(parsed[0], []).append(parsed[1])
            await self._flush(parsed[0], REFERENCE_FLUSH_ROWS)

    async def read(self, resource_keys):
        """Return keys that still failed after the bounded in-run retry rounds."""
        self._reset_block_state()
        for retry_round in range(RETRY_ROUNDS + 1):
            if retry_round:
                await asyncio.sleep(RETRY_DELAY_SECONDS * retry_round)
            self._reset_round_flags()
            key_queue, failed_keys = asyncio.Queue(), []
            keys_by_type = {}
            for key in resource_keys:
                keys_by_type.setdefault(key[0], []).append(key)
            for resource_type, keys in keys_by_type.items():
                batch_size = (
                    self.batch_size_by_type.get(resource_type, 1)
                    if self.use_batches and (not retry_round or self.authoritative_batches)
                    else 1
                )
                for offset in range(0, len(keys), batch_size):
                    key_queue.put_nowait(keys[offset : offset + batch_size])
            worker_count = min(self.concurrency, max(1, key_queue.qsize()))
            parsed_rows = asyncio.Queue(maxsize=2 * worker_count)
            try:
                # A failing worker cancels this task's persist loop; a failing persist cancels the workers.
                async with asyncio.TaskGroup() as task_group:
                    for index in range(worker_count):
                        task_group.create_task(self._worker(index, key_queue, failed_keys, parsed_rows))
                    await self._persist_parsed(parsed_rows, worker_count)
            except BaseExceptionGroup as worker_errors:
                raise worker_errors.exceptions[0]  # keep the caller-facing exception type
            resource_keys = failed_keys
            if not resource_keys or self._aborted or (self._round_blocked and not self._round_unblocked):
                break
        for model in list(self.rows_by_model):
            await self._flush(model)
        for resource_type, _resource_id in resource_keys:
            self.counts_by_type[resource_type]["failed"] += 1
        return resource_keys


def _scans_ready_for_reference_closure(directory, diagnostics_by_type):
    return all(
        not diagnostic.get("bounded")
        and (_is_scan_complete(directory, diagnostic) or optum_pages.has_only_unreadable_slots(diagnostic))
        for diagnostic in diagnostics_by_type.values()
    )


def _is_scan_complete(directory, diagnostic):
    return directory._is_resource_diagnostic_acquisition_complete(diagnostic) and not diagnostic.get("error")


async def hydrate_saved_role_links(
    directory, source_record, resource_type, persist, role_done, *, timeout, run_id, max_batches=None
):
    """Fill missing targets from saved roles while the role scan still runs."""
    from process.provider_directory_generic_source_adapters import missing_saved_role_links

    concurrency = max(1, directory._partition_fetch_concurrency() // 8)
    discovery_budget = REFERENCE_PREFILL_DISCOVERY_SECONDS if max_batches is not None else None
    try:
        async with asyncio.timeout(discovery_budget):
            keys = await missing_saved_role_links(
                directory, source_record["_endpoint_dataset_id"], resource_type, ROLE_LINK_FIELDS[resource_type]
            )
    except TimeoutError:
        if max_batches is None:
            raise
        return 0
    reader = _ReferenceReader(
        directory, source_record, persist, timeout=timeout, run_id=run_id, use_batches=True, concurrency=concurrency
    )
    batches = batched(keys, 2 * concurrency * REFERENCE_BATCH_SIZE.get(resource_type, 1))
    for chunk in islice(batches, max_batches):
        if role_done.is_set():
            break
        await reader.read(chunk)
    return reader.written_by_type[resource_type]


async def _seed_network_organizations(directory, runner):
    """Persist the small explicit network search through the ordinary Optum cursor."""
    resource_type = "Organization"
    source_record = runner.source_record
    options = runner.options
    start_url = directory._resource_start_url(source_record, resource_type, page_count=100)
    if not start_url:
        return 0
    request_url = directory._url_with_query_item(start_url, "type", "ntwk")
    seen_ids = set()

    async def persist_networks(model, rows):
        """Write only full Organizations with an explicit network coding."""
        networks = []
        for row in rows:
            if row["resource_id"] in seen_ids or not any(coding.get("code") == "ntwk" for coding in row["type_codes"]):
                continue
            if any(tag.get("code") == "SUBSETTED" for tag in (row.get("fhir_meta") or {}).get("tag", ())):
                continue
            seen_ids.add(row["resource_id"])
            networks.append(row)
        return await runner.persist_batch(resource_type, model, networks) if networks else 0

    state = directory.PartitionFetchState(directory.ProviderDirectoryOrganization, [])
    request = directory.PartitionChainRequest(
        source_record=source_record,
        resource_type=resource_type,
        start_url_queue=asyncio.Queue(),
        state=state,
        request_url=request_url,
        fetch_options=directory.PartitionFetchOptions(
            timeout=directory._source_resource_timeout(source_record, resource_type, options.timeout),
            run_id=options.run_id,
            row_batch_handler=persist_networks,
            row_batch_size=resource_batch_size(directory, runner, source_record),
            retain_rows=False,
            deadline_at=(
                time.monotonic() + options.resource_deadline_seconds if options.resource_deadline_seconds > 0 else None
            ),
            max_pages=100,
            cancel_ctx=options.cancel_ctx,
            cancel_task=options.cancel_task,
        ),
    )
    token = source_proxy.PARTITION_CURSOR_KEY.set("Organization:type=ntwk")
    try:
        await directory._fetch_partition_url_chain(request)
    finally:
        source_proxy.PARTITION_CURSOR_KEY.reset(token)
    return state.written_count


async def hydrate_before_scan(directory, runner, resource_type, role_done):
    """Seed network Organizations and one batch of Locations before their full scans."""
    if resource_type not in {"Organization", "Location"} or not directory.is_source_storage_required():
        return
    proxy_run = source_proxy.current_run()
    if not proxy_run or not proxy_run.enabled(runner.source_record):
        return
    if resource_type == "Organization":
        if (
            is_source(directory, runner.source_record)
            and runner.source_record.get("_endpoint_dataset_id")
            and runner.is_streaming
            and runner.options.per_resource_limit <= 0
            and runner.options.page_limit <= 0
        ):
            runner.count_by_resource[resource_type] += await _seed_network_organizations(directory, runner)
        return
    if role_done.is_set():
        return
    written = await hydrate_saved_role_links(
        directory,
        runner.source_record,
        resource_type,
        partial(runner.persist_batch, resource_type),
        role_done,
        timeout=runner.options.timeout,
        run_id=runner.options.run_id,
        max_batches=1,
    )
    runner.count_by_resource[resource_type] += written


async def hydrate_after_scan(directory, runner, resource_type, role_done):
    """Keep a completed target's extra reads off the role scan's critical path."""
    if resource_type == "PractitionerRole":
        role_done.set()
        return
    if resource_type not in ROLE_LINK_FIELDS or role_done.is_set():
        return
    diagnostic = runner.diagnostic_by_resource.get(resource_type)
    if not diagnostic or diagnostic.get("bounded") or not _is_scan_complete(directory, diagnostic):
        return
    written = await hydrate_saved_role_links(
        directory,
        runner.source_record,
        resource_type,
        partial(runner.persist_batch, resource_type),
        role_done,
        timeout=runner.options.timeout,
        run_id=runner.options.run_id,
    )
    if written:
        runner.count_by_resource[resource_type] = runner.count_by_resource.get(resource_type, 0) + written
        diagnostic["prefetched_role_links"] = written


def _reference_closure_modules():
    """Return the source modules that close their own references, in match order."""
    from process import provider_directory_alliant as alliant
    from process import provider_directory_bcbs_mi as bcbs_mi
    from process import provider_directory_bcbs_ri as bcbs_ri
    from process import provider_directory_blue_shield_ca as blue_shield_ca
    from process import provider_directory_capital_health_plan as capital_health_plan
    from process import provider_directory_carefirst as carefirst
    from process import provider_directory_cascade as cascade
    from process import provider_directory_centene as centene
    from process import provider_directory_communitycare_ok as communitycare_ok
    from process import provider_directory_countycare as countycare
    from process import provider_directory_empower as empower
    from process import provider_directory_excellus as excellus
    from process import provider_directory_healthpartners as healthpartners
    from process import provider_directory_hmsa as hmsa
    from process import provider_directory_kaiser as kaiser
    from process import provider_directory_mclaren as mclaren
    from process import provider_directory_medica as medica
    from process import provider_directory_network_health_wi as network_health_wi
    from process import provider_directory_paramount as paramount
    from process import provider_directory_premera as premera
    from process import provider_directory_priority_health as priority_health
    from process import provider_directory_sentara_avmed as sentara_avmed
    from process import provider_directory_subject_token_fhir as subject_token_fhir
    from process import provider_directory_summacare as summacare
    from process import provider_directory_ucare as ucare
    from process import provider_directory_univera as univera
    from process import provider_directory_upmc as upmc

    return (
        kaiser,
        healthpartners,
        bcbs_mi,
        blue_shield_ca,
        centene,
        medica,
        subject_token_fhir,
        carefirst,
        hmsa,
        countycare,
        communitycare_ok,
        alliant,
        cascade,
        capital_health_plan,
        empower,
        excellus,
        univera,
        mclaren,
        summacare,
        sentara_avmed,
        paramount,
        ucare,
        priority_health,
        network_health_wi,
        premera,
        upmc,
        bcbs_ri,
    )


async def close_references(
    directory,
    source_record,
    persist,
    diagnostics_by_type,
    count_by_type,
    *,
    timeout,
    run_id,
    completion_context=None,
):
    """Read by id every referenced Practitioner, Organization and Location the scans did not return."""
    for source_module in _reference_closure_modules():
        if source_module.is_source(directory, source_record):
            if getattr(source_module, "ENTRY_ID", None) == "healthpartners":
                return await source_module.close_references(
                    directory,
                    source_record,
                    persist,
                    diagnostics_by_type,
                    count_by_type,
                    timeout=timeout,
                    run_id=run_id,
                    completion_context=completion_context,
                )
            return await source_module.close_references(
                directory, source_record, persist, diagnostics_by_type, count_by_type, timeout=timeout, run_id=run_id
            )
    if (
        not is_source(directory, source_record)
        or not directory._is_uhc_role_postal_partition_enabled(source_record)
        or not _scans_ready_for_reference_closure(directory, diagnostics_by_type)
    ):
        return
    target_types = [resource_type for resource_type in REFERENCE_TARGET_TYPES if resource_type in diagnostics_by_type]
    stored_dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    dataset_id = stored_dataset_id if directory.is_source_storage_required() else None
    proxy_run = source_proxy.current_run()
    reader = _ReferenceReader(
        directory,
        source_record,
        persist,
        timeout=timeout,
        run_id=run_id,
        use_batches=bool(dataset_id and proxy_run and proxy_run.enabled(source_record)),
    )
    if dataset_id:
        fields_by_source = reference_fields(directory, set(diagnostics_by_type))
        await reader.read(await missing_references(directory, dataset_id, fields_by_source))
    for resource_type in target_types:
        diagnostic = diagnostics_by_type[resource_type]
        diagnostic["reference_closure"] = dict(reader.counts_by_type[resource_type])
        count_by_type[resource_type] = count_by_type.get(resource_type, 0) + reader.written_by_type[resource_type]
        if not dataset_id or reader.counts_by_type[resource_type]["failed"]:
            diagnostic["error"] = REFERENCE_CLOSURE_ERROR
