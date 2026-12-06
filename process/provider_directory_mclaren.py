# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""McLaren Health Plan public 1upHealth FHIR Provider Directory (McLaren Medicare) helpers."""

from __future__ import annotations

import logging
import re
import urllib.parse
from functools import partial
from typing import Any

from process import provider_directory_countycare as countycare

_LOGGER = logging.getLogger(__name__)

ENTRY_ID = "mclaren"
SOURCE_ID = "pdfhir_57801012efb079508d4ba35f"
API_BASE = "https://api.mclarenfhir.com/r4/public-ma"
DOC_URL = "https://www.mclarenhealthplan.org/medicare"

POPULATED_RESOURCES = ("PractitionerRole", "Practitioner", "Organization", "Location")
# OrganizationAffiliation returns an empty search set; it is scanned so the M5 profile stays complete.
RESOURCES = POPULATED_RESOURCES + ("OrganizationAffiliation",)
FETCH_ORDER = RESOURCES

PAGE_COUNT = 100
REQUEST_TIMEOUT_SECONDS = 60
CLOSURE_CONCURRENCY = 8

IDENTIFIER_SYSTEM = "https://api.mclarenfhir.com/r4"
CANONICAL_NETWORK_ID = "mclaren-medicare-network"
CANONICAL_NETWORK_NAME = "McLaren Medicare"
NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NPI_RE = re.compile(r"\d{10}")

REFERENCE_CLOSURE_ERROR = "mclaren_reference_closure_incomplete"
SOURCE_BLOCKED_ERROR = "mclaren_source_blocked"
BLOCKED_STATUSES = frozenset({403, 429})


class SourceBlockedError(RuntimeError):
    """The origin refused a read; stop instead of retrying every remaining reference."""


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical McLaren Medicare Provider Directory FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def _with_npi_values(practitioner: dict[str, Any]) -> dict[str, Any]:
    """Return the Practitioner with each NPI that search pages carry in ``identifier.id`` copied to ``value``."""
    identifiers = practitioner.get("identifier")
    if not isinstance(identifiers, list):
        return practitioner
    repaired_identifiers = [
        {**identifier, "value": identifier["id"]}
        if isinstance(identifier, dict)
        and identifier.get("system") == NPI_SYSTEM
        and not identifier.get("value")
        and isinstance(identifier.get("id"), str)
        and _NPI_RE.fullmatch(identifier["id"])
        else identifier
        for identifier in identifiers
    ]
    return practitioner if repaired_identifiers == identifiers else {**practitioner, "identifier": repaired_identifiers}


def normalize_resource_and_url(
    source_id: str,
    resource: dict[str, Any],
    resource_url: str | None,
) -> tuple[dict[str, Any], str | None]:
    """Restore search-page Practitioner NPIs and attach the canonical network to roles that carry none."""
    if source_id != SOURCE_ID or not isinstance(resource, dict):
        return resource, resource_url
    if resource.get("resourceType") == "Practitioner":
        return _with_npi_values(resource), resource_url
    if resource.get("resourceType") != "PractitionerRole" or countycare._existing_network_references(resource):
        return resource, resource_url
    extensions = resource.get("extension") if isinstance(resource.get("extension"), list) else []
    return {
        **resource,
        "extension": [
            *extensions,
            {
                "url": countycare.NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": f"Organization/{CANONICAL_NETWORK_ID}"},
            },
        ],
    }, resource_url


def canonical_network_organization_resource() -> dict[str, Any]:
    """Build the Plan-Net plannet-Network Organization for McLaren Medicare."""
    return {
        "resourceType": "Organization",
        "id": CANONICAL_NETWORK_ID,
        "meta": {"profile": [countycare.PLANNET_NETWORK_PROFILE]},
        "identifier": [{"system": IDENTIFIER_SYSTEM, "value": CANONICAL_NETWORK_ID}],
        "active": True,
        "type": [{"coding": [{"system": countycare.ORG_TYPE_SYSTEM, "code": "ntwk", "display": "Network"}]}],
        "name": CANONICAL_NETWORK_NAME,
    }


async def _read_by_id(directory, source_record, resource_key, timeout, run_id):
    """Read one referenced resource; 404/410 is a dangling reference, 403/429 stops the closure."""
    resource_type, resource_id = resource_key
    url = f"{API_BASE}/{resource_type}/{urllib.parse.quote(resource_id, safe='')}"
    status_code, payload, fetch_error, _elapsed = await directory._fetch_source_json(
        source_record, url, timeout=directory._source_resource_timeout(source_record, resource_type, timeout)
    )
    if status_code in BLOCKED_STATUSES:
        raise SourceBlockedError(f"{SOURCE_BLOCKED_ERROR}:{status_code}")
    if status_code in {404, 410}:
        return "missing", None
    if status_code != 200 or fetch_error or not isinstance(payload, dict):
        return "failed", None
    from process import provider_directory_uhc_scan as uhc_scan

    parsed = uhc_scan._parse_reference(directory, source_record, resource_key, payload, url, "rest_read", run_id)
    return ("fetched", parsed) if parsed is not None else ("failed", None)


async def _direct_read_worker(reader, worker_index, key_queue, failed_keys, parsed_rows):
    """Direct reads only: the search index omits referenced rows that instance reads still return."""
    while not key_queue.empty():
        for resource_key in key_queue.get_nowait():
            outcome, parsed = await _read_by_id(
                reader.directory, reader.source_record, resource_key, reader.timeout, reader.run_id
            )
            if outcome == "failed":
                failed_keys.append(resource_key)
                continue
            reader.counts_by_type[resource_key[0]][outcome] += 1
            if parsed:
                await parsed_rows.put(parsed)
    await parsed_rows.put(None)


async def _persist_network(directory, source_record, persist, run_id):
    """Persist the canonical network Organization; None means it did not parse."""
    from process import provider_directory_uhc_scan as uhc_scan

    parsed = uhc_scan._parse_reference(
        directory,
        source_record,
        ("Organization", CANONICAL_NETWORK_ID),
        canonical_network_organization_resource(),
        f"{API_BASE}/Organization",
        "rest_bundle",
        run_id,
    )
    return await persist(parsed[0], [parsed[1]]) if parsed else None


async def close_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
) -> None:
    """Persist the canonical network and read by id every referenced row the collection scans did not return."""
    from process import provider_directory_uhc_scan as uhc_scan

    if not is_source(directory, source_record) or not diagnostics_by_type:
        return
    if not uhc_scan._scans_ready_for_reference_closure(directory, diagnostics_by_type):
        return
    target_types = [
        resource_type for resource_type in uhc_scan.REFERENCE_TARGET_TYPES if resource_type in diagnostics_by_type
    ]
    dataset_id = directory._clean_text(source_record.get("_endpoint_dataset_id"))
    if not dataset_id or not directory.is_source_storage_required() or "Organization" not in target_types:
        for resource_type in target_types:
            diagnostics_by_type[resource_type]["error"] = REFERENCE_CLOSURE_ERROR
        return
    reader = uhc_scan._ReferenceReader(
        directory, source_record, persist, timeout=timeout, run_id=run_id, concurrency=CLOSURE_CONCURRENCY
    )
    reader._worker = partial(_direct_read_worker, reader)
    fields_by_source = uhc_scan.reference_fields(directory, set(diagnostics_by_type))
    missing_keys = await uhc_scan.missing_references(directory, dataset_id, fields_by_source)
    network_key = ("Organization", CANONICAL_NETWORK_ID)
    network_written = (
        await _persist_network(directory, source_record, persist, run_id) if network_key in missing_keys else 0
    )
    missing_keys = [key for key in missing_keys if key != network_key]
    blocked_error = None
    try:
        await reader.read(missing_keys)
    except SourceBlockedError as blocked:
        blocked_error = str(blocked)
    count_by_type["Organization"] = count_by_type.get("Organization", 0) + (network_written or 0)
    for resource_type in target_types:
        diagnostic = diagnostics_by_type[resource_type]
        diagnostic["reference_closure"] = dict(reader.counts_by_type[resource_type])
        count_by_type[resource_type] = count_by_type.get(resource_type, 0) + reader.written_by_type[resource_type]
        if blocked_error or network_written is None or reader.counts_by_type[resource_type]["failed"]:
            diagnostic["error"] = blocked_error or REFERENCE_CLOSURE_ERROR
    diagnostics_by_type["Organization"]["mclaren_network"] = {
        "id": CANONICAL_NETWORK_ID,
        "rows_written": network_written,
    }
    _LOGGER.info(
        "McLaren reference closure: missing=%d counts=%s blocked=%s",
        len(missing_keys),
        {resource_type: reader.counts_by_type[resource_type] for resource_type in target_types},
        blocked_error,
    )
