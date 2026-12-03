# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Connect a completed United Concordia Dental capture to the ordinary dataset publisher."""

from __future__ import annotations

import re
from contextlib import nullcontext
from datetime import date
from functools import partial
from itertools import batched

from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_locator_integration as shared
from process import united_concordia_dental_directory_capture as capture
from process.united_concordia_dental_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    require,
)
from process.vsp_directory_contract import canonical_json

_REQUIRED_TYPES = frozenset({"Location", "Organization", "Practitioner", "PractitionerRole"})
_EMITTED_TYPES = _REQUIRED_TYPES | {"OrganizationAffiliation"}
REQUIRES_PROXY = True

is_explicit_selection = partial(shared.is_explicit_selection, capture)
source_row = partial(shared.source_row, capture)
is_source = partial(shared.is_source, capture)
require_task = partial(shared.require_task, capture)


def endpoint_contract():
    """Identify the United Concordia Dental locator independently of current networks."""
    return {"adapter": ADAPTER_ID, "transport": TRANSPORT, "resources": list(RESOURCE_TYPES)}


def _proxy(directory, record):
    """Require an approved shared Source proxy binding and forbid direct credentials."""
    require(is_source(record), "ucci_dental_source_identity_changed")
    scope = directory.source_proxy.current_run()
    require(scope is not None, "ucci_dental_transport_scope_required")
    require(
        not scope.credentials.get(SOURCE_ID) and not directory._credential_spec_for_source(record),
        "ucci_dental_credentials_forbidden",
    )
    require(scope.enabled(record), "ucci_dental_proxy_required")
    binding = scope.bindings.get(SOURCE_ID)
    require(binding is not None, "ucci_dental_proxy_required")
    return scope, binding


def _is_digest(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _capture_counts(completed_capture):
    counts = completed_capture.resource_counts
    proof = completed_capture.proof
    require(
        type(counts) is dict
        and set(counts) == set(RESOURCE_TYPES)
        and all(type(count) is int and count >= 0 for count in counts.values())
        and all(counts[family] > 0 for family in _REQUIRED_TYPES)
        and type(proof) is dict
        and proof.get("normalized_output_only") is True
        and proof.get("adapter_id") == ADAPTER_ID
        and proof.get("resource_counts") == counts
        and proof.get("county_slices_completed") == proof.get("total_county_slices")
        and proof.get("total_rows_captured") == proof.get("total_rows_expected")
        and _is_digest(proof.get("capture_sha256"))
        and len(canonical_json(proof).encode()) <= 64 * 1024,
        "ucci_dental_capture_proof_invalid",
    )
    return counts.copy()


def _resource_key(resource):
    require(
        type(resource) is dict
        and type(resource.get("resourceType")) is str
        and resource["resourceType"] in _EMITTED_TYPES,
        "ucci_dental_capture_resource_invalid",
    )
    identifier = resource.get("id")
    require(
        type(identifier) is str and re.fullmatch(r"[A-Za-z0-9.-]{1,64}", identifier) is not None,
        "ucci_dental_capture_resource_invalid",
    )
    return resource["resourceType"], identifier


async def _persist_capture(directory, completed_capture, source_record, run_id, persist, cancel_check):
    expected = _capture_counts(completed_capture)
    written = dict.fromkeys(RESOURCE_TYPES, 0)
    as_of = source_record.get("_semantic_projection_as_of") or completed_capture.proof.get("edition_as_of")
    acquisition = directory.FHIRAcquisitionContext(
        fetch_mode=TRANSPORT,
        semantic_projection_as_of=date.fromisoformat(as_of) if as_of else None,
    )
    previous = None
    resources = completed_capture.iter_resources()
    try:
        for batch in batched(resources, 512):
            await cancel_check()
            rows_by_model = {}
            for resource in batch:
                key = _resource_key(resource)
                require(previous is None or previous < key, "ucci_dental_resource_order_invalid")
                previous = key
                family, identifier = key
                written[family] += 1
                require(written[family] <= expected[family], "ucci_dental_counts_changed")
                model, parsed = directory.parse_fhir_resource(
                    SOURCE_ID,
                    resource,
                    resource_url=f"urn:{URN}:normalized:{family}:{identifier}",
                    acquisition=acquisition,
                    run_id=run_id,
                )
                rows_by_model.setdefault(model, []).append(parsed)
            for model, candidate_rows in rows_by_model.items():
                require(await persist(model, candidate_rows) == len(candidate_rows), "ucci_dental_write_incomplete")
    finally:
        if close := getattr(resources, "close", None):
            close()
    require(written == expected, "ucci_dental_counts_changed")
    return written


async def import_group(directory, source_record, *, run_id, persist, progress_callback, cancel_check):
    """Stage five normalized M5 families only after the complete network capture terminates."""
    context = source_record.get("_pagination_checkpoint_context")
    require(
        context is not None
        and context.acquisition_root_run_id
        and source_record.get("_endpoint_dataset_id") == context.dataset_id
        and context.dataset_id
        and source_record.get("_resource_hash_contract"),
        "ucci_dental_prepared_candidate_required",
    )
    await cancel_check()
    scope, binding = _proxy(directory, source_record)

    async def on_pause(boundary, cooldowns):
        """Record publisher hold and proxy cooldowns in the run audit."""
        if record_hold := getattr(scope, "record_destination_hold", None):
            record_hold(boundary, cooldowns)

    require_retained = bool(context.retry_of_run_id and not getattr(context, "allow_initial_nomi_capture", False))
    completed_capture = await capture.capture_united_concordia_directory(
        root_run_id=context.acquisition_root_run_id,
        proxy_binding=binding,
        progress_callback=progress_callback,
        cancel_check=cancel_check,
        require_retained=require_retained,
        options=capture.UnitedConcordiaCaptureOptions(on_pause=on_pause),
    )
    write_scope = (
        capture.candidate_write_scope(directory.db)
        if getattr(directory, "db", None) is not None and source_policy.is_source_storage_required()
        else nullcontext()
    )
    async with write_scope:
        written = await _persist_capture(directory, completed_capture, source_record, run_id, persist, cancel_check)
        await cancel_check()
    return shared._capture_results(capture, written, completed_capture.proof)


__all__ = [
    "ADAPTER_ID",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "REQUIRES_PROXY",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "capture",
    "endpoint_contract",
    "import_group",
    "is_explicit_selection",
    "is_source",
    "require_task",
    "source_row",
]
