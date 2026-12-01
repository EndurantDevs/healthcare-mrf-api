# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Connect a completed Principal Dental directory capture to the ordinary dataset publisher."""

from __future__ import annotations

import re
from contextlib import nullcontext
from datetime import date
from functools import partial
from itertools import batched

from process import principal_directory_capture as capture
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_locator_integration as shared
from process.principal_directory_contract import (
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
REQUIRES_PROXY = False

is_explicit_selection = partial(shared.is_explicit_selection, capture)
source_row = partial(shared.source_row, capture)
is_source = partial(shared.is_source, capture)
require_task = partial(shared.require_task, capture)


def endpoint_contract():
    """Identify the Principal Dental directory independently of discovered networks."""
    return {"adapter": ADAPTER_ID, "transport": TRANSPORT, "resources": list(RESOURCE_TYPES)}


def _proxy(directory, source_record):
    """Use direct HTTPS by default, or an approved proxy binding if configured for this run."""
    require(is_source(source_record), "principal_source_identity_changed")
    scope = directory.source_proxy.current_run()
    require(scope is not None, "principal_source_transport_scope_required")
    is_proxy_enabled = scope.enabled(source_record)
    require(
        not scope.credentials.get(SOURCE_ID) and not directory._credential_spec_for_source(source_record),
        "principal_source_credentials_forbidden",
    )
    if not is_proxy_enabled:
        require(scope.expected_binding is None and SOURCE_ID not in scope.bindings, "principal_source_binding_changed")
        return None
    binding = scope.bindings.get(SOURCE_ID)
    require(binding is not None, "principal_source_proxy_required")
    return binding


def _is_digest(text_val):
    return type(text_val) is str and re.fullmatch(r"[0-9a-f]{64}", text_val) is not None


def _capture_counts(completed_capture):
    counts_by_family = completed_capture.resource_counts
    proof_by_field = completed_capture.proof
    require(
        type(counts_by_family) is dict
        and set(counts_by_family) == set(RESOURCE_TYPES)
        and all(type(count) is int and count >= 0 for count in counts_by_family.values())
        and all(counts_by_family[family] > 0 for family in _REQUIRED_TYPES)
        and type(proof_by_field) is dict
        and proof_by_field.get("normalized_output_only") is True
        and proof_by_field.get("adapter_id") == ADAPTER_ID
        and proof_by_field.get("resource_counts") == counts_by_family
        and proof_by_field.get("uncovered_queryable_zips_count") == 0
        and _is_digest(proof_by_field.get("capture_sha256"))
        and len(canonical_json(proof_by_field).encode("utf-8")) <= 64 * 1024,
        "principal_capture_proof_invalid",
    )
    return counts_by_family.copy()


def _resource_key(resource_map):
    require(
        type(resource_map) is dict
        and type(resource_map.get("resourceType")) is str
        and resource_map["resourceType"] in _EMITTED_TYPES,
        "principal_capture_resource_invalid",
    )
    identifier = resource_map.get("id")
    require(
        type(identifier) is str and re.fullmatch(r"[A-Za-z0-9.-]{1,64}", identifier) is not None,
        "principal_capture_resource_invalid",
    )
    return resource_map["resourceType"], identifier


async def _persist_capture(directory, completed_capture, source_record, run_id, persist, cancel_check):
    expected_by_family = _capture_counts(completed_capture)
    written_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    as_of = source_record.get("_semantic_projection_as_of")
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
            for resource_map in batch:
                key = _resource_key(resource_map)
                require(previous is None or previous < key, "principal_capture_resource_order_invalid")
                previous = key
                family, identifier = key
                written_by_family[family] += 1
                require(written_by_family[family] <= expected_by_family[family], "principal_capture_counts_changed")
                model, parsed = directory.parse_fhir_resource(
                    SOURCE_ID,
                    resource_map,
                    resource_url=f"urn:{URN}:normalized:{family}:{identifier}",
                    acquisition=acquisition,
                    run_id=run_id,
                )
                rows_by_model.setdefault(model, []).append(parsed)
            for model, candidate_entries in rows_by_model.items():
                require(
                    await persist(model, candidate_entries) == len(candidate_entries),
                    "principal_candidate_write_incomplete",
                )
    finally:
        if close := getattr(resources, "close", None):
            close()
    require(written_by_family == expected_by_family, "principal_capture_counts_changed")
    return written_by_family


async def import_group(directory, source_record, *, run_id, persist, progress_callback, cancel_check):
    """Stage five normalized M5 families only after the adaptive ZCTA capture completes."""
    context = source_record.get("_pagination_checkpoint_context")
    require(
        context is not None
        and context.acquisition_root_run_id
        and source_record.get("_endpoint_dataset_id") == context.dataset_id
        and context.dataset_id
        and source_record.get("_resource_hash_contract"),
        "principal_prepared_candidate_required",
    )
    await cancel_check()
    require_retained = bool(context.retry_of_run_id and not getattr(context, "allow_initial_nomi_capture", False))
    completed_capture = await capture.capture_principal_directory(
        root_run_id=context.acquisition_root_run_id,
        proxy_binding=_proxy(directory, source_record),
        progress_callback=progress_callback,
        cancel_check=cancel_check,
        require_retained=require_retained,
    )
    write_scope = (
        capture.candidate_write_scope(directory.db)
        if getattr(directory, "db", None) is not None and source_policy.is_source_storage_required()
        else nullcontext()
    )
    async with write_scope:
        written_by_family = await _persist_capture(
            directory, completed_capture, source_record, run_id, persist, cancel_check
        )
        await cancel_check()
    return shared._capture_results(capture, written_by_family, completed_capture.proof)
