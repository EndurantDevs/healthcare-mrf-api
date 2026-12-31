# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""UHC InsurancePlan-linked graph acquisition, verification, and persistence."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import replace
from typing import Any

from process.importers.provider_directory.acquisition.http_fetch import _fetch_source_json
from process.importers.provider_directory.acquisition.linked_resources import (
    _fetch_linked_resource_row,
    _linked_resource_refs,
    _row_reference_values,
)
from process.importers.provider_directory.acquisition.pagination_links import (
    _bundle_entries,
    _is_bundle_payload,
    _next_link,
    _resolved_fhir_next_url,
    _rest_bundle_acquisition,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.options import ProviderDirectoryResourceWriteOptions
from process.importers.provider_directory.pagination.models import (
    UHCPlanGraphAcquisition,
    UHCPlanGraphCollectionState,
    UHCPlanGraphSnapshot,
)

__all__ = (
    "_acquire_uhc_plan_graph",
    "_advance_uhc_plan_graph_collection",
    "_dedupe_uhc_plan_graph_rows",
    "_fetch_uhc_plan_graph_bundle",
    "_fetch_uhc_plan_graph_collection",
    "_fetch_uhc_plan_graph_linked_rows",
    "_fetch_uhc_plan_graph_network_shards",
    "_fetch_uhc_plan_graph_snapshot",
    "_finalize_uhc_plan_graph_stale_rows",
    "_has_invalid_uhc_network_ref",
    "_has_uhc_plan_graph_row_conflict",
    "_import_uhc_plan_graph_source_group",
    "_merge_uhc_plan_graph_bundle_rows",
    "_record_uhc_plan_graph_completion",
    "_resolve_uhc_plan_graph_snapshot_links",
    "_should_use_uhc_plan_graph",
    "_uhc_plan_graph_collection_result",
    "_uhc_plan_graph_collection_url",
    "_uhc_plan_graph_network_predicate_error",
    "_uhc_plan_graph_network_references",
    "_uhc_plan_graph_plan_failure_snapshot",
    "_uhc_plan_graph_resource_diagnostic",
    "_uhc_plan_graph_result_metadata",
    "_uhc_plan_graph_row_fingerprint",
    "_uhc_plan_graph_snapshot_fingerprint",
    "_uhc_plan_graph_stats",
    "_uhc_plan_graph_terminal_count_error",
    "_validated_uhc_plan_graph_total",
    "_write_uhc_plan_graph_resources",
)


def _uhc_plan_graph_network_predicate_error(
    resource_type: str,
    requested_network_reference: str,
    resource_payloads: list[dict[str, Any]],
) -> str | None:
    normalize_net_ref = monolith_attr("_normalized_network_reference")
    expected_reference = normalize_net_ref(requested_network_reference)
    if not expected_reference:
        return "uhc_plan_graph_network_reference_invalid"
    network_refs_fn = monolith_attr("_network_references")
    refs_fn = monolith_attr("_references")
    for resource_payload in resource_payloads:
        if resource_payload.get("resourceType") != resource_type:
            return "uhc_plan_graph_resource_type_mismatch"
        returned_references = {
            normalized_reference
            for reference in (
                network_refs_fn(resource_payload)
                if resource_type == "PractitionerRole"
                else refs_fn(resource_payload.get("network"))
            )
            if (normalized_reference := normalize_net_ref(reference))
        }
        if expected_reference not in returned_references:
            return f"uhc_plan_graph_{resource_type.lower()}_network_predicate_rejected"
    return None


def _uhc_plan_graph_collection_url(
    source_record: dict[str, Any],
    resource_type: str,
    *,
    page_count: int,
    network_reference: str | None = None,
) -> str | None:
    if network_reference is None:
        return monolith_attr("_resource_start_url")(source_record, resource_type, page_count=page_count)
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    normalized_reference = monolith_attr("_normalized_network_reference")(network_reference)
    if api_base != monolith_attr("UHC_PROVIDER_DIRECTORY_BASE") or not normalized_reference:
        return None
    return monolith_attr("_url_with_query_params")(
        f"{api_base}/{resource_type}",
        {
            "network": normalized_reference,
            "_count": str(monolith_attr("_source_resource_page_count")(source_record, resource_type, page_count)),
        },
    )


def _uhc_plan_graph_row_fingerprint(row: dict[str, Any]) -> str:
    stable_row_map = {
        key: value for key, value in row.items() if key not in {"observed_at", "updated_at", "last_seen_run_id"}
    }
    payload = json.dumps(stable_row_map, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _uhc_plan_graph_snapshot_fingerprint(snapshot: UHCPlanGraphSnapshot) -> str:
    clean_text = monolith_attr("_clean_text")
    row_fp = monolith_override("_uhc_plan_graph_row_fingerprint", _uhc_plan_graph_row_fingerprint)
    identities = sorted(
        (resource_type, clean_text(row.get("resource_id")) or "", row_fp(row))
        for resource_type, resource_rows in snapshot.rows_by_resource.items()
        for row in resource_rows
    )
    return hashlib.sha256(json.dumps(identities, separators=(",", ":")).encode("utf-8")).hexdigest()


def _validated_uhc_plan_graph_total(
    resource_type: str,
    expected_total: int | None,
    observed_total: int | None,
) -> tuple[int | None, str | None]:
    error_prefix = f"uhc_plan_graph_{resource_type.lower()}"
    if expected_total is None:
        if observed_total is None:
            return None, f"{error_prefix}_total_missing"
        return observed_total, None
    if observed_total is not None and observed_total != expected_total:
        return expected_total, f"{error_prefix}_total_changed"
    return expected_total, None


def _uhc_plan_graph_terminal_count_error(
    resource_type: str,
    expected_total: int | None,
    rows_by_id: dict[str, dict[str, Any]],
) -> str | None:
    if expected_total is not None and len(rows_by_id) == expected_total:
        return None
    return f"uhc_plan_graph_{resource_type.lower()}_row_count_mismatch"


def _uhc_plan_graph_collection_result(
    rows_by_id: dict[str, dict[str, Any]],
    pages_fetched: int,
    error: str | None,
    deadline_reached: bool = False,
) -> tuple[list[dict[str, Any]], int, str | None, bool]:
    return list(rows_by_id.values()), pages_fetched, error, deadline_reached


async def _advance_uhc_plan_graph_collection(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
    state: UHCPlanGraphCollectionState,
    *,
    timeout: int,
    run_id: str | None,
    network_reference: str | None,
) -> tuple[str | None, str | None]:
    bundle_payload, fetch_error = await monolith_override("_fetch_uhc_plan_graph_bundle", _fetch_uhc_plan_graph_bundle)(
        source_record, request_url, timeout=timeout
    )
    if fetch_error:
        return None, fetch_error
    state.pages_fetched += 1
    state.expected_total, total_error = monolith_override(
        "_validated_uhc_plan_graph_total", _validated_uhc_plan_graph_total
    )(resource_type, state.expected_total, monolith_attr("_bundle_total")(bundle_payload))
    if total_error:
        return None, total_error
    page_error = monolith_override("_merge_uhc_plan_graph_bundle_rows", _merge_uhc_plan_graph_bundle_rows)(
        source_record,
        resource_type,
        bundle_payload,
        fetch_url=request_url,
        network_reference=network_reference,
        run_id=run_id,
        rows_by_id=state.rows_by_id,
        fingerprints_by_id=state.fingerprints_by_id,
    )
    if page_error:
        return None, page_error
    try:
        next_url = monolith_override("_resolved_fhir_next_url", _resolved_fhir_next_url)(
            source_record, request_url, monolith_override("_next_link", _next_link)(bundle_payload)
        )
    except ValueError as exc:
        return None, str(exc)
    return next_url, None


async def _fetch_uhc_plan_graph_collection(
    source_record: dict[str, Any],
    resource_type: str,
    *,
    page_count: int,
    timeout: int,
    run_id: str | None,
    deadline_at: float | None,
    network_reference: str | None = None,
) -> tuple[list[dict[str, Any]], int, str | None, bool]:
    """Exhaust one UHC graph collection while rejecting caps and drift."""
    request_url = monolith_override("_uhc_plan_graph_collection_url", _uhc_plan_graph_collection_url)(
        source_record, resource_type, page_count=page_count, network_reference=network_reference
    )
    if not request_url:
        return [], 0, "uhc_plan_graph_start_url_missing", False
    state = UHCPlanGraphCollectionState()
    clock = monolith_override("time", time)
    url_identity = monolith_attr("_pagination_url_identity")
    advance_collection = monolith_override("_advance_uhc_plan_graph_collection", _advance_uhc_plan_graph_collection)
    collection_result = monolith_override("_uhc_plan_graph_collection_result", _uhc_plan_graph_collection_result)
    while request_url:
        if deadline_at is not None and clock.monotonic() >= deadline_at:
            return collection_result(state.rows_by_id, state.pages_fetched, "deadline_reached", True)
        request_identity = url_identity(request_url)
        if request_identity in state.seen_urls:
            return collection_result(state.rows_by_id, state.pages_fetched, "pagination_cursor_repeated")
        state.seen_urls.add(request_identity)
        request_url, page_error = await advance_collection(
            source_record,
            resource_type,
            request_url,
            state,
            timeout=timeout,
            run_id=run_id,
            network_reference=network_reference,
        )
        if page_error:
            return collection_result(state.rows_by_id, state.pages_fetched, page_error)
    terminal_error = monolith_override("_uhc_plan_graph_terminal_count_error", _uhc_plan_graph_terminal_count_error)(
        resource_type, state.expected_total, state.rows_by_id
    )
    if terminal_error:
        return collection_result(state.rows_by_id, state.pages_fetched, terminal_error)
    return collection_result(state.rows_by_id, state.pages_fetched, None)


async def _fetch_uhc_plan_graph_bundle(
    source_record: dict[str, Any],
    request_url: str,
    *,
    timeout: int,
) -> tuple[dict[str, Any] | None, str | None]:
    status_code, bundle_payload, fetch_error, _elapsed = await monolith_override(
        "_fetch_source_json", _fetch_source_json
    )(source_record, request_url, timeout=timeout)
    if status_code != 200 or fetch_error:
        return {}, fetch_error or f"http_{status_code}"
    return bundle_payload, None


def _merge_uhc_plan_graph_bundle_rows(
    source_record: dict[str, Any],
    resource_type: str,
    bundle_payload: dict[str, Any] | None,
    *,
    fetch_url: str,
    network_reference: str | None,
    run_id: str | None,
    rows_by_id: dict[str, dict[str, Any]],
    fingerprints_by_id: dict[str, str],
) -> str | None:
    if not monolith_override("_is_bundle_payload", _is_bundle_payload)(bundle_payload):
        return "non_bundle_payload"
    if (monolith_attr("_bundle_total")(bundle_payload) or 0) >= monolith_attr("UHC_ADAPTIVE_PARTITION_TOTAL_CAP"):
        return f"uhc_plan_graph_{resource_type.lower()}_cap_exhausted"
    bundle_entries = monolith_override("_bundle_entries", _bundle_entries)(bundle_payload)
    if network_reference:
        predicate_error = monolith_override(
            "_uhc_plan_graph_network_predicate_error", _uhc_plan_graph_network_predicate_error
        )(resource_type, network_reference, [entry["resource"] for entry in bundle_entries])
        if predicate_error:
            return predicate_error
    parse_resource = monolith_attr("parse_fhir_resource")
    clean_text = monolith_attr("_clean_text")
    types_by_model = monolith_attr("RESOURCE_TYPES_BY_MODEL")
    rest_acquisition = monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)
    row_fp = monolith_override("_uhc_plan_graph_row_fingerprint", _uhc_plan_graph_row_fingerprint)
    for bundle_entry in bundle_entries:
        parsed_resource = parse_resource(
            source_record["source_id"],
            bundle_entry["resource"],
            resource_url=clean_text(bundle_entry.get("fullUrl")),
            acquisition=rest_acquisition(bundle_entry, fetch_url, source_record),
            run_id=run_id,
        )
        if not parsed_resource or types_by_model.get(parsed_resource[0]) != resource_type:
            return "uhc_plan_graph_resource_type_mismatch"
        resource_row = parsed_resource[1]
        resource_id = clean_text(resource_row.get("resource_id"))
        if not resource_id:
            return "uhc_plan_graph_resource_id_missing"
        row_fingerprint = row_fp(resource_row)
        if resource_id in fingerprints_by_id and fingerprints_by_id[resource_id] != row_fingerprint:
            return "uhc_plan_graph_resource_mutated"
        fingerprints_by_id[resource_id] = row_fingerprint
        rows_by_id[resource_id] = resource_row
    return None


def _uhc_plan_graph_network_references(
    insurance_plan_rows: list[dict[str, Any]],
) -> list[str]:
    row_ref_values = monolith_override("_row_reference_values", _row_reference_values)
    normalize_net_ref = monolith_attr("_normalized_network_reference")
    normalized_references = {
        normalized_reference
        for row in insurance_plan_rows
        for reference in row_ref_values(row, ("network_refs",))
        if (normalized_reference := normalize_net_ref(reference))
    }
    return sorted(normalized_references)


def _has_invalid_uhc_network_ref(
    insurance_plan_rows: list[dict[str, Any]],
) -> bool:
    row_ref_values = monolith_override("_row_reference_values", _row_reference_values)
    normalize_net_ref = monolith_attr("_normalized_network_reference")
    return any(
        not (network_references := row_ref_values(insurance_plan_row, ("network_refs",)))
        or any(normalize_net_ref(reference) is None for reference in network_references)
        for insurance_plan_row in insurance_plan_rows
    )


async def _fetch_uhc_plan_graph_linked_rows(
    source_record: dict[str, Any],
    rows_by_resource: dict[str, list[dict[str, Any]]],
    *,
    timeout: int,
    run_id: str | None,
    deadline_at: float | None,
) -> tuple[dict[str, list[dict[str, Any]]], str | None, bool]:
    linked_references = [
        linked_reference
        for linked_reference in monolith_override("_linked_resource_refs", _linked_resource_refs)(rows_by_resource)
        if linked_reference[0] in {"Practitioner", "Organization", "Location"}
    ]
    resolved_rows_by_resource: dict[str, list[dict[str, Any]]] = {}
    clock = monolith_override("time", time)
    fetch_linked_row = monolith_override("_fetch_linked_resource_row", _fetch_linked_resource_row)
    types_by_model = monolith_attr("RESOURCE_TYPES_BY_MODEL")
    for resource_type, resource_id, reference, reference_field in linked_references:
        if deadline_at is not None and clock.monotonic() >= deadline_at:
            return resolved_rows_by_resource, "deadline_reached", True
        linked_row = await fetch_linked_row(
            source_record,
            resource_type,
            resource_id,
            reference=reference,
            reference_field=reference_field,
            timeout=timeout,
            run_id=run_id,
        )
        if not linked_row or types_by_model.get(linked_row[0]) != resource_type:
            return (
                resolved_rows_by_resource,
                f"uhc_plan_graph_unresolved_{resource_type.lower()}_reference",
                False,
            )
        resolved_rows_by_resource.setdefault(resource_type, []).append(linked_row[1])
    return resolved_rows_by_resource, None, False


def _dedupe_uhc_plan_graph_rows(
    rows_by_resource: dict[str, list[dict[str, Any]]],
) -> dict[str, list[dict[str, Any]]]:
    clean_text = monolith_attr("_clean_text")
    deduped_rows_by_resource: dict[str, list[dict[str, Any]]] = {}
    for resource_type, resource_rows in rows_by_resource.items():
        rows_by_id = {resource_id: row for row in resource_rows if (resource_id := clean_text(row.get("resource_id")))}
        deduped_rows_by_resource[resource_type] = [rows_by_id[key] for key in sorted(rows_by_id)]
    return deduped_rows_by_resource


def _has_uhc_plan_graph_row_conflict(
    rows_by_resource: dict[str, list[dict[str, Any]]],
) -> bool:
    clean_text = monolith_attr("_clean_text")
    row_fp = monolith_override("_uhc_plan_graph_row_fingerprint", _uhc_plan_graph_row_fingerprint)
    for resource_rows in rows_by_resource.values():
        fingerprints_by_id: dict[str, str] = {}
        for resource_row in resource_rows:
            resource_id = clean_text(resource_row.get("resource_id"))
            if not resource_id:
                continue
            row_fingerprint = row_fp(resource_row)
            if resource_id in fingerprints_by_id and fingerprints_by_id[resource_id] != row_fingerprint:
                return True
            fingerprints_by_id[resource_id] = row_fingerprint
    return False


async def _fetch_uhc_plan_graph_network_shards(
    source_record: dict[str, Any],
    network_references: list[str],
    *,
    page_count: int,
    timeout: int,
    run_id: str | None,
    deadline_at: float | None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, int], str | None, bool]:
    rows_by_resource: dict[str, list[dict[str, Any]]] = {}
    pages_by_resource: dict[str, int] = {}
    fetch_collection = monolith_override("_fetch_uhc_plan_graph_collection", _fetch_uhc_plan_graph_collection)
    has_conflict = monolith_override("_has_uhc_plan_graph_row_conflict", _has_uhc_plan_graph_row_conflict)
    for network_reference in network_references:
        for resource_type in ("PractitionerRole", "OrganizationAffiliation"):
            resource_rows, pages_fetched, fetch_error, deadline_reached = await fetch_collection(
                source_record,
                resource_type,
                page_count=page_count,
                timeout=timeout,
                run_id=run_id,
                deadline_at=deadline_at,
                network_reference=network_reference,
            )
            rows_by_resource.setdefault(resource_type, []).extend(resource_rows)
            pages_by_resource[resource_type] = pages_by_resource.get(resource_type, 0) + pages_fetched
            if fetch_error:
                return rows_by_resource, pages_by_resource, fetch_error, deadline_reached
            if has_conflict(rows_by_resource):
                return rows_by_resource, pages_by_resource, "uhc_plan_graph_resource_mutated", False
    return rows_by_resource, pages_by_resource, None, False


def _uhc_plan_graph_plan_failure_snapshot(
    plan_rows: list[dict[str, Any]],
    plan_pages: int,
    plan_error: str | None,
    deadline_reached: bool,
) -> UHCPlanGraphSnapshot | None:
    rows_by_resource = {"InsurancePlan": plan_rows}
    pages_by_resource = {"InsurancePlan": plan_pages}
    if plan_error:
        return UHCPlanGraphSnapshot(rows_by_resource, pages_by_resource, 0, plan_error, deadline_reached)
    error = None
    if not plan_rows:
        error = "uhc_plan_graph_insuranceplan_unexpected_empty"
    elif monolith_override("_has_invalid_uhc_network_ref", _has_invalid_uhc_network_ref)(plan_rows):
        error = "uhc_plan_graph_network_reference_invalid"
    return UHCPlanGraphSnapshot(rows_by_resource, pages_by_resource, 0, error) if error else None


async def _fetch_uhc_plan_graph_snapshot(
    source_record: dict[str, Any],
    *,
    page_count: int,
    timeout: int,
    run_id: str | None,
    deadline_at: float | None,
) -> UHCPlanGraphSnapshot:
    """Build one exhaustive InsurancePlan-linked UHC graph snapshot."""
    plan_rows, plan_pages, plan_error, deadline_reached = await monolith_override(
        "_fetch_uhc_plan_graph_collection", _fetch_uhc_plan_graph_collection
    )(source_record, "InsurancePlan", page_count=page_count, timeout=timeout, run_id=run_id, deadline_at=deadline_at)
    failure_snapshot = monolith_override(
        "_uhc_plan_graph_plan_failure_snapshot", _uhc_plan_graph_plan_failure_snapshot
    )(plan_rows, plan_pages, plan_error, deadline_reached)
    if failure_snapshot:
        return failure_snapshot
    rows_by_resource = {"InsurancePlan": plan_rows}
    pages_by_resource = {"InsurancePlan": plan_pages}
    network_references = monolith_override("_uhc_plan_graph_network_references", _uhc_plan_graph_network_references)(
        plan_rows
    )
    network_rows, network_pages, network_error, deadline_reached = await monolith_override(
        "_fetch_uhc_plan_graph_network_shards", _fetch_uhc_plan_graph_network_shards
    )(
        source_record,
        network_references,
        page_count=page_count,
        timeout=timeout,
        run_id=run_id,
        deadline_at=deadline_at,
    )
    rows_by_resource.update(network_rows)
    pages_by_resource.update(network_pages)
    if network_error:
        return UHCPlanGraphSnapshot(
            monolith_override("_dedupe_uhc_plan_graph_rows", _dedupe_uhc_plan_graph_rows)(rows_by_resource),
            pages_by_resource,
            len(network_references),
            network_error,
            deadline_reached,
        )
    return await monolith_override("_resolve_uhc_plan_graph_snapshot_links", _resolve_uhc_plan_graph_snapshot_links)(
        source_record,
        rows_by_resource,
        pages_by_resource,
        len(network_references),
        timeout=timeout,
        run_id=run_id,
        deadline_at=deadline_at,
    )


async def _resolve_uhc_plan_graph_snapshot_links(
    source_record: dict[str, Any],
    rows_by_resource: dict[str, list[dict[str, Any]]],
    pages_by_resource: dict[str, int],
    network_count: int,
    *,
    timeout: int,
    run_id: str | None,
    deadline_at: float | None,
) -> UHCPlanGraphSnapshot:
    linked_rows, linked_error, deadline_reached = await monolith_override(
        "_fetch_uhc_plan_graph_linked_rows", _fetch_uhc_plan_graph_linked_rows
    )(source_record, rows_by_resource, timeout=timeout, run_id=run_id, deadline_at=deadline_at)
    for resource_type, resource_rows in linked_rows.items():
        rows_by_resource.setdefault(resource_type, []).extend(resource_rows)
    return UHCPlanGraphSnapshot(
        monolith_override("_dedupe_uhc_plan_graph_rows", _dedupe_uhc_plan_graph_rows)(rows_by_resource),
        pages_by_resource,
        network_count,
        linked_error,
        deadline_reached,
    )


async def _acquire_uhc_plan_graph(
    source_record: dict[str, Any],
    *,
    page_count: int,
    timeout: int,
    run_id: str | None,
    deadline_seconds: int,
) -> UHCPlanGraphAcquisition:
    clock = monolith_override("time", time)
    deadline_at = clock.monotonic() + deadline_seconds if deadline_seconds > 0 else None
    fetch_snapshot = monolith_override("_fetch_uhc_plan_graph_snapshot", _fetch_uhc_plan_graph_snapshot)
    first_snapshot = await fetch_snapshot(
        source_record, page_count=page_count, timeout=timeout, run_id=run_id, deadline_at=deadline_at
    )
    if first_snapshot.error:
        return UHCPlanGraphAcquisition(first_snapshot, False)
    second_snapshot = await fetch_snapshot(
        source_record, page_count=page_count, timeout=timeout, run_id=run_id, deadline_at=deadline_at
    )
    if second_snapshot.error:
        return UHCPlanGraphAcquisition(second_snapshot, False)
    snapshot_fp = monolith_override("_uhc_plan_graph_snapshot_fingerprint", _uhc_plan_graph_snapshot_fingerprint)
    if snapshot_fp(first_snapshot) != snapshot_fp(second_snapshot):
        return UHCPlanGraphAcquisition(replace(second_snapshot, error="uhc_plan_graph_snapshot_mutated"), False)
    return UHCPlanGraphAcquisition(second_snapshot, True, stability_verified=True)


def _should_use_uhc_plan_graph(
    source_record: dict[str, Any],
    resource_types: list[str],
    *,
    per_resource_limit: int,
    page_limit: int,
) -> bool:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    selected_resources = set(resource_types).intersection(monolith_attr("UHC_PLAN_GRAPH_RESOURCE_TYPES"))
    return bool(
        api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE")
        and not monolith_attr("_is_uhc_role_postal_partition_enabled")(source_record)
        and per_resource_limit <= 0
        and page_limit <= 0
        and "InsurancePlan" in selected_resources
        and {"PractitionerRole", "OrganizationAffiliation"}.issubset(selected_resources)
    )


def _uhc_plan_graph_resource_diagnostic(
    acquisition: UHCPlanGraphAcquisition,
    resource_type: str,
    *,
    rows_written: int,
) -> dict[str, Any]:
    snapshot = acquisition.snapshot
    return {
        "complete": False,
        "collection_complete": acquisition.collection_complete,
        "plan_graph_complete": acquisition.plan_graph_complete,
        "stability_verified": acquisition.stability_verified,
        "bounded": False,
        "error": snapshot.error,
        "fetch_mode": monolith_attr("UHC_PLAN_GRAPH_FETCH_MODE"),
        "pages_fetched": snapshot.pages_by_resource.get(resource_type, 0),
        "rows_fetched": len(snapshot.rows_by_resource.get(resource_type, [])),
        "rows_written": rows_written,
        "network_count": snapshot.network_count,
        "row_limit_reached": False,
        "page_limit_reached": False,
        "hard_page_limit_reached": False,
        "deadline_reached": snapshot.deadline_reached,
        "next_url_remaining": bool(snapshot.error),
    }


async def _write_uhc_plan_graph_resources(
    source_record: dict[str, Any],
    acquisition: UHCPlanGraphAcquisition,
    selected_graph_resources: list[str],
    *,
    run_id: str | None,
    stale_cleanup: bool,
    seen_table: str | None,
) -> dict[str, int]:
    written_counts_by_resource = {resource_type: 0 for resource_type in selected_graph_resources}
    if not acquisition.plan_graph_complete:
        return written_counts_by_resource
    models_by_type = monolith_attr("RESOURCE_MODELS_BY_TYPE")
    compat_rows = monolith_attr("_rows_for_compatibility_source")
    upsert_rows = monolith_attr("_upsert_resource_rows")
    write_scope = monolith_attr("_endpoint_dataset_write_scope")
    for resource_type in selected_graph_resources:
        resource_rows = acquisition.snapshot.rows_by_resource.get(resource_type, [])
        written_counts_by_resource[resource_type] = await upsert_rows(
            models_by_type[resource_type],
            compat_rows(resource_rows, source_record["source_id"]),
            options=ProviderDirectoryResourceWriteOptions(
                run_id=run_id,
                track_seen=stale_cleanup,
                seen_table=seen_table,
                canonical_api_base=(source_record.get("canonical_api_base") or source_record.get("api_base")),
                source_ids=[source_record["source_id"]],
                dataset_scope=write_scope(source_record),
            ),
        )
    return written_counts_by_resource


async def _finalize_uhc_plan_graph_stale_rows(
    source_record: dict[str, Any],
    acquisition: UHCPlanGraphAcquisition,
    selected_graph_resources: list[str],
    *,
    run_id: str | None,
    stale_cleanup: bool,
    seen_table: str | None,
) -> tuple[dict[str, int], dict[str, list[str]]]:
    if not stale_cleanup or not acquisition.plan_graph_complete:
        return {}, {}
    source_id = source_record["source_id"]
    if seen_table:
        return {}, {resource_type: [source_id] for resource_type in selected_graph_resources}
    models_by_type = monolith_attr("RESOURCE_MODELS_BY_TYPE")
    delete_stale = monolith_attr("_delete_stale_resource_rows")
    stale_counts_by_resource: dict[str, int] = {}
    for resource_type in selected_graph_resources:
        deleted_count = await delete_stale(models_by_type[resource_type], source_id, run_id, use_seen_table=True)
        if deleted_count:
            stale_counts_by_resource[resource_type] = deleted_count
    return stale_counts_by_resource, {}


def _uhc_plan_graph_stats(
    acquisition: UHCPlanGraphAcquisition,
    resource_type: str,
) -> dict[str, Any]:
    resource_stats = monolith_attr("_empty_resource_stats")()
    resource_stats["sources_attempted"] = 1
    resource_stats["pages_fetched"] = acquisition.snapshot.pages_by_resource.get(resource_type, 0)
    resource_stats["rows_fetched"] = len(acquisition.snapshot.rows_by_resource.get(resource_type, []))
    if acquisition.plan_graph_complete:
        resource_stats["sources_completed"] = 1
        resource_stats["plan_graph_complete_sources"] = 1
    if acquisition.collection_complete:
        resource_stats["collection_complete_sources"] = 1
    if acquisition.snapshot.error:
        resource_stats["sources_failed"] = 1
    return resource_stats


def _uhc_plan_graph_result_metadata(
    acquisition: UHCPlanGraphAcquisition,
    resource_types: list[str],
    selected_graph_resources: list[str],
    written_counts_by_resource: dict[str, int],
) -> tuple[dict[str, int], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    source_counts_by_resource = {
        resource_type: written_counts_by_resource.get(resource_type, 0) for resource_type in resource_types
    }
    diag_fn = monolith_override("_uhc_plan_graph_resource_diagnostic", _uhc_plan_graph_resource_diagnostic)
    stats_fn = monolith_override("_uhc_plan_graph_stats", _uhc_plan_graph_stats)
    diagnostics_by_resource = {
        resource_type: diag_fn(acquisition, resource_type, rows_written=written_counts_by_resource[resource_type])
        for resource_type in selected_graph_resources
    }
    stats_by_resource = {
        resource_type: stats_fn(acquisition, resource_type) for resource_type in selected_graph_resources
    }
    return source_counts_by_resource, diagnostics_by_resource, stats_by_resource


async def _import_uhc_plan_graph_source_group(
    source_record: dict[str, Any],
    resource_types: list[str],
    *,
    page_count: int,
    timeout: int,
    run_id: str | None,
    deadline_seconds: int,
    stale_cleanup: bool,
    seen_table: str | None,
) -> tuple[
    list[str],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, int],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, list[str]],
]:
    """Acquire and persist one stable UHC InsurancePlan-linked graph."""
    source_ids: list[str] = list(source_record.get("_partition_checkpoint_source_ids") or ())
    if not source_ids:
        source_ids = [source_record["source_id"]]
    acquisition = await monolith_override("_acquire_uhc_plan_graph", _acquire_uhc_plan_graph)(
        source_record, page_count=page_count, timeout=timeout, run_id=run_id, deadline_seconds=deadline_seconds
    )
    graph_types = monolith_attr("UHC_PLAN_GRAPH_RESOURCE_TYPES")
    selected_graph_resources = [resource_type for resource_type in resource_types if resource_type in graph_types]
    written_counts_by_resource = await monolith_override(
        "_write_uhc_plan_graph_resources", _write_uhc_plan_graph_resources
    )(
        source_record,
        acquisition,
        selected_graph_resources,
        run_id=run_id,
        stale_cleanup=stale_cleanup,
        seen_table=seen_table,
    )
    source_counts_by_resource, diagnostics_by_resource, stats_by_resource = monolith_override(
        "_uhc_plan_graph_result_metadata", _uhc_plan_graph_result_metadata
    )(acquisition, resource_types, selected_graph_resources, written_counts_by_resource)
    stale_counts, stale_ready_source_ids = await monolith_override(
        "_finalize_uhc_plan_graph_stale_rows", _finalize_uhc_plan_graph_stale_rows
    )(
        source_record,
        acquisition,
        selected_graph_resources,
        run_id=run_id,
        stale_cleanup=stale_cleanup,
        seen_table=seen_table,
    )
    return (
        source_ids,
        diagnostics_by_resource,
        source_counts_by_resource,
        {},
        stats_by_resource,
        stale_counts,
        stale_ready_source_ids,
    )


def _record_uhc_plan_graph_completion(
    resource_completion: dict[str, set[str]] | None,
    source_ids: list[str],
    diagnostics_by_resource: dict[str, dict[str, Any]],
) -> None:
    if resource_completion is None:
        return
    is_complete_diag = monolith_attr("_is_resource_diagnostic_acquisition_complete")
    for resource_type, diagnostic in diagnostics_by_resource.items():
        if is_complete_diag(diagnostic):
            resource_completion.setdefault(resource_type, set()).update(source_ids)
