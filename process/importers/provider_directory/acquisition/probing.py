# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider Directory FHIR endpoint, capability, and batch source probing."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any

from db.models import ProviderDirectoryAPIEndpoint, ProviderDirectoryCapability, ProviderDirectorySource
from process import provider_directory_anthem as anthem
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.acquisition.http_fetch import _fetch_source_json, _post_json_sync
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_response import is_access_denied_outcome as _is_access_denied_outcome

__all__ = (
    "RESOURCE_ACCESS_PROBE_ORDER",
    "_capability_resource_types",
    "_credential_probe_short_circuit",
    "_probe_alohr_graphql_connector",
    "_probe_flush_every",
    "_probe_metadata_candidate",
    "_probe_resource_access",
    "_probe_source",
    "_resource_access_probe_result",
    "_resource_access_probe_type",
    "_resource_access_probe_url",
    "_run_source_probe_batch",
    "_source_probe_hard_timeout_seconds",
    "_targeted_required_resource_probe",
)

RESOURCE_ACCESS_PROBE_ORDER = (
    "Practitioner",
    "PractitionerRole",
    "Location",
    "Organization",
    "InsurancePlan",
)


@dataclass
class _SourceProbeBatchState:
    """Mutable coordinator state for one concurrent batch of source probes."""

    semaphore: asyncio.Semaphore
    flush_lock: asyncio.Lock
    has_ordinary_sources: bool
    total_sources: int
    report_every: int
    flush_every: int
    timeout: int
    run_id: str | None
    endpoint_rows: list[dict[str, Any]] = field(default_factory=list)
    capability_rows: list[dict[str, Any]] = field(default_factory=list)
    source_updates: list[dict[str, Any]] = field(default_factory=list)
    valid_source_ids: set[str] = field(default_factory=set)
    valid_count: int = 0
    probed_count: int = 0


def _capability_resource_types(capability_payload: dict[str, Any]) -> set[str]:
    clean_text = monolith_attr("_clean_text")
    resource_types: set[str] = set()
    for rest_item in capability_payload.get("rest") or []:
        if not isinstance(rest_item, dict):
            continue
        for resource_item in rest_item.get("resource") or []:
            if not isinstance(resource_item, dict):
                continue
            resource_type = clean_text(resource_item.get("type"))
            if resource_type:
                resource_types.add(resource_type)
    return resource_types


def _targeted_required_resource_probe(
    resource_url: str,
    resource_type: str,
    targeted_search_error: str,
) -> dict[str, Any]:
    return {
        "status": "targeted_required",
        "http_status": None,
        "response_time_ms": 0,
        "url": resource_url,
        "resource_type": resource_type,
        "error": targeted_search_error,
    }


def _resource_access_probe_result(
    provider_directory_source: dict[str, Any],
    resource_url: str,
    resource_type: str,
    status_code: int | None,
    resource_payload: dict[str, Any] | None,
    fetch_error: str | None,
    elapsed_ms: int,
) -> dict[str, Any]:
    is_quota_exhausted = monolith_attr("_is_molina_quota_response")(
        provider_directory_source, status_code, resource_payload
    )
    is_access_denied = status_code in {401, 403} or monolith_override(
        "_is_access_denied_outcome", _is_access_denied_outcome
    )(resource_payload)
    resource_error = fetch_error
    if not resource_error and status_code != 200:
        resource_error = f"resource_search_http_{status_code}"
    if (
        not resource_error
        and isinstance(resource_payload, dict)
        and resource_payload.get("resourceType") == "OperationOutcome"
    ):
        resource_error = "resource_search_returned_operation_outcome"
    if is_quota_exhausted:
        return {
            "status": "quota_exhausted",
            "http_status": status_code,
            "response_time_ms": elapsed_ms,
            "url": resource_url,
            "resource_type": resource_type,
            "error": monolith_attr("SOURCE_QUOTA_EXHAUSTED_ERROR"),
        }
    if is_access_denied:
        return {
            "status": "auth_required",
            "http_status": status_code,
            "response_time_ms": elapsed_ms,
            "url": resource_url,
            "resource_type": resource_type,
            "error": resource_error or "resource access denied",
        }
    return {
        "status": "resource_error" if resource_error else "reachable",
        "http_status": status_code,
        "response_time_ms": elapsed_ms,
        "url": resource_url,
        "resource_type": resource_type,
        "error": resource_error,
        "search_bundle_valid": (
            not resource_error
            and monolith_override("source_selection", source_selection).is_search_bundle_valid(
                monolith_module(), resource_payload, resource_type
            )
        ),
    }


def _resource_access_probe_type(
    source_record: dict[str, Any],
    capability_payload: dict[str, Any],
) -> str | None:
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    supported_resource_types = monolith_override("_capability_resource_types", _capability_resource_types)(
        capability_payload
    )
    admitted_resource_types = (
        frozenset(census_contract.resources) if census_contract is not None else supported_resource_types
    )
    probe_order = monolith_override("RESOURCE_ACCESS_PROBE_ORDER", RESOURCE_ACCESS_PROBE_ORDER)
    return next(
        (
            candidate_resource_type
            for candidate_resource_type in probe_order
            if candidate_resource_type in supported_resource_types
            and candidate_resource_type in admitted_resource_types
        ),
        None,
    )


def _resource_access_probe_url(
    source_record: dict[str, Any],
    candidate_base: str,
    resource_type: str,
) -> tuple[dict[str, Any], str | None]:
    resource_probe_source_map = {
        **source_record,
        "api_base": candidate_base,
        "canonical_api_base": candidate_base,
    }
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    contract_page_count = (
        census_contract.page_count if census_contract is not None and census_contract.page_count is not None else 1
    )
    resource_url = (
        census_contract.start_url(resource_type, contract_page_count)
        if census_contract is not None
        else monolith_attr("_resource_start_url")(resource_probe_source_map, resource_type, page_count=1)
    )
    return resource_probe_source_map, resource_url


async def _probe_resource_access(
    source_record: dict[str, Any],
    candidate_base: str,
    capability_payload: dict[str, Any],
    *,
    timeout: int,
    resource_type: str | None = None,
) -> dict[str, Any] | None:
    """Probe one capability-advertised or explicitly configured collection."""
    if monolith_attr("_uses_alohr_graphql_connector")(source_record):
        return None
    resource_type = resource_type or monolith_override("_resource_access_probe_type", _resource_access_probe_type)(
        source_record, capability_payload
    )
    if not resource_type:
        return None
    try:
        resource_probe_source_map, resource_url = monolith_override(
            "_resource_access_probe_url", _resource_access_probe_url
        )(source_record, candidate_base, resource_type)
    except ValueError as exc:
        if str(exc) != "untrusted_anthem_start_url":
            raise
        return monolith_override("anthem", anthem).probe_start_refusal(resource_type, str(exc))
    if not resource_url:
        return None
    targeted_search_error = monolith_attr("_aetna_medicaid_targeted_search_error")(
        resource_probe_source_map, [resource_url]
    )
    if targeted_search_error:
        return monolith_override("_targeted_required_resource_probe", _targeted_required_resource_probe)(
            resource_url, resource_type, targeted_search_error
        )
    monolith_override("source_selection", source_selection).require_qualification_url(monolith_module(), resource_url)
    status_code, resource_payload, fetch_error, elapsed_ms = await monolith_override(
        "_fetch_source_json", _fetch_source_json
    )(resource_probe_source_map, resource_url, timeout=timeout)
    return monolith_override("_resource_access_probe_result", _resource_access_probe_result)(
        resource_probe_source_map, resource_url, resource_type, status_code, resource_payload, fetch_error, elapsed_ms
    )


def _apply_metadata_credential_status(
    source_record: dict[str, Any],
    status: str,
    error: str | None,
    credential_descriptor: Any,
) -> tuple[str, str | None]:
    is_credential_missing = not credential_descriptor and not monolith_attr("_uses_alohr_graphql_connector")(
        source_record
    )
    has_declared_creds = monolith_attr("_has_source_declared_credentialed_access")(source_record)
    if status == "valid" and has_declared_creds and is_credential_missing:
        return (
            "auth_required",
            error
            or "source requires credentialed Provider Directory resource access but no matching credentials are configured",
        )
    if (
        status == "valid_non_fhir"
        and is_credential_missing
        and (has_declared_creds or monolith_attr("_uses_source_known_onboarding_gateway")(source_record))
    ):
        return (
            "auth_required",
            error
            or "source requires credentialed Provider Directory access but no matching credentials are configured",
        )
    return status, error


async def _probe_metadata_candidate(
    source_record: dict[str, Any],
    candidate_base: str,
    metadata_url: str,
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    selection_module = monolith_override("source_selection", source_selection)
    selection_module.require_qualification_url(monolith_module(), metadata_url)
    status_code, capability_payload, error, elapsed = await monolith_override("_fetch_source_json", _fetch_source_json)(
        source_record, metadata_url, timeout=timeout
    )
    status = monolith_attr("_classify_http")(status_code, error, capability_payload, source_record)
    credential = await selection_module.resolve_probe_credentials(
        monolith_attr("_credential_request_options_for_source"),
        source_record,
        metadata_url,
        run_in_thread=selection_module.is_credentialed_rest_source(monolith_module(), source_record),
    )
    status, error = _apply_metadata_credential_status(source_record, status, error, credential["descriptor"])
    resource_probe_map = None
    if status == "valid" and isinstance(capability_payload, dict):
        resource_probe_map = await monolith_override("_probe_resource_access", _probe_resource_access)(
            source_record, candidate_base, capability_payload, timeout=timeout
        )
        if resource_probe_map and resource_probe_map["status"] == "auth_required":
            status, status_code = "auth_required", resource_probe_map.get("http_status")
            error = resource_probe_map.get("error") or "Provider Directory resource access requires authorization"
        elif resource_probe_map and resource_probe_map["status"] == "resource_error":
            status, status_code = "resource_error", resource_probe_map.get("http_status")
            error = resource_probe_map.get("error") or "Provider Directory resource search failed"
    candidate_probe_map = {
        "status": status,
        "http_status": status_code,
        "response_time_ms": elapsed,
        "url": metadata_url,
        "api_base": candidate_base,
        "error": error,
        "run_id": run_id,
        "credential": credential["descriptor"],
        "resource_probe": resource_probe_map,
    }
    return candidate_probe_map, capability_payload


async def _probe_alohr_graphql_connector(
    source_record: dict[str, Any],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, Any], None]:
    monolith_override("source_proxy", source_proxy).require_direct_transport(monolith_module(), source_record)
    graphql_url = monolith_attr("ALOHR_GRAPHQL_URL")
    status_code, response_payload, request_error, elapsed = await monolith_override("asyncio", asyncio).to_thread(
        monolith_override("_post_json_sync", _post_json_sync),
        graphql_url,
        {"query": monolith_attr("ALOHR_PROBE_QUERY"), "variables": {}},
        timeout=timeout,
        extra_headers={"tenantId": monolith_attr("ALOHR_TENANT_ID")},
    )
    graphql_errors = response_payload.get("errors") if isinstance(response_payload, dict) else None
    graphql_data = response_payload.get("data") if isinstance(response_payload, dict) else None
    provider_data = graphql_data.get("providers") if isinstance(graphql_data, dict) else None
    is_valid = status_code == 200 and not request_error and not graphql_errors and isinstance(provider_data, dict)
    probe_error = request_error
    if not is_valid and not probe_error:
        probe_error = "graphql_errors" if graphql_errors else f"http_{status_code}"
    return (
        {
            "status": "valid" if is_valid else "graphql_error",
            "http_status": status_code,
            "response_time_ms": elapsed,
            "url": graphql_url,
            "api_base": monolith_attr("_canonical_base")(
                source_record.get("canonical_api_base") or source_record.get("api_base")
            ),
            "error": probe_error,
            "run_id": run_id,
            "credential": {"matched_by": ["alohr_graphql_tenant"], "header_names": ["tenantId"]},
        },
        None,
    )


def _credential_probe_short_circuit(
    source_record: dict[str, Any],
    metadata_urls: list[tuple[str, str]],
    *,
    run_id: str | None,
) -> tuple[dict[str, Any], None] | None:
    """Return an auth-required result without calling a credential-gated source."""
    is_credential_access_required = monolith_attr("_has_source_declared_credentialed_access")(
        source_record
    ) or monolith_attr("_uses_source_known_onboarding_gateway")(source_record)
    if monolith_override("source_selection", source_selection).QUALIFICATION_API_BASE.get() is not None:
        # Unused fallbacks must not block the first scoped metadata request.
        metadata_urls = metadata_urls[:1]
    credential_options = monolith_attr("_credential_request_options_for_source")
    has_credentials = any(
        credential_options(source_record, metadata_url)["descriptor"] for _candidate_base, metadata_url in metadata_urls
    )
    if not is_credential_access_required or has_credentials:
        return None
    candidate_base, metadata_url = metadata_urls[0]
    return (
        {
            "status": "auth_required",
            "http_status": None,
            "response_time_ms": 0,
            "url": metadata_url,
            "api_base": candidate_base,
            "error": (
                "source requires credentialed Provider Directory access but no matching credentials are configured"
            ),
            "run_id": run_id,
            "credential": None,
        },
        None,
    )


async def _probe_source(
    source_record: dict[str, Any],
    *,
    timeout: int,
    run_id: str | None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Probe the source's actual acquisition transport and return normalized status."""
    return await monolith_override("source_selection", source_selection).probe_source(
        monolith_module(), source_record, timeout=timeout, run_id=run_id
    )


def _source_probe_hard_timeout_seconds(source: dict[str, Any], *, timeout: int) -> int:
    """Use the common source qualification deadline policy."""
    return monolith_override("source_selection", source_selection).source_probe_hard_timeout_seconds(
        monolith_module(), source, timeout=timeout
    )


def _probe_flush_every() -> int:
    """Use the common bounded source probe update policy."""
    return monolith_override("source_selection", source_selection).probe_flush_every()


async def _flush_source_probe_rows(state: _SourceProbeBatchState, *, force: bool = False) -> None:
    async with state.flush_lock:
        if not force and len(state.source_updates) < state.flush_every:
            return
        endpoint_flush_rows = list(state.endpoint_rows)
        capability_flush_rows = list(state.capability_rows)
        source_update_rows = list(state.source_updates)
        state.endpoint_rows.clear()
        state.capability_rows.clear()
        state.source_updates.clear()
    upsert_rows = monolith_attr("_upsert_rows")
    if endpoint_flush_rows:
        await upsert_rows(
            monolith_override("ProviderDirectoryAPIEndpoint", ProviderDirectoryAPIEndpoint), endpoint_flush_rows
        )
    if capability_flush_rows:
        await upsert_rows(
            monolith_override("ProviderDirectoryCapability", ProviderDirectoryCapability), capability_flush_rows
        )
    if source_update_rows:
        await upsert_rows(monolith_override("ProviderDirectorySource", ProviderDirectorySource), source_update_rows)


def _probe_timeout_result(
    source_row: dict[str, Any],
    *,
    started: float,
    hard_timeout: int,
    run_id: str | None,
) -> dict[str, Any]:
    clock = monolith_override("time", time)
    return {
        "status": "timeout",
        "http_status": None,
        "response_time_ms": int((clock.monotonic() - started) * 1000),
        "url": None,
        "api_base": monolith_attr("_canonical_base")(source_row.get("api_base")),
        "error": f"source metadata probe exceeded {hard_timeout}s hard deadline",
        "run_id": run_id,
        "credential": None,
    }


def _build_source_probe_update(
    source_row: dict[str, Any],
    probe_map: dict[str, Any],
    *,
    observed_at: Any,
    run_id: str | None,
) -> dict[str, Any]:
    canonical_base = monolith_attr("_canonical_base")
    update_map: dict[str, Any] = {
        "source_id": source_row["source_id"],
        **source_row,
        "last_probe_status": probe_map["status"],
        "last_probe_status_code": probe_map.get("http_status"),
        "last_probe_error": probe_map.get("error"),
        "last_probe_run_id": run_id,
        "last_probed_at": observed_at,
        "last_validated_status": probe_map["status"],
        "last_validated_at": observed_at,
        "updated_at": observed_at,
    }
    resolved_api_base = canonical_base(probe_map.get("api_base"))
    original_api_base = canonical_base(source_row.get("api_base"))
    raw_metadata = source_row.get("metadata_json")
    metadata: dict[str, Any] = raw_metadata if isinstance(raw_metadata, dict) else {}
    update_map["metadata_json"] = {
        **metadata,
        "last_metadata_url": probe_map.get("url"),
        **(
            {"resolved_api_base": resolved_api_base, "resolved_api_base_from": original_api_base}
            if resolved_api_base and resolved_api_base != original_api_base
            else {}
        ),
        **({"credential": probe_map.get("credential")} if probe_map.get("credential") else {}),
    }
    if resolved_api_base and probe_map["status"] == "valid":
        source_row["api_base"] = resolved_api_base
        source_row["canonical_api_base"] = resolved_api_base
        update_map["api_base"] = resolved_api_base
        update_map["canonical_api_base"] = resolved_api_base
    return update_map


def _build_probe_capability_row(
    source_row: dict[str, Any],
    probe_map: dict[str, Any],
    capability_payload: dict[str, Any] | None,
    *,
    observed_at: Any,
    run_id: str | None,
) -> tuple[dict[str, Any], bool, str | None]:
    if capability_payload and capability_payload.get("resourceType") == "CapabilityStatement":
        capability_row = monolith_attr("parse_capability")(source_row, capability_payload, probe_map)
        fhir_version = monolith_attr("_clean_text")(capability_payload.get("fhirVersion"))
        return capability_row, True, fhir_version
    return (
        {
            "source_id": source_row["source_id"],
            "api_base": source_row.get("api_base"),
            "metadata_url": probe_map.get("url"),
            "probe_status": probe_map["status"],
            "http_status": probe_map.get("http_status"),
            "response_time_ms": probe_map.get("response_time_ms"),
            "auth_required": probe_map["status"] == "auth_required",
            "error": probe_map.get("error"),
            "probed_at": observed_at,
            "run_id": run_id,
        },
        False,
        None,
    )


async def _probe_single_batch_source(state: _SourceProbeBatchState, source_row: dict[str, Any]) -> None:
    """Probe one source while respecting the shared concurrency limit."""
    async with state.semaphore:
        started = monolith_override("time", time).monotonic()
        hard_timeout = monolith_override("_source_probe_hard_timeout_seconds", _source_probe_hard_timeout_seconds)(
            source_row, timeout=state.timeout
        )
        try:
            probe_map, capability_payload = await monolith_override(
                "source_selection", source_selection
            ).probe_with_deadline(
                monolith_module(),
                source_row,
                isolate_tls=state.has_ordinary_sources,
                timeout=state.timeout,
                run_id=state.run_id,
                hard_timeout=hard_timeout,
            )
        except TimeoutError:
            probe_map = _probe_timeout_result(
                source_row, started=started, hard_timeout=hard_timeout, run_id=state.run_id
            )
            capability_payload = None
        observed_at = monolith_attr("_now")()
        update_map = _build_source_probe_update(source_row, probe_map, observed_at=observed_at, run_id=state.run_id)
        endpoint_row = monolith_attr("_provider_directory_api_endpoint_row")(source_row, observed_at=observed_at)
        if endpoint_row is not None:
            source_row["endpoint_id"] = endpoint_row["endpoint_id"]
            update_map["endpoint_id"] = endpoint_row["endpoint_id"]
            state.endpoint_rows.append(endpoint_row)
        capability_row, has_capability_statement, fhir_version = _build_probe_capability_row(
            source_row, probe_map, capability_payload, observed_at=observed_at, run_id=state.run_id
        )
        state.capability_rows.append(capability_row)
        if has_capability_statement:
            update_map["fhir_version"] = fhir_version or update_map.get("fhir_version")
        if probe_map["status"] == "valid":
            state.valid_count += 1
            state.valid_source_ids.add(source_row["source_id"])
        state.source_updates.append(update_map)
        state.probed_count += 1
        await _flush_source_probe_rows(state)
        if state.probed_count == state.total_sources or state.probed_count % state.report_every == 0:
            await monolith_attr("_mark_provider_directory_progress")(
                state.run_id,
                phase="provider-directory probing sources",
                details=monolith_attr("_provider_directory_progress_details")(
                    stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE")
                ),
                done=state.probed_count,
                total=state.total_sources,
                message=f"probed {state.probed_count}/{state.total_sources} source(s); valid={state.valid_count}",
            )


async def _run_source_probe_batch(
    source_rows: list[dict[str, Any]],
    *,
    timeout: int,
    concurrency: int,
    run_id: str | None,
) -> tuple[int, int, set[str]]:
    """Probe sources and record source capabilities."""
    selection_module = monolith_override("source_selection", source_selection)
    asyncio_mod = monolith_override("asyncio", asyncio)
    total_sources = len(source_rows)
    state = _SourceProbeBatchState(
        semaphore=asyncio_mod.Semaphore(max(1, min(concurrency, 10))),
        flush_lock=asyncio_mod.Lock(),
        has_ordinary_sources=any(
            not selection_module.requires_verified_session(monolith_module(), source_record)
            for source_record in source_rows
        ),
        total_sources=total_sources,
        report_every=max(1, total_sources // 20),
        flush_every=monolith_override("_probe_flush_every", _probe_flush_every)(),
        timeout=timeout,
        run_id=run_id,
    )
    await monolith_attr("_mark_provider_directory_progress")(
        run_id,
        phase="provider-directory probing sources",
        details=monolith_attr("_provider_directory_progress_details")(
            stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE")
        ),
        done=0,
        total=total_sources,
        message=f"probing 0/{total_sources} source(s)",
    )
    await asyncio_mod.gather(*[_probe_single_batch_source(state, source_row) for source_row in source_rows])
    await _flush_source_probe_rows(state, force=True)
    return len(source_rows), state.valid_count, state.valid_source_ids
