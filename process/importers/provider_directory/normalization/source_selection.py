# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source-group verification profiles, empty-resource guards, and source import selection."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from process import provider_directory_network_traversal as network_traversal
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.normalization.credentials import (
    _credential_spec_for_source,
    _has_source_declared_credentialed_access,
)
from process.importers.provider_directory.normalization.primitives import (
    _canonical_base,
    _clean_text,
    _source_metadata,
)
from process.importers.provider_directory.options import ResourceImportSourceDecision
from process.importers.provider_directory.pagination import EndpointDatasetVerificationProfile
from process.provider_directory_fetch_types import ResourceFetchResult
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_root_policy import (
    POLICY_PENDING_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
)
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    ReviewedRootPolicy,
    reviewed_root_policy_for_status,
)
from process.provider_directory_generic_source_policy import is_source_storage_required
from process.provider_directory_source_selection import (
    resource_import_selection_metrics as _resource_import_selection_metrics,
)

__all__ = (
    "_ReviewedProfileKey",
    "_expected_nonempty_resource_types",
    "_fail_closed_on_unexpected_empty_resource",
    "_initial_resource_import_source_decision",
    "_is_manual_only_source",
    "_needs_source_group_twin_root_verification",
    "_requested_source_import_empty_error",
    "_resource_import_source_decision",
    "_reviewed_source_profile_key",
    "_select_resource_import_sources",
    "_source_group_reviewed_root_policy_profile",
    "_source_group_twin_root_verification_profile",
    "_source_rows_allowed_for_probe",
    "_validate_current_version_census_source_transport",
    "_verification_profile_from_key",
)

_ReviewedProfileKey = tuple[str | None, str | None, int | None, bool]


def _source_group_twin_root_verification_profile(
    source_records: list[dict[str, Any]],
) -> tuple[bool, str | None]:
    """Parse an explicit, alias-consistent reviewed-candidate generation."""
    profile = monolith_override(
        "_source_group_reviewed_root_policy_profile", _source_group_reviewed_root_policy_profile
    )(source_records)
    return profile.is_twin_root_required, profile.campaign_id


def _reviewed_source_profile_key(
    source_record: dict[str, Any],
) -> _ReviewedProfileKey:
    clean_text = monolith_override("_clean_text", _clean_text)
    policy_for_status = monolith_override("reviewed_root_policy_for_status", reviewed_root_policy_for_status)
    metadata = monolith_override("_source_metadata", _source_metadata)(source_record)
    has_status = "provider_directory_candidate_status" in metadata
    status = clean_text(metadata.get("provider_directory_candidate_status"))
    campaign_id = clean_text(metadata.get(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")))
    if not has_status:
        if campaign_id:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_campaign_unexpected")
        try:
            policy_for_status(metadata, None)
        except ValueError as exc:
            raise RuntimeError(str(exc)) from exc
        return None, None, None, False
    twin_pending = monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_PENDING")
    twin_verified = monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED")
    subset_pending = monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING")
    subset_verified = monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED")
    valid_statuses = {
        twin_pending,
        twin_verified,
        subset_pending,
        subset_verified,
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
        PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
    }
    if status not in valid_statuses:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_status_invalid")
    if not campaign_id:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_campaign_required")
    is_policy_status = status in {PROVIDER_DIRECTORY_ROOT_POLICY_PENDING, PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED}
    is_subset_status = status in {
        subset_pending,
        subset_verified,
        PROVIDER_DIRECTORY_ROOT_POLICY_PENDING,
        PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
    }
    if not is_subset_status:
        if REVIEWED_ROOT_POLICY_METADATA_KEY in metadata:
            raise RuntimeError("provider_directory_reviewed_root_policy_scope_invalid")
        return status, campaign_id, None, False
    try:
        root_policy = policy_for_status(metadata, status)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    if root_policy is None:
        raise RuntimeError("provider_directory_reviewed_root_policy_missing")
    return status, campaign_id, root_policy.required_root_count, is_policy_status


def _verification_profile_from_key(
    profile_key: _ReviewedProfileKey,
) -> EndpointDatasetVerificationProfile:
    status, campaign_id, required_root_count, is_policy_status = profile_key
    twin_pending = monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_PENDING")
    twin_verified = monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED")
    subset_pending = monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING")
    subset_verified = monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED")
    reviewed_root_policy = (
        ReviewedRootPolicy(required_root_count) if is_policy_status and required_root_count is not None else None
    )
    is_pending = status in {twin_pending, subset_pending, PROVIDER_DIRECTORY_ROOT_POLICY_PENDING}
    is_twin_root_required = bool(
        is_pending and (reviewed_root_policy.is_twin_root_required if reviewed_root_policy is not None else True)
    )
    is_deprecated_multi_root_profile = bool(
        status in {twin_pending, twin_verified, subset_pending, subset_verified}
        or (reviewed_root_policy is not None and reviewed_root_policy.is_twin_root_required)
    )
    return EndpointDatasetVerificationProfile(
        is_twin_root_required=is_twin_root_required,
        campaign_id=campaign_id,
        reviewed_root_policy=reviewed_root_policy,
        is_deprecated_multi_root_profile=is_deprecated_multi_root_profile,
    )


def _source_group_reviewed_root_policy_profile(
    source_records: list[dict[str, Any]],
) -> EndpointDatasetVerificationProfile:
    """Parse one alias-consistent campaign and immutable root policy."""

    profile_key_fn = monolith_override("_reviewed_source_profile_key", _reviewed_source_profile_key)
    profiles = {profile_key_fn(source_record) for source_record in source_records}
    if len(profiles) > 1:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_profile_ambiguous")
    return monolith_override("_verification_profile_from_key", _verification_profile_from_key)(
        next(iter(profiles), (None, None, None, False))
    )


def _needs_source_group_twin_root_verification(
    source_records: list[dict[str, Any]],
) -> bool:
    return monolith_override(
        "_source_group_twin_root_verification_profile", _source_group_twin_root_verification_profile
    )(source_records)[0]


def _expected_nonempty_resource_types(source: dict[str, Any]) -> set[str]:
    api_base = _canonical_base(source.get("canonical_api_base") or source.get("api_base"))
    if api_base == monolith_attr("AETNA_PROVIDER_DIRECTORY_DATA_BASE"):
        return set(monolith_attr("AETNA_COMMERCIAL_EXPECTED_NONEMPTY_RESOURCES"))
    if api_base == monolith_attr("CIGNA_PROVIDER_DIRECTORY_BASE"):
        return set(monolith_attr("CIGNA_EXPECTED_NONEMPTY_RESOURCES"))
    if monolith_attr("_is_amerihealth_caritas_provider_api_base")(api_base):
        return set(monolith_attr("STATE_EXPECTED_NONEMPTY_RESOURCES"))
    expected_by_base = monolith_attr("EXPECTED_NONEMPTY_RESOURCES_BY_BASE")
    if api_base in expected_by_base:
        return set(expected_by_base[api_base])
    configured_resources = monolith_override("_source_metadata", _source_metadata)(source).get(
        "provider_directory_expected_nonempty_resources"
    )
    if not isinstance(configured_resources, list):
        return set()
    clean_text = monolith_override("_clean_text", _clean_text)
    return {resource_type for resource_type in (clean_text(value) for value in configured_resources) if resource_type}


def _fail_closed_on_unexpected_empty_resource(
    source: dict[str, Any],
    resource_type: str,
    result: ResourceFetchResult,
) -> ResourceFetchResult:
    expected_fn = monolith_override("_expected_nonempty_resource_types", _expected_nonempty_resource_types)
    if (
        resource_type not in expected_fn(source)
        or not result.complete
        or result.error
        or result.is_bounded
        or result.rows_fetched > 0
        or result.rows_written > 0
    ):
        return result
    api_base = monolith_override("_canonical_base", _canonical_base)(
        source.get("canonical_api_base") or source.get("api_base")
    )
    return replace(
        result,
        complete=False,
        error=(
            monolith_attr("CIGNA_UNEXPECTED_EMPTY_RESOURCE_ERROR")
            if api_base == monolith_attr("CIGNA_PROVIDER_DIRECTORY_BASE")
            else monolith_attr("EXPECTED_NONEMPTY_RESOURCE_ERROR")
        ),
    )


def _is_manual_only_source(source_record: Mapping[str, Any]) -> bool:
    """Return whether source transport is disabled pending manual admission."""

    return (
        monolith_override("_source_metadata", _source_metadata)(dict(source_record)).get(
            "provider_directory_manual_only"
        )
        is True
    )


def _source_rows_allowed_for_probe(
    source_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Exclude dormant manual sources before any metadata transport."""

    is_manual_only = monolith_override("_is_manual_only_source", _is_manual_only_source)
    census_fn = monolith_override("current_version_census_contract", current_version_census_contract)
    storage_required_fn = monolith_override("is_source_storage_required", is_source_storage_required)
    traversal_mod = monolith_override("network_traversal", network_traversal)
    return [
        source_record
        for source_record in source_rows
        if (not is_manual_only(source_record) or census_fn(source_record) is not None)
        and (
            not traversal_mod.is_registered_origin(source_record)
            or (traversal_mod.is_source(source_record) and storage_required_fn())
        )
    ]


def _validate_current_version_census_source_transport(
    source_record: dict[str, Any],
) -> None:
    """Require anonymous reviewed transport before any census network call."""

    if monolith_override("current_version_census_contract", current_version_census_contract)(source_record) is None:
        return
    has_declared = monolith_override(
        "_has_source_declared_credentialed_access",
        _has_source_declared_credentialed_access,
    )
    credential_spec = monolith_override("_credential_spec_for_source", _credential_spec_for_source)
    if has_declared(source_record) or credential_spec(source_record):
        raise ValueError("provider_directory_current_version_census_credentials_forbidden")


def _initial_resource_import_source_decision(
    source_record: Mapping[str, Any],
    requested_resource_types: list[str] | None,
) -> ResourceImportSourceDecision | None:
    """Return a fail-closed decision before probe and auth evaluation."""
    return monolith_override("source_selection", source_selection).initial_import_decision(
        monolith_module(),
        source_record,
        requested_resource_types,
    )


def _resource_import_source_decision(
    source_record: Mapping[str, Any],
    *,
    valid_source_ids: set[str] | None,
    open_only: bool,
    include_auth_required: bool,
    checkpoint_retry_ids: set[str],
    requested_resource_types: list[str] | None,
) -> ResourceImportSourceDecision:
    """Evaluate probe, authentication, and status admission for one source."""

    initial_decision = monolith_override(
        "_initial_resource_import_source_decision", _initial_resource_import_source_decision
    )(
        source_record,
        requested_resource_types,
    )
    if initial_decision is not None:
        return initial_decision
    clean_text = monolith_override("_clean_text", _clean_text)
    auth_type = (clean_text(source_record.get("auth_type")) or "").lower()
    validation = (clean_text(source_record.get("last_validated_status")) or "").lower()
    source_id = source_record["source_id"]
    is_live_probe_valid = valid_source_ids is not None and source_id in valid_source_ids
    is_checkpoint_retry = source_id in checkpoint_retry_ids
    has_valid_probe = is_live_probe_valid or is_checkpoint_retry
    skip_metric = None
    if valid_source_ids is not None and not has_valid_probe:
        skip_metric = "source_import_skipped_probe_not_valid"
    elif open_only and auth_type not in {"open", "none", ""} and not has_valid_probe:
        skip_metric = "source_import_skipped_open_only"
    elif valid_source_ids is None and not is_checkpoint_retry:
        if not include_auth_required and validation == "auth_required":
            skip_metric = "source_import_skipped_auth_required_policy"
        allowed_statuses = {"", "valid"}
        if include_auth_required:
            allowed_statuses.add("auth_required")
        if skip_metric is None and validation not in allowed_statuses:
            skip_metric = "source_import_skipped_validation_status"
    return ResourceImportSourceDecision(
        skip_metric,
        None,
        validation,
        is_live_probe_valid,
        is_checkpoint_retry,
    )


def _select_resource_import_sources(
    source_rows: list[dict[str, Any]],
    *,
    valid_source_ids: set[str] | None,
    open_only: bool,
    include_auth_required: bool,
    checkpoint_retry_source_ids: set[str] | None = None,
    requested_resource_types: list[str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Select runnable sources under probe, auth, and checkpoint policy."""
    selected_sources: list[dict[str, Any]] = []
    metrics = monolith_override("_resource_import_selection_metrics", _resource_import_selection_metrics)(
        len(source_rows)
    )
    checkpoint_retry_ids = checkpoint_retry_source_ids or set()
    has_declared = monolith_override(
        "_has_source_declared_credentialed_access",
        _has_source_declared_credentialed_access,
    )
    decision_fn = monolith_override("_resource_import_source_decision", _resource_import_source_decision)
    for source_record in source_rows:
        decision = decision_fn(
            source_record,
            valid_source_ids=valid_source_ids,
            open_only=open_only,
            include_auth_required=include_auth_required,
            checkpoint_retry_ids=checkpoint_retry_ids,
            requested_resource_types=requested_resource_types,
        )
        if decision.skip_metric:
            metrics[decision.skip_metric] += 1
            if decision.blocked_reason:
                metrics[f"source_import_skipped_blocked_source_{decision.blocked_reason}"] += 1
            continue
        selected_sources.append(source_record)
        metrics["source_import_sources_selected"] += 1
        if decision.is_live_probe_valid:
            metrics["source_import_sources_selected_live_probe_valid"] += 1
        if decision.is_checkpoint_retry:
            metrics["source_import_sources_selected_checkpoint_retry"] += 1
        if has_declared(source_record):
            metrics["source_import_sources_selected_declared_credentialed"] += 1
        if decision.validation == "auth_required":
            metrics["source_import_sources_selected_auth_required_seed"] += 1
    return selected_sources, metrics


def _requested_source_import_empty_error(
    requested_source_ids: list[str],
    selection_metrics: dict[str, int],
) -> str:
    skip_counts_by_reason = {
        metric_name.removeprefix("source_import_skipped_"): metric_count
        for metric_name, metric_count in selection_metrics.items()
        if metric_name.startswith("source_import_skipped_") and metric_count
    }
    return (
        f"{monolith_attr('REQUESTED_SOURCE_IMPORT_EMPTY_ERROR')}: "
        f"source_ids={','.join(requested_source_ids)}; "
        f"skip_counts={json.dumps(skip_counts_by_reason, sort_keys=True)}"
    )
