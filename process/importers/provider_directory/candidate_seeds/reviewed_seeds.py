# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reviewed provider-directory candidate seed metadata and catalog builders."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from typing import Any

from process.importers.provider_directory.candidate_seeds.seed_utils import _is_seed_row_query_match
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES

__all__ = (
    "_ReviewedCandidateSeed",
    "_reviewed_candidate_metadata",
    "_reviewed_candidate_row",
    "_reviewed_provider_directory_candidate_seed_rows",
)


_DEFAULT_REVIEWED_CANDIDATE_SOURCE = "healthporta-reviewed-provider-directory-candidate"


@dataclass(frozen=True)
class _ReviewedCandidateSeed:
    row_id: str
    org_name: str
    plan_name: str
    api_base: str
    source_url: str
    resources: tuple[str, ...]
    expected_nonempty_resources: tuple[str, ...]
    seed_source: str = _DEFAULT_REVIEWED_CANDIDATE_SOURCE
    requires_registration: bool = False
    acquisition_enabled: bool = True
    acquisition_blocked_reason: str | None = None
    candidate_status: str | None = None
    last_updated_partition_resources: dict[str, Any] | None = None


def _reviewed_candidate_metadata(candidate: _ReviewedCandidateSeed) -> dict[str, Any]:
    """Build one reviewed seed profile and reject ambiguous enabled states."""
    metadata = {
        "provider_directory_override": "reviewed_candidate_acquisition",
        "provider_directory_confirmed_base": candidate.api_base,
        "provider_directory_confirmed_metadata_url": f"{candidate.api_base}/metadata",
        "provider_directory_confirmed_catalog_url": candidate.source_url,
        "provider_directory_supported_resources": list(candidate.resources),
        "provider_directory_resource_page_count_caps": {resource_type: 100 for resource_type in candidate.resources},
        "provider_directory_expected_nonempty_resources": list(candidate.expected_nonempty_resources),
    }
    if candidate.last_updated_partition_resources is not None:
        metadata[monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY")] = {
            "enabled": True,
            "resources": monolith_override("copy", copy).deepcopy(candidate.last_updated_partition_resources),
        }
    if candidate.acquisition_enabled:
        metadata.update(
            {
                "provider_directory_fully_enumerable_resources": list(candidate.resources),
                "provider_directory_coverage_mode": "full",
                "provider_directory_acquisition_enabled": True,
            }
        )
        if candidate.candidate_status is None:
            if candidate.last_updated_partition_resources != monolith_attr(
                "REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES"
            ) and candidate.row_id not in monolith_attr("REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID"):
                raise RuntimeError("provider_directory_reviewed_candidate_campaign_missing")
            return metadata
        campaign_id = monolith_attr("REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID").get(candidate.row_id)
        if not campaign_id:
            raise RuntimeError("provider_directory_reviewed_candidate_campaign_missing")
        metadata[monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")] = campaign_id
        metadata["provider_directory_candidate_status"] = candidate.candidate_status
        return metadata
    metadata.update(
        {
            "provider_directory_fully_enumerable_resources": [],
            "provider_directory_coverage_mode": "probe_only",
            "provider_directory_acquisition_enabled": False,
            "provider_directory_blocked_reason": monolith_attr("PROVIDER_DIRECTORY_PROBE_ONLY_BLOCKED_REASON"),
            "provider_directory_acquisition_blocked_reason": (
                candidate.acquisition_blocked_reason
                or (
                    "Exact broad census requests return OperationOutcome, so the "
                    "strict ranged-only completeness contract is not implemented."
                )
            ),
        }
    )
    return metadata


def _reviewed_candidate_row(candidate: _ReviewedCandidateSeed) -> dict[str, Any]:
    acquisition_summary = (
        "with historical review evidence"
        if candidate.acquisition_enabled
        else "with acquisition blocked by an incomplete census contract"
    )
    note_prefix = (
        "Acquisition controls are configured for candidate verification only; "
        if candidate.acquisition_enabled
        else "Acquisition remains disabled and fail-closed; "
    )
    return {
        "id": candidate.row_id,
        "org_name": candidate.org_name,
        "plan_name": candidate.plan_name,
        "api_base": candidate.api_base,
        "auth_type": "none",
        "last_validated_status": "valid",
        "requires_registration": candidate.requires_registration,
        "source": candidate.seed_source,
        "source_detail": (f"HealthPorta-reviewed public Provider Directory candidate {acquisition_summary}"),
        "source_url": candidate.source_url,
        "note": (note_prefix + "the source is not runnable in the public manifest or published to Profile."),
        "metadata_json": monolith_override("_reviewed_candidate_metadata", _reviewed_candidate_metadata)(candidate),
    }


def _state_reviewed_seeds(state_resources: tuple[str, ...]) -> list[_ReviewedCandidateSeed]:
    seed_cls = monolith_override("_ReviewedCandidateSeed", _ReviewedCandidateSeed)
    return [
        seed_cls(
            row_id="cms-sma-iowa-reviewed-candidate",
            org_name="State of Iowa",
            plan_name="Iowa Medicaid Provider Directory",
            api_base=monolith_attr("IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE"),
            source_url=monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_URL"),
            seed_source=monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_SOURCE"),
            resources=state_resources,
            expected_nonempty_resources=tuple(sorted(monolith_attr("IOWA_MEDICAID_EXPECTED_NONEMPTY_RESOURCES"))),
        ),
        seed_cls(
            row_id="cms-sma-pennsylvania-reviewed-candidate",
            org_name="State of Pennsylvania",
            plan_name="Pennsylvania Medicaid Provider Directory",
            api_base=monolith_attr("PENNSYLVANIA_MEDICAID_PROVIDER_DIRECTORY_BASE"),
            source_url=monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_URL"),
            seed_source=monolith_attr("CMS_SMA_ENDPOINT_DIRECTORY_SOURCE"),
            resources=state_resources,
            expected_nonempty_resources=tuple(sorted(monolith_attr("STATE_EXPECTED_NONEMPTY_RESOURCES"))),
        ),
    ]


def _county_reviewed_seeds(
    state_resources: tuple[str, ...],
    county_expected_resources: tuple[str, ...],
) -> list[_ReviewedCandidateSeed]:
    seed_cls = monolith_override("_ReviewedCandidateSeed", _ReviewedCandidateSeed)
    return [
        seed_cls(
            row_id="san-bernardino-county-dbh-reviewed-candidate",
            org_name="San Bernardino County Department of Behavioral Health",
            plan_name="San Bernardino County Behavioral Health Provider Directory",
            api_base=monolith_attr("SAN_BERNARDINO_COUNTY_PROVIDER_DIRECTORY_BASE"),
            source_url="https://wp.sbcounty.gov/dbh/developersapis/",
            resources=state_resources,
            expected_nonempty_resources=county_expected_resources,
        ),
        seed_cls(
            row_id="san-mateo-county-bhrs-reviewed-candidate",
            org_name="San Mateo County Behavioral Health and Recovery Services",
            plan_name="San Mateo County Behavioral Health Provider Directory",
            api_base=monolith_attr("SAN_MATEO_COUNTY_PROVIDER_DIRECTORY_BASE"),
            source_url="https://www.smchealth.org/node/6722",
            resources=state_resources,
            expected_nonempty_resources=county_expected_resources,
        ),
        seed_cls(
            row_id="el-dorado-county-behavioral-health-reviewed-candidate",
            org_name="El Dorado County Behavioral Health",
            plan_name="El Dorado County Behavioral Health Provider Directory",
            api_base=monolith_attr("EL_DORADO_COUNTY_PROVIDER_DIRECTORY_BASE"),
            source_url=monolith_attr("EL_DORADO_COUNTY_DEVELOPER_RESOURCES_URL"),
            resources=state_resources,
            expected_nonempty_resources=county_expected_resources,
            requires_registration=True,
            acquisition_enabled=False,
            acquisition_blocked_reason=(
                "The April 2026 county documentation requires organization registration "
                "and approval, and the documented resource endpoint returns HTTP 401 "
                "without that access. Exhaustive acquisition is disabled until approved "
                "credentials are configured."
            ),
        ),
    ]


def _payer_reviewed_seeds(state_resources: tuple[str, ...]) -> list[_ReviewedCandidateSeed]:
    seed_cls = monolith_override("_ReviewedCandidateSeed", _ReviewedCandidateSeed)
    return [
        seed_cls(
            row_id="devoted-health-reviewed-candidate",
            org_name="Devoted Health",
            plan_name="Devoted Health Provider Directory",
            api_base=monolith_attr("DEVOTED_PROVIDER_DIRECTORY_BASE"),
            source_url="https://www.devoted.com/developers/",
            resources=monolith_attr("PUBLIC_DIRECTORY_SEVEN_RESOURCES"),
            expected_nonempty_resources=monolith_attr("PUBLIC_DIRECTORY_SEVEN_RESOURCES"),
            last_updated_partition_resources=monolith_attr("REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES"),
        ),
        seed_cls(
            row_id="simpra-advantage-reviewed-candidate",
            org_name="Simpra Advantage",
            plan_name="Simpra Advantage Provider Directory",
            api_base=monolith_attr("SIMPRA_PROVIDER_DIRECTORY_BASE"),
            source_url="https://simpra.healthlx.com/developers",
            resources=monolith_attr("AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES"),
            expected_nonempty_resources=monolith_attr("AMERIHEALTH_CARITAS_SUPPORTED_RESOURCES"),
        ),
        seed_cls(
            row_id="capital-blue-cross-reviewed-candidate",
            org_name="Capital Blue Cross",
            plan_name="Capital Blue Cross Provider Directory",
            api_base=monolith_attr("CAPITAL_BLUE_CROSS_PROVIDER_DIRECTORY_BASE"),
            source_url=(
                "https://www.capbluecross.com/wps/portal/cap/about/developer/provider-directory-api-access-guide"
            ),
            resources=state_resources,
            expected_nonempty_resources=monolith_attr("PUBLIC_DIRECTORY_SEVEN_RESOURCES"),
            acquisition_enabled=False,
        ),
    ]


def _reviewed_provider_directory_candidate_seed_rows(
    *,
    source_query: str | None = None,
) -> list[dict[str, Any]]:
    """Return reviewed seeds that remain unpublished Provider Directory candidates."""
    state_resources = tuple(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
    county_expected_resources = (
        "PractitionerRole",
        "Practitioner",
        "Organization",
        "Location",
        "HealthcareService",
    )
    row_builder = monolith_override("_reviewed_candidate_row", _reviewed_candidate_row)
    reviewed_seeds = [
        *_state_reviewed_seeds(state_resources),
        *_county_reviewed_seeds(state_resources, county_expected_resources),
        *_payer_reviewed_seeds(state_resources),
    ]
    reviewed_rows = [row_builder(seed) for seed in reviewed_seeds]
    return [
        candidate_record
        for candidate_record in reviewed_rows
        if monolith_override("_is_seed_row_query_match", _is_seed_row_query_match)(candidate_record, source_query)
    ]
