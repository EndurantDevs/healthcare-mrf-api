# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Closed policy identity for reviewed Provider Directory acquisitions."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping

from sqlalchemy import and_, literal, or_
from sqlalchemy.dialects.postgresql import JSONB

REVIEWED_ROOT_POLICY_METADATA_KEY = "provider_directory_reviewed_root_policy_v1"
REVIEWED_ROOT_POLICY_VERSION = "provider-directory-reviewed-root-policy-v1"
LEGACY_REQUIRED_ROOT_COUNT = 2
ALLOWED_REQUIRED_ROOT_COUNTS = frozenset({1, 2})

LEGACY_PENDING_STATUS = "pending_two_matching_reviewed_subset_acquisitions"
LEGACY_VERIFIED_STATUS = "verified_two_matching_reviewed_subset_acquisitions"
POLICY_PENDING_STATUS = "pending_reviewed_subset_acquisition"
POLICY_VERIFIED_STATUS = "verified_reviewed_subset_acquisition"

LEGACY_REVIEWED_STATUSES = frozenset({LEGACY_PENDING_STATUS, LEGACY_VERIFIED_STATUS})
POLICY_REVIEWED_STATUSES = frozenset({POLICY_PENDING_STATUS, POLICY_VERIFIED_STATUS})
REVIEWED_STATUSES = LEGACY_REVIEWED_STATUSES | POLICY_REVIEWED_STATUSES
PENDING_REVIEWED_STATUSES = frozenset({LEGACY_PENDING_STATUS, POLICY_PENDING_STATUS})
VERIFIED_REVIEWED_STATUSES = frozenset({LEGACY_VERIFIED_STATUS, POLICY_VERIFIED_STATUS})


@dataclass(frozen=True, slots=True)
class ReviewedRootPolicy:
    """Bind one fresh reviewed campaign to an exact root requirement."""

    required_root_count: int
    policy_version: str = REVIEWED_ROOT_POLICY_VERSION

    def __post_init__(self) -> None:
        if (
            self.policy_version != REVIEWED_ROOT_POLICY_VERSION
            or type(self.required_root_count) is not int
            or self.required_root_count not in ALLOWED_REQUIRED_ROOT_COUNTS
        ):
            raise ValueError("provider_directory_reviewed_root_policy_invalid")

    @property
    def is_twin_root_required(self) -> bool:
        """Return whether independent repeated acquisition is required."""

        return self.required_root_count == 2

    def document(self) -> dict[str, Any]:
        """Return the exact JSON object persisted into evidence."""

        return {
            "policy_version": self.policy_version,
            "required_root_count": self.required_root_count,
        }


def reviewed_root_policy_document(required_root_count: int) -> dict[str, Any]:
    """Build a validated closed policy document."""

    return ReviewedRootPolicy(required_root_count).document()


def reviewed_root_policy_from_document(raw_policy: object) -> ReviewedRootPolicy:
    """Parse one closed policy document supplied by a trusted caller."""

    if type(raw_policy) is not dict or set(raw_policy) != {"policy_version", "required_root_count"}:
        raise ValueError("provider_directory_reviewed_root_policy_invalid")
    return ReviewedRootPolicy(
        policy_version=raw_policy.get("policy_version"),
        required_root_count=raw_policy.get("required_root_count"),
    )


def reviewed_root_policy_from_metadata(
    metadata: Mapping[str, Any],
) -> ReviewedRootPolicy | None:
    """Parse an explicit policy without interpreting source status."""

    if REVIEWED_ROOT_POLICY_METADATA_KEY not in metadata:
        return None
    return reviewed_root_policy_from_document(metadata.get(REVIEWED_ROOT_POLICY_METADATA_KEY))


def reviewed_root_policy_for_status(
    metadata: Mapping[str, Any],
    status: str | None,
) -> ReviewedRootPolicy | None:
    """Resolve legacy or policy-bearing reviewed status fail closed."""

    explicit_policy = reviewed_root_policy_from_metadata(metadata)
    if status is None:
        if explicit_policy is not None:
            raise ValueError("provider_directory_reviewed_root_policy_status_required")
        return None
    if status in LEGACY_REVIEWED_STATUSES:
        if explicit_policy is not None:
            raise ValueError("provider_directory_reviewed_root_policy_status_mismatch")
        return ReviewedRootPolicy(LEGACY_REQUIRED_ROOT_COUNT)
    if status in POLICY_REVIEWED_STATUSES:
        if explicit_policy is None:
            raise ValueError("provider_directory_reviewed_root_policy_required")
        return explicit_policy
    raise ValueError("provider_directory_reviewed_root_policy_status_invalid")


def _protected_review_keys(directory: Any) -> tuple[str, ...]:
    return (
        REVIEWED_ROOT_POLICY_METADATA_KEY,
        directory.REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
        directory.REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
    )


def _expected_partition_json(directory: Any) -> str:
    return json.dumps(
        {
            "enabled": True,
            "resources": directory.REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES,
        },
        sort_keys=True,
    )


def _campaign_match_expression(
    directory: Any,
    target_metadata: Any,
    incoming_metadata: Any,
) -> Any:
    campaign_key = directory.PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY
    partition_key = directory.LAST_UPDATED_PARTITION_METADATA_KEY
    expected_partition = literal(_expected_partition_json(directory)).cast(JSONB)
    retired_campaigns = tuple(
        literal(campaign_id) for campaign_id in directory.REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID.values()
    )
    return or_(
        and_(
            target_metadata.op("->>")(literal(campaign_key))
            == literal(directory.LEGACY_REVIEWED_PARTITION_CAMPAIGN_ID),
            *(
                metadata.op("->")(literal(partition_key)) == expected_partition
                for metadata in (target_metadata, incoming_metadata)
            ),
        ),
        and_(
            target_metadata.op("->>")(literal(campaign_key)).in_(retired_campaigns),
            *(
                metadata.op("?")(literal(partition_key)) == literal(False)
                for metadata in (target_metadata, incoming_metadata)
            ),
        ),
    )


def ordinary_reviewed_generation_reset_expression(
    directory: Any,
    target_metadata: Any,
    incoming_metadata: Any,
) -> Any:
    """Build SQLAlchemy predicate retiring legacy reviewed twin-root profiles."""
    status_key = "provider_directory_candidate_status"
    campaign_key = directory.PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY
    protected_keys = _protected_review_keys(directory)
    return and_(
        target_metadata.op("->>")(literal(status_key)) == literal(directory.PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED),
        _campaign_match_expression(directory, target_metadata, incoming_metadata),
        *(
            metadata.op("->>")(literal("provider_directory_override")) == literal("reviewed_candidate_acquisition")
            for metadata in (target_metadata, incoming_metadata)
        ),
        *(
            metadata.op("->>")(literal("provider_directory_acquisition_enabled")) == literal("true")
            for metadata in (target_metadata, incoming_metadata)
        ),
        *(
            metadata.op("?")(literal(key)) == literal(False)
            for metadata, keys in (
                (target_metadata, protected_keys),
                (incoming_metadata, (status_key, campaign_key, *protected_keys)),
            )
            for key in keys
        ),
    )


def _campaign_match_sql(
    directory: Any,
    target_metadata: str,
    incoming_metadata: str,
) -> str:
    campaign_key = directory.PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY
    partition_key = directory.LAST_UPDATED_PARTITION_METADATA_KEY
    expected_partition = directory._sql_string_literal(_expected_partition_json(directory))
    retired_campaigns = ", ".join(
        directory._sql_string_literal(campaign_id)
        for campaign_id in directory.REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID.values()
    )
    partition_match = " AND ".join(
        (
            f"{target_metadata} ->> '{campaign_key}' = '{directory.LEGACY_REVIEWED_PARTITION_CAMPAIGN_ID}'",
            *(
                f"{metadata} -> '{partition_key}' = {expected_partition}::jsonb"
                for metadata in (target_metadata, incoming_metadata)
            ),
        )
    )
    reviewed_full_match = " AND ".join(
        (
            f"{target_metadata} ->> '{campaign_key}' IN ({retired_campaigns})",
            *(f"NOT ({metadata} ? '{partition_key}')" for metadata in (target_metadata, incoming_metadata)),
        )
    )
    return f"(({partition_match}) OR ({reviewed_full_match}))"


def ordinary_reviewed_generation_reset_sql(
    directory: Any,
    target_metadata: str,
    incoming_metadata: str,
) -> str:
    """Build COPY-upsert SQL predicate retiring legacy reviewed twin-root profiles."""
    campaign_key = directory.PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY
    protected_keys = _protected_review_keys(directory)
    protected_absence = " AND ".join(
        f"NOT ({metadata} ? '{key}')"
        for metadata, keys in (
            (target_metadata, protected_keys),
            (incoming_metadata, ("provider_directory_candidate_status", campaign_key, *protected_keys)),
        )
        for key in keys
    )
    return " AND ".join(
        (
            f"{target_metadata} ->> 'provider_directory_candidate_status' = "
            f"'{directory.PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED}'",
            _campaign_match_sql(directory, target_metadata, incoming_metadata),
            *(
                f"{metadata} ->> 'provider_directory_override' = 'reviewed_candidate_acquisition'"
                for metadata in (target_metadata, incoming_metadata)
            ),
            *(
                f"{metadata} ->> 'provider_directory_acquisition_enabled' = 'true'"
                for metadata in (target_metadata, incoming_metadata)
            ),
            protected_absence,
        )
    )
