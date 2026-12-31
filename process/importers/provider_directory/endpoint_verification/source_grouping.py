# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint identity metadata, source grouping, reviewed generation guards, and scope helpers."""

from __future__ import annotations

import datetime
import hashlib
import json
from collections.abc import Mapping
from typing import Any

from db.models import ProviderDirectoryAPIEndpoint, ProviderDirectorySource, db
from process import provider_directory_incremental_baseline as incremental_baseline
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.provider_directory_endpoint_admission import (
    ProviderDirectoryEndpointIdentityError,
    _admit_provider_directory_endpoint_components,
)
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_root_policy import POLICY_PENDING_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_PENDING
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
)
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY_V2 as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)
from process.provider_directory_fhir_subset_identity import subset_activation_source_contract_payload

__all__ = (
    "_REVIEWED_PARTITION_GENERATION_METADATA_KEYS",
    "_REVIEWED_SUBSET_GENERATION_METADATA_KEYS",
    "_alohr_graphql_acquisition_contract",
    "_assert_persisted_reviewed_partition_generations",
    "_assert_persisted_reviewed_subset_generations",
    "_attach_provider_directory_endpoint_ids",
    "_compatibility_storage_source",
    "_group_resource_import_sources",
    "_is_reviewed_partition_generation_exact",
    "_is_reviewed_subset_generation_exact",
    "_provider_directory_api_endpoint_row",
    "_provider_directory_endpoint_metadata",
    "_resource_endpoint_signature",
    "_resource_import_group_key",
    "_scoped_partition_source_record",
    "_upsert_provider_directory_source_rows",
    "_validate_provider_directory_endpoint_scope",
)


def _alohr_graphql_acquisition_contract(
    source: dict[str, Any],
) -> dict[str, Any] | None:
    if not monolith_attr("_uses_alohr_graphql_connector")(source):
        return None
    return {
        "transport": "graphql",
        "url": monolith_attr("ALOHR_GRAPHQL_URL"),
        "tenant_header": "tenantId",
        "tenant_id": monolith_attr("ALOHR_TENANT_ID"),
        "streams": [
            {
                "root": monolith_attr("ALOHR_PROVIDER_GRAPHQL_ROOT"),
                "item_root": monolith_attr("ALOHR_PROVIDER_GRAPHQL_ITEM_ROOT"),
                "query_sha256": monolith_override("hashlib", hashlib)
                .sha256(monolith_attr("ALOHR_PROVIDER_QUERY").encode("utf-8"))
                .hexdigest(),
            },
            {
                "root": monolith_attr("ALOHR_ORGANIZATION_GRAPHQL_ROOT"),
                "item_root": monolith_attr("ALOHR_ORGANIZATION_GRAPHQL_ITEM_ROOT"),
                "query_sha256": monolith_override("hashlib", hashlib)
                .sha256(monolith_attr("ALOHR_ORGANIZATION_QUERY").encode("utf-8"))
                .hexdigest(),
            },
        ],
    }


def _resource_endpoint_signature(source: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    """Keep alias grouping bound to each source's effective continuation policy."""
    return monolith_override("source_selection", source_selection).resource_endpoint_signature(
        monolith_module(), source
    )


def _resource_import_group_key(source: dict[str, Any]) -> tuple[str, str, tuple[tuple[str, str], ...]]:
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if not api_base:
        return source.get("source_id") or "", "", ()
    proxy_run = monolith_override("source_proxy", source_proxy).current_run()
    if monolith_override("source_selection", source_selection).is_anonymous_directory_source(monolith_module(), source):
        credential_descriptor_by_field = None
    elif api_base in monolith_override("source_selection", source_selection).API_KEY_HEADERS:
        credential_descriptor_by_field = {
            "header_names": [monolith_override("source_selection", source_selection).API_KEY_HEADERS[api_base]],
            "query_param_names": [],
        }
    elif proxy_run is not None and source.get("source_id") in proxy_run.descriptors:
        credential_descriptor_by_field = proxy_run.descriptors[source["source_id"]]
    else:
        credential_descriptor_by_field = monolith_attr("_credential_request_options_for_source")(
            source, f"{api_base}/metadata"
        )["descriptor"]
    return (
        api_base,
        monolith_override("json", json).dumps(credential_descriptor_by_field or {}, sort_keys=True, default=str),
        monolith_override("_resource_endpoint_signature", _resource_endpoint_signature)(source),
    )


def _provider_directory_endpoint_metadata(
    endpoint_signature_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    connector_contract_json = endpoint_signature_by_field.get("connector_acquisition_contract")
    connector_contract = (
        monolith_override("json", json).loads(connector_contract_json) if connector_contract_json else None
    )
    census_identity_json = endpoint_signature_by_field.get("current_version_census_identity")
    census_identity = monolith_override("json", json).loads(census_identity_json) if census_identity_json else None
    endpoint_metadata_by_field = {
        "identity_version": (
            "resource-import-group-v3"
            if census_identity is not None
            else ("resource-import-group-v2" if connector_contract is not None else "resource-import-group-v1")
        )
    }
    if connector_contract is not None:
        endpoint_metadata_by_field["connector_acquisition_contract"] = connector_contract
    if census_identity is not None:
        endpoint_metadata_by_field["current_version_census_identity"] = census_identity
    return endpoint_metadata_by_field


def _provider_directory_api_endpoint_row(
    source_record: dict[str, Any],
    *,
    observed_at: datetime.datetime | None = None,
) -> dict[str, Any] | None:
    from process.delta_dental_directory_producer import SOURCE_ID, observed_endpoint_row

    if source_record.get("source_id") == SOURCE_ID:
        return observed_endpoint_row(source_record, observed_at or monolith_attr("_now")())
    try:
        api_base, credential_json, endpoint_signature_items = monolith_override(
            "_resource_import_group_key", _resource_import_group_key
        )(source_record)
    except TypeError, UnicodeError, ValueError:
        return None
    if not api_base or not endpoint_signature_items:
        return None
    try:
        admitted_fields = monolith_override(
            "_admit_provider_directory_endpoint_components", _admit_provider_directory_endpoint_components
        )(
            canonical_api_base=api_base,
            credential_descriptor_json=monolith_override("json", json).loads(credential_json or "{}"),
            endpoint_signature_json=dict(endpoint_signature_items),
        )
    except monolith_override(
        "ProviderDirectoryEndpointIdentityError", ProviderDirectoryEndpointIdentityError
    ), TypeError, ValueError:
        return None
    endpoint_signature_by_field = admitted_fields["endpoint_signature_json"]
    now = observed_at or monolith_attr("_now")()
    return {
        "endpoint_id": admitted_fields["endpoint_id"],
        "canonical_api_base": admitted_fields["canonical_api_base"],
        "credential_descriptor_hash": admitted_fields["credential_descriptor_hash"],
        "endpoint_signature_hash": admitted_fields["endpoint_signature_hash"],
        "credential_descriptor_json": admitted_fields["credential_descriptor_json"],
        "endpoint_signature_json": endpoint_signature_by_field,
        "first_seen_at": now,
        "last_seen_at": now,
        "metadata_json": monolith_override(
            "_provider_directory_endpoint_metadata", _provider_directory_endpoint_metadata
        )(endpoint_signature_by_field),
        "created_at": now,
        "updated_at": now,
    }


def _attach_provider_directory_endpoint_ids(
    source_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    endpoint_rows_by_id: dict[str, dict[str, Any]] = {}
    observed_at = monolith_attr("_now")()
    for source_row in source_rows:
        endpoint_row = monolith_override("_provider_directory_api_endpoint_row", _provider_directory_api_endpoint_row)(
            source_row,
            observed_at=observed_at,
        )
        configured_endpoint_id = endpoint_row["endpoint_id"] if endpoint_row is not None else None
        source_row["endpoint_id"] = configured_endpoint_id
        source_metadata = monolith_attr("_json_object")(source_row.get("metadata_json"))
        source_metadata[monolith_attr("PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY")] = configured_endpoint_id
        source_row["metadata_json"] = source_metadata
        if endpoint_row is not None:
            endpoint_rows_by_id[endpoint_row["endpoint_id"]] = endpoint_row
    return list(endpoint_rows_by_id.values())


async def _upsert_provider_directory_source_rows(
    source_rows: list[dict[str, Any]],
    *,
    require_reviewed_subset_generation: bool = False,
) -> int:
    endpoint_rows = monolith_override(
        "_attach_provider_directory_endpoint_ids", _attach_provider_directory_endpoint_ids
    )(source_rows)

    async def upsert_and_require_generation() -> int:
        """Persist one source generation inside the selected boundary."""
        if endpoint_rows:
            await monolith_attr("_upsert_rows")(
                monolith_override("ProviderDirectoryAPIEndpoint", ProviderDirectoryAPIEndpoint), endpoint_rows
            )
        await monolith_attr("_upsert_rows")(
            monolith_override("ProviderDirectorySource", ProviderDirectorySource), source_rows
        )
        await monolith_override("incremental_baseline", incremental_baseline).sync_provider_directory_source_flags(
            monolith_override("db", db), monolith_attr("_schema")(), source_rows
        )
        if require_reviewed_subset_generation:
            await monolith_override(
                "_assert_persisted_reviewed_subset_generations", _assert_persisted_reviewed_subset_generations
            )(source_rows)
        return len(endpoint_rows)

    if not require_reviewed_subset_generation:
        return await upsert_and_require_generation()
    async with monolith_override("db", db).transaction():
        return await upsert_and_require_generation()


_REVIEWED_PARTITION_GENERATION_METADATA_KEYS = tuple(
    dict.fromkeys(
        (
            "provider_directory_candidate_status",
            "provider_directory_verification_campaign_id",
            "provider_directory_supported_resources",
            "provider_directory_fully_enumerable_resources",
            "provider_directory_expected_nonempty_resources",
            "provider_directory_resource_page_count_caps",
            "provider_directory_page_count_caps",
            "provider_directory_resource_page_count_cap",
            "provider_directory_last_updated_partition_acquisition",
            "provider_directory_acquisition_enabled",
            "provider_directory_coverage_mode",
            "provider_directory_configured_endpoint_id",
            REVIEWED_ROOT_POLICY_METADATA_KEY,
            REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
            REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
        )
    )
)


_REVIEWED_SUBSET_GENERATION_METADATA_KEYS = (
    "provider_directory_candidate_status",
    REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
    REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)


def _is_reviewed_subset_generation_exact(
    expected_source: Mapping[str, Any],
    persisted_source: Mapping[str, Any],
) -> bool:
    """Compare one pending reviewed subset generation fail closed."""

    expected_metadata = monolith_attr("_source_metadata")(dict(expected_source))
    persisted_metadata = monolith_attr("_json_object")(persisted_source.get("metadata_json"))
    expected_pending_status = (
        monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_PENDING", PROVIDER_DIRECTORY_ROOT_POLICY_PENDING)
        if monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
        in expected_metadata
        else monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_PENDING")
    )
    if (
        expected_metadata.get("provider_directory_candidate_status") != expected_pending_status
        or any(
            key in expected_metadata
            for key in (
                monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY),
                monolith_override(
                    "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2
                ),
            )
        )
        or any(
            (key in expected_metadata) != (key in persisted_metadata)
            or expected_metadata.get(key) != persisted_metadata.get(key)
            for key in monolith_override(
                "_REVIEWED_SUBSET_GENERATION_METADATA_KEYS", _REVIEWED_SUBSET_GENERATION_METADATA_KEYS
            )
        )
    ):
        return False
    try:
        return monolith_override(
            "subset_activation_source_contract_payload", subset_activation_source_contract_payload
        )(expected_source) == monolith_override(
            "subset_activation_source_contract_payload", subset_activation_source_contract_payload
        )(persisted_source)
    except ValueError:
        return False


async def _assert_persisted_reviewed_subset_generations(
    source_rows: list[dict[str, Any]],
) -> None:
    """Require the bound reviewed generation before any source request."""

    expected_sources = [
        source_record
        for source_record in source_rows
        if (
            contract := monolith_override("current_version_census_contract", current_version_census_contract)(
                source_record
            )
        )
        is not None
        and contract.is_server_issued_subset_v3
    ]
    if len(expected_sources) != 1:
        raise RuntimeError("provider_directory_reviewed_subset_generation_persistence_mismatch")
    expected_source = expected_sources[0]
    persisted_rows = await monolith_override("db", db).all(
        f"""
        SELECT source_id, endpoint_id, canonical_api_base,
               requires_registration, requires_api_key, auth_type,
               metadata_json
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__)}
         WHERE source_id = :source_id
         ORDER BY endpoint_id
         LIMIT 2
        """,
        source_id=expected_source.get("source_id"),
    )
    persisted_sources = [
        dict(
            persisted_source_record._mapping
            if hasattr(persisted_source_record, "_mapping")
            else persisted_source_record
        )
        for persisted_source_record in persisted_rows
    ]
    if len(persisted_sources) != 1 or not monolith_override(
        "_is_reviewed_subset_generation_exact", _is_reviewed_subset_generation_exact
    )(
        expected_source,
        persisted_sources[0],
    ):
        raise RuntimeError("provider_directory_reviewed_subset_generation_persistence_mismatch")


def _is_reviewed_partition_generation_exact(
    expected_source: Mapping[str, Any],
    persisted_source: Mapping[str, Any],
) -> bool:
    """Compare one persisted reviewed partition generation fail closed."""

    expected_metadata = monolith_attr("_source_metadata")(dict(expected_source))
    persisted_metadata = monolith_attr("_json_object")(persisted_source.get("metadata_json"))
    expected_partition_by_field = {
        "enabled": True,
        "resources": monolith_attr("REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES"),
    }
    if expected_metadata.get(
        monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY")
    ) != expected_partition_by_field or any(
        key in expected_metadata
        for key in (
            "provider_directory_candidate_status",
            monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"),
            monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY),
            monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY),
            monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2),
        )
    ):
        return False
    if any(
        (key in expected_metadata) != (key in persisted_metadata)
        or expected_metadata.get(key) != persisted_metadata.get(key)
        for key in monolith_override(
            "_REVIEWED_PARTITION_GENERATION_METADATA_KEYS", _REVIEWED_PARTITION_GENERATION_METADATA_KEYS
        )
    ):
        return False
    return bool(
        persisted_source.get("source_id") == expected_source.get("source_id")
        and persisted_source.get("endpoint_id") == expected_source.get("endpoint_id")
        and monolith_attr("_canonical_base")(persisted_source.get("canonical_api_base"))
        == monolith_attr("_canonical_base")(expected_source.get("canonical_api_base"))
    )


async def _assert_persisted_reviewed_partition_generations(
    source_rows: list[dict[str, Any]],
) -> None:
    """Read back each new reviewed generation before probe or acquisition."""

    expected_sources = [
        source_record
        for source_record in source_rows
        if monolith_attr("_source_metadata")(source_record).get(monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY"))
        == {
            "enabled": True,
            "resources": monolith_attr("REVIEWED_PRACTITIONER_ROLE_PARTITION_RESOURCES"),
        }
    ]
    for expected_source in expected_sources:
        persisted_rows = await monolith_override("db", db).all(
            f"""
            SELECT source_id, endpoint_id, canonical_api_base, metadata_json
              FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__)}
             WHERE source_id = :source_id
             ORDER BY endpoint_id
             LIMIT 2
            """,
            source_id=expected_source.get("source_id"),
        )
        persisted_sources = [
            dict(
                persisted_source_record._mapping
                if hasattr(persisted_source_record, "_mapping")
                else persisted_source_record
            )
            for persisted_source_record in persisted_rows
        ]
        if len(persisted_sources) != 1 or not monolith_override(
            "_is_reviewed_partition_generation_exact", _is_reviewed_partition_generation_exact
        )(
            expected_source,
            persisted_sources[0],
        ):
            raise RuntimeError("provider_directory_reviewed_partition_generation_persistence_mismatch")


def _group_resource_import_sources(
    sources: list[dict[str, Any]],
    *,
    linked_resource_limit: int,
) -> list[list[dict[str, Any]]]:
    groups_by_key: dict[
        tuple[str, str, tuple[tuple[str, str], ...]],
        list[dict[str, Any]],
    ] = {}
    ordered_groups: list[list[dict[str, Any]]] = []
    for source in sources:
        key = monolith_override("_resource_import_group_key", _resource_import_group_key)(source)
        if key not in groups_by_key:
            groups_by_key[key] = []
            ordered_groups.append(groups_by_key[key])
        groups_by_key[key].append(source)
    return [
        sorted(
            source_group,
            key=lambda source_record: monolith_attr("_clean_text")(source_record.get("source_id")) or "",
        )
        for source_group in ordered_groups
    ]


def _validate_provider_directory_endpoint_scope(
    source_records: list[dict[str, Any]],
    requested_scope: str | None,
) -> str | None:
    return monolith_override("source_selection", source_selection).validate_endpoint_scope(
        monolith_module(), source_records, requested_scope
    )


def _compatibility_storage_source(
    source_group: list[dict[str, Any]],
) -> dict[str, Any]:
    source_records = [
        source_record for source_record in source_group if monolith_attr("_clean_text")(source_record.get("source_id"))
    ]
    if not source_records:
        raise ValueError("resource import group has no source identity")
    return min(
        source_records,
        key=lambda source_record: monolith_attr("_clean_text")(source_record.get("source_id")) or "",
    )


def _scoped_partition_source_record(
    source_group: list[dict[str, Any]],
    source_ids: list[str],
) -> dict[str, Any]:
    source_by_name = dict(
        monolith_override("_compatibility_storage_source", _compatibility_storage_source)(source_group)
    )
    source_by_name["_partition_checkpoint_source_ids"] = tuple(source_ids)
    return source_by_name
