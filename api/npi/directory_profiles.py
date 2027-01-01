# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider directory profile artifact loading and retained observations helpers."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy.sql import text

from api.npi import npi_endpoint

PROVIDER_DIRECTORY_PROFILE_SERVING_QUERY_TEMPLATE = """
    WITH serving_generation AS MATERIALIZED (
        SELECT singleton_key, generation_id, published_at, profile_as_of,
               status, operation, control_generation,
               {serving_targets_select}
          FROM {serving_generation_ref}
         WHERE singleton_key = 'global'
    )
    SELECT profile.npi, profile.profile_json,
           profile.generation_id AS materialization_generation_id,
           profile.published_at AS materialized_at,
           CAST(:profile_table_ref AS text) AS materialization_profile_relation,
           serving_generation.singleton_key AS serving_generation_key,
           serving_generation.control_generation AS serving_control_generation,
           serving_generation.targets_json AS serving_targets,
           COALESCE(
               serving_generation.generation_id,
               profile.generation_id
           ) AS generation_id,
           COALESCE(
               serving_generation.published_at,
               profile.published_at
           ) AS published_at,
           serving_generation.profile_as_of AS profile_as_of
           {evidence_select}
      FROM {profile_table_ref} AS profile
      LEFT JOIN serving_generation
        ON serving_generation.status = 'published'
       AND serving_generation.operation = 'publish'
       AND serving_generation.control_generation > 0
       AND serving_generation.generation_id IS NOT NULL
       AND serving_generation.published_at IS NOT NULL
       AND serving_generation.profile_as_of IS NOT NULL
       AND serving_generation.targets_json::jsonb = {canonical_targets_sql}
     WHERE profile.npi = ANY(CAST(:npis AS bigint[]))
       AND (
           NOT EXISTS (SELECT 1 FROM serving_generation)
           OR serving_generation.singleton_key = 'global'
       );
"""


def _serialize_utc_rfc3339_datetime(
    published_at: datetime | str | None,
) -> str | None:
    """Serialize UTC publication timestamps as OpenAPI date-time values."""
    if published_at is None:
        return None
    if isinstance(published_at, str):
        timestamp_text = published_at.strip()
        if timestamp_text.endswith(("Z", "z")):
            timestamp_text = f"{timestamp_text[:-1]}+00:00"
        parsed_timestamp = datetime.fromisoformat(timestamp_text)
    elif isinstance(published_at, datetime):
        parsed_timestamp = published_at
    else:
        raise TypeError("published_at must be a datetime, ISO datetime string, or None")
    if parsed_timestamp.tzinfo is None:
        parsed_timestamp = parsed_timestamp.replace(tzinfo=UTC)
    else:
        parsed_timestamp = parsed_timestamp.astimezone(UTC)
    return parsed_timestamp.isoformat().replace("+00:00", "Z")


def _serialize_provider_directory_profile_as_of(
    profile_as_of: date | str | None,
) -> str | None:
    """Return one exact calendar date or fail closed on invalid metadata."""
    if profile_as_of is None:
        return None
    if isinstance(profile_as_of, datetime):
        raise TypeError("profile_as_of must be a date without a time")
    if isinstance(profile_as_of, date):
        return profile_as_of.isoformat()
    if not isinstance(profile_as_of, str):
        raise TypeError("profile_as_of must be an ISO date string, date, or None")
    try:
        return date.fromisoformat(profile_as_of.strip()).isoformat()
    except ValueError as exc:
        raise ValueError("profile_as_of must be an ISO calendar date") from exc


async def _is_provider_directory_profile_table_available(
    table_ref: str,
    *,
    session: Any = None,
) -> bool:
    ep = npi_endpoint()
    if (is_available := ep.snapshot_relation_available(table_ref)) is not None:
        return is_available
    if table_ref in ep._PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN:
        return True
    relation_query_result = await ep._execute_stmt(
        text("SELECT to_regclass(:table_ref);"),
        session=session,
        params={"table_ref": table_ref},
    )
    if relation_query_result.scalar() is None:
        return False
    ep._PROVIDER_DIRECTORY_PROFILE_TABLES_SEEN.add(table_ref)
    return True


def _provider_directory_profile_payload(
    mapping: Mapping[str, Any],
    *,
    include_evidence: bool,
) -> dict[str, Any] | None:
    """Build one public profile artifact payload from an indexed query row."""
    ep = npi_endpoint()
    profile = ep._provider_directory_profile_json(mapping.get("profile_json"))
    if profile is None:
        return None
    published_at = ep._serialize_utc_rfc3339_datetime(mapping.get("published_at"))
    profile_as_of = ep._serialize_provider_directory_profile_as_of(mapping.get("profile_as_of"))
    profile["generation_id"] = mapping.get("generation_id")
    profile["published_at"] = published_at
    profile["profile_as_of"] = profile_as_of
    profile_payload_by_kind: dict[str, Any] = {"profile": profile}
    if include_evidence:
        evidence = ep._provider_directory_profile_json(mapping.get("evidence_json"))
        if evidence is not None:
            evidence["generation_id"] = mapping.get("generation_id")
            evidence["published_at"] = published_at
            evidence["profile_as_of"] = profile_as_of
            profile_payload_by_kind["evidence"] = evidence
    return profile_payload_by_kind


def _provider_directory_profile_serving_identity(
    mapping: Mapping[str, Any],
) -> str:
    """Bind response caching to fallback or validated singleton publication."""
    ep = npi_endpoint()
    generation_id = str(mapping.get("generation_id") or "none")
    published_at = ep._serialize_utc_rfc3339_datetime(mapping.get("published_at")) or "none"
    profile_as_of = ep._serialize_provider_directory_profile_as_of(mapping.get("profile_as_of")) or "none"
    if mapping.get("serving_generation_key") == "global":
        return (
            f"singleton:{generation_id}:{published_at}:{profile_as_of}:"
            f"{mapping.get('serving_control_generation')}:"
            f"{json.dumps(mapping.get('serving_targets'), sort_keys=True, separators=(',', ':'))}"
        )
    return f"fallback:{generation_id}:{published_at}:{profile_as_of}:{mapping.get('materialization_profile_relation')}"


def _provider_directory_profiles_by_npi(
    profile_query_result: Any,
    *,
    include_evidence: bool,
) -> dict[int, dict[str, Any]]:
    """Convert one serving-generation query result into public profile payloads."""
    ep = npi_endpoint()
    profiles_by_npi: dict[int, dict[str, Any]] = {}
    for profile_query_row in profile_query_result.all():
        mapping = getattr(profile_query_row, "_mapping", profile_query_row)
        profile_payload_by_kind = ep._provider_directory_profile_payload(
            mapping,
            include_evidence=include_evidence,
        )
        if profile_payload_by_kind is not None:
            profile_payload_by_kind["_serving_identity"] = ep._provider_directory_profile_serving_identity(mapping)
            profiles_by_npi[int(mapping["npi"])] = profile_payload_by_kind
    return profiles_by_npi


async def _fetch_provider_directory_profile_map(
    npis: Sequence[Any],
    *,
    include_evidence: bool = False,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Fetch indexed profile artifacts for valid NPIs, with optional evidence."""
    ep = npi_endpoint()
    normalized_npis = sorted({int(npi) for npi in npis if ep.profile_artifact.is_valid_npi(npi)})
    if not normalized_npis:
        return {}
    table_ref = ep._schema_cache_key(ep.profile_artifact.PROFILE_TABLE)
    evidence_table_ref = ep._schema_cache_key(ep.profile_artifact.PROFILE_EVIDENCE_TABLE)
    serving_generation_ref = ep._schema_cache_key(ep.PROVIDER_DIRECTORY_PROFILE_SERVING_GENERATION_TABLE)
    if not await ep._is_provider_directory_profile_table_available(
        table_ref,
        session=session,
    ):
        return {}
    if not await ep._is_provider_directory_profile_table_available(
        serving_generation_ref,
        session=session,
    ):
        return {}
    evidence_select = ", profile.evidence_json" if include_evidence else ""
    serving_targets_select = await ep.profile_serving_targets_sql(
        ep._execute_stmt,
        serving_generation_ref,
        session=session,
    )
    profile_query = ep.PROVIDER_DIRECTORY_PROFILE_SERVING_QUERY_TEMPLATE.format(
        serving_generation_ref=serving_generation_ref,
        profile_table_ref=table_ref,
        evidence_select=evidence_select,
        serving_targets_select=serving_targets_select,
        canonical_targets_sql=ep.PROFILE_CANONICAL_TARGETS_SQL,
    )
    profile_query_result = await ep._execute_stmt(
        text(profile_query),
        session=session,
        params={
            "npis": normalized_npis,
            "profile_table_ref": table_ref,
            "evidence_table_ref": evidence_table_ref,
        },
    )
    return ep._provider_directory_profiles_by_npi(
        profile_query_result,
        include_evidence=include_evidence,
    )


def _provider_directory_observations_sql(schema: str) -> str:
    """Select the newest bounded, non-certified retained row per resource."""
    ep = npi_endpoint()
    statuses = ", ".join(f"'{status}'" for status in ep._PROVIDER_DIRECTORY_OBSERVED_DATASET_STATUSES)
    resource_types = ", ".join(f"'{resource_type}'" for resource_type in ep._PROVIDER_DIRECTORY_OBSERVED_RESOURCE_TYPES)
    return f"""
        WITH observed_datasets AS MATERIALIZED (
            SELECT source.source_id,
                   COALESCE(source.canonical_api_base, source.api_base) AS api_base,
                   dataset.dataset_id,
                   dataset.acquisition_root_run_id,
                   dataset.status AS dataset_status,
                   dataset.created_at AS dataset_created_at
              FROM {schema}.provider_directory_source AS source
              JOIN {schema}.provider_directory_endpoint_dataset AS dataset
                ON dataset.endpoint_id = source.endpoint_id
             WHERE dataset.is_current IS FALSE
               AND dataset.superseded_at IS NULL
               AND dataset.status IN ({statuses})
        ), matching_observations AS MATERIALIZED (
            SELECT observed.source_id, observed.api_base, observed.dataset_id,
                   observed.acquisition_root_run_id, observed.dataset_status,
                   observed.dataset_created_at, resource.resource_type,
                   resource.resource_id, resource.payload_json::jsonb AS payload_json,
                   ROW_NUMBER() OVER (
                       PARTITION BY observed.source_id,
                                    resource.resource_type,
                                    resource.resource_id
                       ORDER BY observed.dataset_created_at DESC NULLS LAST,
                                observed.dataset_id DESC
                   ) AS recency_rank
              FROM observed_datasets AS observed
              JOIN {schema}.provider_directory_dataset_resource AS resource
                ON resource.dataset_id = observed.dataset_id
             WHERE resource.resource_type IN ({resource_types})
               AND resource.payload_json::jsonb ->> 'npi' = :npi
        )
        SELECT source_id, api_base, dataset_id, acquisition_root_run_id,
               dataset_status, dataset_created_at, resource_type, resource_id,
               payload_json
          FROM matching_observations
         WHERE recency_rank = 1
         ORDER BY dataset_created_at DESC NULLS LAST,
                  source_id, resource_type, resource_id
         LIMIT {ep._PROVIDER_DIRECTORY_OBSERVED_RESOURCE_LIMIT};
    """


async def _fetch_provider_directory_observations(
    npi: int,
    *,
    session: Any = None,
) -> list[dict[str, Any]]:
    """Return retained candidate rows without treating them as published facts."""
    ep = npi_endpoint()
    query_result = await ep._execute_stmt(
        text(ep._provider_directory_observations_sql(ep._runtime_db_schema())),
        session=session,
        params={"npi": str(npi)},
    )
    observations: list[dict[str, Any]] = []
    for observation_row in query_result.all():
        mapping = getattr(observation_row, "_mapping", observation_row)
        observation_payload = ep._provider_directory_profile_json(mapping.get("payload_json"))
        if observation_payload is None:
            continue
        observations.append(
            {
                "source_id": mapping.get("source_id"),
                "api_base": mapping.get("api_base"),
                "dataset_id": mapping.get("dataset_id"),
                "acquisition_root_run_id": mapping.get("acquisition_root_run_id"),
                "dataset_status": mapping.get("dataset_status"),
                "dataset_created_at": mapping.get("dataset_created_at"),
                "resource_type": mapping.get("resource_type"),
                "resource_id": mapping.get("resource_id"),
                "resource": observation_payload,
            }
        )
    return observations
