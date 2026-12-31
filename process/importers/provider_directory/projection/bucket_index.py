# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile bucket index inspection and validation helpers."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process.importers.provider_directory.compat import monolith_attr, monolith_logger, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale as ProviderDirectoryArtifactBuildStale,
)

__all__ = (
    "_assert_provider_directory_profile_bucket_index",
    "_profile_bucket_index_metrics",
    "_profile_bucket_index_row",
    "_validate_profile_bucket_index_shape",
)


async def _profile_bucket_index_row(
    schema: str,
    scope_table: str,
    index_name: str,
    relation_name: str,
    *,
    database=None,
) -> Mapping[str, Any]:
    """Load one exact artifact-scope bucket-index identity."""
    database = monolith_override("db", db) if database is None else database
    index_row = await database.first(
        monolith_attr("_PROFILE_BUCKET_INDEX_IDENTITY_SQL"),
        schema_name=schema,
        table_name=scope_table,
        index_name=index_name,
    )
    if index_row is None:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_bucket_index_missing:" + relation_name
        )
    return monolith_attr("_pagination_checkpoint_row_mapping")(index_row)


def _validate_profile_bucket_index_shape(
    index_map: Mapping[str, Any],
    relation_name: str,
) -> None:
    """Require the exact two-key nonunique btree contract."""
    expected_expression = (
        "mod(hashtextextended(resource_id::text, 0::bigint) & "
        "'9223372036854775807'::bigint, "
        f"{monolith_override('profile_artifact', profile_artifact).PROFILE_AFFILIATION_ROLE_BUCKETS}::bigint)"
    )
    expected_shape_by_name = {
        "table_kind": "r",
        "table_persistence": "u",
        "index_am": "btree",
        "indnatts": 2,
        "indnkeyatts": 2,
        "indisunique": False,
        "indnullsnotdistinct": False,
        "indisprimary": False,
        "indisexclusion": False,
        "indimmediate": True,
        "indisclustered": False,
        "indisvalid": True,
        "indcheckxmin": False,
        "indisready": True,
        "indislive": True,
        "indisreplident": False,
        "first_key": "source_id",
        "second_key": expected_expression,
        "index_predicate": "",
    }
    observed_shape_by_name = {field_name: index_map.get(field_name) for field_name in expected_shape_by_name}
    if observed_shape_by_name != expected_shape_by_name:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_bucket_index_changed:" + relation_name
        )


async def _profile_bucket_index_metrics(
    index_map: Mapping[str, Any],
    relation_name: str,
    scope_table: str,
    index_name: str,
    started_at: float,
    temp_bytes_before: int | None,
) -> dict[str, Any]:
    """Return and log bounded bucket-index build measurements."""
    temp_bytes_after = await monolith_attr("_provider_directory_profile_temp_bytes")()
    temp_bytes_delta = (
        max(temp_bytes_after - temp_bytes_before, 0)
        if temp_bytes_before is not None and temp_bytes_after is not None
        else None
    )
    metrics_by_name = {
        "relation_name": relation_name,
        "scope_table": scope_table,
        "index_name": index_name,
        "index_bytes": int(index_map.get("index_bytes") or 0),
        "temp_bytes_delta": temp_bytes_delta,
        "elapsed_seconds": monolith_override("time", time).monotonic() - started_at,
    }
    monolith_logger().info(
        "Prepared Provider Directory Profile bucket index "
        "relation=%s scope_table=%s index=%s index_bytes=%d "
        "temp_bytes_delta=%s elapsed_seconds=%.3f",
        relation_name,
        scope_table,
        index_name,
        metrics_by_name["index_bytes"],
        temp_bytes_delta if temp_bytes_delta is not None else "unavailable",
        metrics_by_name["elapsed_seconds"],
    )
    return metrics_by_name


async def _assert_provider_directory_profile_bucket_index(
    schema: str,
    relation_name: str,
    *,
    lock_relation: bool,
) -> dict[str, Any] | None:
    """Refuse a missing/replaced bucket index without a repair DDL path."""
    scope_table = monolith_attr("_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES").get().get(relation_name)
    if scope_table is None:
        return None
    expected_scope_prefix = monolith_attr("_provider_directory_artifact_scope_table_prefix")(relation_name) + "_"
    if not scope_table.startswith(expected_scope_prefix):
        raise RuntimeError("provider_directory_profile_bucket_scope_relation_invalid")
    index_name, _index_sql = monolith_attr("_provider_directory_profile_bucket_index_sql")(schema, scope_table)
    started_at = monolith_override("time", time).monotonic()
    temp_bytes_before = await monolith_attr("_provider_directory_profile_temp_bytes")()
    if lock_relation:
        await monolith_override("db", db).status(
            f"LOCK TABLE {monolith_attr('_unscoped_qt')(schema, scope_table)} IN ACCESS SHARE MODE;"
        )
    index_map = await monolith_override("_profile_bucket_index_row", _profile_bucket_index_row)(
        schema,
        scope_table,
        index_name,
        relation_name,
    )
    monolith_override("_validate_profile_bucket_index_shape", _validate_profile_bucket_index_shape)(
        index_map, relation_name
    )
    return await monolith_override("_profile_bucket_index_metrics", _profile_bucket_index_metrics)(
        index_map,
        relation_name,
        scope_table,
        index_name,
        started_at,
        temp_bytes_before,
    )
