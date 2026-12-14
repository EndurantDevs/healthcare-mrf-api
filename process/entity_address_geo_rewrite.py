# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Write a fully reclassified private address stage directly into its durable heap."""

from __future__ import annotations

import re

from api import ptg2_geo_projection as geo_projection
from api.ptg2_geo_policy import (
    provider_address_identity_coherence_sql,
    provider_address_identity_reference_joins_sql,
    provider_address_point_coherence_sql,
    provider_address_point_reference_join_sql,
)
from db.models.entity_address_unified import has_supported_address_storage_columns


def _geo_projection_reference_sql(db_schema: str, *, dependency_bindings=None) -> tuple[str, str, str]:
    """Build the exact legacy identity predicate and point join for projection."""

    identity_joins_sql = provider_address_identity_reference_joins_sql(
        "target",
        schema_name=db_schema,
        geo_zip_alias="projection_geo_zip",
        zip_state_alias="projection_zip_state",
        dependency_bindings=dependency_bindings,
    )
    identity_predicate_sql = provider_address_identity_coherence_sql(
        "target",
        schema_name=db_schema,
        use_projection=False,
        reference_aliases=("projection_geo_zip", "projection_zip_state"),
    )
    point_join_sql = provider_address_point_reference_join_sql(
        "target",
        zcta_alias="projection_zcta",
        schema_name=db_schema,
        dependency_bindings=dependency_bindings,
    )
    point_predicate_sql = provider_address_point_coherence_sql(
        "target",
        use_projection=False,
        zcta_alias="projection_zcta",
    )
    return identity_joins_sql, identity_predicate_sql, f"LEFT {point_join_sql} AND {point_predicate_sql}"


def _geo_projection_filter_sql(*, force: bool) -> str:
    """Select every row for reused stages, otherwise only stale projections."""

    valid_source_ids = ", ".join(str(source_id) for source_id in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
    return (
        "TRUE"
        if force
        else f"""(
                target.geo_assurance_version = {geo_projection.GEO_ASSURANCE_VERSION}
            AND target.geo_evidence_source_id IN ({valid_source_ids})
            AND target.geo_identity_coherent IS NOT NULL
            AND target.geo_point_coherent IS NOT NULL
         ) IS NOT TRUE"""
    )


def projection_targets_cte_sql(db_schema: str, stage_table: str, *, force: bool, dependency_bindings) -> str:
    """Read each selected stage row once with its spatial coherence and stored projection."""

    identity_joins_sql, identity_predicate_sql, point_join_sql = _geo_projection_reference_sql(
        db_schema, dependency_bindings=dependency_bindings
    )
    return f"""projection_targets AS MATERIALIZED (
        SELECT
            target.location_key,
            target.npi,
            target.address_key,
            target.premise_key,
            target.address_source_mask,
            target.geo_evidence_source_id AS stored_evidence_source_id,
            target.geo_identity_coherent AS stored_identity_coherent,
            target.geo_point_coherent AS stored_point_coherent,
            target.geo_assurance_version AS stored_assurance_version,
            COALESCE({identity_predicate_sql}, FALSE) AS geo_identity_coherent,
            (projection_zcta.zcta5ce IS NOT NULL) AS geo_point_coherent
          FROM {db_schema}.{stage_table} AS target
          {identity_joins_sql}
          {point_join_sql}
         WHERE {_geo_projection_filter_sql(force=force)}
    )"""


def is_fresh_stage(stage: str, context: dict | None) -> bool:
    """Only ordinary full builds create an expendable, unlogged main stage."""
    return bool(
        context
        and context.get("refresh_mode") == "full"
        and context.get("stage_prepared")
        and context.get("unlogged_stage")
        and not context.get("stage_reused")
        and stage != "entity_address_unified_old"
        and re.fullmatch(r"entity_address_unified_[a-z0-9]{1,32}", stage)
    )


async def copy_if_complete(database, schema, stage, compact, changes) -> int | None:
    """Require one changed projection per original key before replacing the stage."""
    columns = await database.scalar(
        """
        SELECT array_agg(column_name::text ORDER BY ordinal_position)
          FROM information_schema.columns
         WHERE table_schema = :schema AND table_name = :stage
           AND (SELECT count(*) FROM pg_indexes WHERE schemaname = :schema AND tablename = :stage) = 1
        """,
        schema=schema,
        stage=stage,
    )
    if not has_supported_address_storage_columns(columns or ()):
        return None
    changed = await database.scalar(f"SELECT count(*) FROM pg_temp.{changes}")
    if not changed or changed != await database.scalar(f"SELECT count(*) FROM {schema}.{stage}"):
        return None

    await database.status(
        f"CREATE TABLE {schema}.{compact} (LIKE {schema}.{stage} INCLUDING ALL) "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false)"
    )
    replacement_by_column = {
        "geo_assurance_version": str(geo_projection.GEO_ASSURANCE_VERSION),
        "geo_evidence_source_id": "c.geo_evidence_source_id",
        "geo_identity_coherent": "c.geo_identity_coherent",
        "geo_point_coherent": "c.geo_point_coherent",
    }
    select_sql = ", ".join(replacement_by_column.get(name, f's."{name}"') for name in columns)
    inserted = await database.status(
        f"INSERT INTO {schema}.{compact} SELECT {select_sql} "
        f"FROM {schema}.{stage} s JOIN pg_temp.{changes} c USING (location_key)"
    )
    # The cloned primary key rejects duplicates. Equal counts exclude missing or foreign keys.
    if inserted != changed:
        raise RuntimeError("Geo assurance copy did not cover the full stage")
    return inserted


async def replace_stage(database, schema, stage, compact):
    """Switch only the private candidate, inside the projection and receipt transaction."""
    await database.status(f"LOCK TABLE {schema}.{stage} IN ACCESS EXCLUSIVE MODE NOWAIT")
    await database.status(f"DROP TABLE {schema}.{stage} RESTRICT")
    await database.status(f"ALTER TABLE {schema}.{compact} RENAME TO {stage}")
