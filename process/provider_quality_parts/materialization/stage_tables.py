# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Staging table preparation, temporary helper tables, and v5.0 enrichment steps."""

from __future__ import annotations

from typing import Any

from sqlalchemy import TEXT, BigInteger, Column, Float, Integer, String

from db.models import Base, PricingProviderPrescription
from db.models.provider_profile import CMSDoctorGroupSite
from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)


def _should_fail_on_source_error(test_mode: bool) -> bool:
    """Return whether source resolution or download errors should abort the run."""
    pq = provider_quality_facade()
    if test_mode and pq.PROVIDER_QUALITY_ALLOW_DEGRADED_TEST_ONLY:
        return False
    return bool(pq.PROVIDER_QUALITY_FAIL_ON_SOURCE_ERROR)


async def _mark_provider_quality_finalize_failed(run_id: str, exc: BaseException) -> None:
    """Record a terminal finalization failure on the control run when run_id is present."""
    if not run_id:
        return
    pq = provider_quality_facade()
    await pq.mark_control_run(
        run_id,
        status="failed",
        phase_detail="provider-quality finalization failed",
        progress_message="failed",
        error={
            "code": "provider_quality_finalize_failed",
            "message": str(exc),
        },
        progress={
            "unit": "run",
            "total": 1,
            "done": 1,
            "pct": 100,
            "message": "failed",
            "phase": "provider-quality finalization failed",
        },
    )


async def _ensure_materialize_indexes(classes: dict[str, Any], schema: str, *model_names: str) -> None:
    """Ensure indexes exist and refresh planner statistics for named staged models."""
    pq = provider_quality_facade()
    for model_name in model_names:
        model = classes.get(model_name)
        if model is None:
            continue
        await pq._ensure_indexes(model, schema)
        await pq.db.status(f"ANALYZE {schema}.{model.__tablename__};")


def _provider_quality_rx_agg_table(classes: dict[str, Any]) -> str:
    """Return the run-scoped prescription aggregate helper table name."""
    qpp_model = classes.get("PricingQppProvider")
    qpp_table = str(getattr(qpp_model, "__tablename__", "") or "")
    if qpp_table.startswith("pricing_qpp_provider_"):
        return qpp_table.replace("pricing_qpp_provider_", "pricing_provider_quality_rx_agg_", 1)
    return "pricing_provider_quality_rx_agg"


def _provider_quality_qpp_raw_table(classes: dict[str, Any]) -> str:
    """Return the run-scoped append-only raw QPP staging table name."""
    qpp_model = classes.get("PricingQppProvider")
    qpp_table = str(getattr(qpp_model, "__tablename__", "") or "")
    if qpp_table.startswith("pricing_qpp_provider_"):
        return qpp_table.replace("pricing_qpp_provider_", "pricing_qpp_provider_raw_", 1)
    return "pricing_qpp_provider_raw"


def _provider_quality_zip_ring_table(classes: dict[str, Any]) -> str:
    """Return the run-scoped ZIP ring helper table name when peer target is staged."""
    pq = provider_quality_facade()
    peer_model = classes.get("PricingProviderQualityPeerTarget")
    peer_table = str(getattr(peer_model, "__tablename__", "") or "")
    if peer_table.startswith("pricing_provider_quality_peer_target_"):
        return str(pq._zip_ring_table_name(peer_table))
    return ""


def _qpp_raw_stage_model(table_name: str, schema: str) -> type:
    """Return a lightweight ORM table class for append-only raw QPP chunk staging."""
    class_name = f"PricingQppRawStage_{abs(hash((schema, table_name))) % 1000000}"
    column_by_name = {
        "__tablename__": table_name,
        "__table_args__": {"schema": schema, "extend_existing": True},
        "npi": Column(BigInteger, primary_key=True),
        "year": Column(Integer, primary_key=True),
        "chunk_id": Column(String(128)),
        "org_pac_id": Column(String(32)),
        "source_track": Column(String(32)),
        "quality_score": Column(Float),
        "cost_score": Column(Float),
        "final_score": Column(Float),
        "source": Column(String(128)),
        "raw_json_text": Column(TEXT),
    }
    return type(class_name, (Base,), column_by_name)


async def _ensure_qpp_raw_table(classes: dict[str, Any], schema: str) -> str:
    """Create the append-only raw QPP staging table and its chunk_id index if absent."""
    pq = provider_quality_facade()
    raw_table = pq._provider_quality_qpp_raw_table(classes)
    await pq.db.status(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.{raw_table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            chunk_id VARCHAR(128),
            org_pac_id VARCHAR(32),
            source_track VARCHAR(32),
            quality_score DOUBLE PRECISION,
            cost_score DOUBLE PRECISION,
            final_score DOUBLE PRECISION,
            source VARCHAR(128),
            raw_json_text TEXT
        );
        """
    )
    chunk_index_name = pq._index_name_for_table(raw_table, f"{raw_table}_chunk_id_idx")
    await pq.db.status(f"CREATE INDEX IF NOT EXISTS {chunk_index_name} ON {schema}.{raw_table} (chunk_id);")
    return str(raw_table)


async def _deduplicate_qpp_stage_if_present(classes: dict[str, Any], schema: str) -> None:
    """Deterministically collapse raw QPP staging rows into canonical (npi, year)."""
    pq = provider_quality_facade()
    qpp_model = classes.get("PricingQppProvider")
    if qpp_model is None:
        return
    raw_table = pq._provider_quality_qpp_raw_table(classes)
    if not await pq._is_table_available(schema, raw_table):
        return
    raw_count = pq._safe_int(await pq.db.scalar(f"SELECT COUNT(*) FROM {schema}.{raw_table};"), 0)
    if raw_count <= 0:
        return
    qpp_table_name = str(getattr(qpp_model, "__tablename__"))
    qpp_cols = await pq._table_columns(schema, qpp_table_name)
    include_org_cols = {"org_pac_id", "org_member_count"}.issubset(qpp_cols)
    has_dac_group_site = (
        await pq._is_table_available(schema, CMSDoctorGroupSite.__tablename__) if include_org_cols else False
    )
    dedup_statements = pq._cohort_sql_deduplicate_qpp(
        schema,
        raw_table,
        qpp_table_name,
        include_org_cols=include_org_cols,
        dac_group_site_exists=has_dac_group_site,
    )
    await pq._execute_shard_sql(dedup_statements)
    await pq.db.status(f"ANALYZE {schema}.{qpp_model.__tablename__};")


async def _cleanup_temp_tables(classes: dict[str, Any], schema: str) -> None:
    """Drop run-scoped temporary helper tables so zero orphan tables remain."""
    pq = provider_quality_facade()
    logger = facade_logger()
    for helper_table in (
        pq._provider_quality_rx_agg_table(classes),
        pq._provider_quality_qpp_raw_table(classes),
        pq._provider_quality_zip_ring_table(classes),
        pq._provider_quality_facility_affil_raw_table(classes),
        pq.provider_quality_v50_signals_table(classes),
    ):
        if helper_table and helper_table not in {
            "pricing_provider_quality_rx_agg",
            "pricing_qpp_provider_raw",
            "pricing_facility_affil_raw",
            "pricing_pq_v50_signals",
        }:
            try:
                await pq.db.status(f"DROP TABLE IF EXISTS {schema}.{helper_table};")
            except Exception as exc:
                logger.warning("Failed to drop temporary table %s.%s: %r", schema, helper_table, exc)


async def _materialize_v50_enrichment(
    classes: dict[str, Any],
    schema: str,
    ctx: dict[str, Any],
) -> None:
    """Materialize v5.0 facility affiliations, CMS ADMIN composite signals, and 20-episode profiles."""
    pq = provider_quality_facade()
    if not ctx.get("schema") or not any(
        ctx.get(key) for key in ("cms_public_measure_table", "facility_affiliation_table", "episode_profile_table")
    ):
        return
    await pq._analyze_or_index_stage_model(classes, schema, "PricingCmsPublicMeasure")
    raw_affil_table = ctx.get("facility_affil_raw_table") if ctx.get("facility_affil_raw_table_exists") else None
    affil_stmts = pq.v50_materialize_facility_affiliations_sql(ctx, raw_affil_table)
    if affil_stmts:
        await pq._execute_shard_sql(affil_stmts)
        await pq._analyze_or_index_stage_model(classes, schema, "PricingProviderFacilityAffiliation")
    signals_table = pq.provider_quality_v50_signals_table(classes)
    prep_stmts = pq.v50_prepare_shared_temp_sql(ctx)
    sig_stmts = pq.v50_build_admin_signals_sql(ctx, signals_table, shared_temp_ready=bool(prep_stmts))
    ep_stmts = pq.v50_materialize_episode_profiles_sql(ctx, shared_temp_ready=bool(prep_stmts))
    combined_stmts = (*prep_stmts, *sig_stmts, *ep_stmts)
    if combined_stmts:
        await pq._execute_shard_sql(combined_stmts)
        if sig_stmts:
            ctx["v50_signals_table"] = signals_table
            ctx["v50_signals_table_exists"] = True
        if ep_stmts:
            await pq._analyze_or_index_stage_model(classes, schema, "PricingProviderEpisodeProfile")


async def _ensure_provider_quality_rx_agg_table(classes: dict[str, Any], schema: str, years: tuple[int, ...]) -> None:
    """Build the per-run prescription aggregate table once when prescription inputs exist."""
    if not years:
        return
    pq = provider_quality_facade()
    if not await pq._is_table_available(schema, PricingProviderPrescription.__tablename__):
        return
    table = pq._provider_quality_rx_agg_table(classes)
    year_values = ", ".join(str(int(year)) for year in years)
    await pq.db.status(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            total_rx_claims DOUBLE PRECISION NOT NULL DEFAULT 0,
            total_rx_beneficiaries DOUBLE PRECISION NOT NULL DEFAULT 0
        );
        """
    )
    existing_rows = await pq.db.scalar(f"SELECT COUNT(*) FROM {schema}.{table};")
    if pq._safe_int(existing_rows) > 0:
        await pq.db.status(f"ANALYZE {schema}.{table};")
        return
    await pq.db.status(
        f"""
        INSERT INTO {schema}.{table} (
            npi,
            year,
            total_rx_claims,
            total_rx_beneficiaries
        )
        SELECT
            r.npi,
            r.year,
            COALESCE(SUM(COALESCE(r.total_claims, 0.0)), 0.0)::float8 AS total_rx_claims,
            COALESCE(SUM(COALESCE(r.total_benes, 0.0)), 0.0)::float8 AS total_rx_beneficiaries
        FROM {schema}.{PricingProviderPrescription.__tablename__} r
        WHERE r.year IN ({year_values})
        GROUP BY r.npi, r.year;
        """
    )
    index_name = pq._index_name_for_table(table, f"{table}_npi_year_idx")
    await pq.db.status(f"CREATE UNIQUE INDEX IF NOT EXISTS {index_name} ON {schema}.{table} (npi, year);")
    await pq.db.status(f"ANALYZE {schema}.{table};")


async def _prepare_tables(stage_suffix: str, test_mode: bool) -> tuple[dict[str, type], str]:
    """Create fresh staged tables, raw append tables, and serving metadata tables."""
    pq = provider_quality_facade()
    db_schema = pq.get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", test_mode)
    await pq.db.status(f"CREATE SCHEMA IF NOT EXISTS {db_schema};")
    staging_model_by_name: dict[str, type] = {}
    staging_models = pq._serving_model_classes()

    for model_class in staging_models:
        staged_model = pq.make_class(model_class, stage_suffix, schema_override=db_schema)
        staging_model_by_name[model_class.__name__] = staged_model
        await pq.db.status(f"DROP TABLE IF EXISTS {db_schema}.{staged_model.__tablename__};")
        await pq.db.status(f"DROP TYPE IF EXISTS {db_schema}.{staged_model.__tablename__} CASCADE;")
        await pq.db.create_table(staged_model.__table__, checkfirst=True)
        if not pq.PROVIDER_QUALITY_DEFER_STAGE_INDEXES:
            await pq._ensure_indexes(staged_model, db_schema)

    raw_qpp_table = pq._provider_quality_qpp_raw_table(staging_model_by_name)
    await pq.db.status(f"DROP TABLE IF EXISTS {db_schema}.{raw_qpp_table};")
    await pq._ensure_qpp_raw_table(staging_model_by_name, db_schema)

    raw_affil_table = pq._provider_quality_facility_affil_raw_table(staging_model_by_name)
    await pq.db.status(f"DROP TABLE IF EXISTS {db_schema}.{raw_affil_table};")
    await pq.ensure_facility_affil_raw_table(staging_model_by_name, db_schema)

    for model_class in (*staging_models, pq.PricingQualityRun):
        await pq.db.create_table(model_class.__table__, checkfirst=True)

    return staging_model_by_name, db_schema
