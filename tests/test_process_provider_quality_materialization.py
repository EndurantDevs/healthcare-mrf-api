# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import json
from types import SimpleNamespace

import pytest

from tests.test_process_provider_quality_unit import (
    provider_quality,
    provider_quality_cohort_context,
)


@pytest.mark.asyncio
async def test_load_qpp_rows_parses_real_cms_field_names(monkeypatch, tmp_path):
    csv_path = tmp_path / "qpp_real_headers.csv"
    csv_path.write_text(
        (
            "Clinician_NPI,Performance_Year,Quality_category_score,"
            "Cost_category_score,final_MIPS_score\n"
            "1234567890,2024,91.5,82.0,88.25\n"
        ),
        encoding="utf-8",
    )

    captured_rows: list[dict[str, object]] = []

    async def _capture_push(rows, _cls, **_kwargs):
        captured_rows.extend(rows)

    monkeypatch.setattr(provider_quality, "_push_objects_with_retry", _capture_push)

    fake_cls = type("QppStage", (), {"__tablename__": "pricing_qpp_provider_stage"})
    await provider_quality._load_qpp_rows(str(csv_path), fake_cls, 2024, test_mode=False)

    assert len(captured_rows) == 1
    row = captured_rows[0]
    assert row["npi"] == 1234567890
    assert row["year"] == 2024
    assert row["quality_score"] == 91.5
    assert row["cost_score"] == 82.0
    assert row["final_score"] == 88.25


@pytest.mark.asyncio
async def test_load_qpp_rows_reads_accented_text_exactly(monkeypatch, tmp_path):
    """Accented text in a file longer than one read chunk must not repeat or shift any characters."""
    source_rows = [
        {
            "Clinician_NPI": str(1000000000 + number),
            "Performance_Year": "2024",
            "Facility_Name": f"Clínica Señor {number:05d}",
            "final_MIPS_score": "88.25",
        }
        for number in range(10000)
    ]
    csv_path = tmp_path / "qpp.csv"
    csv_path.write_text(
        ",".join(source_rows[0]) + "\n" + "".join(",".join(row.values()) + "\n" for row in source_rows),
        encoding="utf-8-sig",
    )
    captured_rows: list[dict[str, object]] = []

    async def _capture_push(rows, _cls, **_kwargs):
        captured_rows.extend(rows)

    monkeypatch.setattr(provider_quality, "_push_objects_with_retry", _capture_push)

    fake_cls = type("QppStage", (), {"__tablename__": "pricing_qpp_provider_stage"})
    await provider_quality._load_qpp_rows(str(csv_path), fake_cls, 2024, test_mode=False)

    assert [row["raw_json_text"] for row in captured_rows] == [
        json.dumps(row, ensure_ascii=True, sort_keys=True) for row in source_rows
    ]


@pytest.mark.asyncio
async def test_materialize_query_contains_state_benchmark_and_extra_measures(monkeypatch):
    statements: list[str] = []

    async def _fake_status(statement: str, *args, **kwargs):
        statements.append(statement)

    async def is_table_existing(_schema: str, _table: str) -> bool:
        return False

    monkeypatch.setattr(provider_quality, "_is_table_available", is_table_existing)
    monkeypatch.setattr(provider_quality.db, "status", _fake_status)

    staging_classes_by_name = {
        "PricingQppProvider": type("QppStage", (), {"__tablename__": "pricing_qpp_provider_stage"}),
        "PricingSviZcta": type("SviStage", (), {"__tablename__": "pricing_svi_zcta_stage"}),
        "PricingProviderQualityMeasure": type(
            "MeasureStage", (), {"__tablename__": "pricing_provider_quality_measure_stage"}
        ),
        "PricingProviderQualityDomain": type(
            "DomainStage", (), {"__tablename__": "pricing_provider_quality_domain_stage"}
        ),
        "PricingProviderQualityScore": type(
            "ScoreStage", (), {"__tablename__": "pricing_provider_quality_score_stage"}
        ),
    }

    await provider_quality._materialize_quality_rows(staging_classes_by_name, "mrf", "run_test")

    materialize_sql = "\n".join(statements)
    assert "peers_state AS (" in materialize_sql
    assert "peers_zip_exact AS (" in materialize_sql
    assert "zip_choice AS (" in materialize_sql
    assert "benchmark_modes AS (" in materialize_sql
    assert "CROSS JOIN benchmark_modes bm" in materialize_sql
    assert "zip_ring:" in materialize_sql
    assert "|| ':' || 'r' ||" in materialize_sql
    assert "|| ':r' ||" not in materialize_sql
    assert "::numeric, 2)::float8 AS score_0_100" in materialize_sql
    assert "ROUND(LEAST(" not in materialize_sql
    assert "CAST(:run_id AS varchar) AS run_id" in materialize_sql
    assert ":run_id::varchar AS run_id" not in materialize_sql
    assert "appropriateness_drug_proxy" in materialize_sql
    assert "cost_qpp_component" in materialize_sql


@pytest.mark.asyncio
async def test_materialize_cohort_query_skips_unusable_lsh_and_l0(monkeypatch):
    statements: list[str] = []

    async def _fake_status(statement: str, *args, **kwargs):
        statements.append(statement)

    async def is_table_existing(_schema: str, _table: str) -> bool:
        return False

    monkeypatch.setattr(provider_quality.db, "status", _fake_status)
    monkeypatch.setattr(provider_quality, "_is_table_available", is_table_existing)

    classes = provider_quality._staging_classes("stage_test", "mrf")
    await provider_quality._materialize_quality_rows_cohort(classes, "mrf", "run_test")

    materialize_sql = "\n".join(statements)
    assert "taxonomy_ranked AS (" in materialize_sql
    assert "CREATE TEMP TABLE pq_p1_enrichment ON COMMIT DROP AS" in materialize_sql
    assert "CREATE TEMP TABLE pq_p1_doctor_addr ON COMMIT DROP AS" in materialize_sql
    assert "CREATE TEMP TABLE pq_p1_need_ua ON COMMIT DROP AS" in materialize_sql
    assert "CREATE TEMP TABLE pq_p1_unified_addr ON COMMIT DROP AS" in materialize_sql
    assert "CREATE TEMP TABLE pq_p1_need_na ON COMMIT DROP AS" in materialize_sql
    assert "CREATE TEMP TABLE pq_p1_npi_addr ON COMMIT DROP AS" in materialize_sql
    assert "FROM mrf.doctor_clinician_address" not in materialize_sql
    assert "signatures AS (" not in materialize_sql
    assert "bands AS (" not in materialize_sql
    assert "state_nat_expanded AS (" in materialize_sql
    assert "benchmark_modes(benchmark_mode) AS (" in materialize_sql
    assert "'L1'::varchar" in materialize_sql
    assert "'L2'::varchar" in materialize_sql
    assert "'L3'::varchar" not in materialize_sql
    assert "unique_scope_levels(" in materialize_sql
    assert "unique_candidates AS MATERIALIZED (" in materialize_sql
    assert "winning_ranks AS (" in materialize_sql
    assert "ON cm.npi = c.npi" in materialize_sql
    assert "('zip'::varchar, 'L1'::varchar, 'zip'::varchar, 30)" in materialize_sql
    assert "COALESCE(t.specialty_key" not in materialize_sql
    assert "AND t.taxonomy_code = u.target_taxonomy" in materialize_sql
    assert "COALESCE(t.procedure_bucket" not in materialize_sql


@pytest.mark.asyncio
async def test_measure_shard_keeps_exact_l0_procedure_keys():
    async def is_table_present(_schema: str, _table: str) -> bool:
        return False

    classes = provider_quality._staging_classes("stage_test", "mrf")
    feature = classes["PricingProviderQualityFeature"]
    feature_columns = [column.name for column in feature.__table__.columns]
    feature_columns.append("procedure_bucket")
    classes["PricingProviderQualityFeature"] = type(
        "FeatureWithProcedureBucket",
        (),
        {
            "__tablename__": feature.__tablename__,
            "__table__": SimpleNamespace(columns=tuple(SimpleNamespace(name=column) for column in feature_columns)),
        },
    )

    ctx = await provider_quality_cohort_context._build_cohort_materialization_context(
        classes,
        "mrf",
        table_exists=is_table_present,
    )
    measure_sql = provider_quality._cohort_sql_phase_5_measure_shard(ctx)

    assert "'L1'::varchar" in measure_sql
    assert "'L2'::varchar" in measure_sql
    assert "'L3'::varchar" not in measure_sql
    assert "AND t.specialty_key = u.specialty" in measure_sql
    assert "AND t.taxonomy_code = u.target_taxonomy" in measure_sql
    assert "AND t.procedure_bucket = u.class_bucket" in measure_sql


@pytest.mark.asyncio
async def test_measure_shard_supports_peer_model_without_benchmark_mode():
    async def is_table_present(_schema: str, _table: str) -> bool:
        return False

    classes = provider_quality._staging_classes("stage_test", "mrf")
    peer = classes["PricingProviderQualityPeerTarget"]
    classes["PricingProviderQualityPeerTarget"] = type(
        "PeerWithoutBenchmarkMode",
        (),
        {
            "__tablename__": peer.__tablename__,
            "__table__": SimpleNamespace(
                columns=tuple(
                    SimpleNamespace(name=column.name)
                    for column in peer.__table__.columns
                    if column.name != "benchmark_mode"
                )
            ),
        },
    )

    ctx = await provider_quality_cohort_context._build_cohort_materialization_context(
        classes,
        "mrf",
        table_exists=is_table_present,
    )
    measure_sql = provider_quality._cohort_sql_phase_5_measure_shard(ctx)

    assert "AND 'national'::varchar = u.canonical_mode" in measure_sql


def test_peer_target_staging_uses_only_exact_lookup_index():
    peer = provider_quality._staging_classes("stage_test", "mrf")["PricingProviderQualityPeerTarget"]

    assert peer.__my_index_elements__ == [
        "year",
        "benchmark_mode",
        "geography_scope",
        "geography_value",
        "cohort_level",
        "specialty_key",
        "taxonomy_code",
        "procedure_bucket",
    ]
    assert peer.__my_additional_indexes__ == [
        {
            "name": "pricing_provider_quality_peer_target_est_year_idx",
            "index_elements": ("year",),
            "where": "est_rr_point IS NOT NULL",
        }
    ]


@pytest.mark.asyncio
async def test_shard_queries_delete_partition_before_insert(monkeypatch):
    async def is_table_existing(_schema: str, _table: str) -> bool:
        return False

    monkeypatch.setattr(provider_quality, "_is_table_available", is_table_existing)
    classes = provider_quality._staging_classes("stage_test", "mrf")
    ctx = await provider_quality._build_cohort_materialization_context(classes, "mrf")

    lsh_sql = provider_quality._cohort_sql_phase_2_lsh_shard(ctx)
    delete_measure = provider_quality._cohort_sql_shard_delete("mrf", ctx["measure_table"])
    delete_domain = provider_quality._cohort_sql_shard_delete("mrf", ctx["domain_table"])
    delete_score = provider_quality._cohort_sql_shard_delete("mrf", ctx["score_table"])

    assert f"DELETE FROM mrf.{ctx['lsh_table']}" in lsh_sql
    assert "MOD((npi)::bigint, :shard_count) = :shard_id" in lsh_sql

    assert f"DELETE FROM mrf.{ctx['measure_table']}" in delete_measure
    assert "MOD((npi)::bigint, :shard_count) = :shard_id" in delete_measure

    assert f"DELETE FROM mrf.{ctx['domain_table']}" in delete_domain
    assert "MOD((npi)::bigint, :shard_count) = :shard_id" in delete_domain

    assert f"DELETE FROM mrf.{ctx['score_table']}" in delete_score
    assert "MOD((npi)::bigint, :shard_count) = :shard_id" in delete_score


@pytest.mark.parametrize(
    ("model_name", "columns", "error_pattern"),
    [
        ("PricingProviderQualityFeature", ("npi",), "feature model"),
        (
            "PricingProviderQualityProcedureLSH",
            ("npi", "year", "band_no"),
            "LSH model",
        ),
        (
            "PricingProviderQualityPeerTarget",
            (
                "year",
                "geography_scope",
                "geography_value",
                "cohort_level",
                "peer_n",
                "target_appropriateness",
                "target_cost",
                "target_effectiveness",
                "target_qpp_cost",
            ),
            "peer-target model",
        ),
    ],
)
@pytest.mark.asyncio
async def test_cohort_context_rejects_incomplete_required_models(
    model_name,
    columns,
    error_pattern,
):
    """Materialization fails before SQL when a required model column is absent."""

    async def is_table_present(_schema: str, _table: str) -> bool:
        return False

    classes = provider_quality._staging_classes("stage_test", "mrf")
    table_name = classes[model_name].__tablename__
    classes[model_name] = type(
        f"Incomplete{model_name}",
        (),
        {
            "__tablename__": table_name,
            "__table__": SimpleNamespace(columns=tuple(SimpleNamespace(name=column) for column in columns)),
        },
    )

    with pytest.raises(RuntimeError, match=error_pattern):
        await provider_quality_cohort_context._build_cohort_materialization_context(
            classes,
            "mrf",
            table_exists=is_table_present,
        )


@pytest.mark.asyncio
async def test_cohort_context_projects_only_available_measure_metadata():
    """Optional score metadata follows the exact columns retained by the measure model."""

    async def is_table_present(_schema: str, _table: str) -> bool:
        return False

    classes = provider_quality._staging_classes("stage_test", "mrf")
    measure_name = "PricingProviderQualityMeasure"
    table_name = classes[measure_name].__tablename__
    columns = (
        "cohort_geography_scope",
        "cohort_geography_value",
        "cohort_classification",
    )
    classes[measure_name] = type(
        "SelectedMeasureMetadata",
        (),
        {
            "__tablename__": table_name,
            "__table__": SimpleNamespace(columns=tuple(SimpleNamespace(name=column) for column in columns)),
        },
    )

    context = await provider_quality_cohort_context._build_cohort_materialization_context(
        classes,
        "mrf",
        table_exists=is_table_present,
    )

    assert context["measure_meta_sources"] == {
        "selected_geography_scope": "cohort_geography_scope",
        "selected_geography_value": "cohort_geography_value",
        "selected_classification": "cohort_classification",
    }


@pytest.mark.asyncio
async def test_staging_measure_propagates_geography_to_published_score():
    async def is_table_present(_schema: str, _table: str) -> bool:
        return False

    classes = provider_quality._staging_classes("stage_test", "mrf")
    context = await provider_quality_cohort_context._build_cohort_materialization_context(
        classes,
        "mrf",
        table_exists=is_table_present,
    )
    score_sql = provider_quality._cohort_sql_phase_7_score_shard(context)

    assert "cohort_geography_scope" in context["measure_insert_cols_sql"]
    assert "s.selected_geography_scope" in context["measure_select_cols_sql"]
    assert "cohort_geography_value" in context["measure_insert_cols_sql"]
    assert "s.selected_geography_value" in context["measure_select_cols_sql"]
    assert "m.cohort_geography_scope AS selected_geography_scope" in score_sql
    assert "m.cohort_geography_value AS selected_geography_value" in score_sql
    assert "cohort_geography_scope" in context["score_insert_cols_sql"]
    assert "cm.selected_geography_scope" in context["score_select_cols_sql"]
    assert "cohort_geography_value" in context["score_insert_cols_sql"]
    assert "cm.selected_geography_value" in context["score_select_cols_sql"]


@pytest.mark.asyncio
async def test_measure_shard_limits_rx_cte_to_provider_base():
    async def is_table_existing(_schema: str, table: str) -> bool:
        return table == "pricing_provider_prescription"

    classes = provider_quality._staging_classes("stage_test", "mrf")
    ctx = await provider_quality_cohort_context._build_cohort_materialization_context(
        classes,
        "mrf",
        table_exists=is_table_existing,
    )

    score_sql = provider_quality._cohort_sql_phase_7_score_shard(ctx)

    assert "rx_flags AS (" in score_sql
    assert "FROM mrf.pricing_provider_prescription r" in score_sql
    assert "MOD((r.npi)::bigint, :shard_count) = :shard_id" in score_sql


@pytest.mark.asyncio
async def test_measure_shard_prefers_rx_aggregate_table():
    async def is_table_existing(_schema: str, table: str) -> bool:
        return table == "pricing_provider_quality_rx_agg_stage_test"

    classes = provider_quality._staging_classes("stage_test", "mrf")
    ctx = await provider_quality_cohort_context._build_cohort_materialization_context(
        classes,
        "mrf",
        table_exists=is_table_existing,
    )

    score_sql = provider_quality._cohort_sql_phase_7_score_shard(ctx)

    assert ctx["rx_agg_table"] == "pricing_provider_quality_rx_agg_stage_test"
    assert "FROM mrf.pricing_provider_quality_rx_agg_stage_test r" in score_sql
    assert "SUM(COALESCE(r.total_claims" not in score_sql
