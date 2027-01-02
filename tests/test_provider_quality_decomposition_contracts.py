# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and facade-compatibility contracts for decomposed provider-quality modules."""

from __future__ import annotations

import importlib
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process.provider_quality_parts import cohort_context, cohort_sql_scoring
from process.provider_quality_parts.scoring import loo_sql, phase7_sql
from tests.test_process_provider_quality_unit import _FakeRedis

provider_quality = importlib.import_module("process.provider_quality")


class _FakeHttpResponse:
    def __init__(self, *, chunks: list[bytes] | None = None, json_body: object = None) -> None:
        self._chunks = list(chunks or [])
        self._json_body = json_body
        self.content = self

    def raise_for_status(self) -> None:
        return None

    async def iter_chunked(self, _chunk_size: int):
        for piece in self._chunks:
            yield piece

    async def json(self, content_type=None):
        _ = content_type
        return self._json_body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc_info):
        return False


class _FakeHttpClient:
    def __init__(self, response: _FakeHttpResponse) -> None:
        self._response = response

    def get(self, _url: str, timeout=None):
        _ = timeout
        return self._response

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc_info):
        return False


@pytest.mark.asyncio
async def test_download_csv_head_truncates_stream_to_max_bytes(monkeypatch, tmp_path) -> None:
    response = _FakeHttpResponse(chunks=[b"abcde", b"fghij", b"", b"zzzz"])
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(return_value=_FakeHttpClient(response)))
    out_path = tmp_path / "head.csv"

    await provider_quality._download_csv_head("https://example.test/file.csv", str(out_path), 7)

    assert out_path.read_bytes() == b"abcdefg"


def test_source_override_and_url_helpers_cover_validation_and_json_branches(monkeypatch) -> None:
    with pytest.raises(ValueError, match="must be a mapping"):
        provider_quality._parse_provider_quality_source_overrides({"source_overrides": ["bad"]})
    with pytest.raises(ValueError, match="URL string or mapping"):
        provider_quality._normalize_source_override_entry("qpp_provider", 123)
    with pytest.raises(ValueError, match="unknown field"):
        provider_quality._normalize_source_override_entry("qpp_provider", {"bad_field": "x"})

    monkeypatch.setattr(provider_quality, "QPP_CSV_URLS_JSON", "{not-json")
    assert provider_quality._qpp_urls_by_year_map() == {}
    monkeypatch.setattr(provider_quality, "QPP_CSV_URLS_JSON", '["not-a-dict"]')
    assert provider_quality._qpp_urls_by_year_map() == {}
    monkeypatch.setattr(provider_quality, "QPP_CSV_URLS_JSON", '{"2024": "https://example.test/qpp.csv"}')
    assert provider_quality._qpp_urls_by_year_map() == {2024: "https://example.test/qpp.csv"}

    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_YEAR_WINDOW", (2023, 2024))
    monkeypatch.setattr(provider_quality, "QPP_CSV_URL_TEMPLATE", "https://example.test/static.csv")
    monkeypatch.setattr(provider_quality, "QPP_CSV_URLS_JSON", "")
    assert provider_quality._qpp_url_for_year(2023) == ""
    assert provider_quality._explicit_task_qpp_url(2023, {"url": "https://example.test/static.csv"}) == ""
    assert provider_quality._explicit_task_qpp_url(2024, {"url": "https://example.test/static.csv"}) == (
        "https://example.test/static.csv"
    )


def test_metastore_helpers_parse_years_and_csv_distributions() -> None:
    assert provider_quality._extract_metastore_py_year({"title": "Performance Year 2024 QPP"}) == 2024
    assert provider_quality._extract_metastore_py_year({"description": "PY 2023 scores"}) == 2023
    assert provider_quality._extract_metastore_py_year({"title": "No year"}) is None
    assert provider_quality._metastore_csv_urls({"distribution": "invalid"}) == []
    urls = provider_quality._metastore_csv_urls(
        {
            "distribution": [
                "skip-me",
                {"downloadURL": "", "mediaType": "text/csv"},
                {"downloadURL": "https://example.test/a.json", "mediaType": "application/json"},
                {"downloadURL": "https://example.test/b.csv", "mediaType": "application/octet-stream"},
                {"downloadURL": "https://example.test/c", "mediaType": "text/csv"},
            ]
        }
    )
    assert urls == ["https://example.test/b.csv", "https://example.test/c"]


@pytest.mark.asyncio
async def test_fetch_qpp_metastore_url_validates_year_and_errors(monkeypatch) -> None:
    monkeypatch.setattr(provider_quality, "QPP_DATASET_ID", "")
    assert await provider_quality._fetch_qpp_metastore_url(2024) == (None, None)

    monkeypatch.setattr(provider_quality, "QPP_DATASET_ID", "ds-1")
    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_YEAR_WINDOW", (2023, 2024))
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(side_effect=RuntimeError("offline")))
    assert await provider_quality._fetch_qpp_metastore_url(2024) == (None, None)

    non_map_client = _FakeHttpClient(_FakeHttpResponse(json_body=["not-a-map"]))
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(return_value=non_map_client))
    assert await provider_quality._fetch_qpp_metastore_url(2024) == (None, None)

    no_py_client = _FakeHttpClient(_FakeHttpResponse(json_body={"title": "QPP without year"}))
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(return_value=no_py_client))
    assert await provider_quality._fetch_qpp_metastore_url(2024) == (None, None)

    wrong_py_client = _FakeHttpClient(_FakeHttpResponse(json_body={"title": "PY 2022 QPP"}))
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(return_value=wrong_py_client))
    assert await provider_quality._fetch_qpp_metastore_url(2024) == (None, 2022)

    no_csv_client = _FakeHttpClient(_FakeHttpResponse(json_body={"title": "PY 2024 QPP", "distribution": []}))
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(return_value=no_csv_client))
    assert await provider_quality._fetch_qpp_metastore_url(2024) == (None, 2024)

    ok_client = _FakeHttpClient(
        _FakeHttpResponse(
            json_body={
                "title": "PY 2024 QPP",
                "distribution": [{"downloadURL": "https://example.test/qpp_2024.csv", "mediaType": "text/csv"}],
            }
        )
    )
    monkeypatch.setattr(provider_quality, "get_http_client", AsyncMock(return_value=ok_client))
    assert await provider_quality._fetch_qpp_metastore_url(2024) == ("https://example.test/qpp_2024.csv", 2024)


@pytest.mark.asyncio
async def test_resolve_qpp_year_spec_and_async_strict_missing_error(monkeypatch) -> None:
    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_YEAR_WINDOW", (2024,))
    monkeypatch.setattr(provider_quality, "QPP_CSV_URL_TEMPLATE", "https://example.test/fallback_{year}.csv")
    monkeypatch.setattr(provider_quality, "_fetch_qpp_metastore_url", AsyncMock(return_value=(None, None)))
    seen_urls: set[str] = set()

    spec = await provider_quality._resolve_qpp_year_spec(2024, {2024: "https://example.test/override.csv"}, seen_urls)
    assert spec is not None and spec["resolution"] == "per_year_override"
    assert (
        await provider_quality._resolve_qpp_year_spec(2024, {2024: "https://example.test/override.csv"}, seen_urls)
        is None
    )

    seen_urls.clear()
    fallback_spec = await provider_quality._resolve_qpp_year_spec(2024, {}, seen_urls)
    assert fallback_spec is not None and fallback_spec["resolution"] == "template_fallback"
    assert await provider_quality._resolve_qpp_year_spec(2024, {}, seen_urls) is None

    monkeypatch.setattr(provider_quality, "QPP_CSV_URL_TEMPLATE", "")
    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_FAIL_ON_SOURCE_ERROR", True)
    monkeypatch.setattr(provider_quality, "resolve_v50_cms_sources", AsyncMock(return_value={}))
    with pytest.raises(RuntimeError, match="Failed to resolve distinct QPP source URLs"):
        await provider_quality._resolve_sources_async(test_mode=False)


def test_qpp_source_track_and_entry_parsing_boundaries() -> None:
    assert provider_quality._normalize_qpp_source_track("") == "unknown"
    assert provider_quality._normalize_qpp_source_track("APM Entity") == "apm"
    assert provider_quality._normalize_qpp_source_track("Individual") == "individual"
    assert provider_quality._normalize_qpp_source_track("Virtual Group") == "virtual_group"
    assert provider_quality._normalize_qpp_source_track("Subgroup") == "subgroup"
    assert provider_quality._normalize_qpp_source_track("Group Practice") == "group"
    assert provider_quality._normalize_qpp_source_track("Other") == "unknown"
    assert provider_quality._extract_qpp_score({"quality_score": "150"}, "quality_score") is None
    assert provider_quality._qpp_entry({"npi": "bad"}, 2024) is None
    assert provider_quality._qpp_entry({"npi": "1234567890", "year": "2022"}, 2024) is None


@pytest.mark.asyncio
async def test_load_qpp_raw_and_svi_rows_batching(
    monkeypatch,
    tmp_path,
) -> None:
    qpp_csv = tmp_path / "qpp.csv"
    qpp_csv.write_text(
        "npi,year,quality_score,source\n1234567890,2024,90,Individual\n1234567891,2024,80,Group\nbad,2024,70,Group\n",
        encoding="utf-8",
    )
    svi_csv = tmp_path / "svi.csv"
    svi_csv.write_text(
        "ZCTA,RPL_THEMES,RPL_THEME1\n01001,0.42,0.50\n,0.10,0.20\n01002,0.65,0.70\n",
        encoding="utf-8",
    )
    empty_svi_csv = tmp_path / "svi_missing.csv"
    empty_svi_csv.write_text("OTHER_COL\nhello\n", encoding="utf-8")

    pushed_batches: list[tuple[list[dict[str, object]], dict[str, object]]] = []

    async def capture_push(entries, _cls, **kwargs):
        pushed_batches.append((list(entries), kwargs))

    monkeypatch.setattr(provider_quality, "_push_objects_with_retry", capture_push)
    monkeypatch.setattr(provider_quality, "IMPORT_BATCH_SIZE", 1)
    monkeypatch.setattr(provider_quality, "ROW_PROGRESS_INTERVAL_SECONDS", 0.0)

    await provider_quality._load_qpp_rows(
        str(qpp_csv),
        object,
        2024,
        test_mode=True,
        is_raw_append=True,
        chunk_id="chunk-1",
        test_row_limit=1,
    )
    await provider_quality._load_svi_rows(
        str(svi_csv),
        object,
        2024,
        test_mode=True,
        release_year=2022,
        test_row_limit=2,
    )
    await provider_quality._load_svi_rows(str(empty_svi_csv), object, 2024, test_mode=False)

    assert pushed_batches[0][1] == {"rewrite": False, "use_copy": True}
    assert pushed_batches[0][0][0]["chunk_id"] == "chunk-1"
    svi_zctas = [batch[0]["zcta"] for batch, kwargs in pushed_batches[1:] if not kwargs]
    assert svi_zctas == ["01001", "01002"]


@pytest.mark.asyncio
async def test_stage_tables_deduplicate_qpp_and_cleanup_error_handling(monkeypatch) -> None:
    statements: list[str] = []
    executed_batches: list[object] = []

    async def fake_status(sql: str, **_kwargs):
        statements.append(sql)
        if "DROP TABLE" in sql:
            raise RuntimeError("drop failed")

    monkeypatch.setattr(provider_quality.db, "status", fake_status)
    monkeypatch.setattr(provider_quality.db, "scalar", AsyncMock(return_value=5))
    monkeypatch.setattr(provider_quality, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(
        provider_quality, "_table_columns", AsyncMock(return_value={"npi", "year", "org_pac_id", "org_member_count"})
    )
    monkeypatch.setattr(
        provider_quality, "_execute_shard_sql", AsyncMock(side_effect=lambda stmts: executed_batches.append(stmts))
    )

    classes = provider_quality._staging_classes("stage_dedup", "mrf")
    assert provider_quality._provider_quality_zip_ring_table(classes)
    assert provider_quality._provider_quality_zip_ring_table({}) == ""
    raw_model = provider_quality._qpp_raw_stage_model("pricing_qpp_provider_raw_stage_dedup", "mrf")
    assert raw_model.__tablename__ == "pricing_qpp_provider_raw_stage_dedup"

    await provider_quality._deduplicate_qpp_stage_if_present(classes, "mrf")
    await provider_quality._cleanup_temp_tables(classes, "mrf")

    assert executed_batches
    assert any("ANALYZE mrf." in stmt for stmt in statements)
    assert any("DROP TABLE IF EXISTS" in stmt for stmt in statements)


@pytest.mark.asyncio
async def test_provider_quality_start_happy_path_enqueues_chunks_and_finalize(monkeypatch, tmp_path) -> None:
    redis = _FakeRedis()
    source_csv = tmp_path / "qpp.csv"
    source_csv.write_text("npi,year,quality_score\n1234567890,2024,90\n", encoding="utf-8")
    control_calls: list[dict[str, object]] = []

    async def capture_control(run_id: str, **kwargs):
        control_calls.append({"run_id": run_id, **kwargs})

    monkeypatch.setattr(provider_quality, "mark_control_run", capture_control)
    monkeypatch.setattr(provider_quality, "ensure_database", AsyncMock())
    monkeypatch.setattr(provider_quality, "_prepare_tables", AsyncMock(return_value=({}, "mrf")))
    monkeypatch.setattr(
        provider_quality,
        "_resolve_sources_async",
        AsyncMock(return_value={"qpp_provider": [{"reporting_year": 2024, "release_year": 2024}]}),
    )
    monkeypatch.setattr(provider_quality, "_run_dir", lambda *_args: tmp_path / "run_work")
    monkeypatch.setattr(provider_quality, "_is_row_allowed_for_test", lambda _row_num: True)
    monkeypatch.setattr(provider_quality, "_download_source_file", AsyncMock(return_value=(str(source_csv), True)))

    with pytest.raises(RuntimeError, match="ARQ redis context is unavailable"):
        await provider_quality.provider_quality_start({}, {})

    outcome = await provider_quality.provider_quality_start(
        {"redis": redis},
        {
            "run_id": "run_ok",
            "import_id": "imp_ok",
            "test_mode": True,
            "test_qpp_rows": 25,
            "test_max_download_bytes": 1024,
        },
    )

    assert outcome["ok"] is True
    assert outcome["total_chunks"] == 1
    assert Path(outcome["manifest_path"]).exists()
    job_names = [job["job_name"] for job in redis.jobs]
    assert job_names == ["provider_quality_process_chunk", "provider_quality_finalize"]
    assert control_calls[-1]["phase_detail"] == "provider-quality chunks queued"


@pytest.mark.asyncio
async def test_raw_qpp_chunk_attempt_commits_and_rolls_back(monkeypatch, tmp_path) -> None:
    chunk_csv = tmp_path / "chunk.csv"
    chunk_csv.write_text("npi,year\n1234567890,2024\n", encoding="utf-8")
    statements: list[str] = []

    @asynccontextmanager
    async def fake_tx():
        yield

    async def fake_status(sql: str, **_kwargs):
        statements.append(sql)

    monkeypatch.setattr(provider_quality.db, "transaction", fake_tx)
    monkeypatch.setattr(provider_quality.db, "status", fake_status)
    monkeypatch.setattr(provider_quality, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(provider_quality, "_load_qpp_rows", AsyncMock())
    monkeypatch.setattr(provider_quality, "ensure_database", AsyncMock())
    staged = provider_quality._staging_classes("stage_raw", "mrf")
    monkeypatch.setattr(provider_quality, "_staging_classes", lambda *_args: staged)

    await provider_quality.provider_quality_process_chunk(
        {},
        {
            "dataset_key": "qpp_provider",
            "chunk_id": "qpp:2024:0:0",
            "chunk_path": str(chunk_csv),
            "test_mode": True,
            "test_row_limit": 20,
        },
    )
    assert any("UPDATE mrf.pricing_qpp_provider_raw_stage_raw" in sql for sql in statements)

    monkeypatch.setattr(provider_quality, "_load_qpp_rows", AsyncMock(side_effect=RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="boom"):
        await provider_quality._load_raw_qpp_chunk_attempt(
            str(chunk_csv), "c1", "pricing_qpp_provider_raw_stage_raw", "mrf", 2024, True
        )
    assert any(
        "DELETE FROM mrf.pricing_qpp_provider_raw_stage_raw WHERE chunk_id = :attempt_id" in sql for sql in statements
    )


@pytest.mark.asyncio
async def test_chunk_dispatch_handles_svi_v50_and_row_limit(monkeypatch, tmp_path) -> None:
    chunk_csv = tmp_path / "chunk.csv"
    chunk_csv.write_text("npi,year\n1234567890,2024\n", encoding="utf-8")
    monkeypatch.setattr(provider_quality, "_load_svi_rows", AsyncMock())
    monkeypatch.setattr(provider_quality, "load_v50_chunk_into_stage", AsyncMock())
    monkeypatch.setattr(provider_quality, "ensure_database", AsyncMock())
    staged = provider_quality._staging_classes("stage_raw", "mrf")
    monkeypatch.setattr(provider_quality, "_staging_classes", lambda *_args: staged)

    await provider_quality.provider_quality_process_chunk(
        {},
        {
            "dataset_key": "svi_zcta",
            "chunk_id": "svi:2024:0:0",
            "chunk_path": str(chunk_csv),
            "release_year": 2022,
            "test_mode": True,
        },
    )
    v50_key = next(iter(provider_quality.V50_DATASET_KEYS))
    await provider_quality.provider_quality_process_chunk(
        {},
        {"dataset_key": v50_key, "chunk_id": "v50:0", "chunk_path": str(chunk_csv)},
    )
    with pytest.raises(ValueError, match="requires test_mode=True"):
        await provider_quality.provider_quality_process_chunk(
            {},
            {"dataset_key": "svi_zcta", "chunk_id": "svi:0", "chunk_path": str(chunk_csv), "test_row_limit": 20},
        )


@pytest.mark.asyncio
async def test_compute_npi_shard_ranges_and_persisted_phase_plan_contracts(monkeypatch) -> None:
    monkeypatch.setattr(provider_quality, "_is_table_available", AsyncMock(return_value=True))

    async def fake_all(_sql: str, *, year: int):
        if year == 2023:
            raise RuntimeError("query error")
        return [SimpleNamespace(min_npi=100, max_npi=400, cuts=[200, 300])]

    monkeypatch.setattr(provider_quality.db, "all", fake_all)
    assert await provider_quality._compute_npi_shard_ranges("mrf", "feat", (2024,), 1) == {}
    ranges_by_year = await provider_quality._compute_npi_shard_ranges("mrf", "feat", (2023, 2024), 3)
    assert ranges_by_year == {2024: [(100, 200), (200, 300), (300, 401)]}

    redis = _FakeRedis()
    spec = provider_quality._ShardEnqueueSpec(
        run_id="run_plan",
        phase=provider_quality.MAT_PHASE_5_BUILD_MEASURE_SHARDED,
        years=(2024,),
        shard_count=3,
        stage_suffix="stage_p",
        schema="mrf",
        is_test_mode=True,
        npi_ranges_by_year=ranges_by_year,
    )
    persisted_ranges = await provider_quality._resolve_persisted_phase_npi_ranges(redis, spec)
    assert persisted_ranges == ranges_by_year
    queued = await provider_quality._dispatch_materialize_shard_tasks(redis, spec)
    assert queued == 3
    assert redis.jobs[0]["payload"]["npi_lower"] == 100
    assert redis.jobs[2]["payload"]["npi_upper"] == 401

    from process.provider_quality_parts import state as pq_state

    phase = provider_quality.MAT_PHASE_5_BUILD_MEASURE_SHARDED
    redis.store.pop(provider_quality._mat_total_key("run_plan"), None)
    redis.store.pop(pq_state._mat_phase_total_key("run_plan", phase), None)
    redis.set_store[provider_quality._mat_phase_done_set_key("run_plan", phase)] = {"0", "1"}
    with pytest.raises(provider_quality.Retry):
        await provider_quality._wait_for_materialize_phase_completion(
            redis, "run_plan", phase, expected_total=99, year_count=1
        )
    redis.set_store[provider_quality._mat_phase_done_set_key("run_plan", phase)] = {"0", "1", "2"}
    await provider_quality._wait_for_materialize_phase_completion(
        redis, "run_plan", phase, expected_total=99, year_count=1
    )

    empty_redis = _FakeRedis()
    with pytest.raises(RuntimeError, match="zero total shards"):
        await provider_quality._wait_for_materialize_phase_completion(
            empty_redis, "run_zero", provider_quality.MAT_PHASE_5_BUILD_MEASURE_SHARDED
        )


@pytest.mark.asyncio
async def test_scoring_subpackage_optional_branches_and_work_dir_guards(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_WORKDIR", str(tmp_path))
    assert provider_quality._validated_removable_work_dir("") is None
    assert provider_quality._validated_removable_work_dir(str(tmp_path)) is None
    assert provider_quality._validated_removable_work_dir("/tmp") is None

    spec = loo_sql._LooMomentSpec(
        prefix="approp",
        peer_n_col="t.peer_n",
        log_sum_col="t.s",
        log_sq_sum_col="t.sq",
        self_log_col="u.x",
        p01_col=None,
        p99_col=None,
        default_tau_sq=0.2,
    )
    assert "u.x" in loo_sql._loo_moment_expressions(spec, "TRUE")
    qpp_no_order_sql = loo_sql._loo_qpp_expressions(
        {"peer_target_has_qpp_order_cols": False, "peer_target_effect_col": "target_effectiveness"},
        "TRUE",
    )
    assert "qpp_loo_median" in qpp_no_order_sql

    classes = provider_quality._staging_classes("stage_score_opt", "mrf")

    async def is_table_present(_schema: str, table: str) -> bool:
        return table == "pricing_provider_prescription"

    ctx = await cohort_context._build_cohort_materialization_context(classes, "mrf", table_exists=is_table_present)
    ctx["measure_meta_sources"] = {}
    ctx["peer_target_has_v3_cols"] = False
    meta_sql = phase7_sql._phase7_cohort_meta_ctes_sql(ctx, "TRUE")
    assert "0.35::float8 AS cov_cost_approp WHERE FALSE" in meta_sql
    assert "pricing_provider_prescription" in phase7_sql._phase7_rx_cte_sql(ctx, False)
    ctx["rx_agg_table_exists"] = True
    assert ctx["rx_agg_table"] in phase7_sql._phase7_rx_cte_sql(ctx, True)

    ctx["feature_has_v50_org_cols"] = False
    ctx["qpp_has_org_cols"] = True
    params_qpp_only = cohort_sql_scoring._phase5_qpp_param_map(ctx, "TRUE")
    assert "q.org_member_count" in params_qpp_only["qpp_org_cnt_col"]
    ctx["qpp_has_org_cols"] = False
    params_neither = cohort_sql_scoring._phase5_qpp_param_map(ctx, "TRUE")
    assert params_neither["qpp_org_cnt_col"] == "1::int"
    ctx["feature_has_v50_org_cols"] = True
    params_feat_only = cohort_sql_scoring._phase5_qpp_param_map(ctx, "TRUE")
    assert "f.resolved_org_member_count" in params_feat_only["qpp_org_cnt_col"]


@pytest.mark.asyncio
async def test_facade_interception_and_single_import_id_normalization(monkeypatch, tmp_path) -> None:
    chunk_csv = tmp_path / "seam.csv"
    chunk_csv.write_text("npi\n1234567890\n", encoding="utf-8")
    load_spy = AsyncMock()
    monkeypatch.setattr(provider_quality, "ensure_database", AsyncMock())
    monkeypatch.setattr(provider_quality, "_staging_classes", lambda *_args: {})
    monkeypatch.setattr(provider_quality, "_load_quality_chunk_into_stage", load_spy)
    await provider_quality.provider_quality_process_chunk(
        {}, {"dataset_key": "qpp_provider", "chunk_id": "c1", "chunk_path": str(chunk_csv)}
    )
    load_spy.assert_awaited_once()

    dispatch_spy = AsyncMock(return_value=2)
    monkeypatch.setattr(provider_quality, "_dispatch_materialize_shard_tasks", dispatch_spy)
    queued = await provider_quality._enqueue_materialize_phase_shards(
        _FakeRedis(),
        run_id="r1",
        phase=provider_quality.MAT_PHASE_5_BUILD_MEASURE_SHARDED,
        years=(2024,),
        shard_count=2,
        stage_suffix="s1",
        schema="mrf",
        test_mode=True,
    )
    assert queued == 2
    await provider_quality._enqueue_next_sharded_phase(
        _FakeRedis(),
        provider_quality._ShardEnqueueSpec(
            "r1", provider_quality.MAT_PHASE_5_BUILD_MEASURE_SHARDED, (2024,), 2, "s1", "mrf", True, {2024: [(1, 2)]}
        ),
    )
    assert dispatch_spy.await_count == 2

    normalize_calls: list[object] = []

    def track_normalize(raw_id: object) -> str:
        normalize_calls.append(raw_id)
        return f"norm_{len(normalize_calls)}"

    lock_spy = AsyncMock(return_value=(True, 0, 0, None))
    monkeypatch.setattr(provider_quality, "_normalize_import_id", track_normalize)
    monkeypatch.setattr(provider_quality, "_acquire_finalize_locks_or_retry", lock_spy)
    finalize_res = await provider_quality.provider_quality_finalize({"redis": _FakeRedis()}, {"run_id": "r_fin"})
    assert finalize_res == {"ok": True, "already_finalized": True, "run_id": "r_fin", "import_id": "norm_1"}
    assert len(normalize_calls) == 1
    lock_spy.assert_awaited_once()

    bad_redis = _FakeRedis()
    bad_redis.store[provider_quality._state_key("r_bad", "published")] = "1"
    bad_redis.store[provider_quality._state_key("r_bad", "published_counts")] = "{invalid-json"
    assert await provider_quality._load_published_stage_counts(bad_redis, "r_bad") == (True, None)
