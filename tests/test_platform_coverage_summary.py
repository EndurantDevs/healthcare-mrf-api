# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for materialized platform coverage summary and endpoints."""

from __future__ import annotations

import contextlib
import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sanic import Sanic

from api.endpoint import coverage as coverage_endpoint
from process import platform_coverage_summary as pcs


class _FakeMappings:
    def __init__(self, row):
        self._row = row

    def first(self):
        return self._row


class _FakeResult:
    def __init__(self, *, scalar_value=None, row=None):
        self._scalar = scalar_value
        self._row = row

    def scalar(self):
        return self._scalar

    def mappings(self):
        return _FakeMappings(self._row)


class _FakeSession:
    def __init__(self, *, available_relations: set[str], rows_by_fragment: list[tuple[str, dict | None]]):
        self.available_relations = set(available_relations)
        self.rows_by_fragment = list(rows_by_fragment)
        self.executed_sql: list[tuple[str, dict]] = []
        self.commits = 0

    def get_bind(self):
        return self

    @contextlib.asynccontextmanager
    async def begin_nested(self):
        yield self

    async def commit(self):
        self.commits += 1

    async def execute(self, statement, params=None):
        sql_text = str(statement)
        params_by_name = dict(params or {})
        self.executed_sql.append((sql_text, params_by_name))
        if "to_regclass(:rel)" in sql_text:
            rel_name = params_by_name["rel"]
            normalized = rel_name.replace('"', "")
            return _FakeResult(
                scalar_value=rel_name in self.available_relations or normalized in self.available_relations
            )
        for fragment, row in self.rows_by_fragment:
            if fragment in sql_text:
                return _FakeResult(row=row)
        return _FakeResult(row=None)


def _full_fixture_relations() -> set[str]:
    return {
        "mrf_registry.network_serving_control",
        "mrf_registry.network_serving_manifest",
        "mrf_registry.network_membership_candidate",
        "network_candidate_abc123.network_stats_summary",
        "network_candidate_abc123.network_stats_state",
        "mrf_registry.company_registry",
        "provider_directory_editions.current_edition",
        "mrf.npi_result_generation",
        "mrf.entity_address_result_generation",
        "mrf.npi",
        "mrf.entity_address_unified",
        "mrf.hospital_price_current",
        "mrf.plan_formulary",
        "mrf.plan_drug_stats",
        "mrf.fhir_formulary_current",
        "mrf.fhir_formulary_dataset",
        "mrf.partd_pharmacy_activity_v2",
        "mrf.plan",
        "mrf.issuer",
        "mrf.plan_search_summary",
        "mrf.pricing_procedure",
        "mrf.pricing_provider_quality_score",
        "mrf.pricing_provider",
        "mrf.import_run",
    }


def _full_network_provider_rows() -> list[tuple[str, dict | None]]:
    """Return synthetic network and provider query fixtures."""
    ts_net = datetime(2026, 12, 13, 18, 0, 0, tzinfo=timezone.utc)
    ts_npi = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    ts_addr = datetime(2026, 12, 14, 2, 0, 0, tzinfo=timezone.utc)
    return [
        (
            "network_serving_control",
            {"generation_id": 42, "created_at": ts_net, "schema_name": "network_candidate_abc123"},
        ),
        (
            "network_stats_summary",
            {
                "published_networks_count": 13090,
                "network_provider_memberships_count": 20000000,
                "verified_office_memberships_count": 18500000,
                "network_provider_locations_count": 24000000,
            },
        ),
        ("network_stats_state", {"states_covered_count": 51}),
        ("company_registry", {"companies_count": 126}),
        ("current_edition", {"directory_sources_count": 88}),
        ("npi_result_generation", {"published_at": ts_npi}),
        ("entity_address_result_generation", {"published_at": ts_addr}),
        (
            '"mrf"."npi"',
            {"total_npis_count": 8500000, "individual_npis_count": 6700000, "organization_npis_count": 1800000},
        ),
        (
            "entity_address_unified",
            {
                "unified_provider_locations_count": 58400000,
                "verified_practice_locations_count": 14200000,
                "corroborated_practice_locations_count": 5900000,
            },
        ),
    ]


def _full_fixture_rows() -> list[tuple[str, dict | None]]:
    """Return complete synthetic query fixtures across all serving domains."""
    ts_hosp = datetime(2026, 12, 12, 6, 30, 0, tzinfo=timezone.utc)
    ts_fhir = datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc)
    ts_plan = datetime(2026, 12, 8, 0, 0, 0, tzinfo=timezone.utc)
    ts_claims = datetime(2026, 11, 20, 4, 0, 0, tzinfo=timezone.utc)
    return [
        *_full_network_provider_rows(),
        (
            "hospital_price_current",
            {
                "published_hospitals_count": 4812,
                "priced_services_count": 18000000,
                "standard_charges_count": 42000000,
                "negotiated_rates_count": 950000000,
                "updated_at": ts_hosp,
            },
        ),
        ("plan_formulary", {"aca_formularies_count": 410}),
        ("plan_drug_stats", {"plans_with_drugs": 410, "aca_drug_rows": 2500000}),
        (
            "fhir_formulary_current",
            {
                "fhir_formulary_sources_count": 24,
                "fhir_formularies_count": 320,
                "fhir_drug_rows": 6100000,
                "updated_at": ts_fhir,
            },
        ),
        ("partd_pharmacy_activity_v2", {"active_medicare_pharmacies_count": 62400}),
        ('"mrf"."plan"', {"aca_plans_count": 5607, "plan_years": [2025, 2026], "updated_at": ts_plan}),
        ('"mrf"."issuer"', {"aca_issuers_count": 627}),
        ("plan_search_summary", {"updated_at": ts_plan}),
        ("pricing_procedure", {"procedure_codes_count": 11400}),
        ("pricing_provider_quality_score", {"providers_with_quality_scores_count": 1250000}),
        ("pricing_provider", {"providers_with_claims_count": 1480000, "zip_codes_covered_count": 39100}),
        ("import_run", {"updated_at": ts_claims}),
    ]


@pytest.mark.asyncio
async def test_compute_platform_coverage_summary_full_materialization():
    session = _FakeSession(
        available_relations=_full_fixture_relations(),
        rows_by_fragment=_full_fixture_rows(),
    )
    summary = await pcs.compute_platform_coverage_summary(
        session, db_schema="mrf", reg_schema="mrf_registry", include_heavy_counts=True
    )

    assert summary["schema_version"] == 1
    assert summary["materialized"] is True
    assert summary["networks"]["published_networks_count"] == 13090
    assert summary["networks"]["verified_office_share"] == 0.925
    assert summary["networks"]["states_covered_count"] == 51
    assert summary["networks"]["companies_count"] == 126
    assert summary["networks"]["directory_sources_count"] == 88
    assert summary["networks"]["generation_id"] == 42
    assert summary["providers"]["total_npis_count"] == 8500000
    assert summary["providers"]["unified_provider_locations_count"] == 58400000
    assert summary["providers"]["verified_practice_locations_count"] == 14200000
    assert summary["providers"]["corroborated_practice_locations_count"] == 5900000
    executed_sql = "\n".join(sql for sql, _ in session.executed_sql)
    assert "multi_source_confirmed IS TRUE" in executed_sql
    assert "confidence_score >= 45" in executed_sql
    assert summary["hospitals"]["published_hospitals_count"] == 4812
    assert summary["hospitals"]["negotiated_rates_count"] == 950000000
    assert summary["formularies"]["total_formularies_count"] == 730
    assert summary["formularies"]["drug_coverage_rows_count"] == 8600000
    assert summary["formularies"]["active_medicare_pharmacies_count"] == 62400
    assert summary["marketplace"]["aca_plans_count"] == 5607
    assert summary["marketplace"]["plan_years"] == [2025, 2026]
    assert summary["claims"]["procedure_codes_count"] == 11400
    assert summary["claims"]["zip_codes_covered_count"] == 39100
    assert summary["freshness"]["latest_updated_at"] == "2026-12-14T02:00:00Z"


@pytest.mark.asyncio
async def test_load_never_live_counts_when_summary_row_missing(monkeypatch):
    pcs.clear_platform_coverage_summary_cache()

    async def fake_epochs(_session):
        return {"network_catalog": "epoch-1"}

    monkeypatch.setattr(pcs, "get_serving_epochs", fake_epochs)
    session = _FakeSession(
        available_relations=_full_fixture_relations(),
        rows_by_fragment=_full_fixture_rows(),
    )

    summary = await pcs.load_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")

    assert summary["materialized"] is False
    assert summary["networks"]["published_networks_count"] is None
    assert summary["providers"]["total_npis_count"] is None
    assert summary["hospitals"]["published_hospitals_count"] is None
    assert len(session.executed_sql) == 1
    assert session.executed_sql[0][1]["rel"] == '"mrf"."platform_coverage_summary"'
    pcs.clear_platform_coverage_summary_cache()


@pytest.mark.asyncio
async def test_compute_skips_heavy_tables_when_disabled():
    session = _FakeSession(
        available_relations={
            "mrf.npi",
            "mrf.entity_address_unified",
            "mrf.pricing_provider",
            "mrf.hospital_price_current",
        },
        rows_by_fragment=[
            (
                "hospital_price_current",
                {
                    "published_hospitals_count": 120,
                    "priced_services_count": 5000,
                    "standard_charges_count": 9000,
                    "negotiated_rates_count": 80000,
                    "updated_at": datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc),
                },
            )
        ],
    )

    summary = await pcs.compute_platform_coverage_summary(
        session, db_schema="mrf", reg_schema="mrf_registry", include_heavy_counts=False
    )

    executed_queries = "\n".join(sql for sql, _ in session.executed_sql)
    assert '"mrf"."npi"' not in executed_queries
    assert '"mrf"."entity_address_unified"' not in executed_queries
    assert '"mrf"."pricing_provider"' not in executed_queries
    assert summary["materialized"] is False
    assert summary["providers"]["total_npis_count"] is None
    assert summary["networks"]["published_networks_count"] is None
    assert summary["hospitals"]["published_hospitals_count"] == 120


@pytest.mark.asyncio
async def test_load_uses_persisted_row_and_epoch_cache(monkeypatch):
    pcs.clear_platform_coverage_summary_cache()
    epoch_by_key = {"value": "epoch-1"}

    async def fake_epochs(_session):
        return {"network_catalog": epoch_by_key["value"]}

    monkeypatch.setattr(pcs, "get_serving_epochs", fake_epochs)

    persisted_by_field = {
        "schema_version": 1,
        "computed_at": "2026-12-14T10:00:00Z",
        "materialized": True,
        "networks": {"published_networks_count": 500},
    }
    session = _FakeSession(
        available_relations={"mrf.platform_coverage_summary"},
        rows_by_fragment=[
            (
                "platform_coverage_summary",
                {
                    "payload_json": json.dumps(persisted_by_field),
                    "computed_at": datetime(2026, 12, 14, 10, 0, 0, tzinfo=timezone.utc),
                },
            )
        ],
    )

    first = await pcs.load_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")
    second = await pcs.load_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")
    assert first == persisted_by_field
    assert second == persisted_by_field
    first_query_count = len(session.executed_sql)

    epoch_by_key["value"] = "epoch-2"
    third = await pcs.load_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")
    assert third == persisted_by_field
    assert len(session.executed_sql) > first_query_count
    pcs.clear_platform_coverage_summary_cache()


@pytest.mark.asyncio
async def test_refresh_persists_upsert_and_clears_cache(monkeypatch):
    pcs.clear_platform_coverage_summary_cache()

    async def fake_epochs(_session):
        return {"plans": "abc"}

    monkeypatch.setattr(pcs, "get_serving_epochs", fake_epochs)
    session = _FakeSession(available_relations=set(), rows_by_fragment=[])

    summary = await pcs.refresh_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")

    assert summary["materialized"] is True
    upsert_calls = [sql for sql, _ in session.executed_sql if "INSERT INTO" in sql]
    assert len(upsert_calls) == 1
    assert "ON CONFLICT (summary_key) DO UPDATE" in upsert_calls[0]


@pytest.mark.asyncio
async def test_platform_summary_endpoints(monkeypatch):
    app = Sanic("test-platform-coverage")
    app.blueprint(coverage_endpoint.blueprint)
    session = _FakeSession(available_relations=set(), rows_by_fragment=[])

    @app.on_request
    async def attach_session(request):
        request.ctx.sa_session = session

    async def fake_load(_session):
        return {"schema_version": 1, "materialized": True, "networks": {"published_networks_count": 7}}

    async def fake_refresh(_session):
        return {"schema_version": 1, "materialized": True, "networks": {"published_networks_count": 9}}

    monkeypatch.setattr(pcs, "load_platform_coverage_summary", fake_load)
    monkeypatch.setattr(pcs, "refresh_platform_coverage_summary", fake_refresh)
    monkeypatch.setenv("HLTHPRT_REGISTRY_CONTROL_API_TOKEN", "secret-token")

    _, get_resp = await app.asgi_client.get("/v1/coverage/platform/summary")
    assert get_resp.status == 200
    assert get_resp.json["networks"]["published_networks_count"] == 7
    assert "max-age=60" in get_resp.headers["cache-control"]

    _, unauth_resp = await app.asgi_client.post("/v1/coverage/platform/summary/refresh")
    assert unauth_resp.status == 403

    _, refresh_resp = await app.asgi_client.post(
        "/v1/coverage/platform/summary/refresh",
        headers={"Authorization": "Bearer secret-token"},
    )
    assert refresh_resp.status == 201
    assert refresh_resp.json["networks"]["published_networks_count"] == 9
    assert session.commits == 1


def test_platform_coverage_migration_has_no_foreign_keys_or_triggers():
    migration_path = (
        Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20261214010000_platform_coverage_summary.py"
    )
    source = migration_path.read_text(encoding="utf-8")
    assert "FOREIGN KEY" not in source.upper()
    assert "TRIGGER" not in source.upper()
    assert "CREATE FUNCTION" not in source.upper()
    spec = importlib.util.spec_from_file_location("migration_platform_coverage", migration_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.revision == "20261214010000_platform_coverage_summary"
    assert module.down_revision == "20261213030000_preserve_compound_suite_display"


@pytest.mark.asyncio
async def test_relation_probe_quotes_mixed_case_schema_and_corroborated_filters_practice_types():
    session = _FakeSession(
        available_relations={'"TenantA"."entity_address_unified"'},
        rows_by_fragment=[
            (
                '"TenantA"."entity_address_unified"',
                {
                    "unified_provider_locations_count": 100,
                    "verified_practice_locations_count": 40,
                    "corroborated_practice_locations_count": 25,
                },
            )
        ],
    )
    summary = await pcs.compute_platform_coverage_summary(
        session, db_schema="TenantA", reg_schema="TenantReg", include_heavy_counts=True
    )
    assert summary["providers"]["corroborated_practice_locations_count"] == 25
    probe_rels = [params["rel"] for sql, params in session.executed_sql if "to_regclass(:rel)" in sql]
    assert '"TenantA"."entity_address_unified"' in probe_rels
    addr_queries = [sql for sql, _ in session.executed_sql if "corroborated_practice_locations_count" in sql]
    assert len(addr_queries) == 1
    assert "type IN ('primary', 'secondary', 'practice', 'site') AND multi_source_confirmed IS TRUE" in addr_queries[0]


@pytest.mark.asyncio
async def test_refresh_propagates_sql_error_without_overwriting_persisted_row(monkeypatch):
    from sqlalchemy.exc import OperationalError

    async def fake_epochs(_session):
        return {"plans": "abc"}

    monkeypatch.setattr(pcs, "get_serving_epochs", fake_epochs)

    class _FailingHospitalSession(_FakeSession):
        async def execute(self, statement, params=None):
            sql_text = str(statement)
            if "hospital_price_current" in sql_text and "to_regclass" not in sql_text:
                raise OperationalError("SELECT", {}, Exception("statement timeout"))
            return await super().execute(statement, params)

    session = _FailingHospitalSession(available_relations={"mrf.hospital_price_current"}, rows_by_fragment=[])
    with pytest.raises(OperationalError):
        await pcs.refresh_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")
    assert not any("INSERT INTO" in sql for sql, _ in session.executed_sql)


@pytest.mark.asyncio
async def test_load_does_not_cache_pre_clear_row_after_concurrent_invalidation(monkeypatch):
    pcs.clear_platform_coverage_summary_cache()

    async def fake_epochs(_session):
        return {"plans": "stable-epoch"}

    monkeypatch.setattr(pcs, "get_serving_epochs", fake_epochs)

    old_summary_by_field = {"schema_version": 1, "computed_at": "2026-12-14T10:00:00Z", "materialized": True}
    new_summary_by_field = {"schema_version": 1, "computed_at": "2026-12-14T10:05:00Z", "materialized": True}
    read_calls = [0]

    async def fake_read(_session, *, db_schema=None):
        read_calls[0] += 1
        if read_calls[0] == 1:
            pcs.clear_platform_coverage_summary_cache()
            return dict(old_summary_by_field)
        return dict(new_summary_by_field)

    monkeypatch.setattr(pcs, "read_persisted_platform_coverage_summary", fake_read)
    session = _FakeSession(available_relations={"mrf.platform_coverage_summary"}, rows_by_fragment=[])

    first = await pcs.load_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")
    second = await pcs.load_platform_coverage_summary(session, db_schema="mrf", reg_schema="mrf_registry")
    assert first == old_summary_by_field
    assert second == new_summary_by_field
    assert read_calls[0] == 2
    pcs.clear_platform_coverage_summary_cache()


@pytest.mark.asyncio
async def test_run_cli_uses_db_connect_and_disconnect(monkeypatch, capsys):
    from db import connection as db_connection

    events: list[str] = []
    session = _FakeSession(available_relations=set(), rows_by_fragment=[])

    class _FakeDatabase:
        async def connect(self) -> None:
            events.append("connect")

        async def disconnect(self) -> None:
            events.append("disconnect")

        @contextlib.asynccontextmanager
        async def session(self):
            events.append("session")
            yield session

    async def fake_refresh(_session):
        events.append("refresh")
        return {"schema_version": 1, "materialized": True}

    monkeypatch.setattr(db_connection, "db", _FakeDatabase())
    monkeypatch.setattr(pcs, "refresh_platform_coverage_summary", fake_refresh)

    await pcs._run_cli()

    assert events == ["connect", "session", "refresh", "disconnect"]
    assert session.commits == 1
    assert json.loads(capsys.readouterr().out) == {"materialized": True, "schema_version": 1}


def test_canonical_us_state_code_sql_normalizes_states():
    from process.network_stats_sql import (
        US_JURISDICTION_STATE_CODES,
        canonical_us_state_code_sql,
        office_stage_sql,
        office_stream_query_sql,
    )

    assert len(US_JURISDICTION_STATE_CODES) == 56
    assert {"ME", "DC", "PR", "VI", "GU", "MP", "AS"}.issubset(set(US_JURISDICTION_STATE_CODES))
    assert not {"AA", "AE", "AP"} & set(US_JURISDICTION_STATE_CODES)

    sql_expr = canonical_us_state_code_sql("g.state_name")
    assert "WHEN 'MAINE' THEN 'ME'" in sql_expr
    assert "WHEN 'PUERTO RICO' THEN 'PR'" in sql_expr
    assert "WHEN 'AP'" not in sql_expr
    assert "WHEN 'AE'" not in sql_expr
    assert "WHEN 'AA'" not in sql_expr

    stream_sql = office_stream_query_sql('"mrf"."geo"', "NULL::text", "")
    stage_sql = office_stage_sql("net_cand", '"mrf"."geo"', "NULL::text", "")
    assert sql_expr in stream_sql
    assert sql_expr in stage_sql


@pytest.mark.asyncio
async def test_compute_summary_excludes_future_dataset_timestamps():
    past_ts = datetime(2026, 10, 27, 0, 34, 14, tzinfo=timezone.utc)
    future_ts = datetime(2099, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    assert pcs._max_utc(past_ts, future_ts, upper_bound=datetime(2026, 12, 15, tzinfo=timezone.utc)) == (
        "2026-10-27T00:34:14Z"
    )
    assert pcs._max_utc(future_ts, upper_bound=datetime(2026, 12, 15, tzinfo=timezone.utc)) is None

    session = _FakeSession(
        available_relations={"mrf.plan", "mrf.issuer", "mrf.plan_search_summary", "mrf.hospital_price_current"},
        rows_by_fragment=[
            ('FROM "mrf"."plan"', {"aca_plans_count": 10, "plan_years": [2026, 2027], "updated_at": future_ts}),
            ('FROM "mrf"."issuer"', {"aca_issuers_count": 2}),
            ('FROM "mrf"."plan_search_summary"', {"updated_at": future_ts}),
            ('FROM "mrf"."hospital_price_current"', {"published_hospitals_count": 5, "updated_at": past_ts}),
        ],
    )
    summary = await pcs.compute_platform_coverage_summary(
        session, db_schema="mrf", reg_schema="mrf_registry", include_heavy_counts=False
    )
    plan_queries = [sql for sql, _ in session.executed_sql if 'FROM "mrf"."plan"' in sql]
    assert plan_queries and "FILTER (WHERE last_updated_on <= now())" in plan_queries[0]
    summary_queries = [sql for sql, _ in session.executed_sql if 'FROM "mrf"."plan_search_summary"' in sql]
    assert summary_queries and "FILTER (WHERE updated_at <= now())" in summary_queries[0]
    assert summary["marketplace"]["updated_at"] is None
    assert summary["freshness"]["domains"]["marketplace"] is None
    assert summary["freshness"]["domains"]["hospitals"] == "2026-10-27T00:34:14Z"
    assert summary["freshness"]["latest_updated_at"] == "2026-10-27T00:34:14Z"


@pytest.mark.asyncio
async def test_compute_summary_keeps_past_timestamp_with_future_peer():
    plan_ts = datetime(2026, 10, 26, 0, 0, 0, tzinfo=timezone.utc)
    npi_ts = datetime(2026, 12, 7, 15, 1, 14, tzinfo=timezone.utc)
    formulary_ts = datetime(2026, 8, 15, 6, 28, 51, tzinfo=timezone.utc)
    future_ts = datetime(2099, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    session = _FakeSession(
        available_relations={
            "mrf.plan",
            "mrf.issuer",
            "mrf.plan_search_summary",
            "mrf.npi_result_generation",
            "mrf.entity_address_result_generation",
            "mrf.plan_formulary",
            "mrf.fhir_formulary_current",
            "mrf.fhir_formulary_dataset",
            "mrf.partd_formulary_snapshot_v2",
        },
        rows_by_fragment=[
            ('FROM "mrf"."plan"', {"aca_plans_count": 10, "plan_years": [2026, 2027], "updated_at": plan_ts}),
            ('FROM "mrf"."issuer"', {"aca_issuers_count": 2}),
            ('FROM "mrf"."plan_search_summary"', {"updated_at": future_ts}),
            ('FROM "mrf"."npi_result_generation"', {"published_at": npi_ts}),
            ('FROM "mrf"."entity_address_result_generation"', {"published_at": future_ts}),
            ('FROM "mrf"."plan_formulary"', {"aca_formularies_count": 100}),
            ('FROM "mrf"."partd_formulary_snapshot_v2"', {"updated_at": formulary_ts}),
            (
                'FROM "mrf"."fhir_formulary_current"',
                {
                    "fhir_formulary_sources_count": 2,
                    "fhir_formularies_count": 10,
                    "fhir_drug_rows": 50,
                    "updated_at": future_ts,
                },
            ),
        ],
    )
    summary = await pcs.compute_platform_coverage_summary(
        session, db_schema="mrf", reg_schema="mrf_registry", include_heavy_counts=False
    )
    assert summary["marketplace"]["updated_at"] == "2026-10-26T00:00:00Z"
    assert summary["providers"]["updated_at"] == "2026-12-07T15:01:14Z"
    assert summary["formularies"]["updated_at"] == "2026-08-15T06:28:51Z"
    assert summary["freshness"]["latest_updated_at"] == "2026-12-07T15:01:14Z"
