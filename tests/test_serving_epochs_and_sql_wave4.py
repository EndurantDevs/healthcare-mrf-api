# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for portable serving epochs, hot-path SQL rewrites, and duplicate primary index skips."""

from __future__ import annotations

import asyncio
import datetime as dt
import importlib
import json
import re
from contextlib import asynccontextmanager
from types import MappingProxyType, SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic import Blueprint, Sanic
from sqlalchemy import Column, Integer, MetaData, PrimaryKeyConstraint, String, Table
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import asyncpg as asyncpg_dialect
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from api import formulary_fhir_catalog_sql as catalog_sql
from api import formulary_fhir_drug_sql as drug_sql
from api import hospital_price_status, serving_epochs
from api.endpoint import clinical, geo, plan, reports
from api.endpoint import serving_epochs as serving_epochs_endpoint
from api.formulary_fhir_drug_values import FHIRFormularyDrugFilters
from db.maintenance import has_matching_primary_key
from process import hospital_hpt_registry
from process import registry_serving_organization_read as org_read

_HEX16_RE = re.compile(r"^[0-9a-f]{16}$")
_CUSTODY_TOKENS = (
    "pg_class",
    "relfilenode",
    "relowner",
    "relacl",
    "has_table_privilege",
    "::oid",
    "relation_oids",
)
_REF_FAMILIES = (
    "cms-doctors",
    "mrf",
    "plan-attributes",
    "provider-quality",
    "places-zcta",
    "lodes",
    "facility-anchors",
    "medicare-enrollment",
    "pharmacy-economics",
    "nucc",
    "geo",
    "geo-census",
    "tiger",
    "label",
    "terminology-synonyms",
)
_UUID_A = "11111111-1111-4111-8111-111111111111"
_UUID_B = "22222222-2222-4222-8222-222222222222"


class _MappingResult:
    def __init__(self, row=None, rows=None, scalar_value=None):
        self._row = row
        self._rows = list(rows or ())
        self._scalar = scalar_value

    def mappings(self):
        return self

    def one(self):
        return self._row

    def all(self):
        return list(self._rows)

    def first(self):
        return self._rows[0] if self._rows else self._row

    def scalar(self):
        return self._scalar

    def __iter__(self):
        return iter(self._rows)


class _FakeEpochSession:
    def __init__(self, *, bind=None, present_keys=(), raw_by_key=None, deny_keys=(), deny_probe_keys=()):
        self._bind = bind
        self.present_keys = set(present_keys)
        self.raw_by_key = dict(raw_by_key or {})
        self.deny_keys = set(deny_keys)
        self.deny_probe_keys = set(deny_probe_keys)
        self.executed: list[tuple[str, dict | None]] = []
        self._savepoint_depth = 0
        self.aborted = False

    def get_bind(self):
        return self._bind

    @asynccontextmanager
    async def begin_nested(self):
        if self.aborted:
            raise ProgrammingError("SAVEPOINT", None, SimpleNamespace(sqlstate="25P02"))
        self._savepoint_depth += 1
        try:
            yield
        except SQLAlchemyError:
            # Rolled back to savepoint; outer transaction stays usable.
            raise
        finally:
            self._savepoint_depth -= 1

    def _raise_pg_error(self, sql: str, params: dict | None, sqlstate: str) -> None:
        if self._savepoint_depth == 0:
            self.aborted = True
        raise ProgrammingError(sql, params, SimpleNamespace(sqlstate=sqlstate))

    async def execute(self, statement, params=None):
        sql = str(statement)
        self.executed.append((sql, dict(params) if params else None))
        if self.aborted:
            raise ProgrammingError(sql, params, SimpleNamespace(sqlstate="25P02"))
        if "to_regclass(:rel)" in sql:
            rel_name = (params or {})["rel"]
            known_by_key = serving_epochs._candidate_relations("mrf", "mrf", "tax_pub_control")
            if any(rel_name == known_by_key.get(key) for key in self.deny_probe_keys):
                self._raise_pg_error(sql, params, "42501")
            return _MappingResult(scalar_value=any(rel_name == known_by_key.get(key) for key in self.present_keys))
        if "to_regclass(" in sql:
            if any(f"rel_{key}" in (params or {}) for key in self.deny_probe_keys):
                self._raise_pg_error(sql, params, "42501")
            presence_by_key = {
                key.removeprefix("rel_"): (key.removeprefix("rel_") in self.present_keys) for key in (params or {})
            }
            return _MappingResult(row=presence_by_key)
        for denied in self.deny_keys:
            if f"AS {denied}" in sql or (denied == "tax_pub_state" and "procedure_taxonomy_publication" in sql):
                self._raise_pg_error(sql, params, "42501")
        if sql.endswith(")"):
            if "npi_result_generation" in sql:
                return _MappingResult(scalar_value=self.raw_by_key.get("npi_gen"))
            return _MappingResult(scalar_value=None)
        return _MappingResult(row=dict(self.raw_by_key))


class _FakeAsyncSession(AsyncSession):
    """Subclass of AsyncSession returning scripted results without a live connection."""

    def __init__(self, bind, responses):
        self._fake_bind = bind
        self._responses = list(responses)
        self.executed: list[tuple[object, object]] = []

    def get_bind(self, **_kwargs):
        return self._fake_bind

    async def execute(self, statement, params=None, **_kwargs):
        self.executed.append((statement, params))
        return self._responses.pop(0)


def _baseline_raw_inputs() -> dict[str, object]:
    """Return synthetic logical serving-pointer rows for every epoch domain."""
    gen_fields = [_UUID_A, 1, _UUID_B, 1, "2026-01-01T00:00:00.000000Z"]
    ref_by_family = {family: list(gen_fields) for family in _REF_FAMILIES}
    return {
        "npi_gen": json.dumps([*gen_fields, "pub-1", 1]),
        "addr_gen": json.dumps(gen_fields),
        "addr_alias": json.dumps([5]),
        "pd_editions": json.dumps([["ep-1", "ds-1", "directory_edition_a"]]),
        "pd_profile_gen": json.dumps(["gen-1", 3, 4, "a" * 64]),
        "cms_npd_release": json.dumps([["rel-1", "cms_npd_rel_1", "2026-01-03T00:00:00.000000Z"]]),
        "ref_family": json.dumps(ref_by_family),
        "net_serving": json.dumps([10, 7, "meta-1", "b" * 64]),
        "reg_rev": json.dumps([7]),
        "plan_summary": json.dumps([120, "2026-01-05T00:00:00.000000"]),
        "proc_tax_signal": json.dumps([40, "2026-01-06T00:00:00.000000", "mrf.pricing_provider_procedure"]),
        "ptg2_snapshot": json.dumps([["live", "snap-1", "2026-01-06T00:00:00.000000"]]),
        "ptg2_source": json.dumps([2, "2026-01-06T00:00:00.000000", [["src-a", "snap-a"]]]),
        "ptg2_plan_source": json.dumps([12, "2026-01-06T00:00:00.000000"]),
        "rx_rollup": json.dumps([90, "mrf.pricing_provider_prescription"]),
        "fhir_formulary": json.dumps([["src-1", "ds-1", 1, "2026-01-07T00:00:00.000000Z"]]),
        "hospital_prices": json.dumps([5, "15", "2026-01-08T00:00:00.000000Z"]),
        "hospital_pricing_analytics": json.dumps([3, "2026-01-08T01:00:00.000000Z"]),
        "partd_snapshot": json.dumps([["partd-1", "active", "2026-01-09T00:00:00.000000"]]),
        "license_snapshot": json.dumps([["lic-1", "active", "2026-01-10T00:00:00.000000"]]),
        "code_sets_gen": json.dumps(gen_fields),
        "ms_drg_gen": json.dumps(gen_fields),
        "import_run": json.dumps({"claims-pricing": ["run-1", "2026-01-12T00:00:00.000000"]}),
    }


def _sample_company_snapshot(company_id: str) -> dict[str, object]:
    record_by_field = {
        "company_id": company_id,
        "display_name": "Synthetic Co",
        "display_name_origin": "manual",
        "roles": ["issuer"],
        "aliases": ["Syn"],
        "archived": False,
        "revision": 1,
        "role_assertions": [],
        "identifier_assertions": [],
        "group_assertions": [],
    }
    entries = [{"record_kind": "company", "record_key": company_id, "record_json": record_by_field, "doc_bytes": 128}]
    return {"bounded": True, "rows_json": json.dumps(entries)}


def test_compute_domain_epochs_deterministic_and_propagates():
    base_by_key = _baseline_raw_inputs()
    first = serving_epochs.compute_domain_epochs(base_by_key)
    assert first == serving_epochs.compute_domain_epochs(base_by_key)
    assert tuple(first.keys()) == serving_epochs.SERVING_EPOCH_DOMAINS
    assert all(_HEX16_RE.fullmatch(digest) for digest in first.values())
    assert len(set(first.values())) == len(serving_epochs.SERVING_EPOCH_DOMAINS)

    payload_text = json.dumps(serving_epochs.serving_epochs_payload(first))
    for leaked in ("mrf", "directory_edition_a", "cms_npd_rel_1", "npi_result_generation", "snap-1"):
        assert leaked not in payload_text

    addr_by_key = dict(base_by_key, addr_alias=json.dumps([6]))
    after_addr = serving_epochs.compute_domain_epochs(addr_by_key)
    for changed in ("address", "geo", "pharmacies", "site_intelligence"):
        assert after_addr[changed] != first[changed]
    assert after_addr["npi"] == first["npi"]
    assert after_addr["codes"] == first["codes"]

    patch_by_domain = {
        "npi": {"npi_gen": json.dumps([_UUID_A, 2, _UUID_B, 2, "2026-01-01T00:00:00.000000Z", "pub-2", 2])},
        "provider_directory": {"pd_editions": json.dumps([["ep-1", "ds-2", "directory_edition_b"]])},
        "network_catalog": {"reg_rev": json.dumps([8])},
        "plans": {"plan_summary": json.dumps([121, "2026-01-05T00:00:00.000000"])},
        "pricing_claims": {"ptg2_plan_source": json.dumps([13, "2026-01-06T00:00:00.000000"])},
        "drug_claims": {"rx_rollup": json.dumps([91, "mrf.pricing_provider_prescription"])},
        "quality": {"import_run": json.dumps({"provider-quality": ["run-q2", "2026-02-01T00:00:00.000000"]})},
        "fhir_formulary": {"fhir_formulary": json.dumps([["src-1", "ds-2", 2, "2026-02-01T00:00:00.000000Z"]])},
        "hospital_prices": {"hospital_prices": json.dumps([5, "16", "2026-02-01T00:00:00.000000Z"])},
        "hospital_pricing_analytics": {
            "hospital_pricing_analytics": json.dumps([3, "2026-02-01T01:00:00.000000Z"]),
        },
        "pharmacies": {"partd_snapshot": json.dumps([["partd-2", "active", "2026-02-01T00:00:00.000000"]])},
        "codes": {"ms_drg_gen": json.dumps([_UUID_A, 2, _UUID_B, 2, "2026-02-01T00:00:00.000000Z"])},
    }
    for domain, patch in patch_by_domain.items():
        mutated = serving_epochs.compute_domain_epochs({**base_by_key, **patch})
        assert mutated[domain] != first[domain]


@pytest.mark.parametrize(
    ("family", "affected"),
    [
        ("claims-pricing", {"pricing_claims", "site_intelligence", "codes"}),
        ("drug-claims", {"drug_claims", "codes"}),
        ("clinical-reference", {"codes"}),
    ],
)
def test_writer_generation_changes_only_its_serving_domains(family, affected):
    raw = _baseline_raw_inputs()
    original = serving_epochs.compute_domain_epochs(raw)
    assert serving_epochs.compute_domain_epochs({**raw, "writer_generations": None}) == original
    previous_by_family = {"claims-pricing": _UUID_A, "drug-claims": _UUID_A, "clinical-reference": _UUID_A}
    restored = serving_epochs.compute_domain_epochs({**raw, "writer_generations": previous_by_family})
    next_by_family = {**previous_by_family, family: _UUID_B}
    published = serving_epochs.compute_domain_epochs({**raw, "writer_generations": next_by_family})
    assert {domain for domain in restored if published[domain] != restored[domain]} == affected


@pytest.mark.asyncio
async def test_serving_epochs_sql_caches_and_handles_missing(monkeypatch):
    serving_epochs.clear_serving_epochs_cache()
    monkeypatch.setenv("HLTHPRT_PRICING_TAXONOMY_PUBLICATION_SCHEMA", "tax_pub")
    relation_by_key = serving_epochs._candidate_relations("mrf", "mrf", "tax_pub_control")

    session_a = _FakeEpochSession(bind=object(), present_keys=relation_by_key.keys(), raw_by_key=_baseline_raw_inputs())
    epochs_a1 = await serving_epochs.get_serving_epochs(session_a)
    assert len(session_a.executed) == 2
    combined_sql = "\n".join(sql for sql, _ in session_a.executed).lower()
    assert all(token not in combined_sql for token in _CUSTODY_TOKENS)
    assert '"tax_pub_control"."procedure_taxonomy_publication"' in session_a.executed[1][0]
    assert '"mrf"."pricing_provider_rx_rollup"' in session_a.executed[1][0]

    assert await serving_epochs.get_serving_epochs(session_a) == epochs_a1
    assert len(session_a.executed) == 2

    empty_session = _FakeEpochSession(bind=object(), present_keys=(), raw_by_key={})
    empty_epochs = await serving_epochs.get_serving_epochs(empty_session)
    assert len(empty_session.executed) == 1
    assert all(_HEX16_RE.fullmatch(digest) for digest in empty_epochs.values())
    assert empty_epochs != epochs_a1

    monkeypatch.setenv("HLTHPRT_SERVING_EPOCHS_CACHE_TTL_SECONDS", "0")
    await serving_epochs.get_serving_epochs(session_a)
    assert len(session_a.executed) == 3

    denied_session = _FakeEpochSession(
        bind=object(),
        present_keys={"npi_gen", "tax_pub_state"},
        raw_by_key={"npi_gen": _baseline_raw_inputs()["npi_gen"]},
        deny_keys={"tax_pub_state"},
    )
    denied_epochs = await serving_epochs.get_serving_epochs(denied_session)
    assert not denied_session.aborted
    assert denied_epochs["npi"] == epochs_a1["npi"]

    denied_probe_session = _FakeEpochSession(
        bind=object(),
        present_keys={"npi_gen", "tax_pub_state"},
        raw_by_key={"npi_gen": _baseline_raw_inputs()["npi_gen"]},
        deny_probe_keys={"tax_pub_state"},
    )
    denied_probe_epochs = await serving_epochs.get_serving_epochs(denied_probe_session)
    assert not denied_probe_session.aborted
    assert denied_probe_epochs["npi"] == epochs_a1["npi"]


@pytest.mark.asyncio
async def test_serving_epochs_endpoint_headers_and_unavailable():
    app = Sanic("test-serving-epochs-route")
    app.blueprint(Blueprint.group([serving_epochs_endpoint.blueprint], version_prefix="/api/v"))
    fake_session = _FakeEpochSession(bind=object(), present_keys={"npi_gen"}, raw_by_key=_baseline_raw_inputs())
    session_flags = [True]

    @app.on_request
    async def _attach(request):
        request.ctx.sa_session = fake_session if session_flags[0] else None

    _req, ok_resp = await app.asgi_client.get("/api/v1/serving-epochs")
    assert ok_resp.status == 200
    assert ok_resp.headers["cache-control"] == "no-store"
    body = json.loads(ok_resp.body)
    assert body["version"] == 1
    assert set(body["epochs"]) == set(serving_epochs.SERVING_EPOCH_DOMAINS)
    assert all(_HEX16_RE.fullmatch(digest) for digest in body["epochs"].values())

    session_flags[0] = False
    _req, err_resp = await app.asgi_client.get("/api/v1/serving-epochs")
    assert err_resp.status == 503
    assert err_resp.headers["cache-control"] == "no-store"


def test_serving_epochs_payload_code_epoch(monkeypatch):
    base_epochs = serving_epochs.compute_domain_epochs(_baseline_raw_inputs())
    monkeypatch.delenv("HLTHPRT_RUNTIME_IMAGE_IDENTITY", raising=False)
    unset_payload = serving_epochs.serving_epochs_payload(base_epochs)
    assert "code_epoch" not in unset_payload

    monkeypatch.setenv("HLTHPRT_RUNTIME_IMAGE_IDENTITY", "registry.example/app@sha256:" + ("a" * 64))
    first_payload = serving_epochs.serving_epochs_payload(base_epochs)
    assert _HEX16_RE.fullmatch(first_payload["code_epoch"])
    assert "registry.example" not in json.dumps(first_payload)
    assert first_payload["epochs"] == unset_payload["epochs"]

    monkeypatch.setenv("HLTHPRT_RUNTIME_IMAGE_IDENTITY", "registry.example/app@sha256:" + ("b" * 64))
    second_payload = serving_epochs.serving_epochs_payload(base_epochs)
    assert _HEX16_RE.fullmatch(second_payload["code_epoch"])
    assert second_payload["code_epoch"] != first_payload["code_epoch"]


def test_organization_cache_ttl_and_snapshot_key(monkeypatch):
    monkeypatch.delenv("HLTHPRT_REGISTRY_ORGANIZATION_CACHE_TTL_SECONDS", raising=False)
    assert org_read._organization_cache_ttl() == 21600.0
    monkeypatch.setenv("HLTHPRT_REGISTRY_ORGANIZATION_CACHE_TTL_SECONDS", "0")
    assert org_read._organization_cache_ttl() == 0.0

    m1 = SimpleNamespace(
        approved_custom_revision=1, source_generations={"fhir_catalog": "g1"}, manifest_sha256="a" * 64
    )
    m2 = SimpleNamespace(
        approved_custom_revision=1, source_generations={"fhir_catalog": "g1"}, manifest_sha256="b" * 64
    )
    m_legacy = SimpleNamespace(approved_custom_revision=1, source_generations={"fhir_catalog": "g1"})
    assert org_read._snapshot_cache_key("reg", m1) != org_read._snapshot_cache_key("reg", m2)
    assert org_read._snapshot_cache_key("reg", m_legacy)[-1] == ""


@pytest.mark.asyncio
async def test_organization_snapshot_singleflight_and_deepcopy(monkeypatch):
    monkeypatch.delenv("HLTHPRT_REGISTRY_ORGANIZATION_CACHE_TTL_SECONDS", raising=False)
    manifest = SimpleNamespace(
        generation_id=9, approved_custom_revision=4, source_generations={"fhir_catalog": "g1"}, manifest_sha256="c" * 64
    )
    started = asyncio.Event()
    release = asyncio.Event()
    fetch_calls = [0]

    async def slow_fetchrow(*_args):
        fetch_calls[0] += 1
        started.set()
        await release.wait()
        return _sample_company_snapshot(_UUID_A)

    connection = SimpleNamespace(fetchrow=slow_fetchrow)
    monkeypatch.setattr(org_read, "_catalog_manifest", AsyncMock(return_value=manifest))
    monkeypatch.setattr(org_read, "effective_catalog_organizations_sql", AsyncMock(return_value="(SELECT 1)"))

    query = org_read.RegistryOrganizationCatalogQuery("company", (_UUID_A,), limit=10, offset=0)
    task_1 = asyncio.create_task(
        org_read.read_registry_serving_organizations(connection, query, control_schema="reg", manifest=manifest)
    )
    await started.wait()
    task_2 = asyncio.create_task(
        org_read.read_registry_serving_organizations(connection, query, control_schema="reg", manifest=manifest)
    )
    await asyncio.sleep(0.01)
    release.set()
    page_1, page_2 = await asyncio.gather(task_1, task_2)
    assert fetch_calls == [1]
    assert page_1 == page_2

    page_1["items"][0]["aliases"].append("MUTATED")
    page_3 = await org_read.read_registry_serving_organizations(
        connection, query, control_schema="reg", manifest=manifest
    )
    assert page_3["items"][0]["aliases"] == ["Syn"]


@pytest.mark.asyncio
async def test_organization_unbounded_snapshot_restores_company_pushdown(monkeypatch):
    manifest = SimpleNamespace(
        generation_id=9, approved_custom_revision=4, source_generations={"fhir_catalog": "g1"}, manifest_sha256="c" * 64
    )
    seen_pushdowns: list[object] = []

    async def fake_effective_sql(_conn, _manifest, _schema, *, company_ids=None):
        seen_pushdowns.append(company_ids)
        return "(SELECT 1)"

    monkeypatch.setattr(org_read, "effective_catalog_organizations_sql", fake_effective_sql)
    unbounded_conn = SimpleNamespace(fetchrow=AsyncMock(return_value={"bounded": False, "rows_json": None}))
    query = org_read.RegistryOrganizationCatalogQuery("company", (_UUID_A,), limit=10, offset=0)
    page, sql_expr = await org_read._try_snapshot_organization_page(
        unbounded_conn, "reg", manifest, query, None, (_UUID_A,), (), ()
    )
    assert page is None and sql_expr == "(SELECT 1)"
    assert seen_pushdowns == [None, (_UUID_A,)]


@pytest.mark.asyncio
async def test_clinical_relationship_predicate_and_cached_page(monkeypatch):
    monkeypatch.setattr(clinical, "is_restricted_terminology_public_enabled", lambda: False)
    pair_filters = clinical._restricted_pair_filters(
        clinical.relationship_table.c.from_system,
        clinical.relationship_table.c.to_system,
    )
    compiled_filters = [
        str(expr.compile(dialect=asyncpg_dialect.dialect(), compile_kwargs={"render_postcompile": True}))
        for expr in pair_filters
    ]
    assert compiled_filters == [
        "upper(mrf.code_relationship.from_system) != 'SNOMEDCT_US'",
        "upper(mrf.code_relationship.to_system) != 'SNOMEDCT_US'",
    ]

    epoch_values = ["aaaaaaaaaaaaaaaa"]
    monkeypatch.setattr(clinical, "get_domain_serving_epoch", AsyncMock(side_effect=lambda _s, _d: epoch_values[0]))
    session = _FakeAsyncSession(
        object(),
        [
            _MappingResult(rows=[{"match_count": 42, "from_system": "TEST"}]),
            _MappingResult(rows=[{"match_count": 99, "from_system": "TEST"}]),
        ],
    )
    req = SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=session))

    assert json.loads((await clinical.list_relationships(req)).body)["pagination"]["total"] == 42
    assert json.loads((await clinical.list_relationships(req)).body)["pagination"]["total"] == 42
    assert len(session.executed) == 1

    epoch_values[0] = "bbbbbbbbbbbbbbbb"
    assert json.loads((await clinical.list_relationships(req)).body)["pagination"]["total"] == 99
    assert len(session.executed) == 2


def test_plan_benefits_prefix_range_predicate_bounds():
    assert plan._prefix_range_bounds("12345AB0010001") == ("12345AB0010001", "12345AB0010002")
    assert plan._prefix_range_bounds("x\ud7ff") == ("x\ud7ff", "x\ue000")
    assert plan._prefix_range_bounds("a\U0010ffff") == ("a\U0010ffff", "b")
    assert plan._prefix_range_bounds("") is None
    assert plan._prefix_range_bounds("123%45") is None
    assert plan._prefix_range_bounds("123_45") is None
    assert plan._prefix_range_bounds("\U0010ffff") is None

    pred = plan._pattern_prefix_predicate(plan.plan_benefits_table.c.full_plan_id, "12345AB0010001")
    compiled_sql = str(pred.compile(dialect=asyncpg_dialect.dialect()))
    assert "~>=~" in compiled_sql and "~<~" in compiled_sql and "LIKE" not in compiled_sql

    fallback = plan._pattern_prefix_predicate(plan.plan_benefits_table.c.full_plan_id, "123%45")
    assert "LIKE" in str(fallback.compile(dialect=asyncpg_dialect.dialect()))


@pytest.mark.asyncio
async def test_geo_single_cte_rollup_and_epoch_cache(monkeypatch):
    monkeypatch.delenv("HLTHPRT_GEO_STATES_CACHE_TTL_SECONDS", raising=False)
    assert geo._geo_cache_ttl("HLTHPRT_GEO_STATES_CACHE_TTL_SECONDS") == 3600.0

    stmt_sql = str(geo._state_page_statement("population", "desc", 0, 10, 3).compile(dialect=postgresql.dialect()))
    assert "WITH geo_rows AS" in stmt_sql
    assert stmt_sql.count("FROM mrf.geo_zip_lookup") == 1
    assert "count(*) OVER () AS total_states" in stmt_sql
    assert "JOIN paged_states ON paged_states.state = geo_rows.state" in stmt_sql

    epoch_values = ["1111111111111111"]
    monkeypatch.setattr(geo, "get_domain_serving_epoch", AsyncMock(side_effect=lambda _s, _d: epoch_values[0]))
    first_by_field = {
        "state": "CA",
        "state_name": "California",
        "zip_count": 10,
        "city_count": 4,
        "population": 500,
        "avg_lat": 37.0,
        "avg_long": -120.0,
        "total_states": 1,
        "top_zips": [{"zip_code": "90001", "city": "Los Angeles", "population": 500, "lat": 34.0, "long": -118.0}],
    }
    second_by_field = {**first_by_field, "population": 750}
    session = _FakeAsyncSession(
        object(), [_MappingResult(rows=[first_by_field]), _MappingResult(rows=[second_by_field])]
    )
    pagination = SimpleNamespace(offset=0, limit=10)

    total_1, items_1 = await geo._load_geo_states(session, "population", "desc", pagination, 3)
    total_2, items_2 = await geo._load_geo_states(session, "population", "desc", pagination, 3)
    assert (total_1, items_1[0]["population"]) == (total_2, items_2[0]["population"]) == (1, 500)
    assert len(session.executed) == 1

    epoch_values[0] = "2222222222222222"
    total_3, items_3 = await geo._load_geo_states(session, "population", "desc", pagination, 3)
    assert (total_3, items_3[0]["population"]) == (1, 750)
    assert len(session.executed) == 2


@pytest.mark.asyncio
async def test_geo_state_cities_epoch_cache_and_union_count(monkeypatch):
    epoch_values = ["1111111111111111"]
    monkeypatch.setattr(geo, "get_domain_serving_epoch", AsyncMock(side_effect=lambda _s, _d: epoch_values[0]))
    bind = object()
    first_by_field = {
        "city": "Austin",
        "state": "TX",
        "zip_count": 5,
        "population": 100,
        "avg_lat": 30.2,
        "avg_long": -97.7,
    }
    second_by_field = {**first_by_field, "population": 200}
    city_session = _FakeAsyncSession(
        bind,
        [
            _MappingResult(scalar_value=1),
            _MappingResult(rows=[first_by_field]),
            _MappingResult(scalar_value=1),
            _MappingResult(rows=[second_by_field]),
        ],
    )
    city_req = SimpleNamespace(args={}, ctx=SimpleNamespace(sa_session=city_session))
    assert json.loads((await geo.get_top_cities_by_state(city_req, "TX")).body)["items"][0]["population"] == 100
    assert json.loads((await geo.get_top_cities_by_state(city_req, "TX")).body)["items"][0]["population"] == 100
    assert len(city_session.executed) == 2

    epoch_values[0] = "3333333333333333"
    assert json.loads((await geo.get_top_cities_by_state(city_req, "TX")).body)["items"][0]["population"] == 200
    assert len(city_session.executed) == 4

    count_session = _FakeAsyncSession(bind, [_MappingResult(scalar_value=17)])
    assert await geo._lookup_provider_count_unified(count_session, "90001") == 17
    count_sql = str(count_session.executed[0][0].compile(dialect=postgresql.dialect()))
    assert "UNION" in count_sql and "npi IS NOT NULL" in count_sql and "inferred_npi IS NOT NULL" in count_sql


@pytest.mark.asyncio
async def test_reports_scopes_partd_and_license_ctes(monkeypatch):
    monkeypatch.setattr(reports, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(
        reports, "_resolve_pharmacy_address_table_sql", AsyncMock(return_value="mrf.entity_address_unified")
    )
    session = SimpleNamespace(execute=AsyncMock(return_value=_MappingResult(row=None)))

    await reports._fetch_pharmacy_context(session, npi=1234567890, as_of=dt.date(2026, 7, 1))
    executed_stmt = session.execute.await_args.args[0]
    executed_sql = str(executed_stmt)
    compiled_asyncpg = str(executed_stmt.compile(dialect=asyncpg_dialect.dialect()))
    executed_params = session.execute.await_args.args[1]
    assert "CAST(:npi9 AS bigint)" in executed_sql
    assert ":npi9" not in compiled_asyncpg and "CAST($" in compiled_asyncpg
    assert "WHERE npi < 1000000000" in executed_sql
    assert "AND npi = :npi9" in executed_sql
    assert "UNION ALL" in executed_sql
    assert "AND npi >= :npi10_min" in executed_sql
    assert "AND npi <= :npi10_max" in executed_sql
    assert "WHERE npi = :npi" in executed_sql
    assert executed_params["npi9"] == 123456789
    assert executed_params["npi10_min"] == 1234567890
    assert executed_params["npi10_max"] == 1234567899

    _count_sql, market_sql, _params = reports._build_market_sql(
        scope="zip",
        sort="access_score",
        order="desc",
        include_staffing=False,
        has_partd=True,
        has_license=True,
        has_other_id=False,
        market_id_filter=None,
        state=None,
        city=None,
        county=None,
        zip_code="10001",
        chain=None,
    )
    assert "JOIN LATERAL (" in market_sql
    assert "UNION ALL" in market_sql
    assert "ON market_npis.npi = license_record.npi" in market_sql
    assert "OR (" not in market_sql.split("license_by_npi AS")[0]


def test_formulary_fhir_scoped_statements_drop_redundant_joins():
    alias_sql = str(catalog_sql.SCOPED_ALIAS_PAGE_STATEMENT.compile(dialect=postgresql.dialect()))
    for dropped in ("fhir_formulary_current", "fhir_formulary_dataset ", "fhir_formulary_coverage_plan"):
        assert dropped not in alias_sql
    assert "fhir_formulary_dataset_alias.source_id = %(source_id)s" in alias_sql
    assert "fhir_formulary_dataset_alias.dataset_id = %(dataset_id)s" in alias_sql

    filters = FHIRFormularyDrugFilters(rxnorm_id="12345", tier="Preferred")
    scoped_drug_sql = str(drug_sql.scoped_drug_statement(filters).compile(dialect=postgresql.dialect()))
    for dropped in ("fhir_formulary_current", "fhir_formulary_coverage_plan", "fhir_formulary_drug_plan_alias "):
        assert dropped not in scoped_drug_sql
    assert "fhir_formulary_alias_membership.source_id = %(source_id)s" in scoped_drug_sql
    assert "fhir_formulary_alias_membership.alias_version_id = %(alias_version_id)s" in scoped_drug_sql
    assert "rxnorm_id = %(rxnorm_id)s" in scoped_drug_sql
    assert "drug_tier = %(tier)s" in scoped_drug_sql

    scoped_alt_sql = str(drug_sql.SCOPED_ALTERNATIVE_STATEMENT.compile(dialect=postgresql.dialect()))
    for dropped in ("fhir_formulary_current", "fhir_formulary_coverage_plan", "fhir_formulary_drug_plan_alias "):
        assert dropped not in scoped_alt_sql
    assert "fhir_formulary_alias_membership.source_id = %(source_id)s" in scoped_alt_sql
    assert "fhir_formulary_alias_membership.alias_version_id = %(alias_version_id)s" in scoped_alt_sql


@pytest.mark.asyncio
async def test_hospital_status_caches_rows_and_skips_summary(monkeypatch):
    first_groups = hospital_hpt_registry.hospital_hpt_registry_groups()
    assert first_groups is hospital_hpt_registry.hospital_hpt_registry_groups()
    assert isinstance(first_groups[0][0], MappingProxyType)

    groups = tuple(
        (
            MappingProxyType(
                {"hospital_id": f"hospital-00000{idx}", "name": label, "cms_hpt_url": "https://a.example/h.txt"}
            ),
        )
        for idx, label in ((1, "Alpha"), (2, "Beta"), (3, "Gamma"))
    )
    monkeypatch.setattr(hospital_price_status, "hospital_hpt_registry_groups", lambda: groups)
    monkeypatch.setattr(
        hospital_price_status, "_summary", AsyncMock(side_effect=AssertionError("summary must be skipped"))
    )
    epoch_values = ["eeee111122223333"]
    monkeypatch.setattr(
        serving_epochs, "get_domain_serving_epoch", AsyncMock(side_effect=lambda _s, _d: epoch_values[0])
    )
    all_calls = [0]

    class _EngineFakeDb:
        engine = object()

        async def execute(self, _stmt, **_params):
            raise AssertionError("epoch reader mocked")

        async def all(self, _stmt):
            all_calls[0] += 1
            return [
                {
                    "hospital_id": "hospital-000001",
                    "version_id": f"v-{all_calls[0]}",
                    "generation": all_calls[0],
                    "last_success_at": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
                }
            ]

    monkeypatch.setattr(hospital_price_status, "db", _EngineFakeDb())
    hospital_price_status.clear_hospital_price_status_cache()

    page_1 = await hospital_price_status.list_hospital_price_status_page(limit=1, identity_query_only=True)
    page_2 = await hospital_price_status.list_hospital_price_status_page(limit=1, identity_query_only=True)
    assert all_calls == [1] and page_1["summary"] is None and page_1["next_cursor"] == "hospital-000001"
    assert page_1["items"][0]["publication"]["version_id"] == page_2["items"][0]["publication"]["version_id"] == "v-1"

    epoch_values[0] = "ffff444455556666"
    page_3 = await hospital_price_status.list_hospital_price_status_page(limit=1, identity_query_only=True)
    assert all_calls == [2] and page_3["items"][0]["publication"]["version_id"] == "v-2"


@pytest.mark.asyncio
async def test_has_matching_primary_key_skips_exact_duplicates(monkeypatch):
    meta = MetaData(schema="mrf")
    matched = Table("matched_tbl", meta, Column("a", Integer), Column("b", String), PrimaryKeyConstraint("a", "b"))
    reordered = Table("reord_tbl", meta, Column("a", Integer), Column("b", String), PrimaryKeyConstraint("b", "a"))
    pkless = Table("nopk_tbl", meta, Column("a", Integer), Column("b", String))

    matching_model = SimpleNamespace(
        __tablename__="matched_tbl", __table__=matched, __my_index_elements__=("a", "b"), __my_additional_indexes__=()
    )
    reordered_model = SimpleNamespace(
        __tablename__="reord_tbl", __table__=reordered, __my_index_elements__=("a", "b"), __my_additional_indexes__=()
    )
    pkless_model = SimpleNamespace(
        __tablename__="nopk_tbl", __table__=pkless, __my_index_elements__=("a", "b"), __my_additional_indexes__=()
    )

    assert has_matching_primary_key(matching_model) is True
    assert has_matching_primary_key(reordered_model) is False
    assert has_matching_primary_key(pkless_model) is False
    assert has_matching_primary_key(SimpleNamespace(__tablename__="mock", __my_index_elements__=("a",))) is False

    for module_name, fn_name in (
        ("process.claims_pricing", "_ensure_indexes"),
        ("process.drug_claims", "_ensure_indexes"),
        ("process.partd_formulary_network", "_ensure_indexes"),
        ("process.pharmacy_license", "_ensure_indexes"),
        ("process.clinical_reference_publication", "_create_stage_indexes"),
        ("process.provider_quality_parts.table_helpers", "_ensure_indexes"),
    ):
        module = importlib.import_module(module_name)
        statements: list[str] = []
        monkeypatch.setattr(
            module, "db", SimpleNamespace(status=AsyncMock(side_effect=lambda sql, **_kw: statements.append(sql)))
        )
        ensure_fn = getattr(module, fn_name)
        await ensure_fn(matching_model, "mrf")
        assert not any("_idx_primary" in stmt for stmt in statements)
        await ensure_fn(reordered_model, "mrf")
        assert any("reord_tbl_idx_primary" in stmt for stmt in statements)


@pytest.mark.asyncio
async def test_serving_epochs_review_invalidation_presence_expiry_and_fail_open(monkeypatch):
    base = _baseline_raw_inputs()
    base["hospital_price_attempts"] = json.dumps([3, 1, 0, 0, "2026-01-08T00:00:00Z", None, ""])
    base["clinical_area"] = json.dumps([24, "2026-01-08T00:00:00"])
    initial = serving_epochs.compute_domain_epochs(base)

    # SVI publishes under provider-quality and invalidates geo epoch.
    ref_map = json.loads(base["ref_family"])
    ref_map["provider-quality"] = [ref_map["provider-quality"][0], 99, "2026-02-01T00:00:00.000000Z"]
    after_svi = serving_epochs.compute_domain_epochs(dict(base, ref_family=json.dumps(ref_map)))
    assert after_svi["geo"] != initial["geo"]

    # Terminal hospital import attempt failure invalidates hospital_prices epoch.
    after_fail = serving_epochs.compute_domain_epochs(
        dict(
            base,
            hospital_price_attempts=json.dumps([3, 0, 0, 1, "2026-01-08T00:00:00Z", "2026-01-08T01:00:00Z", "err"]),
        )
    )
    assert after_fail["hospital_prices"] != initial["hospital_prices"]

    # Direct CLI clinical-reference publish updates clinical_area and invalidates codes epoch.
    after_cli = serving_epochs.compute_domain_epochs(dict(base, clinical_area=json.dumps([24, "2026-02-02T00:00:00"])))
    assert after_cli["codes"] != initial["codes"]

    # Presence cache expires so newly created optional relations are discovered.
    serving_epochs.clear_serving_epochs_cache()
    clock_ticks = [1000.0]
    monkeypatch.setattr(serving_epochs.time, "monotonic", lambda: clock_ticks[0])
    session = _FakeEpochSession(bind=object(), present_keys={"npi_gen"}, raw_by_key={"npi_gen": base["npi_gen"]})
    before_table = await serving_epochs.get_serving_epochs(session)
    assert "AS fhir_formulary" not in session.executed[-1][0]
    session.present_keys.add("fhir_formulary")
    session.raw_by_key["fhir_formulary"] = base["fhir_formulary"]
    clock_ticks[0] = 1020.0
    after_table = await serving_epochs.get_serving_epochs(session)
    assert "AS fhir_formulary" in session.executed[-1][0]
    assert after_table["fhir_formulary"] != before_table["fhir_formulary"]

    # Hospital price status cache key fails open on SQLAlchemyError instead of raising 503.
    monkeypatch.setattr(hospital_price_status, "db", SimpleNamespace(engine=object(), execute=AsyncMock()))
    monkeypatch.setattr(
        serving_epochs,
        "get_domain_serving_epoch",
        AsyncMock(side_effect=ProgrammingError("SELECT 1", {}, SimpleNamespace(sqlstate="42501"))),
    )
    assert await hospital_price_status._status_rows_cache_key(False, 60.0) is None


@pytest.mark.asyncio
async def test_geo_empty_offset_uses_grouped_count_and_org_snapshot_caches_unbounded(monkeypatch):
    monkeypatch.setattr(geo, "get_domain_serving_epoch", AsyncMock(return_value="4444444444444444"))
    geo_session = _FakeAsyncSession(object(), [_MappingResult(rows=[]), _MappingResult(scalar_value=2)])
    total_states, state_items = await geo._load_geo_states(
        geo_session, "population", "desc", SimpleNamespace(offset=50, limit=10), 3
    )
    assert (total_states, state_items) == (2, [])
    fallback_sql = str(geo_session.executed[1][0].compile(dialect=postgresql.dialect()))
    assert "GROUP BY" in fallback_sql and "DISTINCT" not in fallback_sql

    org_read._ORGANIZATION_SNAPSHOT_CACHE.clear()
    manifest = SimpleNamespace(
        generation_id=1, approved_custom_revision=7, source_generations={"fhir_catalog": "g1"}, manifest_sha256="sha"
    )
    query = SimpleNamespace(record_kind="company", offset=0, limit=10)
    gate = asyncio.Event()
    entered = asyncio.Event()

    async def _slow_unbounded(*_args, **_kwargs):
        entered.set()
        await gate.wait()
        return None

    load_mock = AsyncMock(side_effect=_slow_unbounded)
    sql_mock = AsyncMock(return_value="SELECT 1")
    monkeypatch.setattr(org_read, "_load_organization_snapshot", load_mock)
    monkeypatch.setattr(org_read, "effective_catalog_organizations_sql", sql_mock)
    first_task = asyncio.create_task(
        org_read._try_snapshot_organization_page(object(), "mrf", manifest, query, None, ("c1",), None, None)
    )
    await entered.wait()
    second_task = asyncio.create_task(
        org_read._try_snapshot_organization_page(object(), "mrf", manifest, query, None, ("c2",), None, None)
    )
    await asyncio.sleep(0)
    gate.set()
    await asyncio.gather(first_task, second_task)
    await org_read._try_snapshot_organization_page(object(), "mrf", manifest, query, None, ("c3",), None, None)
    assert load_mock.await_count == 1
    org_read._ORGANIZATION_SNAPSHOT_CACHE.clear()
