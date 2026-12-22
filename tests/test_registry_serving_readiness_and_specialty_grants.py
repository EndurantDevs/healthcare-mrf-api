# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for /registry/serving/readiness, specialty 42501 handling, and select_only grant mirroring."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sanic import Blueprint, Sanic

from api import provider_specialty_filters as psf
from api import registry_serving_readiness as readiness
from api.endpoint import network_catalog
from process import stage_grant_helpers
from tests.test_provider_profile_network_contract import manifest


class _SqlStateError(Exception):
    def __init__(self, message: str, sqlstate: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


@pytest.mark.asyncio
async def test_serving_readiness_ok_when_privileges_and_profile_sources_match(monkeypatch):
    driver = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"source_vector_json": [{"source_id": "pdfhir_6a3912edf33e274c5fbbff7a"}]},
            ]
        ),
        fetchval=AsyncMock(return_value=True),
    )
    session = SimpleNamespace()

    @asynccontextmanager
    async def snapshot(_db, _schema, *, include_detail):
        assert include_detail is False
        yield session

    monkeypatch.setattr(readiness, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(readiness, "_read_driver", AsyncMock(return_value=driver))
    monkeypatch.setattr(readiness, "resolve_network_serving_manifest", AsyncMock(return_value=manifest()))
    monkeypatch.setattr(
        readiness,
        "_profile_fhir_recipes",
        AsyncMock(return_value=([], {"pdfhir_00d0fb813f25b5d699a18eaa", "pdfhir_6a3912edf33e274c5fbbff7a"})),
    )

    readiness_payload = await readiness.check_registry_serving_readiness()
    assert readiness_payload == {
        "status": "OK",
        "network_generation": "9",
        "approved_custom_revision": "4",
        "reader_privileges": "OK",
        "profile_source_coherence": "OK",
    }


@pytest.mark.asyncio
async def test_serving_readiness_fails_closed_on_missing_reader_privilege(monkeypatch):
    driver = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": False},
            ]
        ),
        fetchval=AsyncMock(return_value=True),
    )

    @asynccontextmanager
    async def snapshot(_db, _schema, *, include_detail):
        yield SimpleNamespace()

    monkeypatch.setattr(readiness, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(readiness, "_read_driver", AsyncMock(return_value=driver))

    with pytest.raises(readiness.RegistryServingReadinessError) as exc_info:
        await readiness.check_registry_serving_readiness()
    assert exc_info.value.code == "reader_privilege_missing"


@pytest.mark.asyncio
async def test_serving_readiness_fails_closed_on_unretained_profile_source(monkeypatch):
    driver = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"source_vector_json": [{"source_id": "pdfhir_unretained_source"}]},
            ]
        ),
        fetchval=AsyncMock(return_value=True),
    )

    @asynccontextmanager
    async def snapshot(_db, _schema, *, include_detail):
        yield SimpleNamespace()

    monkeypatch.setattr(readiness, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(readiness, "_read_driver", AsyncMock(return_value=driver))
    monkeypatch.setattr(readiness, "resolve_network_serving_manifest", AsyncMock(return_value=manifest()))
    monkeypatch.setattr(
        readiness,
        "_profile_fhir_recipes",
        AsyncMock(return_value=([], {"pdfhir_00d0fb813f25b5d699a18eaa"})),
    )

    with pytest.raises(readiness.RegistryServingReadinessError) as exc_info:
        await readiness.check_registry_serving_readiness()
    assert exc_info.value.code == "profile_source_unretained"


@pytest.mark.asyncio
async def test_serving_readiness_http_route_auth_and_headers(monkeypatch):
    app = Sanic("test_serving_readiness_route_" + uuid4().hex)
    app.blueprint(Blueprint.group([network_catalog.blueprint], version_prefix="/api/v"))
    network_catalog.register_network_catalog_private_responses(app)
    monkeypatch.setenv("HLTHPRT_REGISTRY_CONTROL_API_TOKEN", "test-registry-secret")
    monkeypatch.setattr(
        network_catalog,
        "check_registry_serving_readiness",
        AsyncMock(
            return_value={
                "status": "OK",
                "network_generation": "22",
                "approved_custom_revision": "4399",
                "reader_privileges": "OK",
                "profile_source_coherence": "OK",
            }
        ),
    )

    _, denied = await app.asgi_client.get("/api/v1/registry/serving/readiness")
    assert denied.status == 403
    assert denied.headers.get("cache-control") == "private, no-store"

    _, ok = await app.asgi_client.get(
        "/api/v1/registry/serving/readiness",
        headers={"Authorization": "Bearer test-registry-secret"},
    )
    assert ok.status == 200
    assert ok.headers.get("cache-control") == "private, no-store"
    assert ok.json["profile_source_coherence"] == "OK"

    monkeypatch.setattr(
        network_catalog,
        "check_registry_serving_readiness",
        AsyncMock(side_effect=readiness.RegistryServingReadinessError("profile_source_unretained")),
    )
    _, unavailable = await app.asgi_client.get(
        "/api/v1/registry/serving/readiness",
        headers={"Authorization": "Bearer test-registry-secret"},
    )
    assert unavailable.status == 503
    assert unavailable.json == {"status": "UNAVAILABLE", "error": {"code": "profile_source_unretained"}}


@pytest.mark.asyncio
async def test_specialty_cache_preserves_nucc_on_synonym_42501_and_logs_error(caplog):
    class _DeniedSynonymSession:
        async def execute(self, statement):
            if "terminology_synonym" in str(statement):
                raise _SqlStateError("permission denied for table terminology_synonym", "42501")
            return SimpleNamespace(
                mappings=lambda: [
                    {
                        "code": "208800000X",
                        "classification": "Urology",
                        "specialization": None,
                        "display_name": "Urology Physician",
                    }
                ]
            )

    cache = psf.SpecialtyResolutionCache()
    with caplog.at_level(logging.ERROR):
        await cache.ensure(_DeniedSynonymSession())
    assert cache.lookup("Urology") == ("208800000X",)
    assert cache.refresh_success_count == 0
    assert cache.privilege_denied_count == 1
    assert any("specialty_cache_synonym_privilege_denied" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_serving_readiness_fails_when_required_table_absent(monkeypatch):
    driver = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": False, "readable": False},
            ]
        ),
    )

    @asynccontextmanager
    async def snapshot(_db, _schema, *, include_detail):
        yield SimpleNamespace()

    monkeypatch.setattr(readiness, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(readiness, "_read_driver", AsyncMock(return_value=driver))

    with pytest.raises(readiness.RegistryServingReadinessError) as exc_info:
        await readiness.check_registry_serving_readiness()
    assert exc_info.value.code == "network_catalog_unavailable"


@pytest.mark.asyncio
async def test_serving_readiness_fails_when_retained_profile_unavailable(monkeypatch):
    from api.provider_profile_network_read import _RetainedProfileUnavailable

    driver = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"present": True, "readable": True},
                {"source_vector_json": [{"source_id": "pdfhir_generic"}]},
            ]
        ),
    )

    @asynccontextmanager
    async def snapshot(_db, _schema, *, include_detail):
        yield SimpleNamespace()

    monkeypatch.setattr(readiness, "provider_profile_read_snapshot", snapshot)
    monkeypatch.setattr(readiness, "_read_driver", AsyncMock(return_value=driver))
    monkeypatch.setattr(readiness, "resolve_network_serving_manifest", AsyncMock(return_value=manifest()))
    monkeypatch.setattr(
        readiness,
        "_profile_fhir_recipes",
        AsyncMock(side_effect=_RetainedProfileUnavailable(503)),
    )

    with pytest.raises(readiness.RegistryServingReadinessError) as exc_info:
        await readiness.check_registry_serving_readiness()
    assert exc_info.value.code == "profile_source_unretained"


@pytest.mark.asyncio
async def test_profile_fhir_recipes_unions_ordinary_and_typed_source_ids(monkeypatch):
    from api import provider_profile_network_read as ppnr

    ordinary = SimpleNamespace(source_pin=SimpleNamespace(source_id="cms-npd", retained_capture=None))
    monkeypatch.setattr(
        ppnr,
        "resolve_retained_fhir_profile_sources",
        AsyncMock(return_value=([ordinary], {"pdfhir_typed_a", "pdfhir_typed_b"})),
    )
    fhir_recipes, retained_ids = await ppnr._profile_fhir_recipes(SimpleNamespace(), manifest())
    assert fhir_recipes == [ordinary]
    assert retained_ids == {"cms-npd", "pdfhir_typed_a", "pdfhir_typed_b"}


@pytest.mark.asyncio
async def test_specialty_cache_logs_error_and_counts_top_level_42501(caplog):
    class _DeniedAllSession:
        async def execute(self, statement):
            raise _SqlStateError("permission denied for table nucc_taxonomy", "42501")

    cache = psf.SpecialtyResolutionCache()
    with caplog.at_level(logging.ERROR):
        await cache.ensure(_DeniedAllSession())
    assert cache.refresh_failure_count == 1
    assert cache.privilege_denied_count == 1
    assert any("specialty_cache_refresh_privilege_denied" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_mirror_stage_table_grants_select_only_strips_dml_and_grant_option(monkeypatch):
    executed_statements: list[str] = []

    class _FakeConn:
        async def status(self, sql: str):
            executed_statements.append(sql)

        async def first(self, statement, **params):
            return SimpleNamespace(_mapping={"present": True})

        async def all(self, statement, **params):
            if "pg_catalog.pg_roles" in str(statement):
                return []
            return [
                SimpleNamespace(_mapping={"rolname": "reader_role", "priv": "SELECT", "is_grantable": "YES"}),
                SimpleNamespace(_mapping={"rolname": "writer_role", "priv": "INSERT", "is_grantable": "NO"}),
                SimpleNamespace(_mapping={"rolname": "writer_role", "priv": "SELECT", "is_grantable": "NO"}),
            ]

    monkeypatch.delenv("HLTHPRT_DB_READER_USER", raising=False)
    monkeypatch.delenv("HLTHPRT_SNAPSHOT_EXPORT_READER_USER", raising=False)
    monkeypatch.delenv("HLTHPRT_DB_READER_ROLES", raising=False)

    expected = await stage_grant_helpers.mirror_stage_table_grants(
        _FakeConn(),
        "mrf",
        (("terminology_synonym", "terminology_synonym_stage"),),
        select_only=True,
    )
    assert expected == {"terminology_synonym": frozenset({"reader_role", "writer_role"})}
    assert executed_statements == [
        'GRANT SELECT ON TABLE "mrf"."terminology_synonym_stage" TO "reader_role";',
        'GRANT SELECT ON TABLE "mrf"."terminology_synonym_stage" TO "writer_role";',
    ]
