# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normal API entrypoints retain their serving rows across a physical publication."""

import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import MetaData, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from api.endpoint import clinical, codes, geo, pricing
from db.connection import Database
from db.models import (
    CodeCatalog,
    CodeRelationship,
    GeoZipLookup,
    PricingProvider,
    PricingProviderProcedure,
    PricingProviderProcedureLocation,
)
from process.entity_address_cutover_contract import postgres_sqlstate
from tests.test_named_scoped_catalog_postgres import _dsn


class _RequestHooks:
    def __init__(self):
        self.callbacks = {}

    def listener(self, name):
        return lambda callback: callback

    def middleware(self, name):
        def register(callback):
            self.callbacks[name] = callback
            return callback

        return register

    @asynccontextmanager
    async def request(self, path, **params):
        request = SimpleNamespace(path="/api/v1/" + path, ctx=SimpleNamespace(), args=params)
        await self.callbacks["request"](request)
        try:
            yield request
        finally:
            await self.callbacks["response"](request, SimpleNamespace(status=200))


@asynccontextmanager
async def _api(monkeypatch):
    engine = create_async_engine(_dsn(), poolclass=NullPool)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    metadata = MetaData()
    for model in (
        CodeCatalog,
        CodeRelationship,
        GeoZipLookup,
        PricingProvider,
        PricingProviderProcedure,
        PricingProviderProcedureLocation,
    ):
        model.__table__.to_metadata(metadata)
    async with engine.begin() as conn:
        await conn.execute(text("CREATE SCHEMA mrf"))
        await conn.run_sync(metadata.create_all)
        await conn.execute(
            text("INSERT INTO mrf.code_catalog(code_system,code,display_name) VALUES ('POS','23','first')")
        )
        await conn.execute(
            text("INSERT INTO mrf.pricing_provider(provider_key,npi,year,provider_name) VALUES(1,1,2025,'first')")
        )
        await conn.execute(
            text(
                "INSERT INTO mrf.geo_zip_lookup(zip_code,city,city_lower,county_name) VALUES ('00001','Town','town','first')"
            )
        )
    try:
        monkeypatch.setenv("HLTHPRT_API_READER_ENABLED", "true")
        database = Database(session_factory=sessions)
        monkeypatch.setattr(database, "_connect_reader", AsyncMock(return_value=Database(session_factory=sessions)))
        hooks = _RequestHooks()
        database.init_app(hooks)
        yield engine, hooks
    finally:
        async with engine.begin() as conn:
            await conn.execute(text("DROP SCHEMA mrf CASCADE"))
        await engine.dispose()


async def _prepare(engine, name, field):
    async with engine.begin() as writer:
        await writer.execute(text(f"CREATE TABLE mrf.{name}_next (LIKE mrf.{name} INCLUDING ALL)"))
        await writer.execute(text(f"INSERT INTO mrf.{name}_next SELECT * FROM mrf.{name}"))
        await writer.execute(text(f"UPDATE mrf.{name}_next SET {field}='second'"))


async def _switch(engine, name):
    async with engine.begin() as writer:
        await writer.execute(text(f"LOCK TABLE mrf.{name} IN ACCESS EXCLUSIVE MODE NOWAIT"))
        await writer.execute(text(f"ALTER TABLE mrf.{name} RENAME TO {name}_prior"))
        await writer.execute(text(f"ALTER TABLE mrf.{name}_next RENAME TO {name}"))


async def _assert_pinned(engine, hooks, path, name, field, handler, *args):
    async with hooks.request(path, year="2025") as request:
        await _prepare(engine, name, field)
        with pytest.raises(DBAPIError) as busy:
            await _switch(engine, name)
        assert postgres_sqlstate(busy.value) == "55P03"
        assert json.loads((await handler(request, *args)).body)[field] == "first"
    await _switch(engine, name)
    async with hooks.request(path, year="2025") as request:
        assert json.loads((await handler(request, *args)).body)[field] == "second"


class TestCatalogRequestSwap:
    """Read the normal serving names through signed-in and ordinary API sessions."""

    async def test_named_code_and_claims_request_pins_before_optional_mirrors_exist(self, monkeypatch):
        async with _api(monkeypatch) as (engine, hooks):
            await _assert_pinned(
                engine, hooks, "codes/POS/23", "code_catalog", "display_name", codes.get_code, "POS", "23"
            )
            await _assert_pinned(
                engine,
                hooks,
                "pricing/providers/1",
                "pricing_provider",
                "provider_name",
                pricing.get_pricing_provider,
                "1",
            )

    async def test_ordinary_geo_and_clinical_requests_observe_late_swaps(self, monkeypatch):
        async with _api(monkeypatch) as (engine, hooks):
            async with hooks.request("geo/city", city="Town") as request:
                assert await request.ctx.sa_session.scalar(text("SHOW transaction_isolation")) == "read committed"
                await request.ctx.sa_session.scalar(text("SELECT 1"))
                await _prepare(engine, "geo_zip_lookup", "county_name")
                await _switch(engine, "geo_zip_lookup")
                assert json.loads((await geo.get_geo_by_city(request)).body)["items"][0]["county_name"] == "second"
            async with hooks.request("clinical/concepts") as request:
                assert await request.ctx.sa_session.scalar(text("SHOW transaction_isolation")) == "read committed"
                await request.ctx.sa_session.scalar(text("SELECT 1"))
                await _prepare(engine, "code_catalog", "display_name")
                await _switch(engine, "code_catalog")
                payload = json.loads((await clinical.list_concepts(request)).body)
                assert payload["pagination"]["total"] == 1
                assert payload["items"][0]["display_name"] == "second"

    async def test_optional_missing_relation_probe_takes_no_early_reader_snapshot(self, monkeypatch):
        async with _api(monkeypatch) as (engine, hooks):
            execute = AsyncSession.execute
            switched = asyncio.Event()

            async def switch_before_first_successful_lock(session, statement, *args, **kwargs):
                initial_pin = 'LOCK TABLE "mrf"."code_catalog" IN ACCESS SHARE MODE NOWAIT'
                if not switched.is_set() and str(statement) == initial_pin:
                    switched.set()
                    await _prepare(engine, "code_catalog", "display_name")
                    await _switch(engine, "code_catalog")
                return await execute(session, statement, *args, **kwargs)

            monkeypatch.setattr(AsyncSession, "execute", switch_before_first_successful_lock)
            async with hooks.request("codes/POS/23") as request:
                assert switched.is_set()
                assert json.loads((await codes.get_code(request, "POS", "23")).body)["display_name"] == "second"

    async def test_clinical_relationship_page_and_count_share_one_generation(self, monkeypatch):
        async with _api(monkeypatch) as (engine, hooks):
            relationship = "('TEST','1','maps','TEST','2','first')"
            columns = "(from_system,from_code,relationship,to_system,to_code,source)"
            async with engine.begin() as writer:
                await writer.execute(text(f"INSERT INTO mrf.code_relationship {columns} VALUES {relationship}"))
            async with hooks.request("clinical/relationships") as request:
                old_page = json.loads((await clinical.list_relationships(request)).body)
            await _prepare(engine, "code_relationship", "source")
            async with engine.begin() as writer:
                await writer.execute(
                    text(
                        f"INSERT INTO mrf.code_relationship_next {columns} VALUES ('TEST','1','maps','TEST','3','second')"
                    )
                )
            await _switch(engine, "code_relationship")
            async with hooks.request("clinical/relationships") as request:
                page = json.loads((await clinical.list_relationships(request)).body)
                assert page == old_page
                assert page["pagination"]["total"] == len(page["items"]) == 1
            async with hooks.request("clinical/relationships", limit="50") as request:
                page = json.loads((await clinical.list_relationships(request)).body)
                assert page["pagination"]["total"] == len(page["items"]) == 2
                assert {item["source"] for item in page["items"]} == {"second"}

    async def test_relationship_replacement_after_count_keeps_rows_and_empty_page_total(self, monkeypatch):
        async with _api(monkeypatch) as (engine, hooks):
            insert = "INSERT INTO mrf.code_relationship(from_system,from_code,relationship,to_system,to_code,source)"
            async with engine.begin() as writer:
                await writer.execute(text(insert + " VALUES ('TEST','1','maps','TEST','2','first')"))
            execute = AsyncSession.execute
            replacement = asyncio.Event()

            async def replace_after_count(session, statement, *args, **kwargs):
                result = await execute(session, statement, *args, **kwargs)
                sql = str(statement)
                if not replacement.is_set() and "count(" in sql and "mrf.code_relationship" in sql:
                    async with engine.begin() as writer:
                        await writer.execute(text("DELETE FROM mrf.code_relationship"))
                        await writer.execute(
                            text(
                                insert + " VALUES ('TEST','1','maps','TEST','3','second'),"
                                " ('TEST','1','maps','TEST','4','second')"
                            )
                        )
                    replacement.set()
                return result

            monkeypatch.setattr(AsyncSession, "execute", replace_after_count)
            async with hooks.request("clinical/relationships", from_code="1") as request:
                page = json.loads((await clinical.list_relationships(request)).body)
                assert replacement.is_set()
                assert page["pagination"]["total"] == len(page["items"]) == 1
                assert page["items"][0]["source"] == "first"
                assert "match_count" not in page["items"][0]
            async with hooks.request("clinical/relationships", from_code="1", offset="10") as request:
                page = json.loads((await clinical.list_relationships(request)).body)
                assert page["items"] == [] and page["pagination"]["total"] == 2
