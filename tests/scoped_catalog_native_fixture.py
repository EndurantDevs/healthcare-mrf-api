# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exact disposable principals for the existing opt-in scoped catalog databases."""

import json
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from process import code_sets_result_archive as codes
from process import ms_drg_result_generation as drg
from process import reference_family_archive as native
from process.scoped_catalog_publisher import PREFIX


def archive_dictionary_options(schema, owner, reader):
    from process.scoped_catalog_publication import CatalogPublicationPolicy

    return {
        "catalog_publication": CatalogPublicationPolicy(schema, owner, (reader,)),
        "source_copy": native.ReferenceFamilySourceCopy(native.native_copy_projection, 1024**2, 30),
    }


def mock_archive_dictionary_copy(monkeypatch, schema="mrf"):
    from unittest.mock import AsyncMock

    from process import shared_catalog_writer as writer

    monkeypatch.setattr(
        writer, "prepare_catalog_copy", AsyncMock(return_value=SimpleNamespace(schema="private_catalog"))
    )
    monkeypatch.setattr(writer, "finish_catalog_copy", AsyncMock())
    monkeypatch.setattr(writer, "activate_catalog_copy", AsyncMock(return_value="retained_catalog"))
    return archive_dictionary_options(schema, "catalog_owner", "catalog_reader")


def configure_catalog_publisher(monkeypatch, actors, schema):
    """Use the fixture's explicit publisher principal and native destination roles."""
    values_by_name = {
        "DSN": actors.publisher.kw["bind"].url.render_as_string(hide_password=False),
        "SCHEMA": schema,
        "OWNER_ROLE": actors.roles["owner"],
        "READER_ROLES": json.dumps([actors.roles["builder"]]),
        "COPY_MAX_BYTES": str(1024**2),
        "TIMEOUT_SECONDS": "30",
    }
    for name, value in values_by_name.items():
        monkeypatch.setenv(PREFIX + name, value)


async def _remove_catalog_actors(engine, roles, owned_schemas):
    """Remove only caller-registered schemas and namespaces owned by these new UUID roles."""
    if not roles:
        return
    async with engine.begin() as connection:
        namespaces = (
            (
                await connection.execute(
                    text(
                        "SELECT nspname FROM pg_namespace namespace JOIN pg_roles owner ON owner.oid=namespace.nspowner "
                        "WHERE owner.rolname=ANY(CAST(:roles AS text[])) ORDER BY nspname"
                    ),
                    {"roles": list(roles)},
                )
            )
            .scalars()
            .all()
        )
        for name in sorted(set(owned_schemas) | set(namespaces)):
            native._schema_name(name)
            await connection.execute(text(f'DROP SCHEMA IF EXISTS "{name}" CASCADE'))
        for role in reversed(roles):
            if await connection.scalar(
                text("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=:role)"), {"role": role}
            ):
                await connection.execute(text(f'REVOKE CREATE ON DATABASE "{engine.url.database}" FROM "{role}"'))
                await connection.execute(text(f'DROP ROLE "{role}"'))
        assert not await connection.scalar(
            text("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=ANY(CAST(:roles AS text[])))"),
            {"roles": list(roles)},
        )


async def _create_catalog_actors(engine, roles, attempted, login_password, owned_schemas):
    async with engine.begin() as connection:
        assert await connection.scalar(text("SELECT to_regnamespace('hp_snapshot_retention')")) is None
        for schema in owned_schemas:
            assert await connection.scalar(text("SELECT to_regnamespace(:schema)"), {"schema": schema}) is None
        for kind, role in roles.items():
            assert not await connection.scalar(
                text("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=:role)"), {"role": role}
            )
            attempted.append(role)
            await connection.execute(
                text(
                    f'CREATE ROLE "{role}" {"LOGIN" if kind in {"builder", "publisher"} else "NOLOGIN"} INHERIT '
                    "NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"
                )
            )
            if kind in {"builder", "publisher"}:
                driver = (await connection.get_raw_connection()).driver_connection
                try:
                    await driver.execute(f"ALTER ROLE \"{role}\" PASSWORD '{login_password}'")
                except Exception:
                    raise RuntimeError("catalog principal bootstrap failed") from None
        has_separate_owners = "input_owner" in roles
        owners = ("owner", "input_owner", "companion_owner") if has_separate_owners else ("owner", "builder")
        for kind in owners:
            await connection.execute(text(f'GRANT "{roles[kind]}" TO "{roles["publisher"]}"'))
        for kind in ("owner", "builder", "input_owner") if has_separate_owners else ("owner", "builder"):
            await connection.execute(text(f'GRANT CREATE ON DATABASE "{engine.url.database}" TO "{roles[kind]}"'))
        if has_separate_owners:
            await connection.execute(text(f'GRANT "{roles["input_owner"]}" TO "{roles["builder"]}"'))
        await connection.execute(text(f'CREATE SCHEMA hp_snapshot_retention AUTHORIZATION "{roles["owner"]}"'))


@asynccontextmanager
async def catalog_actors(engine, owned_schemas, *, separate_writer_owners=False):
    """Use genuine LOGIN sessions and register bounded cleanup before role creation."""
    suffix = uuid4().hex
    roles_by_kind = {kind: f"catalog_{kind}_{suffix}" for kind in ("owner", "builder", "publisher")}
    if separate_writer_owners:
        roles_by_kind.update({kind: f"catalog_{kind}_{suffix}" for kind in ("input_owner", "companion_owner")})
    attempted_roles = []
    login_password = uuid4().hex
    async with AsyncExitStack() as cleanup:
        cleanup.push_async_callback(_remove_catalog_actors, engine, attempted_roles, owned_schemas)
        await _create_catalog_actors(engine, roles_by_kind, attempted_roles, login_password, owned_schemas)
        sessions_by_kind = {}
        for kind in ("builder", "publisher"):
            actor_engine = create_async_engine(
                engine.url.set(username=roles_by_kind[kind], password=login_password),
                poolclass=NullPool,
                hide_parameters=True,
            )
            cleanup.push_async_callback(actor_engine.dispose)
            sessions_by_kind[kind] = async_sessionmaker(actor_engine, expire_on_commit=False)
        yield SimpleNamespace(engine=engine, roles=roles_by_kind, **sessions_by_kind)


async def seal_catalog(resources, schema, models, generation_table):
    """Protect the declared family as the catalog publisher does: owner-owned, readers SELECT only."""
    if generation_table not in (codes.TABLE, drg.TABLE):
        raise ValueError("unsupported scoped catalog generation table")
    owner = resources.roles["owner"]
    builder = resources.roles["builder"]
    publisher = resources.roles["publisher"]
    names = tuple(model.__tablename__ for model in models) + (generation_table,)
    async with resources.engine.begin() as connection:
        await connection.execute(text(f'ALTER SCHEMA "{schema}" OWNER TO "{owner}"'))
        await connection.execute(text(f'REVOKE ALL ON SCHEMA "{schema}" FROM PUBLIC,"{builder}","{publisher}"'))
        await connection.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{builder}"'))
        for name in names:
            await connection.execute(text(f'ALTER TABLE "{schema}"."{name}" OWNER TO "{owner}"'))
            await connection.execute(text(f'REVOKE ALL ON "{schema}"."{name}" FROM PUBLIC,"{builder}","{publisher}"'))
            await connection.execute(text(f'GRANT SELECT ON "{schema}"."{name}" TO "{builder}"'))
    async with resources.builder.begin() as session:
        for name in names:
            assert await session.scalar(
                text("SELECT has_table_privilege(current_user,CAST(:name AS regclass),'SELECT')"),
                {"name": f'"{schema}"."{name}"'},
            )
            assert not await session.scalar(
                text(
                    "SELECT has_table_privilege(current_user,CAST(:name AS regclass),'INSERT,UPDATE,DELETE,TRUNCATE')"
                ),
                {"name": f'"{schema}"."{name}"'},
            )
