# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Use the publisher connection selected for the release's single pricing job."""

import os
import re
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from db.connection import db


def factor_operation_tag(run_id):
    """Name one admitted release run on its PostgreSQL transaction."""
    if not isinstance(run_id, str) or re.fullmatch(r"run_[a-f0-9]{32}", run_id) is None:
        raise ValueError("pricing publisher requires an exact control run")
    return "plan-pricing-v5:" + run_id[4:]


async def factor_transaction_active(session, run_id):
    """Observe outstanding work on the primary before settling its control run."""
    return await session.scalar(
        text("""SELECT EXISTS(SELECT 1 FROM pg_stat_activity
            WHERE datname=current_database() AND application_name=:tag)"""),
        {"tag": factor_operation_tag(run_id)},
    )


async def tag_factor_transaction(session, run_id):
    """Expose the operation while its transaction can still write candidate data."""
    await session.execute(
        text("""SELECT set_config('application_name', :tag, true),
            set_config('client_connection_check_interval',
                CASE WHEN current_setting('client_connection_check_interval')::interval > interval '0'
                AND current_setting('client_connection_check_interval')::interval < interval '1 second'
                THEN current_setting('client_connection_check_interval') ELSE '1s' END, true)"""),
        {"tag": factor_operation_tag(run_id)},
    )


async def limit_factor_transaction(session):
    """Keep the dedicated build within its measured PostgreSQL working set."""
    await session.execute(
        text("""
        SELECT set_config('max_parallel_workers_per_gather', '0', true),
               set_config('max_parallel_maintenance_workers',
                   least(current_setting('max_parallel_maintenance_workers')::integer, 2)::text, true),
               set_config('work_mem',
                   least(pg_size_bytes(current_setting('work_mem')), pg_size_bytes('12 MB'))::text || 'B', true),
               set_config('maintenance_work_mem',
                   least(pg_size_bytes(current_setting('maintenance_work_mem')), pg_size_bytes('64 MB'))::text || 'B', true)
    """)
    )


_TLS_OPTIONS = frozenset(
    {
        "sslmode",
        "sslcert",
        "sslkey",
        "sslrootcert",
        "sslnegotiation",
        "sslcrl",
        "sslpassword",
        "ssl_min_protocol_version",
        "ssl_max_protocol_version",
    }
)


async def _publisher_url():
    """Use the control primary endpoint with only the dedicated publisher login."""
    try:
        url = make_url(os.environ["HLTHPRT_PLAN_PRICING_PUBLICATION_DSN"])
        if url.drivername not in {"postgresql", "postgresql+asyncpg"} or not url.username or not url.database:
            raise ValueError
    except KeyError, ValueError, ArgumentError:
        raise ValueError("pricing publisher connection is required") from None
    await db.connect()
    primary = db.engine.url
    options_by_name = {}
    for configured in (url.query, primary.query):
        if "ssl" in configured:
            options_by_name["sslmode"] = configured["ssl"]
        options_by_name.update((name, value) for name, value in configured.items() if name in _TLS_OPTIONS)
    return URL.create(
        "postgresql+asyncpg",
        username=url.username,
        password=url.password,
        host=primary.host,
        port=primary.port,
        database=primary.database,
        query=options_by_name,
    )


@asynccontextmanager
async def publication_transaction():
    """Open the isolated pricing publisher connection for exactly one transaction."""
    url = await _publisher_url()
    # Let asyncpg parse TLS modes and certificate paths through its native DSN.
    engine = create_async_engine(
        url.set(query={}),
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={"dsn": url.set(drivername="postgresql").render_as_string(hide_password=False)},
    )
    try:
        async with async_sessionmaker(engine, expire_on_commit=False).begin() as session:
            yield session
    finally:
        await engine.dispose()
