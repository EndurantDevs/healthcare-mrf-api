# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Best-effort post-commit Redis client-revision updates for custom networks."""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any

import redis

from process.redis_config import build_redis_settings

logger = logging.getLogger(__name__)

CUSTOM_NETWORK_CLIENT_REV_TTL_SECONDS = 3600
DEFAULT_CUSTOM_NETWORK_CACHE_PREFIX = "hp_custom_net"
_MONOTONIC_CLIENT_REV_LUA = """
local incoming_rev = tonumber(ARGV[1])
if not incoming_rev then
    return 0
end
local current = redis.call('GET', KEYS[1])
if current then
    local existing_rev_str = string.match(current, '^(%-?%d+):%d+$')
    local existing_rev = existing_rev_str and tonumber(existing_rev_str) or nil
    if existing_rev and incoming_rev <= existing_rev then
        return 0
    end
end
redis.call('SET', KEYS[1], ARGV[2], 'EX', tonumber(ARGV[3]))
return 1
""".strip()


def custom_network_client_rev_key(client_id: str) -> str:
    """Return the shared Redis key for a client's authoritative custom network revision."""
    return f"{DEFAULT_CUSTOM_NETWORK_CACHE_PREFIX}:client_rev:{client_id}"


def _build_redis_client() -> redis.Redis:
    dsn = (os.getenv("HLTHPRT_REDIS_ADDRESS") or "").strip()
    if dsn:
        return redis.Redis.from_url(dsn, socket_connect_timeout=1.0, socket_timeout=1.0)
    settings = build_redis_settings()
    return redis.Redis(
        host=str(settings.host),
        port=settings.port,
        password=settings.password,
        db=settings.database,
        ssl=settings.ssl,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )


def _write_client_revision_sync(client_id: str, revision: int, active_count: int) -> int:
    cache_key = custom_network_client_rev_key(client_id)
    rev_int = int(revision)
    encoded = f"{rev_int}:{int(active_count)}"
    client = _build_redis_client()
    try:
        written: Any = client.eval(
            _MONOTONIC_CLIENT_REV_LUA,
            1,
            cache_key,
            str(rev_int),
            encoded,
            str(CUSTOM_NETWORK_CLIENT_REV_TTL_SECONDS),
        )
        return 1 if int(written or 0) else 0
    finally:
        try:
            client.close()
        except Exception:
            logger.debug("Ignoring Redis close error for custom network cache publisher.")


async def publish_client_custom_network_revision(
    client_id: str,
    revision: int,
    active_count: int,
) -> None:
    """Publish committed `(revision, active_count)` to Redis after PostgreSQL COMMIT.

    Errors are logged and swallowed so a transient Redis outage never rolls back a
    committed PostgreSQL mutation.
    """
    normalized_client = str(client_id or "").strip()
    if not normalized_client:
        return None
    try:
        await asyncio.to_thread(
            _write_client_revision_sync,
            normalized_client,
            int(revision),
            int(active_count),
        )
    except Exception as exc:
        logger.warning(
            "Failed to publish custom network client revision to Redis (client_id=%s revision=%s): %s",
            normalized_client,
            revision,
            exc,
        )
    return None
