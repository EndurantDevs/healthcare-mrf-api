"""Bounded live ARQ queue depth counting excluding expired entries."""

from __future__ import annotations

import redis

QUEUE_DEPTH_EXACT_SCAN_LIMIT = 2000
QUEUE_DEPTH_EXISTS_CHUNK_SIZE = 500
ARQ_JOB_KEY_PREFIX = b"arq:job:"


def live_queue_depth(client: redis.Redis, queue: str) -> int:
    """Count sorted-set queue members that still have a backing ARQ job key."""
    total = int(client.zcard(queue) or 0)
    if total <= 0 or total > QUEUE_DEPTH_EXACT_SCAN_LIMIT:
        return max(0, total)
    members = list(client.zrange(queue, 0, -1) or ())
    if not members:
        return 0
    job_keys = [
        ARQ_JOB_KEY_PREFIX + (member if isinstance(member, bytes) else str(member).encode("utf-8"))
        for member in members
    ]
    return sum(
        int(client.exists(*job_keys[offset : offset + QUEUE_DEPTH_EXISTS_CHUNK_SIZE]) or 0)
        for offset in range(0, len(job_keys), QUEUE_DEPTH_EXISTS_CHUNK_SIZE)
    )
