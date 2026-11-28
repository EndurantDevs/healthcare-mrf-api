# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stop waiting for the address cutover lock when one holder keeps the live tables for too long."""

from __future__ import annotations

import asyncio
import logging
import os
from time import monotonic

from process import entity_address_preparation_admission as preparation_admission

logger = logging.getLogger(__name__)

# Brief API readers drain within seconds; a holder still there after this long will not drain in the window.
DEFAULT_LONG_BLOCKER_SECONDS = 300

# pg_locks is visible to every role, unlike another role's pg_stat_activity times, so age is measured here.
_HOLDERS_SQL = """
SELECT DISTINCT held.pid, coalesce(activity.usename::text, '-') AS role
  FROM pg_locks AS held
  LEFT JOIN pg_stat_activity AS activity ON activity.pid = held.pid
 WHERE held.locktype = 'relation'
   AND held.granted
   AND held.pid <> pg_backend_pid()
   AND held.database = (SELECT oid FROM pg_database WHERE datname = current_database())
   AND held.relation IN (
       SELECT relation.oid
         FROM pg_class AS relation
         JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = :db_schema AND relation.relname = ANY(CAST(:relation_names AS text[]))
   );
"""


class CutoverBlockedByLongTransaction(RuntimeError):
    """One holder kept the live address tables past the bound; retrying for the window cannot succeed."""


def long_blocker_seconds() -> int:
    """Return how long one holder may block before the wait ends; 0 keeps waiting through the whole window."""
    raw = os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_LONG_BLOCKER_SECONDS", "").strip()
    return max(int(raw), 0) if raw else DEFAULT_LONG_BLOCKER_SECONDS


async def wait_before_retry(
    database, db_schema, relation_names, held_since_by_pid, attempt, max_attempts, delay_ms
) -> None:
    """Fail now when the same holder has blocked the cutover too long; otherwise wait for brief readers."""
    min_seconds = long_blocker_seconds()
    if min_seconds:
        holder_rows = await preparation_admission.read_all(
            database, _HOLDERS_SQL, db_schema=db_schema, relation_names=list(relation_names)
        )
        now = monotonic()
        roles_by_pid = {int(pid): str(role) for pid, role in holder_rows}
        for pid in set(held_since_by_pid) - set(roles_by_pid):
            del held_since_by_pid[pid]
        for pid, role in sorted(roles_by_pid.items()):
            blocked_seconds = int(now - held_since_by_pid.setdefault(pid, now))
            if blocked_seconds >= min_seconds:
                raise CutoverBlockedByLongTransaction(
                    f"entity-address cutover blocked for {blocked_seconds}s by pid={pid} role={role}"
                )
    logger.warning(
        "Entity-address cutover lock unavailable on attempt %d/%d; retrying in %dms", attempt, max_attempts, delay_ms
    )
    await asyncio.sleep(delay_ms / 1000)
