# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Resolve large office lists with at most two role lookups per snapshot."""

from sqlalchemy import text

# Keep one statement for smaller reads and for offices with little repeated evidence.
MIN_BATCH_ROLES = 1024


def _office_roles(offices, record_ids):
    if not offices or len(record_ids) < MIN_BATCH_ROLES:
        return []
    available_ids = set(record_ids)
    groups = []
    for office in offices:
        if not isinstance(office, dict):
            continue
        raw_ids = office.get("source_record_ids")
        if raw_ids is None:
            continue
        # The evidence merger expands lists only. The final reducer also accepts
        # other containers, whose IDs might occur in a different office's list.
        if not isinstance(raw_ids, list):
            return []
        roles = [key for raw in raw_ids if (key := str(raw or "").strip()) in available_ids]
        if roles:
            groups.append(roles)
    return groups


def _status_map_from_result(query_result):
    status_by_record_id: dict[str, str] = {}
    for status_record in query_result.all():
        mapping = getattr(status_record, "_mapping", status_record)
        record_id = str(mapping["source_record_id"] or "").strip()
        if record_id:
            status_by_record_id[record_id] = str(mapping["location_status"] or "unknown").lower()
    return status_by_record_id


async def read_office_statuses(execute_stmt, session, query, record_ids, offices):
    """Only an active role fixes the final office status regardless of remaining evidence."""

    async def lookup(ids):
        """Use the same edition selection and session for every batch."""
        result = await execute_stmt(query, session=session, params={"source_record_ids": ids})
        return _status_map_from_result(result)

    groups = _office_roles(offices, record_ids)
    first_ids = {group[0] for group in groups}
    if not first_ids or len(first_ids) * 4 > len(record_ids):
        return await lookup(record_ids)

    # A borrowed session can use READ COMMITTED. Never mix two directory snapshots.
    isolation = await execute_stmt(text("SELECT current_setting('transaction_isolation')"), session=session)
    if isolation.scalar_one() not in ("repeatable read", "serializable"):
        return await lookup(record_ids)

    status_by_id = await lookup(sorted(first_ids))
    remaining_ids = set()
    for group in groups:
        if not any(status_by_id.get(key) == "active" for key in group):
            remaining_ids.update(group)
    remaining_ids.difference_update(first_ids)
    if remaining_ids:
        status_by_id.update(await lookup(sorted(remaining_ids)))
    return status_by_id
