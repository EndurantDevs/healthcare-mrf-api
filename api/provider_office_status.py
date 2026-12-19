# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Resolve large office lists with at most two role lookups per snapshot."""

from contextlib import contextmanager
from contextvars import ContextVar

from sqlalchemy import text

# Keep one statement for smaller reads and for offices with little repeated evidence.
MIN_BATCH_ROLES = 1024
_COLLECTED_MEMBERS: ContextVar[dict[str, list[str]] | None] = ContextVar(
    "provider_office_status_collected_members",
    default=None,
)


@contextmanager
def collect_status_members(members_by_representative: dict[str, list[str]]):
    """Capture representative -> expanded member lists observed during status queries."""
    token = _COLLECTED_MEMBERS.set(members_by_representative)
    try:
        yield members_by_representative
    finally:
        _COLLECTED_MEMBERS.reset(token)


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


def _status_and_members_from_result(query_result):
    status_by_record_id: dict[str, str] = {}
    member_sets_by_rep: dict[str, set[str]] = {}
    for status_record in query_result.all():
        mapping = getattr(status_record, "_mapping", status_record)
        record_id = str(mapping["source_record_id"] or "").strip()
        if not record_id:
            continue
        rep_id = str(mapping.get("representative_record_id") or "").strip() if hasattr(mapping, "get") else ""
        if rep_id:
            member_sets_by_rep.setdefault(rep_id, set()).add(record_id)
        is_visible = mapping.get("is_visible", True) if hasattr(mapping, "get") else True
        if is_visible:
            status_by_record_id[record_id] = str(mapping["location_status"] or "unknown").lower()
    members_by_representative = {rep_id: sorted(member_set) for rep_id, member_set in member_sets_by_rep.items()}
    return status_by_record_id, members_by_representative


def _merge_member_maps(target_by_rep: dict[str, list[str]], incoming_by_rep: dict[str, list[str]]) -> None:
    for rep_id, incoming_members in incoming_by_rep.items():
        existing_members = target_by_rep.setdefault(rep_id, [])
        existing_set = set(existing_members)
        for member_id in incoming_members:
            if member_id not in existing_set:
                existing_set.add(member_id)
                existing_members.append(member_id)
        existing_members.sort()


def _has_active_group_member(group, status_by_id, members_by_rep) -> bool:
    for key in group:
        if status_by_id.get(key) == "active":
            return True
        if any(status_by_id.get(member_id) == "active" for member_id in members_by_rep.get(key, ())):
            return True
    return False


async def read_office_statuses(execute_stmt, session, query, record_ids, offices):
    """Only an active role fixes the final office status regardless of remaining evidence."""
    collected_members_by_rep: dict[str, list[str]] = {}

    async def lookup(ids):
        """Use the same edition selection and session for every batch."""
        params_by_name = {"source_record_ids": ids}
        if ":overlay_source_ids" in str(query):
            if not ids:
                return {}
            from process.provider_directory_address_overlay_collapse import extract_fhir_record_source_ids

            source_ids = extract_fhir_record_source_ids(ids)
            if source_ids is None:
                raise ValueError("overlay_source_ids_unavailable")
            params_by_name["overlay_source_ids"] = list(source_ids)
        lookup_result = await execute_stmt(query, session=session, params=params_by_name)
        batch_status_by_id, batch_members_by_rep = _status_and_members_from_result(lookup_result)
        _merge_member_maps(collected_members_by_rep, batch_members_by_rep)
        return batch_status_by_id

    groups = _office_roles(offices, record_ids)
    first_ids = {group[0] for group in groups}
    if not first_ids or len(first_ids) * 4 > len(record_ids):
        status_by_id = await lookup(record_ids)
    else:
        # A borrowed session can use READ COMMITTED. Never mix two directory snapshots.
        isolation = await execute_stmt(text("SELECT current_setting('transaction_isolation')"), session=session)
        if isolation.scalar_one() not in ("repeatable read", "serializable"):
            status_by_id = await lookup(record_ids)
        else:
            status_by_id = await lookup(sorted(first_ids))
            remaining_ids = set()
            for group in groups:
                if not _has_active_group_member(group, status_by_id, collected_members_by_rep):
                    remaining_ids.update(group)
            remaining_ids.difference_update(first_ids)
            if remaining_ids:
                status_by_id.update(await lookup(sorted(remaining_ids)))

    sink_by_rep = _COLLECTED_MEMBERS.get()
    if sink_by_rep is not None and collected_members_by_rep:
        _merge_member_maps(sink_by_rep, collected_members_by_rep)
    return status_by_id
