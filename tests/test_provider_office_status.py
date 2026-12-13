# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Exercise office-level role resolution through the provider loader."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api import provider_profile_snapshot
from api.endpoint import npi
from tests.provider_profile_snapshot_postgres_support import snapshot_database

pytestmark = pytest.mark.asyncio


def _role(index):
    return f"provider_directory_fhir:practitioner_role:source:{index}"


def _office(*ids, mixed=False):
    sources = ["provider_directory_fhir"]
    if mixed:
        sources.append("primary")
    return {"source_record_ids": list(ids), "address_sources": sources}


def _reader(monkeypatch, status_by_id, *, isolation="repeatable read", failure=None):
    reader = SimpleNamespace(info={}, begin_nested=Mock(side_effect=nullcontext))
    requests = []
    queries = []
    editions = AsyncMock(return_value=())
    monkeypatch.setattr(npi, "_named_directory_editions", editions)

    async def execute(query, *, session, params=None):
        assert session is reader
        if "transaction_isolation" in str(query):
            return SimpleNamespace(scalar_one=lambda: isolation)
        assert "visible_roles AS" in str(query)
        queries.append(query)
        ids = params["source_record_ids"]
        requests.append(ids)
        if len(requests) == 2 and failure:
            raise failure
        rows = [{"source_record_id": key, "location_status": status_by_id[key]} for key in ids if key in status_by_id]
        return SimpleNamespace(all=lambda: rows)

    monkeypatch.setattr(npi, "_execute_stmt", execute)
    return reader, requests, queries, editions


async def test_active_proof_is_local_to_each_office(monkeypatch):
    role_ids = [_role(index) for index in range(1024)]
    first, last, shared, missing, late, ended = role_ids[:6]
    status_by_id = {first: "active", last: "inactive", shared: "inactive", late: "active", ended: "inactive"}
    offices = [
        _office("other", f" {first} ", first, *role_ids),
        _office(last, shared),
        _office(missing, shared),
        _office(last, late),
        _office(last, shared, mixed=True),
        _office(ended, first, role_ids[-1]),
        _office(),
    ]
    reader, requests, queries, editions = _reader(monkeypatch, status_by_id)
    await npi._apply_location_statuses(offices, session=reader, use_request_session=True)
    assert requests == [sorted([first, last, missing, ended]), sorted([shared, late])]
    assert queries[0] is queries[1]
    editions.assert_awaited_once()
    reader.begin_nested.assert_called_once_with()
    assert [office["location_status"] for office in offices] == [
        "active",
        "inactive",
        "unknown",
        "active",
        "unknown",
        "active",
        "unknown",
    ]
    assert all(
        office["location_status"] == npi._location_status_from_source_records(office["source_record_ids"], status_by_id)
        for office in offices
        if len(office["address_sources"]) == 1
    )


async def test_all_active_offices_need_one_lookup(monkeypatch):
    ids = [_role(index) for index in range(1200)]
    reader, requests, _, _ = _reader(monkeypatch, {ids[0]: "active"}, isolation="serializable")
    offices = [_office(*ids), _office(*ids[:3])]
    office_by_field = {"source_record_ids": None}
    await npi._apply_location_statuses([None, office_by_field, *offices], session=reader, use_request_session=True)
    assert office_by_field["location_status"] == "unknown"
    assert requests == [[ids[0]]]
    assert [office["location_status"] for office in offices] == ["active", "active"]


@pytest.mark.parametrize("reason", ["small", "sparse", "required", "tuple", "network", "read committed", "direct"])
async def test_preserve_complete_role_reads(monkeypatch, reason):
    ids = [_role(index) for index in range(32 if reason == "small" else 1200)]
    reader, requests, _, _ = _reader(
        monkeypatch,
        {ids[0]: "active", ids[1]: "inactive"},
        isolation="read committed" if reason == "read committed" else "repeatable read",
    )
    offices = [_office(key) for key in ids] if reason == "sparse" else [_office(*ids)]
    if reason == "tuple":
        offices.append({"source_record_ids": (ids[1],)})
    if reason == "network":
        monkeypatch.setattr(npi, "current_network_address_scope", lambda: object())
    if reason == "direct":
        result = await npi._fetch_location_status_by_record_id(ids, session=reader, use_request_session=True)
        assert result == {ids[0]: "active", ids[1]: "inactive"}
    else:
        await npi._apply_location_statuses(
            offices, session=reader, use_request_session=True, fail_closed=reason == "required"
        )
        assert offices[0]["location_status"] == "active"
        if reason == "tuple":
            assert offices[-1]["location_status"] == "inactive"
    assert requests == [sorted(ids)]


@pytest.mark.parametrize("error", [RuntimeError, ServiceUnavailable])
async def test_second_read_cannot_leave_partial_status(monkeypatch, error):
    ids = [_role(index) for index in range(1200)]
    reader, requests, _, _ = _reader(monkeypatch, {ids[0]: "active"}, failure=error("unavailable"))
    offices = [_office(*ids), _office(*ids[1:3])]
    with pytest.raises(error) if error is ServiceUnavailable else nullcontext():
        await npi._apply_location_statuses(offices, session=reader, use_request_session=True)
    assert requests == [ids[:2], [ids[2]]]
    if error is RuntimeError:
        assert [office["location_status"] for office in offices] == ["unknown", "unknown"]
    else:
        assert all("location_status" not in office for office in offices)


@pytest.mark.parametrize("fail_second", [False, True])
async def test_remaining_roles_share_the_reader_savepoint(monkeypatch, fail_second):
    ids = [_role(index) for index in range(1200)]
    offices = [_office(*ids), _office(*ids[1:3])]
    query = text(
        """SELECT key AS source_record_id,
                  CASE WHEN key = :ended THEN 'inactive'
                       WHEN key = :broken THEN (1 / (length(key) - length(key)))::text
                       ELSE 'active' END AS location_status
             FROM unnest(CAST(:source_record_ids AS text[])) AS keys(key)"""
    ).bindparams(ended=ids[1], broken=ids[2] if fail_second else "")
    monkeypatch.setattr(npi, "_location_status_query", Mock(return_value=query))
    monkeypatch.setattr(npi, "_named_directory_editions", AsyncMock(return_value=()))
    execute = AsyncMock(wraps=npi._execute_stmt)
    monkeypatch.setattr(npi, "_execute_stmt", execute)
    async with snapshot_database(monkeypatch, populated=False) as (database, schema):
        async with provider_profile_snapshot.provider_profile_read_snapshot(database, schema) as session:
            transaction = session.get_transaction()
            await npi._apply_location_statuses(offices, session=session, use_request_session=True)
            calls = [call for call in execute.await_args_list if call.args[0] is query]
            assert [call.kwargs["params"]["source_record_ids"] for call in calls] == [ids[:2], [ids[2]]]
            assert all(call.kwargs["session"] is session for call in calls)
            assert [office["location_status"] for office in offices] == ["unknown" if fail_second else "active"] * 2
            assert session.get_transaction() is transaction and transaction.is_active
            assert session.get_nested_transaction() is None
            assert await session.scalar(text("SELECT 1")) == 1
