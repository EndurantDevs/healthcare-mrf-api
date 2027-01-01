# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read published directory payloads through portable logical edition names."""

import json
import re
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from api import control
from api import provider_directory_control_catalog as catalog
from api import provider_directory_source_outcomes as outcomes
from api.endpoint import npi
from api.provider_list_sql import _address_phone_candidates_cte
from process import provider_directory_named_edition as named
from tests.test_provider_directory_source_outcomes import (
    DATASET_ID,
    ENDPOINT_ID,
    ROOT_RUN_ID,
    SOURCE_IDS,
    _catalog,
    _dataset_row,
    _expected_outcome_summary,
    _identity_proof,
    _MappingResult,
    _metadata,
    _relation_metadata,
)


def _connection():
    header = _dataset_row()
    header["previous_dataset_id"] = None
    header["publication_metadata_json"] = _metadata(
        outcome_resource_counts_v1=_identity_proof(), **_relation_metadata()
    )
    pointer_by_field = dict(
        endpoint_id=ENDPOINT_ID,
        dataset_id=DATASET_ID,
        schema_name="directory_edition_example",
        previous_dataset_id=None,
        previous_schema_name=None,
        aliases=list(SOURCE_IDS),
    )
    return SimpleNamespace(
        copy_to_table=True,
        header=header,
        pointer=pointer_by_field,
        fetchval=AsyncMock(return_value="provider_directory_editions.current_edition"),
        fetch=AsyncMock(side_effect=lambda *_args: [deepcopy(pointer_by_field)]),
        fetchrow=AsyncMock(side_effect=lambda *_args: deepcopy(header)),
        execute=AsyncMock(),
    )


async def test_absent_named_pointer_preserves_legacy_read():
    connection = _connection()
    connection.fetchval.return_value = None
    assert await named.named_current_editions(connection, "mrf") == ()
    connection.fetch.assert_not_awaited()
    assert named.source_relation_sql("mrf", named.HEADER, columns=("dataset_id",)) == '"mrf"."' + named.HEADER + '"'


async def test_logical_read_is_portable_and_keeps_the_pinned_predecessor():
    original, restored = _connection(), _connection()
    editions = await named.named_current_editions(original, "mrf", SOURCE_IDS)
    assert await named.named_current_editions(restored, "mrf", SOURCE_IDS) == editions
    original.pointer.update(dataset_id="new-dataset", schema_name="new_edition")
    sql = named.source_relation_sql(
        "mrf", "provider_directory_dataset_resource", editions, columns=("dataset_id", "resource_id", "payload_json")
    )
    assert 'FROM "directory_edition_example".' in sql and "new_edition" not in sql
    assert "WHERE dataset_id='" + DATASET_ID + "'" in sql
    assert editions[0].header["acquisition_root_run_id"] == ROOT_RUN_ID
    assert all("oid" not in call.args[0].lower() for call in original.fetchrow.await_args_list)


@pytest.mark.parametrize("damage", ["missing", "dataset", "endpoint", "status", "sources", "schema"])
async def test_malformed_named_edition_fails_closed(damage):
    connection = _connection()
    if damage == "missing":
        connection.fetchrow.side_effect = None
        connection.fetchrow.return_value = None
    elif damage == "schema":
        connection.pointer["schema_name"] = "pg_catalog"
    elif damage == "sources":
        connection.header["publication_metadata_json"]["source_ids"] = ["unregistered"]
    else:
        connection.header[{"dataset": "dataset_id", "endpoint": "endpoint_id", "status": "status"}[damage]] = "other"
    with pytest.raises(RuntimeError, match="named_edition_invalid"):
        await named.named_current_editions(connection, "mrf")


async def test_nonempty_rollback_preserves_the_original_edition_header():
    connection = _connection()
    connection.pointer.update(
        dataset_id="edition-b",
        schema_name="edition_b",
        previous_dataset_id=DATASET_ID,
        previous_schema_name="edition_a",
    )
    connection.header.update(dataset_id="edition-b", previous_dataset_id=DATASET_ID)
    pinned = await named.named_current_editions(connection, "mrf")
    connection.pointer.update(
        dataset_id=DATASET_ID,
        schema_name="edition_a",
        previous_dataset_id="edition-b",
        previous_schema_name="edition_b",
    )
    connection.header.update(dataset_id=DATASET_ID, previous_dataset_id=None)
    restored = await named.named_current_editions(connection, "mrf")
    assert restored[0].schema_name == "edition_a" and restored[0].header["previous_dataset_id"] is None
    assert pinned[0].schema_name == "edition_b" and pinned[0].header["previous_dataset_id"] == DATASET_ID
    assert 'FROM "edition_b".' in named.source_relation_sql(
        "mrf", "provider_directory_dataset_resource", pinned, columns=("dataset_id", "resource_id")
    )


async def test_legacy_catalog_predecessor_restores_its_header_and_payload_once():
    connection = _connection()
    connection.pointer.update(
        dataset_id="edition-b",
        schema_name="edition_b",
        previous_dataset_id=DATASET_ID,
        previous_schema_name="mrf",
    )
    connection.header.update(dataset_id="edition-b", previous_dataset_id=DATASET_ID)
    pinned = await named.named_current_editions(connection, "mrf")
    connection.pointer.update(
        dataset_id=DATASET_ID,
        schema_name="mrf",
        previous_dataset_id="edition-b",
        previous_schema_name="edition_b",
    )
    connection.header.update(dataset_id=DATASET_ID, previous_dataset_id=None)
    restored = await named.named_current_editions(connection, "mrf")
    assert restored[0].schema_name == "mrf"
    assert restored[0].header["previous_dataset_id"] is None
    for table_name in (named.HEADER, "provider_directory_dataset_resource"):
        relation = named.source_relation_sql("mrf", table_name, restored, columns=("dataset_id",))
        assert relation.count("WHERE dataset_id='" + DATASET_ID + "'") == 1
        assert "dataset_id NOT IN ('" + DATASET_ID + "')" in relation
        assert "edition_b" not in relation
    registration = named.source_registration_sql("mrf", restored)
    assert "source_id IN ('source-a','source-b')" in registration
    assert 'FROM "mrf"."provider_directory_source"' in registration
    assert 'FROM "edition_b".' in named.source_relation_sql(
        "mrf", "provider_directory_dataset_resource", pinned, columns=("dataset_id",)
    )


async def test_authenticated_source_catalog_reads_named_header(monkeypatch):
    connection = _connection()

    @asynccontextmanager
    async def reader():
        yield connection

    auth_calls = []
    monkeypatch.setattr(control, "_require_control_auth", lambda request: auth_calls.append(request))
    monkeypatch.setattr(control.db, "transaction", reader)
    monkeypatch.setattr(catalog, "provider_directory_source_catalog", _catalog)
    monkeypatch.setattr(catalog, "current_profile_selection_request", AsyncMock(return_value=None))
    monkeypatch.setattr(catalog, "cms_serving_candidate", AsyncMock(return_value=None))
    monkeypatch.setattr(outcomes.db, "execute", AsyncMock(return_value=_MappingResult([])))
    request = SimpleNamespace()
    result = await control.control_provider_directory_sources(request)
    payload = json.loads(result.body)
    assert auth_calls == [request]
    assert payload["items"][0]["current_outcome_summary"] == {
        **_expected_outcome_summary(),
        "endpoint_id": ENDPOINT_ID,
        "acquisition_root_run_id": ROOT_RUN_ID,
        "dataset_hash": "a" * 64,
    }
    assert connection.fetch.await_count == 1
    assert str(connection.execute.await_args.args[0]) == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"


async def test_source_catalog_authentication_precedes_named_reads(monkeypatch):
    def refuse(_request):
        raise PermissionError("authentication required")

    reader = AsyncMock(side_effect=AssertionError("unauthorized database read"))
    monkeypatch.setattr(control, "_require_control_auth", refuse)
    monkeypatch.setattr(control.db, "transaction", reader)
    with pytest.raises(PermissionError):
        await control.control_provider_directory_sources(SimpleNamespace())
    reader.assert_not_called()


async def test_source_catalog_named_lookup_failure_does_not_fall_back(monkeypatch):
    rollback_events = []

    @asynccontextmanager
    async def transaction():
        try:
            yield SimpleNamespace(execute=AsyncMock())
        except RuntimeError:
            rollback_events.append(True)
            raise

    monkeypatch.setattr(control, "_require_control_auth", lambda _request: None)
    monkeypatch.setattr(control.db, "transaction", transaction)
    monkeypatch.setattr(
        control, "named_editions_for_session", AsyncMock(side_effect=RuntimeError("invalid named header"))
    )
    projection = AsyncMock(side_effect=AssertionError("projection after failed named lookup"))
    fallback = Mock(side_effect=AssertionError("fallback after failed named lookup"))
    monkeypatch.setattr(control, "provider_directory_control_catalog", projection)
    monkeypatch.setattr(catalog, "provider_directory_source_catalog", fallback)
    with pytest.raises(RuntimeError, match="invalid named header"):
        await control.control_provider_directory_sources(SimpleNamespace())
    assert rollback_events == [True]
    projection.assert_not_awaited()
    fallback.assert_not_called()


async def test_payload_phone_and_overlay_queries_use_the_same_named_edition():
    editions = await named.named_current_editions(_connection(), "mrf")
    queries = (
        npi._named_role_evidence_sql("mrf", {}, editions=editions),
        npi._provider_directory_affiliation_evidence_sql("mrf", True, editions=editions),
        npi._provider_directory_overlay_query_sql(set(), editions=editions),
        str(npi._location_status_query("mrf", "mrf.provider_directory_address_overlay", editions=editions)),
        _address_phone_candidates_cte("mrf.entity_address_unified", editions=editions),
    )
    for query in queries:
        assert 'FROM "directory_edition_example"."provider_directory_endpoint_dataset"' in query
        assert 'FROM "directory_edition_example"."provider_directory_dataset_resource"' in query
        assert 'FROM "mrf"."provider_directory_source"' in query
        assert "WHERE dataset_id='" + DATASET_ID + "'" in query


async def test_office_reads_scan_each_current_header_once():
    (edition,) = await named.named_current_editions(_connection(), "mrf")
    for sql in (
        npi._provider_directory_overlay_query_sql(set(), editions=(edition,)),
        str(npi._location_status_query("mrf", "mrf.provider_directory_address_overlay", editions=(edition,))),
    ):
        for namespace in ("mrf", edition.schema_name):
            assert sql.count(f'FROM "{namespace}"."provider_directory_endpoint_dataset"') == 1


async def test_edition_without_summary_column_reads_its_full_document():
    connection = _connection()
    connection.pointer["has_metadata_summary"] = True
    (with_summary,) = await named.named_current_editions(connection, "mrf")
    without_summary = replace(
        with_summary,
        endpoint_id="endpoint-without-summary",
        dataset_id="dataset-without-summary",
        schema_name="directory_edition_without_summary",
        has_metadata_summary=False,
    )
    sql = named.source_relation_sql(
        "mrf",
        named.HEADER,
        (with_summary, without_summary),
        columns=("dataset_id", "publication_metadata_json"),
        use_summary=True,
    )
    _catalog_arm, summary_arm, full_arm = sql.split(" UNION ALL ")
    assert "coalesce(publication_metadata_summary_json," in summary_arm
    assert "publication_metadata_summary_json" not in full_arm
    assert '"publication_metadata_json"::jsonb AS "publication_metadata_json"' in full_arm


async def test_legacy_header_extracts_source_ids_once_and_bounds_proposal_fallback():
    """Avoid triple full-document jsonb casts on legacy headers and bound proposal metadata fallback."""
    from process.provider_directory_profile_uhc_flex_store import _profile_selection_dataset_sql

    connection = _connection()
    editions = await named.named_current_editions(connection, "mrf")
    sql = named.source_relation_sql(
        "mrf",
        named.HEADER,
        editions,
        columns=("dataset_id", "is_current", "publication_metadata_json"),
        use_summary=True,
    )
    catalog_arm, _edition_arm = sql.split(" UNION ALL ")
    assert "LEFT JOIN LATERAL (" in catalog_arm
    assert "OFFSET 0) AS _legacy_src ON TRUE" in catalog_arm
    assert catalog_arm.count("(publication_metadata_json->'source_ids')::jsonb") == 1
    assert "publication_metadata_json::jsonb->'source_ids'" not in catalog_arm
    assert 'coalesce(publication_metadata_summary_json,"publication_metadata_json"::jsonb)' in catalog_arm

    proposal_sql = _profile_selection_dataset_sql(
        '"mrf"."provider_directory_endpoint_dataset"', '"mrf"', exact_readiness=False
    )
    assert "AS _metadata_fallback ON TRUE" in proposal_sql
    assert "OFFSET 0" in proposal_sql
    assert "json_build_object('source_ids', _metadata_fallback.source_ids)" in proposal_sql

    exact_sql = _profile_selection_dataset_sql(
        '"mrf"."provider_directory_endpoint_dataset"', '"mrf"', exact_readiness=True
    )
    assert "_metadata_fallback" not in exact_sql
    assert "dataset.publication_metadata_json" in exact_sql


@pytest.mark.parametrize("affiliation", [False, True])
async def test_named_evidence_probes_every_relation_by_key(affiliation):
    """A plain join cannot push its keys into the edition arms, so it reads every resource of that type."""
    connection = _connection()
    connection.pointer["has_metadata_summary"] = True
    editions = await named.named_current_editions(connection, "mrf")
    plan_table = npi.PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE
    flags = dict.fromkeys(
        (
            "provider_directory_network_catalog",
            "provider_directory_organization_affiliation",
            npi.PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE,
            npi.PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE,
            plan_table,
            f"{plan_table}.plan_active",
            f"{plan_table}.plan_identifier",
        ),
        True,
    )
    query = (
        npi._provider_directory_affiliation_evidence_sql("mrf", True, True, True, True, editions=editions)
        if affiliation
        else npi._named_role_evidence_sql("mrf", flags, editions=editions)
    )
    query = " ".join(query.split())
    evidence_body = query.split("requested_affiliations AS (" if affiliation else "requested_roles AS (", 1)[1]
    joined_relations = set(re.findall(r"JOIN (current_\w+|\(SELECT \"\w+\")", evidence_body))
    # The whole-plan read serves only datasets without complete plan edges.
    assert joined_relations == {"current_insurance_plans"}
    assert evidence_body.count("JOIN current_insurance_plans AS current_plan") == 1
    assert "insurance_plan.plan_active OFFSET 0) AS insurance_plan" in evidence_body
    edition = '"directory_edition_example".'
    assert f'"payload_json"::jsonb AS "payload_json" FROM {edition}"provider_directory_dataset_resource"' in query
    assert (
        'coalesce(publication_metadata_summary_json,"publication_metadata_json"::jsonb) '
        f'AS "publication_metadata_json" FROM {edition}"provider_directory_endpoint_dataset"'
    ) in query


@pytest.mark.parametrize("affiliation", [False, True])
async def test_evidence_loader_passes_the_named_relations_to_its_query(monkeypatch, affiliation):
    connection = _connection()
    flags = dict.fromkeys(
        (
            "provider_directory_network_catalog",
            "provider_directory_organization_affiliation",
            "provider_directory_dataset_network_plan",
            "provider_directory_dataset_affiliation_organization",
            "provider_directory_dataset_insurance_plan",
        ),
        True,
    )
    monkeypatch.setattr(npi, "_provider_directory_evidence_tables", AsyncMock(return_value=flags))
    monkeypatch.setattr(npi, "_disable_provider_directory_evidence_jit", AsyncMock())
    execute = AsyncMock(return_value=_MappingResult([]))
    monkeypatch.setattr(npi, "_execute_stmt", execute)
    loader = (
        npi._fetch_provider_directory_affiliation_evidence_map
        if affiliation
        else npi._fetch_provider_directory_role_evidence_map
    )
    assert await loader([(SOURCE_IDS[0], "role-1")], session=connection) == {}
    query = str(execute.await_args.args[0])
    assert 'FROM "directory_edition_example"."provider_directory_dataset_network_plan"' in query
    assert 'FROM "directory_edition_example"."provider_directory_dataset_insurance_plan"' in query
    assert 'FROM "directory_edition_example"."provider_directory_dataset_resource"' in query
    assert connection.fetch.await_args.args[-1] == [SOURCE_IDS[0]]


async def test_named_catalog_keeps_a_newer_validated_candidate(monkeypatch):
    import datetime as dt

    editions = await named.named_current_editions(_connection(), "mrf")
    candidate = _dataset_row(
        dataset_id="candidate-new",
        status="validated",
        is_current=False,
        validated_at=dt.datetime(2035, 1, 1),
        published_at=None,
    )
    monkeypatch.setattr(outcomes.db, "execute", AsyncMock(return_value=_MappingResult([candidate])))
    result = await outcomes.enrich_provider_directory_source_catalog(_catalog(), editions=editions)
    assert result["items"][0]["outcome_summary"]["dataset_id"] == "candidate-new"
    assert result["items"][0]["current_outcome_summary"]["dataset_id"] == DATASET_ID


async def test_named_payload_keeps_unselected_catalog_aliases_out_of_its_scope():
    connection = _connection()
    connection.pointer["aliases"].append("unselected-alias")
    editions = await named.named_current_editions(connection, "mrf")
    registration = named.source_registration_sql("mrf", editions)
    assert "unselected-alias" not in registration
    assert "source_id IN ('source-a','source-b')" in registration
    assert "endpoint_id IS NULL OR endpoint_id NOT IN" in registration


@pytest.mark.parametrize("source_id", ["source-a", "unselected-alias"])
async def test_profile_lookup_uses_only_the_named_editions_selected_aliases(monkeypatch, source_id):
    import importlib

    directory = importlib.import_module("process.provider_directory_fhir")
    connection = _connection()
    connection.pointer["aliases"].append("unselected-alias")
    editions = await named.named_current_editions(connection, "mrf", [source_id])

    @asynccontextmanager
    async def selection(*_arguments):
        yield editions

    async def first(query, **parameters):
        assert parameters["source_id"] == source_id
        assert named.source_registration_sql("mrf", editions) + " AS source" in query
        assert "source_id IN ('source-a','source-b')" in query
        assert "unselected-alias" not in query
        return {"dataset_id": DATASET_ID} if source_id == "source-a" else None

    monkeypatch.setattr(named, "artifact_selection_snapshot", selection)
    monkeypatch.setattr(directory.db, "first", first)
    monkeypatch.setattr(directory, "_schema", lambda: "mrf")
    assert await named.current_profile_dataset_map(directory, source_id) == (
        {"dataset_id": DATASET_ID} if source_id == "source-a" else {}
    )


def _batch_pointer_and_header(index: int) -> tuple[dict, dict]:
    """Build one synthetic pointer and matching published header row."""
    import datetime as dt

    endpoint_id = f"ep_{index}"
    dataset_id = f"pdds_{index:04d}"
    schema_name = f"directory_edition_{index:032d}"
    source_id = f"source_{index}"
    pointer_by_field = {
        "endpoint_id": endpoint_id,
        "dataset_id": dataset_id,
        "schema_name": schema_name,
        "previous_dataset_id": None,
        "previous_schema_name": None,
        "aliases": [source_id],
        "last_probed_at": None,
    }
    header_by_field = {
        "endpoint_id": endpoint_id,
        "dataset_id": dataset_id,
        "status": "published",
        "is_current": True,
        "published_at": dt.datetime(2026, 1, 1),
        "superseded_at": None,
        "acquisition_root_run_id": f"run_{index}",
        "dataset_hash": "a" * 64,
        "resource_count": index,
        "publication_metadata_json": {"source_ids": [source_id]},
    }
    return pointer_by_field, header_by_field


@pytest.mark.asyncio
async def test_named_current_editions_batches_compact_headers_in_chunks(monkeypatch):
    """Fetch multiple compact published edition headers in chunked UNION ALL queries."""
    monkeypatch.setattr(named, "_EDITION_HEADER_BATCH_SIZE", 2)
    pairs = [_batch_pointer_and_header(index) for index in range(5)]
    pointers = [pointer for pointer, _header in pairs]
    headers_by_dataset = {header["dataset_id"]: (idx, header) for idx, (_p, header) in enumerate(pairs)}
    fetch_calls = []

    async def fake_fetch(sql, *args):
        fetch_calls.append((sql, args))
        if 'FROM "provider_directory_editions"."current_edition"' in sql:
            return pointers
        assert " UNION ALL " in sql or len(args) == 1
        return [{"_edition_index": headers_by_dataset[ds][0], **headers_by_dataset[ds][1]} for ds in args]

    conn = SimpleNamespace(
        fetchval=AsyncMock(return_value="provider_directory_editions.current_edition"),
        fetch=AsyncMock(side_effect=fake_fetch),
        fetchrow=AsyncMock(side_effect=AssertionError("batched compact read must not call fetchrow")),
    )
    editions = await named.named_current_editions(conn, "mrf", include_full_header=False)
    assert [edition.endpoint_id for edition in editions] == [f"ep_{index}" for index in range(5)]
    assert len(fetch_calls) == 4  # 1 pointer query + 3 chunked header batches (2 + 2 + 1)
    assert all("_edition_index" not in edition.header for edition in editions)


@pytest.mark.asyncio
async def test_named_current_editions_batch_rejects_missing_or_duplicate_headers():
    """Fail closed when any batched edition header is missing or duplicated."""
    pairs = [_batch_pointer_and_header(index) for index in range(2)]
    pointers = [pointer for pointer, _header in pairs]

    async def missing_fetch(sql, *args):
        if "current_edition" in sql:
            return pointers
        return [{"_edition_index": 0, **pairs[0][1]}]

    conn = SimpleNamespace(
        fetchval=AsyncMock(return_value="provider_directory_editions.current_edition"),
        fetch=AsyncMock(side_effect=missing_fetch),
    )
    with pytest.raises(RuntimeError, match="provider_directory_named_edition_invalid"):
        await named.named_current_editions(conn, "mrf", include_full_header=False)

    async def dup_fetch(sql, *args):
        if "current_edition" in sql:
            return pointers
        return [{"_edition_index": 0, **pairs[0][1]}, {"_edition_index": 0, **pairs[0][1]}]

    conn.fetch = AsyncMock(side_effect=dup_fetch)
    with pytest.raises(RuntimeError, match="provider_directory_named_edition_invalid"):
        await named.named_current_editions(conn, "mrf", include_full_header=False)


@pytest.mark.asyncio
async def test_named_current_editions_prefers_summary_json_per_schema():
    """Use bounded publication_metadata_summary_json per schema without detoasting full JSON."""
    pair_with_summary = _batch_pointer_and_header(0)
    pair_legacy = _batch_pointer_and_header(1)
    pair_with_summary[0]["has_metadata_summary"] = True
    pair_legacy[0]["has_metadata_summary"] = False
    pointers = [pair_with_summary[0], pair_legacy[0]]
    headers_by_dataset = {
        pair_with_summary[1]["dataset_id"]: (0, pair_with_summary[1]),
        pair_legacy[1]["dataset_id"]: (1, pair_legacy[1]),
    }
    captured_queries = []

    async def fake_fetch(sql, *args):
        captured_queries.append(sql)
        if 'FROM "provider_directory_editions"."current_edition"' in sql:
            return pointers
        return [
            {"_edition_index": headers_by_dataset[dataset_id][0], **headers_by_dataset[dataset_id][1]}
            for dataset_id in args
        ]

    conn = SimpleNamespace(
        fetchval=AsyncMock(return_value="provider_directory_editions.current_edition"),
        fetch=AsyncMock(side_effect=fake_fetch),
        fetchrow=AsyncMock(side_effect=AssertionError("batched compact read must not call fetchrow")),
    )
    editions = await named.named_current_editions(conn, "mrf", include_full_header=False)
    assert len(editions) == 2
    pointer_sql, header_sql = captured_queries
    assert "has_metadata_summary" in pointer_sql
    assert "oid" not in pointer_sql.lower()
    branch_summary, branch_legacy = header_sql.split(" UNION ALL ")
    assert "publication_metadata_summary_json" in branch_summary
    assert "publication_metadata_summary_json" not in branch_legacy

    single_conn = SimpleNamespace(
        fetchval=AsyncMock(return_value="provider_directory_editions.current_edition"),
        fetch=AsyncMock(return_value=[pair_with_summary[0]]),
        fetchrow=AsyncMock(return_value=pair_with_summary[1]),
    )
    single_editions = await named.named_current_editions(single_conn, "mrf", include_full_header=False)
    assert len(single_editions) == 1
    assert "publication_metadata_summary_json" in single_conn.fetchrow.await_args.args[0]
