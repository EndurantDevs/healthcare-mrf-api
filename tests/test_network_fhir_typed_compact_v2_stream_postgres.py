# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL binary COPY parity and fallback tests for compact-v2 Stage 4 streaming capture."""

import json
import os
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg
import pytest

from process import network_fhir_typed_capture as capture_mod
from process import network_fhir_typed_hyperedge as hyperedge
from process import network_fhir_typed_source as typed_source
from process import network_fhir_typed_streaming_capture as streaming_mod
from process import provider_directory_compact_edition as compact_edition
from process import provider_directory_compact_payload as compact_payload
from process.network_fhir_typed_contract import (
    AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,
    V7_KINDS,
    TypedFHIRGraphError,
)
from process.provider_directory_anthem import SOURCE_ID as PRIMARY_ORG_FALLBACK_SOURCE_ID
from tests.test_network_fhir_typed_streaming_v7_postgres import (
    _AS_OF,
    _HASH_A,
    _build_fixture_rows,
    _make_export_and_origin,
)

pytestmark = pytest.mark.asyncio

_V7_COLUMNS = {**hyperedge.HYPEREDGE_COLUMNS, **hyperedge.V7_EXTRA_COLUMNS}
_V7_KEYS = {
    **hyperedge.HYPEREDGE_KEYS,
    "provider_only_roles": ("network_source_key", "provider_id", "is_affiliation", "resource_id"),
    "period_bounds": ("bound_seq",),
    "organizations": ("resource_id",),
}
_ENTITY_TYPES = ("Location", "Organization", "Practitioner")
_ROLE_TYPES = ("OrganizationAffiliation", "PractitionerRole")


def _test_dsn():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


async def _copy_query_bytes(connection, query, *args):
    buf = bytearray()

    async def _collect(raw_bytes):
        buf.extend(raw_bytes)

    await connection.copy_from_query(query, *args, output=_collect, format="binary")
    return bytes(buf)


async def _load_compact_v2_fixture_schema(connection, schema_name, dataset_id, witness_entries):
    tables = compact_payload.CompactPayloadTables(
        schema_name,
        compact_edition.OUTPUT_ALIASES,
        compact_edition.REFERENCE_SETS,
        compact_edition.BODY_BLOCKS,
        compact_edition.SHARED_BODIES,
        compact_edition.REFERENCE_TOKENS,
        shared_body_index="shared_body_index",
        is_v2=True,
    )
    await connection.execute(f'CREATE SCHEMA "{schema_name}"')
    for statement in compact_payload.compact_payload_ddl(tables):
        await connection.execute(statement)
    compact_entries = [
        {
            "dataset_id": dataset_id,
            "resource_type": entry["resource_type"],
            "resource_id": entry["resource_id"],
            "payload_hash": entry["payload_hash"],
            "payload_json": json.loads(entry["payload_json"]),
            "acquired_resource_sha256": entry["acquired_resource_sha256"],
        }
        for entry in witness_entries
    ]
    await compact_payload.append_compact_payload_batch(
        connection,
        tables,
        compact_entries,
        dataset_id=dataset_id,
        batch_ordinal=1,
        format_id=compact_payload.COMPACT_V2_FORMAT,
    )
    return tables


async def _build_compact_v2_stream_payload(connection, tables, dataset_id, *, chunk_size=257):
    aliases = tables.relation("aliases")
    shared = tables.relation("shared_bodies")
    ref_sets = tables.relation("reference_sets")
    ref_tokens = tables.relation("reference_tokens")

    set_entries = await connection.fetch(
        f"SELECT set_id,token_ids FROM {ref_sets} WHERE dataset_id=$1 ORDER BY set_id",
        dataset_id,
    )
    token_entries = await connection.fetch(
        f"SELECT token_id,reference_text FROM {ref_tokens} WHERE dataset_id=$1 ORDER BY token_id",
        dataset_id,
    )
    non_proj_entries = await connection.fetch(
        f"SELECT resource_type,count(*)::bigint AS n FROM {aliases} "
        "WHERE dataset_id=$1 AND resource_type<>ALL($2::text[]) GROUP BY resource_type",
        dataset_id,
        list(_ENTITY_TYPES + _ROLE_TYPES),
    )
    entity_bytes = await _copy_query_bytes(
        connection,
        f"SELECT a.resource_type,a.resource_id,a.payload_hash,a.acquired_resource_sha256,"
        f"a.read_bytes,sb.bodies[a.shared_body_ordinal + 1] "
        f"FROM {aliases} a LEFT JOIN {shared} sb "
        "ON sb.dataset_id=a.dataset_id AND sb.shared_block_ordinal=a.shared_block_ordinal "
        "WHERE a.dataset_id=$1 AND a.resource_type=ANY($2::text[]) "
        "ORDER BY a.resource_id DESC",
        dataset_id,
        list(_ENTITY_TYPES),
    )
    role_bytes = await _copy_query_bytes(
        connection,
        f"SELECT a.resource_type,a.resource_id,a.payload_hash,a.acquired_resource_sha256,"
        f"a.read_bytes,a.network_field_state,a.network_set_id,sb.bodies[a.shared_body_ordinal + 1] "
        f"FROM {aliases} a LEFT JOIN {shared} sb "
        "ON sb.dataset_id=a.dataset_id AND sb.shared_block_ordinal=a.shared_block_ordinal "
        "WHERE a.dataset_id=$1 AND a.resource_type=ANY($2::text[]) "
        "ORDER BY a.resource_id DESC",
        dataset_id,
        list(_ROLE_TYPES),
    )

    async def _chunked(raw_bytes):
        for offset in range(0, len(raw_bytes), chunk_size):
            yield raw_bytes[offset : offset + chunk_size]

    return {
        "network_sets": [(entry["set_id"], list(entry["token_ids"])) for entry in set_entries],
        "network_tokens": [(entry["token_id"], entry["reference_text"]) for entry in token_entries],
        "non_projected_counts": {entry["resource_type"]: int(entry["n"]) for entry in non_proj_entries},
        "entity_chunks": lambda: _chunked(entity_bytes),
        "role_chunks": lambda: _chunked(role_bytes),
    }


async def _fail_witness_called(calls):
    calls.append(True)
    raise AssertionError("witness stream should not run when compact-v2 stream succeeds")
    yield ()  # pragma: no cover


def _compact_source_export_wrapper(witness_export, stream_opener, *, sessions=None, block_witness=None):
    @asynccontextmanager
    async def _source_export(*, source_profile, source_id, endpoint_id, dataset_id, compact_v2_stream=False):
        if sessions is not None:
            sessions.append(compact_v2_stream)
        async with witness_export(
            source_profile=source_profile, source_id=source_id, endpoint_id=endpoint_id, dataset_id=dataset_id
        ) as inner:
            export_by_field = dict(inner)
            if block_witness is not None:
                export_by_field["resources"] = lambda: _fail_witness_called(block_witness)
            if compact_v2_stream:
                export_by_field["compact_v2_stream"] = stream_opener
            yield export_by_field

    return _source_export


async def _assert_compact_matches_witness(connection, witness_export, compact_export, origin, profile, total_rows):
    witness_streamed = await streaming_mod.stream_typed_source_hyperedges(
        witness_export, source_profile=profile, reviewed_origin=origin, membership_as_of=_AS_OF
    )
    compact_streamed = await streaming_mod.stream_typed_source_hyperedges(
        compact_export, source_profile=profile, reviewed_origin=origin, membership_as_of=_AS_OF
    )
    assert witness_streamed is not None and compact_streamed is not None
    witness_stage = await capture_mod._create_typed_capture_stage(
        connection, "fhir_v7_w_" + uuid4().hex[:12], table_names=capture_mod.V7_TABLES
    )
    compact_stage = await capture_mod._create_typed_capture_stage(
        connection, "fhir_v7_c_" + uuid4().hex[:12], table_names=capture_mod.V7_TABLES
    )
    witness_doc = await streaming_mod.materialize_streaming_typed_source_graph(
        connection, witness_stage, witness_streamed[0], witness_streamed[1]
    )
    compact_doc = await streaming_mod.materialize_streaming_typed_source_graph(
        connection, compact_stage, compact_streamed[0], compact_streamed[1]
    )
    assert compact_doc == witness_doc
    for kind in V7_KINDS:
        await typed_source._same_rows(
            connection,
            witness_stage.relation(kind),
            compact_stage.relation(kind),
            _V7_COLUMNS[kind],
            _V7_KEYS[kind],
        )
    async with typed_source._workspace(connection, factored=True) as replay:
        total = await typed_source.verify_typed_source_graph(
            witness_export,
            connection,
            compact_stage,
            source_profile=profile,
            reviewed_origin=origin,
            membership_as_of=_AS_OF,
            replay_stage=replay,
        )
        assert total == total_rows


@pytest.mark.parametrize(
    ("source_id", "use_primary_org", "use_role_npi"),
    [
        ("pdfhir_standard_source", False, False),
        (PRIMARY_ORG_FALLBACK_SOURCE_ID, True, False),
        (AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID, False, True),
    ],
    ids=["standard", "primary-org-fallback", "role-npi-policy"],
)
async def test_v7_compact_v2_copy_matches_witness(source_id, use_primary_org, use_role_npi):
    """Real PostgreSQL compact-v2 binary COPY streaming matches witness-stream v7 across all 8 tables."""
    dataset_id = "dataset-" + uuid4().hex[:8]
    witness_entries = [
        {
            "dataset_id": dataset_id,
            "resource_type": "HealthcareService",
            "resource_id": "svc-1",
            "payload_hash": _HASH_A,
            "payload_json": json.dumps({"active": True, "name": "General Clinic"}, separators=(",", ":")),
            "acquired_resource_sha256": None,
        },
        *_build_fixture_rows(dataset_id, use_primary_org=use_primary_org, use_role_npi=use_role_npi),
    ]
    witness_entries.sort(key=lambda entry: (entry["resource_type"], entry["resource_id"]))
    witness_export, origin, profile = _make_export_and_origin(source_id, dataset_id, witness_entries, page_size=3)

    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            compact_schema = "fhir_compact_v2_src_" + uuid4().hex[:12]
            tables = await _load_compact_v2_fixture_schema(connection, compact_schema, dataset_id, witness_entries)
            stream_by_field = await _build_compact_v2_stream_payload(connection, tables, dataset_id)
            witness_page_calls = []

            async def _open_stream():
                return stream_by_field

            compact_export = _compact_source_export_wrapper(
                witness_export, _open_stream, block_witness=witness_page_calls
            )
            await _assert_compact_matches_witness(
                connection, witness_export, compact_export, origin, profile, len(witness_entries)
            )
            assert witness_page_calls == []
            raise RuntimeError("rollback_isolated_test")
    except RuntimeError as error:
        if str(error) != "rollback_isolated_test":
            raise
    finally:
        await connection.close()


async def test_v7_compact_v2_fallback_and_errors():
    """Unavailable compact streams reuse one session, fallbacks retry witness cleanly, and hard errors raise."""
    dataset_id = "dataset-" + uuid4().hex[:8]
    witness_entries = _build_fixture_rows(dataset_id)
    witness_export, origin, profile = _make_export_and_origin("pdfhir_standard_source", dataset_id, witness_entries)

    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            compact_schema = "fhir_compact_v2_fb_" + uuid4().hex[:12]
            tables = await _load_compact_v2_fixture_schema(connection, compact_schema, dataset_id, witness_entries)
            base_by_field = await _build_compact_v2_stream_payload(connection, tables, dataset_id)

            async def _none_stream():
                return None

            none_sessions = []
            unavailable_export = _compact_source_export_wrapper(witness_export, _none_stream, sessions=none_sessions)
            res_none = await streaming_mod.stream_typed_source_hyperedges(
                unavailable_export, source_profile=profile, reviewed_origin=origin, membership_as_of=_AS_OF
            )
            assert res_none is not None and none_sessions == [True]

            fb_sessions, closed_iters = [], []

            async def _tracked_roles():
                try:
                    async for chunk in base_by_field["role_chunks"]():
                        yield chunk
                finally:
                    closed_iters.append(True)

            broken_by_field = {**base_by_field, "network_sets": [], "role_chunks": _tracked_roles}

            async def _broken_stream():
                return broken_by_field

            fallback_export = _compact_source_export_wrapper(witness_export, _broken_stream, sessions=fb_sessions)
            res_fb = await streaming_mod.stream_typed_source_hyperedges(
                fallback_export, source_profile=profile, reviewed_origin=origin, membership_as_of=_AS_OF
            )
            assert res_fb is not None and res_fb[1] == res_none[1]
            assert fb_sessions == [True, False] and closed_iters == [True]

            bad_by_field = {**base_by_field, "non_projected_counts": {"Organization": 1}}

            async def _bad_stream():
                return bad_by_field

            bad_export = _compact_source_export_wrapper(witness_export, _bad_stream)
            with pytest.raises(TypedFHIRGraphError, match="resource_identity"):
                await streaming_mod.stream_typed_source_hyperedges(
                    bad_export, source_profile=profile, reviewed_origin=origin, membership_as_of=_AS_OF
                )
            raise RuntimeError("rollback_isolated_test")
    except RuntimeError as error:
        if str(error) != "rollback_isolated_test":
            raise
    finally:
        await connection.close()


async def test_supports_compact_v2_stream_requires_keyword_param():
    """Positional-only compact_v2_stream parameters must not opt into keyword invocation."""

    def _pos_only(compact_v2_stream=False, /):
        return compact_v2_stream

    def _kw_only(*, compact_v2_stream=False):
        return compact_v2_stream

    assert streaming_mod._supports_compact_v2_stream(_pos_only) is False
    assert streaming_mod._supports_compact_v2_stream(_kw_only) is True
