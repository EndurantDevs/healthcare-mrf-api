# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end PostgreSQL parity tests for Stage 4 streaming hyperedge capture (v7) vs v6."""

import json
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from process import network_fhir_typed_capture as capture_mod
from process import network_fhir_typed_hyperedge as hyperedge
from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_source as typed_source
from process import network_fhir_typed_streaming_capture as streaming_mod
from process.network_fhir_source_witness_contract import (
    CONTRACT,
    OBSERVED_LEGACY_PROFILE,
    SourceWitnessOrigin,
    digest,
)
from process.network_fhir_typed_contract import (
    AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,
    HYPEREDGE_KINDS,
    V7_KINDS,
    TypedFHIRGraphError,
)
from process.provider_directory_anthem import SOURCE_ID as ANTHEM_SOURCE_ID
from process.registry_imported_effective_date import can_reuse_imported_capture_date
from tests.test_network_fhir_typed_hyperedge_postgres import _map_stage_end_to_end

_BASE_URI = "https://example.org/fhir"
_HASH_A = "a" * 64
_HASH_B = "b" * 64
_HASH_C = "c" * 64
_NPI_1 = "1234567893"
_NPI_2 = "1245319599"
_AS_OF = "2026-06-15"


def _test_dsn():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _witness_row(dataset_id, resource_type, resource_id, payload_by_field, *, payload_hash=_HASH_A, as_string=True):
    return {
        "dataset_id": dataset_id,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": payload_hash,
        "payload_json": json.dumps(payload_by_field, separators=(",", ":")) if as_string else payload_by_field,
        "acquired_resource_sha256": None,
    }


def _location_fixture_rows(dataset_id, *, as_string=True):
    return [
        _witness_row(
            dataset_id,
            "Location",
            "loc-1",
            {
                "status": "active",
                "first_line": "100 Main St",
                "city_name": "Boston",
                "state_name": "MA",
                "postal_code": "02110",
                "country_code": "US",
            },
            as_string=as_string,
        ),
        _witness_row(
            dataset_id,
            "Location",
            "loc-2",
            {
                "status": "active",
                "first_line": "200 Oak Ave",
                "city_name": "Boston",
                "state_name": "MA",
                "postal_code": "02111",
                "country_code": "US",
            },
            payload_hash=_HASH_B,
            as_string=as_string,
        ),
        _witness_row(
            dataset_id,
            "Location",
            "loc-inactive",
            {
                "status": "inactive",
                "first_line": "300 Pine Rd",
                "city_name": "Boston",
                "state_name": "MA",
                "postal_code": "02112",
                "country_code": "US",
            },
            payload_hash=_HASH_C,
            as_string=as_string,
        ),
    ]


def _role_fixture_payloads(*, use_primary_org=False, use_role_npi=False):
    aff_payload_by_field = {
        "active": True,
        "network_refs": ["Organization/org-net-1", "Organization/org-net-1", "Organization/org-net-2"],
        "location_refs": ["Location/loc-1", "Location/loc-2"],
        "period_start": "2026-01-01T00:00:00Z",
        "period_end": "2026-06-20",
    }
    aff_payload_by_field["organization_ref" if use_primary_org else "participating_organization_ref"] = (
        "Organization/org-net-1"
    )
    role_payload_by_field = {
        "active": True,
        "practitioner_ref": _BASE_URI + "/Practitioner/prac-1",
        "network_refs": ["Organization/org-net-1"],
        "location_refs": ["Location/loc-1", "Location/loc-inactive"],
        "period_start": "2026-06-01",
    }
    if use_role_npi:
        role_payload_by_field["npi"] = _NPI_1
        role_payload_by_field["identifiers"] = [
            {
                "system": "http://hl7.org/fhir/sid/us-npi",
                "value": _NPI_2,
                "type_codes": [{"code": "NPI", "display": "Practitioner NPI"}],
            },
            {
                "system": "http://hl7.org/fhir/sid/us-npi",
                "value": _NPI_1,
                "type_codes": [{"code": "NPI", "display": "Organization NPI"}],
            },
        ]
    return aff_payload_by_field, role_payload_by_field


def _build_fixture_rows(dataset_id, *, as_string=True, use_primary_org=False, use_role_npi=False):
    """Build C-ordered synthetic witness rows exercising locations, roles, periods, and policies."""
    aff_payload_by_field, role_payload_by_field = _role_fixture_payloads(
        use_primary_org=use_primary_org, use_role_npi=use_role_npi
    )
    witness_rows = [
        *_location_fixture_rows(dataset_id, as_string=as_string),
        _witness_row(
            dataset_id, "Organization", "org-inactive", {"active": False, "npi": _NPI_2}, payload_hash=_HASH_C
        ),
        _witness_row(dataset_id, "Organization", "org-net-1", {"active": True, "npi": _NPI_1}, payload_hash=_HASH_A),
        _witness_row(dataset_id, "Organization", "org-net-2", {"active": True}, payload_hash=_HASH_B),
        _witness_row(dataset_id, "OrganizationAffiliation", "aff-1", aff_payload_by_field, payload_hash=_HASH_A),
        _witness_row(dataset_id, "Practitioner", "prac-1", {"active": True, "npi": _NPI_2}, payload_hash=_HASH_A),
        _witness_row(dataset_id, "PractitionerRole", "role-1", role_payload_by_field, payload_hash=_HASH_A),
        _witness_row(
            dataset_id,
            "PractitionerRole",
            "role-empty-nets",
            {
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "network_refs": [],
                "location_refs": ["Location/loc-1"],
                "period_end": "2026-06-10",
            },
            payload_hash=_HASH_B,
        ),
        _witness_row(
            dataset_id,
            "PractitionerRole",
            "role-provider-only",
            {
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "network_refs": ["Organization/org-net-1", "Organization/org-net-2", "Organization/org-net-1"],
                "location_refs": [],
            },
            payload_hash=_HASH_C,
        ),
    ]
    witness_rows.sort(key=lambda entry: (entry["resource_type"], entry["resource_id"]))
    return witness_rows


def _make_export_and_origin(source_id, dataset_id, witness_rows, *, page_size=4):
    counts_by_kind = {}
    for witness_row in witness_rows:
        counts_by_kind[witness_row["resource_type"]] = counts_by_kind.get(witness_row["resource_type"], 0) + 1
    sorted_counts = tuple(sorted(counts_by_kind.items()))
    schema_name = "provider_directory_source_example"
    origin = SourceWitnessOrigin(
        schema_name=schema_name,
        source_id=source_id,
        endpoint_id="endpoint-1",
        dataset_id=dataset_id,
        dataset_sha256=_HASH_A,
        root_run_id="run-1",
        header_relation={"schema": schema_name, "name": "provider_directory_dataset_header"},
        resource_relation={"schema": schema_name, "name": "provider_directory_dataset_resource"},
        metadata_bytes=128,
        metadata_text_sha256=_HASH_A,
        summary_sha256=_HASH_B,
        proof_sha256=None,
        resource_counts=sorted_counts,
        resource_hashes=tuple((kind, _HASH_A) for kind, _ in sorted_counts),
        descriptor_counts=None,
        admission_profile=OBSERVED_LEGACY_PROFILE,
        admission_metadata_sha256=None,
        semantic_projection_as_of=None,
        unresolved_plan_network_count=0,
        source_uri=_BASE_URI,
        source_aliases=(source_id,),
    )
    profile = SimpleNamespace(catalog_schema=schema_name)

    @asynccontextmanager
    async def source_export(**_selection):
        active_streams = set()

        async def _pages():
            token = object()
            active_streams.add(token)
            for start in range(0, len(witness_rows), page_size):
                yield tuple(witness_rows[start : start + page_size])
            active_streams.discard(token)

        yield {"contract": CONTRACT, "origin": origin, "resources": _pages}
        if active_streams:
            raise ValueError("fhir_source_worker_catalog_source_stream_incomplete")

    return source_export, origin, profile


async def _assert_v7_matches_v6(connection, source_export, origin, profile):
    v6_schema = "fhir_v6_parity_" + uuid4().hex[:12]
    v7_schema = "fhir_v7_parity_" + uuid4().hex[:12]
    v6_stage = await capture_mod._create_typed_capture_stage(connection, v6_schema, table_names=capture_mod.TABLES)
    v6_doc = await typed_source.produce_typed_source_graph(
        source_export,
        connection,
        v6_stage,
        source_profile=profile,
        reviewed_origin=origin,
        membership_as_of=_AS_OF,
    )
    streamed = await streaming_mod.stream_typed_source_hyperedges(
        source_export,
        source_profile=profile,
        reviewed_origin=origin,
        membership_as_of=_AS_OF,
    )
    assert streamed is not None
    v7_stage = await capture_mod._create_typed_capture_stage(connection, v7_schema, table_names=capture_mod.V7_TABLES)
    v7_doc = await streaming_mod.materialize_streaming_typed_source_graph(
        connection, v7_stage, streamed[0], streamed[1]
    )
    assert v7_doc == v6_doc
    for kind in HYPEREDGE_KINDS:
        await typed_source._same_rows(
            connection,
            v6_stage.relation(kind),
            v7_stage.relation(kind),
            hyperedge.HYPEREDGE_COLUMNS[kind],
            hyperedge.HYPEREDGE_KEYS[kind],
        )
    return v6_stage, v7_stage, v7_doc


async def _provider_only_mapped_rows(connection, stage, approved_networks, generation):
    table_name = "approved_po_" + uuid4().hex
    await connection.execute(
        f'CREATE TEMP TABLE "{table_name}" (source_key text,source_generation text,network_id integer) ON COMMIT DROP'
    )
    await connection.executemany(
        f'INSERT INTO "{table_name}" VALUES($1,$2,$3)',
        [(net_key, generation, net_id) for net_key, net_id in approved_networks],
    )
    prepared = mapping._PreparedBindingRows(f'pg_temp."{table_name}"', len(approved_networks))
    selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
    await mapping._map_provider_rows(connection, stage, selected, prepared, (generation,))
    mapped_rows = await connection.fetch(
        "SELECT network_id,provider_system,provider_id,evidence_id FROM "
        + selected.relation("provider_only")
        + " ORDER BY network_id,provider_system,provider_id,evidence_id"
    )
    return [tuple(mapped_row) for mapped_row in mapped_rows]


async def _assert_v7_hygiene_and_dates(connection, v6_stage, v7_stage, v7_doc):
    reloptions = await connection.fetch(
        "SELECT c.relname, c.reloptions FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relkind='r'",
        v7_stage.schema_name,
    )
    assert len(reloptions) == len(V7_KINDS)
    assert all(
        option_row["reloptions"] and "autovacuum_enabled=false" in option_row["reloptions"] for option_row in reloptions
    )
    v7_capture_by_field = {"descriptor_version": 7, "schema_name": v7_stage.schema_name, "graph": v7_doc}
    v6_capture_by_field = {"descriptor_version": 6, "schema_name": v6_stage.schema_name, "graph": v7_doc}
    assert await can_reuse_imported_capture_date(connection, v7_capture_by_field, "2026-06-20") is True
    assert await can_reuse_imported_capture_date(connection, v6_capture_by_field, "2026-06-20") is True
    assert await can_reuse_imported_capture_date(connection, v7_capture_by_field, "2026-06-21") is False
    assert await can_reuse_imported_capture_date(connection, v6_capture_by_field, "2026-06-21") is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source_id", "use_primary_org", "use_role_npi"),
    [
        ("pdfhir_standard_source", False, False),
        (ANTHEM_SOURCE_ID, True, False),
        (AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID, False, True),
    ],
    ids=["standard", "primary-org-fallback", "role-npi-policy"],
)
async def test_v7_streaming_capture_matches_v6_and_replay_and_mapping(source_id, use_primary_org, use_role_npi):
    """Streaming v7 capture produces byte-identical hyperedges, Stage 6A mapping, provider-only rows, and replay."""
    dataset_id = "dataset-" + uuid4().hex[:8]
    witness_rows = _build_fixture_rows(dataset_id, use_primary_org=use_primary_org, use_role_npi=use_role_npi)
    source_export, origin, profile = _make_export_and_origin(source_id, dataset_id, witness_rows, page_size=3)

    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            v6_stage, v7_stage, v7_doc = await _assert_v7_matches_v6(connection, source_export, origin, profile)
            async with typed_source._workspace(connection, factored=True) as replay:
                total = await typed_source.verify_typed_source_graph(
                    source_export,
                    connection,
                    v7_stage,
                    source_profile=profile,
                    reviewed_origin=origin,
                    membership_as_of=_AS_OF,
                    replay_stage=replay,
                )
                assert total == len(witness_rows)
            approved_networks = [("org-net-1", 101), ("org-net-2", 102)]
            generation = "g" * 64
            location_ids = [
                loc_row["location_id"]
                for loc_row in await connection.fetch(f"SELECT location_id FROM {v7_stage.relation('locations')}")
            ]
            assert await _map_stage_end_to_end(connection, v7_stage, approved_networks, location_ids, generation) == (
                await _map_stage_end_to_end(connection, v6_stage, approved_networks, location_ids, generation)
            )
            v7_read = capture_mod.TypedGraphRead(v7_stage, {"graph": v7_doc}, None)
            v7_po = await _provider_only_mapped_rows(connection, v7_read, approved_networks, generation)
            assert len(v7_po) == 2 and v7_po == await _provider_only_mapped_rows(
                connection, v6_stage, approved_networks, generation
            )
            await _assert_v7_hygiene_and_dates(connection, v6_stage, v7_stage, v7_doc)
            raise RuntimeError("rollback_isolated_test")
    except RuntimeError as error:
        if str(error) != "rollback_isolated_test":
            raise
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_v7_streaming_falls_back_on_dict_payload():
    """Pages with non-string payload dicts unwind strict Source exports cleanly and return None for v6 fallback."""
    dataset_id = "dataset-" + uuid4().hex[:8]
    witness_rows = _build_fixture_rows(dataset_id, as_string=False)
    source_export, origin, profile = _make_export_and_origin(
        "pdfhir_fallback_source", dataset_id, witness_rows, page_size=2
    )
    streamed = await streaming_mod.stream_typed_source_hyperedges(
        source_export,
        source_profile=profile,
        reviewed_origin=origin,
        membership_as_of=_AS_OF,
    )
    assert streamed is None


@pytest.mark.asyncio
@pytest.mark.parametrize("page_size", [2, 100])
async def test_v7_plan_tier_streaming_matches_v6_and_replay(page_size):
    """Plan-tier sources stream via in-memory InsurancePlan validation across and within pages."""
    from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID
    from tests.test_registry_fhir_plan_tier_pipeline import plan_tier_rows

    dataset_id = "dataset-" + uuid4().hex[:8]
    raw_rows = plan_tier_rows(1, dataset_id)
    witness_rows = sorted(
        (
            {
                "dataset_id": dataset_id,
                "resource_type": source_row["resource_type"],
                "resource_id": source_row["resource_id"],
                "payload_hash": source_row["payload_hash"],
                "payload_json": json.dumps(source_row["payload_json"], separators=(",", ":")),
                "acquired_resource_sha256": None,
            }
            for source_row in raw_rows
        ),
        key=lambda entry: (entry["resource_type"], entry["resource_id"]),
    )
    source_export, origin, profile = _make_export_and_origin(
        UHC_PROVIDER_FILE_SOURCE_ID, dataset_id, witness_rows, page_size=page_size
    )

    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            _v6_stage, v7_stage, v7_doc = await _assert_v7_matches_v6(connection, source_export, origin, profile)
            assert v7_doc["counts"]["pair_rows"] > 0
            async with typed_source._workspace(connection, plan_tiers=True, factored=True) as replay:
                total = await typed_source.verify_typed_source_graph(
                    source_export,
                    connection,
                    v7_stage,
                    source_profile=profile,
                    reviewed_origin=origin,
                    membership_as_of=_AS_OF,
                    replay_stage=replay,
                )
                assert total == len(witness_rows)
            raise RuntimeError("rollback_isolated_test")
    except RuntimeError as error:
        if str(error) != "rollback_isolated_test":
            raise
    finally:
        await connection.close()


def test_v7_capture_contract_validation_accepts_valid_and_rejects_tampering():
    """validate_typed_capture accepts valid v7 descriptors and rejects tampered tables or counts."""
    from tests.test_registry_typed_source_recipe import _recipe

    v6_capture_by_field = _recipe(descriptor_version=6).source_pin.capture
    schema = v6_capture_by_field["schema_name"]
    v7_capture_by_field = {
        **v6_capture_by_field,
        "descriptor_version": 7,
        "tables": {kind: {"schema": schema, "name": name} for kind, name in capture_mod.V7_TABLES.items()},
        "content": {
            **{kind: v6_capture_by_field["content"][kind] for kind in HYPEREDGE_KINDS},
            "provider_only_roles": {"rows": 0, "sha256": _HASH_A},
            "period_bounds": {"rows": 1, "sha256": _HASH_B},
            "organizations": {"rows": 1, "sha256": _HASH_C},
        },
    }
    v7_capture_by_field.pop("capture_sha256")
    v7_capture_by_field["capture_sha256"] = digest(v7_capture_by_field)
    validated = capture_mod.validate_typed_capture(v7_capture_by_field)
    assert validated["descriptor_version"] == 7

    with pytest.raises(TypedFHIRGraphError, match="capture_document"):
        capture_mod.validate_typed_capture({**v7_capture_by_field, "catalog_generation": _HASH_A})
    tampered_by_field = {
        **v7_capture_by_field,
        "content": {**v7_capture_by_field["content"], "organizations": {"rows": 999, "sha256": _HASH_C}},
    }
    tampered_by_field.pop("capture_sha256")
    tampered_by_field["capture_sha256"] = digest(tampered_by_field)
    with pytest.raises(TypedFHIRGraphError, match="capture_counts"):
        capture_mod.validate_typed_capture(tampered_by_field)


@pytest.mark.asyncio
async def test_v7_typed_graph_read_wrappers_map_provider_only_roles():
    """TypedGraphRead, SampledTypedGraphRead, and RetainedTypedGraphRead expose v7 names for provider-only mapping."""
    from process.network_fhir_sampled_validation import SampledTypedGraphRead
    from process.network_fhir_typed_contract import TypedFHIRGraphStage
    from process.registry_typed_retained_source import RetainedTypedGraphRead

    stage = TypedFHIRGraphStage(names=dict(capture_mod.V7_TABLES), schema_name="registry_fhir_typed_v7_test")
    typed_read = capture_mod.TypedGraphRead(stage, {}, None)
    sampled_read = SampledTypedGraphRead(typed_read, "{}")
    retained_read = RetainedTypedGraphRead(typed_read, None)
    for wrapped in (typed_read, sampled_read, retained_read):
        assert wrapped.names == capture_mod.V7_TABLES
        assert "source_roles" in hyperedge._positive_edges_sql(wrapped)

    queries = []

    class _FakeConnection:
        def __init__(self, exists_result):
            self.exists_result = exists_result

        async def fetchval(self, sql, *_args):
            queries.append(sql)
            return self.exists_result

        async def execute(self, sql, *_args):
            queries.append(sql)

    class _FakeMapping:
        def relation(self, kind):
            return f'"pg_temp"."mapping_{kind}"'

    bindings_cte = "approved_network_bindings AS (SELECT '{}'::jsonb AS record_json, 1::bigint AS network_id)"

    for wrapped in (typed_read, sampled_read, retained_read):
        queries.clear()
        await mapping._map_provider_rows(_FakeConnection(True), wrapped, _FakeMapping(), bindings_cte, ("gen",))
        assert any("source_provider_only_roles" in query for query in queries)
        assert not any("source_cells" in query for query in queries)
