# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""NPI-only witnessed aliases preserve ordinary strict/effective behavior."""

import asyncio
import hashlib
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from process import mrf_address_publication as canonical
from process import npi_alias_witness as witnesses
from process import npi_isolated_addresses as addresses
from process import npi_result_archive as archive
from process.npi_alias_witness import NpiInputRelation


def _raw(street="100 OAK ST", key=None):
    return {
        "rn": 1,
        "source_ctid": "(0,1)",
        "staged_address_key": key,
        "first_line": street,
        "second_line": None,
        "city_name": "EXAMPLE",
        "state_name": "PA",
        "postal_code": "19000",
        "raw_country_code": "US",
    }


def _key(street):
    return addresses.canon.address_key_v1(street, None, "EXAMPLE", "PA", "19000", "US")


def test_python_normalization_preserves_strict_encoding_and_rejects_mismatch():
    key = _key("100 OAK ST")
    encoded = addresses.normalized_record(_raw(" 100 OAK ST ", key))
    assert encoded[3] == encoded[4] == key
    assert encoded[14] == "100 OAK ST"
    with pytest.raises(RuntimeError):
        addresses.normalized_record(_raw(key=uuid4()))


def test_batch_normalization_matches_single_record_and_rejects_mismatch():
    assert addresses.normalize_address_batch([]) == []
    key = _key("100 OAK ST")
    sample_rows = [
        _raw(" 100 OAK ST ", key),
        {
            **_raw("200 MAIN AVE"),
            "rn": 2,
            "source_ctid": "(0,2)",
            "second_line": " STE 4B ",
            "postal_code": "19000-1234",
        },
        {
            **_raw(""),
            "rn": 3,
            "source_ctid": "(0,3)",
            "city_name": None,
            "state_name": None,
            "postal_code": None,
        },
    ]
    assert addresses.normalize_address_batch(sample_rows) == [
        addresses.normalized_record(sample_row) for sample_row in sample_rows
    ]
    with pytest.raises(RuntimeError):
        addresses.normalize_address_batch([_raw(key=uuid4())])


def test_format_address_batch_matches_python_with_non_ascii_and_fallback(monkeypatch):
    sample_rows = [
        {
            "address_key": uuid4(),
            "first_line": "100 OAK ST",
            "second_line": "STE 200",
            "city_name": "EXAMPLE",
            "state_name": "PA",
            "postal_code": "19000",
            "country_code": "US",
        },
        {
            "address_key": uuid4(),
            "first_line": "10 CAFÉ RD",
            "second_line": None,
            "city_name": "EXAMPLE",
            "state_name": "PA",
            "postal_code": "19000",
            "country_code": "US",
        },
        {
            "address_key": uuid4(),
            "first_line": None,
            "second_line": None,
            "city_name": None,
            "state_name": None,
            "postal_code": None,
            "country_code": "US",
        },
    ]
    expected_entries = [
        (
            sample_row["address_key"],
            addresses.render_formatted_address_v2(
                *(sample_row[name] for name in addresses._DISPLAY),
                sample_row["country_code"],
            ),
        )
        for sample_row in sample_rows
    ]
    assert addresses._format_address_batch(sample_rows) == expected_entries
    monkeypatch.setattr(addresses.address_batch, "is_native_available", lambda: False)
    assert addresses._format_address_batch(sample_rows) == expected_entries


def _witness():
    input_map = {name: asdict(NpiInputRelation("example_inputs", name)) for name in witnesses.INPUTS}
    return {
        "contract": witnesses.WITNESS_CONTRACT,
        "run_id": "run_example",
        "attempt_id": "run_example:attempt",
        "attempt_started_at": "2026-01-01T00:00:00+00:00",
        "observation_time": "2026-01-01T00:00:01+00:00",
        "input_receipt_sha256": "a" * 64,
        "inputs": input_map,
        "alias_generation": 3,
        "counts": dict.fromkeys(witnesses.SETS, 0),
        "hashes": dict.fromkeys(witnesses.SETS, "b" * 64),
        "identity_version": 2,
        "ruleset_version": 4,
        "formatter_version": 2,
        "strict_observations": 0,
    }


def _legacy_witness(*, oid_base=1, filenode_base=20):
    witness_data = _witness()
    for index, name in enumerate(witnesses.INPUTS):
        witness_data["inputs"][name] = {
            **witness_data["inputs"][name],
            "relation_oid": oid_base + index,
            "relfilenode": filenode_base + index,
        }
    return witness_data


@pytest.mark.parametrize(
    "field,value",
    [
        ("strict_observations", 1),
        ("strict_observations", False),
        ("alias_generation", True),
        ("observation_time", "2025-12-31T00:00:00+00:00"),
        ("input_receipt_sha256", "z" * 64),
        ("input_receipt_sha256", int("1" * 64)),
        ("identity_version", 2.0),
    ],
)
def test_portable_witness_is_closed_data_without_authority(field, value):
    witness_data = _witness()
    parsed = witnesses.validate_npi_address_witness(witness_data)
    assert parsed.as_dict() == witness_data
    witness_data[field] = value
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(witness_data)
    with pytest.raises(RuntimeError):
        witnesses.NpiAliasWitnessAuthority(object(), "example_stage", parsed, AsyncMock(), object())
    with pytest.raises(RuntimeError):
        witnesses.NpiAliasWitnessAuthority(None, "example_stage", parsed, AsyncMock(), witnesses._ISSUER)
    with pytest.raises(RuntimeError):
        witnesses.NpiAliasWitnessAuthority(object(), "Bad-Schema", parsed, AsyncMock(), witnesses._ISSUER)


def test_sealed_observation_time_and_default_v2_stay_separate():
    argument_map = dict(archive="baseline", deduplicated="observed", strict="strict", formatted="formatted")
    ordinary = canonical.canonical_resolution_projection("npi", **argument_map)
    sealed = canonical.canonical_resolution_projection("npi", **argument_map, observed_at="2026-01-01T00:00:01+00:00")
    assert "transaction_timestamp()" in ordinary
    assert "transaction_timestamp()" not in sealed
    assert "TIMESTAMPTZ '2026-01-01T00:00:01.000000+00:00'" in sealed
    assert "updated_at" not in sealed


@pytest.mark.parametrize("instant", ["invalid-instant", "2026-01-01T00:00:00", "2026-01-01T00:00:00+01:00"])
def test_witness_rejects_invalid_or_unsealed_observation_time(instant):
    witness_data = _witness()
    witness_data["observation_time"] = instant
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(witness_data)


def test_typed_portable_witness_roundtrip_is_detached_and_profile_bound():
    portable = witnesses.validate_npi_address_witness(_witness())
    reconstructed = witnesses.validate_npi_address_witness(portable)
    assert reconstructed.encoded == portable.encoded
    assert reconstructed.sha256 == portable.sha256 == hashlib.sha256(portable.encoded).hexdigest()
    decoded = reconstructed.as_dict()
    decoded["counts"]["raw"] = 1
    assert portable.as_dict()["counts"]["raw"] == 0
    with pytest.raises(archive.NpiResultArchiveError, match="alias witness profile differs"):
        archive._validate_address_metadata({witnesses.METADATA_KEY: portable.as_dict()}, archive.MODEL_CONTRACT)


@pytest.mark.parametrize("metadata_by_key", [{}, {witnesses.METADATA_KEY: {}}])
def test_alias_profile_requires_complete_portable_witness(metadata_by_key):
    with pytest.raises(archive.NpiResultArchiveError, match="alias witness is unavailable"):
        archive._validate_address_metadata(metadata_by_key, archive.ALIAS_MODEL_CONTRACT)


def test_legacy_witness_physical_fields_are_tolerated_without_comparison_or_hashing():
    named = _witness()
    legacy_primary = _legacy_witness(oid_base=101, filenode_base=201)
    legacy_copied_db = _legacy_witness(oid_base=9001, filenode_base=8001)
    parsed_named = witnesses.validate_npi_address_witness(named)
    parsed_primary = witnesses.validate_npi_address_witness(legacy_primary)
    parsed_copied = witnesses.validate_npi_address_witness(legacy_copied_db)
    assert parsed_primary == parsed_copied == parsed_named
    assert parsed_primary.encoded == parsed_copied.encoded == parsed_named.encoded
    assert parsed_primary.sha256 == parsed_copied.sha256 == parsed_named.sha256
    assert parsed_primary.as_dict() == named

    missing_schema = deepcopy(legacy_primary)
    del missing_schema["inputs"][witnesses.INPUTS[0]]["schema_name"]
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(missing_schema)

    wrong_table = deepcopy(legacy_primary)
    wrong_table["inputs"][witnesses.INPUTS[0]]["table_name"] = "unrelated_table"
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(wrong_table)

    mismatched_alias_schema = deepcopy(named)
    mismatched_alias_schema["inputs"][witnesses.INPUTS[1]]["schema_name"] = "other_schema"
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(mismatched_alias_schema)

    non_json_extra = deepcopy(legacy_primary)
    non_json_extra["inputs"][witnesses.INPUTS[0]]["legacy_bad"] = float("nan")
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(non_json_extra)

    oversized_extra = deepcopy(legacy_primary)
    oversized_extra["inputs"][witnesses.INPUTS[0]]["legacy_blob"] = "x" * 13_000
    with pytest.raises(RuntimeError):
        witnesses.validate_npi_address_witness(oversized_extra)


def test_legacy_persisted_archive_manifest_remains_readable_with_unchanged_bytes():
    persisted_metadata = {witnesses.METADATA_KEY: _legacy_witness(oid_base=501, filenode_base=601)}
    _, metadata_sha256 = archive._source_metadata(persisted_metadata)
    table_receipts = tuple(
        archive.NpiTableReceipt(model.__name__, model.__tablename__, "c" * 64, index)
        for index, model in enumerate(archive.npi_archive_models(canonical=True))
    )
    persisted_manifest = {
        "contract": archive.ALIAS_MODEL_CONTRACT,
        "tables": [receipt.as_dict() for receipt in table_receipts],
        "source_metadata": persisted_metadata,
        "source_metadata_sha256": metadata_sha256,
        "schema_sha256": archive._schema_digest(table_receipts),
        "capture_authority": "legacy-manual",
        "source_serving_generation": None,
        "canonical_provenance": None,
    }
    validated = archive.validate_npi_result_manifest(persisted_manifest)
    assert validated.as_dict() == persisted_manifest
    assert validated.source_metadata_sha256 == metadata_sha256


@pytest.mark.asyncio
async def test_require_npi_alias_authority_enforces_transaction_and_named_inputs():
    parsed = witnesses.validate_npi_address_witness(_witness())
    transaction = object()
    verify_witness = AsyncMock(return_value=True)
    authority = witnesses.NpiAliasWitnessAuthority(
        transaction, "example_stage", parsed, verify_witness, witnesses._ISSUER
    )
    observed_queries = []

    async def has_named_input(statement, params=None):
        observed_queries.append((str(statement), params))
        return True

    session = SimpleNamespace(
        in_transaction=lambda: True,
        get_transaction=lambda: transaction,
        scalar=AsyncMock(side_effect=has_named_input),
        execute=AsyncMock(side_effect=AssertionError("unexpected connection identity query")),
    )
    legacy = _legacy_witness(oid_base=700, filenode_base=800)
    resolved = await asyncio.create_task(witnesses.require_npi_alias_authority(session, authority, legacy))
    assert resolved == parsed.as_dict()
    verify_witness.assert_awaited_once_with(session, parsed.as_dict())
    assert [params["relation"] for _, params in observed_queries] == [
        f'"example_inputs"."{name}"' for name in sorted(witnesses.INPUTS)
    ]
    for query_text, _ in observed_queries:
        lowered = query_text.lower()
        assert "to_regclass(:relation)" in lowered
        assert "relkind='r'" in lowered and "relpersistence='p'" in lowered
        for forbidden in ("pg_backend_pid", "pg_database", "regrole", "relfilenode", "relrowsecurity", "oid=:oid"):
            assert forbidden not in lowered

    outside_tx = SimpleNamespace(in_transaction=lambda: False, get_transaction=lambda: transaction)
    with pytest.raises(RuntimeError):
        await witnesses.require_npi_alias_authority(outside_tx, authority)

    other_tx = SimpleNamespace(in_transaction=lambda: True, get_transaction=lambda: object())
    with pytest.raises(RuntimeError):
        await witnesses.require_npi_alias_authority(other_tx, authority)

    drifted_logical = _witness()
    drifted_logical["alias_generation"] = 99
    with pytest.raises(RuntimeError):
        await witnesses.require_npi_alias_authority(session, authority, drifted_logical)

    rejecting_authority = witnesses.NpiAliasWitnessAuthority(
        transaction, "example_stage", parsed, AsyncMock(return_value=False), witnesses._ISSUER
    )
    with pytest.raises(RuntimeError):
        await witnesses.require_npi_alias_authority(session, rejecting_authority)

    missing_input_session = SimpleNamespace(
        in_transaction=lambda: True,
        get_transaction=lambda: transaction,
        scalar=AsyncMock(side_effect=[True, False, True]),
    )
    with pytest.raises(RuntimeError):
        await witnesses.require_npi_alias_authority(missing_input_session, authority)


@pytest.mark.asyncio
async def test_authority_normalizes_legacy_witness_and_isolates_verifier_mutation():
    legacy = _legacy_witness(oid_base=11, filenode_base=22)
    copied_db_legacy = _legacy_witness(oid_base=911, filenode_base=922)
    raw_legacy_witness = witnesses.NpiAddressWitness(witnesses.canonical_bytes(legacy))
    transaction = object()
    received_witnesses = []

    async def is_verified_with_mutation(_session, witness_dict):
        received_witnesses.append(deepcopy(witness_dict))
        witness_dict["alias_generation"] = 999
        witness_dict["inputs"]["address_archive_v2"]["schema_name"] = "tampered_schema"
        return True

    authority = witnesses.NpiAliasWitnessAuthority(
        transaction, "example_stage", raw_legacy_witness, is_verified_with_mutation, witnesses._ISSUER
    )
    assert authority.witness == witnesses.validate_npi_address_witness(_witness())
    checked_inputs = []

    async def has_named_input(_statement, params=None):
        assert params is not None
        checked_inputs.append(params["relation"])
        return True

    session = SimpleNamespace(
        in_transaction=lambda: True,
        get_transaction=lambda: transaction,
        scalar=AsyncMock(side_effect=has_named_input),
    )
    resolved = await witnesses.require_npi_alias_authority(session, authority, copied_db_legacy)
    assert received_witnesses == [_witness()]
    assert checked_inputs == [f'"example_inputs"."{name}"' for name in sorted(witnesses.INPUTS)]
    assert resolved == _witness()

    with pytest.raises(RuntimeError):
        witnesses.NpiAliasWitnessAuthority(
            transaction, "example_stage", witnesses.NpiAddressWitness(b"not-json"), AsyncMock(), witnesses._ISSUER
        )


@pytest.mark.asyncio
async def test_validate_npi_alias_contribution_checks_named_outputs_projection_and_closure(monkeypatch):
    parsed = witnesses.validate_npi_address_witness(_witness())
    transaction = object()
    authority = witnesses.NpiAliasWitnessAuthority(
        transaction, "example_stage", parsed, AsyncMock(return_value=True), witnesses._ISSUER
    )
    checked_relations = []

    async def has_named_relation(statement, params=None):
        sql = str(statement).lower()
        assert "to_regclass(:relation)" in sql and "relkind='r'" in sql and "relpersistence='p'" in sql
        assert "::oid" not in sql and "relfilenode" not in sql and "relrowsecurity" not in sql
        assert params is not None
        checked_relations.append(params["relation"])
        return True

    session = SimpleNamespace(
        in_transaction=lambda: True,
        get_transaction=lambda: transaction,
        scalar=AsyncMock(side_effect=has_named_relation),
    )
    raw_conn = object()
    verify_projection = AsyncMock()
    validate_closure = AsyncMock()
    monkeypatch.setattr(witnesses, "raw_connection", AsyncMock(return_value=raw_conn))
    monkeypatch.setattr(addresses, "verify_address_projection", verify_projection)
    monkeypatch.setattr(canonical, "_validate_redirect_closure", validate_closure)

    validated_witness = await witnesses.validate_npi_alias_contribution(session, "example_stage", authority)
    assert validated_witness == parsed.as_dict()
    expected_outputs = [f'"example_stage"."{name}"' for name in (*witnesses.NPI_TABLES, "npi_canonical_address")]
    assert checked_relations[-len(expected_outputs) :] == expected_outputs
    verify_projection.assert_awaited_once_with(raw_conn, schema="example_stage", witness=parsed.as_dict())
    validate_closure.assert_awaited_once_with(session, '"example_stage"."npi_canonical_address"')

    with pytest.raises(RuntimeError):
        await witnesses.validate_npi_alias_contribution(session, "other_stage", authority)

    missing_output_session = SimpleNamespace(
        in_transaction=lambda: True,
        get_transaction=lambda: transaction,
        scalar=AsyncMock(side_effect=[True, True, True, True, False]),
    )
    with pytest.raises(RuntimeError):
        await witnesses.validate_npi_alias_contribution(missing_output_session, "example_stage", authority)


@pytest.mark.asyncio
async def test_verify_inputs_and_address_projection_enforce_named_layout_and_row_parity(monkeypatch):
    input_map = {name: NpiInputRelation("example_inputs", name) for name in witnesses.INPUTS}
    connection = SimpleNamespace(
        execute=AsyncMock(),
        fetchrow=AsyncMock(return_value={"relkind": "r", "relpersistence": "p"}),
        fetchval=AsyncMock(return_value=True),
    )
    await addresses._verify_inputs(connection, input_map)
    assert [call.args[0] for call in connection.execute.await_args_list] == [
        f'LOCK TABLE "example_inputs"."{name}" IN ACCESS SHARE MODE NOWAIT' for name in witnesses.INPUTS
    ]
    for call in connection.fetchrow.await_args_list:
        query = call.args[0].lower()
        assert "relkind::text,relpersistence::text" in query
        assert "to_regclass($1)" in query
        for forbidden in ("oid::bigint", "relfilenode", "relrowsecurity", "relforcerowsecurity"):
            assert forbidden not in query

    for bad_row in (None, {"relkind": "v", "relpersistence": "p"}, {"relkind": "r", "relpersistence": "u"}):
        bad_connection = SimpleNamespace(execute=AsyncMock(), fetchrow=AsyncMock(return_value=bad_row))
        with pytest.raises(RuntimeError):
            await addresses._verify_inputs(bad_connection, input_map)

    legacy = _legacy_witness(oid_base=41, filenode_base=82)
    projection = AsyncMock(return_value=legacy["alias_generation"])
    identity = AsyncMock(return_value=(legacy["counts"], legacy["hashes"]))
    monkeypatch.setattr(addresses, "_projection", projection)
    monkeypatch.setattr(addresses, "_projection_identity", identity)

    await addresses.verify_address_projection(connection, schema="example_stage", witness=legacy)
    assert projection.await_args is not None
    assert projection.await_args.kwargs["input_map"] == input_map
    assert projection.await_args.kwargs["write_keys"] is False

    projection.return_value = legacy["alias_generation"] + 1
    with pytest.raises(RuntimeError):
        await addresses.verify_address_projection(connection, schema="example_stage", witness=legacy)

    projection.return_value = legacy["alias_generation"]
    connection.fetchval = AsyncMock(return_value=False)
    with pytest.raises(RuntimeError):
        await addresses.verify_address_projection(connection, schema="example_stage", witness=legacy)


@pytest.mark.asyncio
async def test_merge_and_projection_use_named_baseline_and_authority(monkeypatch):
    parsed = witnesses.validate_npi_address_witness(_witness())
    authority = witnesses.NpiAliasWitnessAuthority(
        object(), "example_stage", parsed, AsyncMock(return_value=True), witnesses._ISSUER
    )
    sql_only_npi = witnesses.npi_alias_archive_projection(
        {"npi": '"example_stage"."npi_canonical_address"'}, '"mrf"."address_archive_v2"', authority
    )
    assert '"example_stage"."npi_canonical_address"' in sql_only_npi
    sql_with_mrf = witnesses.npi_alias_archive_projection(
        {"npi": '"example_stage"."npi_canonical_address"', "mrf": '"mrf_stage"."mrf_canonical_address"'},
        '"mrf"."address_archive_v2"',
        authority,
    )
    assert '"mrf_stage"."mrf_canonical_address"' in sql_with_mrf
    with pytest.raises(RuntimeError):
        witnesses.npi_alias_archive_projection(
            {"npi": '"other_stage"."npi_canonical_address"'}, '"mrf"."address_archive_v2"', authority
        )

    session = SimpleNamespace(
        execute=AsyncMock(),
        scalar=AsyncMock(side_effect=[True, True]),
    )
    monkeypatch.setattr(canonical, "require_canonical_publication_capability", AsyncMock())
    monkeypatch.setattr(canonical, "require_canonical_publication_catalog", AsyncMock())
    monkeypatch.setattr(canonical, "validate_canonical_merge", AsyncMock())
    monkeypatch.setattr(witnesses, "validate_npi_alias_contribution", AsyncMock(return_value=parsed.as_dict()))
    receipt = {"contract": canonical.MERGE_CONTRACT, "source_bit": 1, "display_priority": 0}
    monkeypatch.setattr(canonical, "canonical_merge_receipt", AsyncMock(return_value=receipt))

    merged = await witnesses.merge_npi_alias_contribution(
        session, '"example_stage"."npi_canonical_address"', '"mrf"."address_archive_v2"', authority
    )
    assert merged == receipt
    baseline_parity_sql = str(session.scalar.await_args_list[0].args[0])
    assert '"example_inputs"."address_archive_v2"' in baseline_parity_sql
    assert "EXCEPT ALL" in baseline_parity_sql

    with pytest.raises(RuntimeError):
        await witnesses.merge_npi_alias_contribution(
            session,
            '"example_stage"."npi_canonical_address"',
            '"mrf"."address_archive_v2"',
            authority,
            importer_id="mrf",
        )
