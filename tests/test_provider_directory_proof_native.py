# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Native content-proof verification and proof-shard building match Python byte-for-byte."""

from __future__ import annotations

import asyncio
import datetime
import importlib
import importlib.util
import inspect
import json
from threading import Event
from types import SimpleNamespace

import pytest

if importlib.util.find_spec("ptg2_address_canon") is None:
    pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
ptg2_address_canon = importlib.import_module("ptg2_address_canon")

content_proof = importlib.import_module("process.provider_directory_content_proof")
directory = importlib.import_module("process.provider_directory_fhir")
completion = importlib.import_module("process.provider_directory_generic_source_completion")
org_hash = importlib.import_module("process.provider_directory_organization_hash")
proof_native = importlib.import_module("process.provider_directory_proof_native")
proof_store = importlib.import_module("process.provider_directory_proof_store")
resource_hash = importlib.import_module("process.provider_directory_resource_hash")
role_merge = importlib.import_module("process.provider_directory_role_merge")

CONTRACTS = (
    resource_hash.LEGACY_RESOURCE_HASH_CONTRACT,
    resource_hash.TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
    resource_hash.SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
    resource_hash.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
)
ALL_FAMILIES = (
    "Endpoint",
    "HealthcareService",
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
DATASET_ID = "dataset-proof-native"
ENDPOINT_ID = "endpoint-proof-native"
ROOT_RUN_ID = "run-proof-native"
SOURCE_IDS = ("source-alpha",)


def _compiled_export(name):
    export = getattr(ptg2_address_canon, name)
    assert inspect.isbuiltin(export), f"installed {name} must be compiled"
    return export


def _practitioner_payload(resource_id, *, age_as_of="2026-11-21", extra=None):
    payload_by_field = {
        "resource_id": resource_id,
        "resource_url": f"https://example.test/Practitioner/{resource_id}",
        "fhir_meta": {"versionId": "1", "lastUpdated": "2026-11-21T00:00:00Z"},
        "npi": "1234567893",
        "addresses": [{"city": "Boston"}],
        "names": [{"family": "Doe", "given": ["Jane"], "text": "Jane Doe"}],
        "family_name": "Doe",
        "given_names": ["Jane"],
        "full_name": "Jane Doe",
        "age_years": 42,
        "age_as_of": age_as_of,
    }
    if extra:
        payload_by_field.update(extra)
    return resource_hash.canonical_practitioner_payload(payload_by_field)


def _organization_payload(resource_id, name="Acme Health", *, variants=None, aliases=None, extra=None):
    payload_by_field = {
        "resource_id": resource_id,
        "fhir_fetch_url": f"https://example.test/Organization/{resource_id}",
        "fhir_meta": {"lastUpdated": "2026-11-21T00:00:00Z"},
        "npi": "1093711111",
        "address_json": [{"city": "Boston"}, {"city": "Cambridge"}],
        "name": name,
        "name_variants": variants,
        "aliases": aliases or [],
    }
    if extra:
        payload_by_field.update(extra)
    return org_hash.canonical_organization_payload(payload_by_field)


def _location_payload(resource_id, *, extra=None):
    payload_by_field = {
        "resource_id": resource_id,
        "resource_url": f"https://example.test/Location/{resource_id}",
        "addresses": [],
        "first_line": "1 Main St",
        "city_name": "Boston",
        "state_code": "MA",
        "postal_code": "02108",
        "latitude": "42.3601",
        "longitude": "-71.0589",
    }
    if extra:
        payload_by_field.update(extra)
    return payload_by_field


def _merged_role_row(contract):
    role_by_field = {
        "resource_id": "native-role-1",
        "resource_url": "https://example.test/PractitionerRole/native-role-1",
        "fhir_meta": {"versionId": "2", "lastUpdated": "2026-11-21T00:00:00Z"},
        "npi": "1234567893",
        "network_refs": ["Organization/net-a", "Organization/net-b"],
        "identifiers": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893"}],
        "insurance_plan_refs": [],
    }
    merged_payload = role_merge.merged_role_payload(role_by_field)
    role_id = merged_payload["resource_id"]
    payload_hash = resource_hash.resource_payload_sha256_for_contract(
        merged_payload, contract, resource_type="PractitionerRole"
    )
    return _stored_row("PractitionerRole", role_id, merged_payload, payload_hash)


def _stored_row(resource_type, resource_id, payload, payload_hash, *, acquired_sha256=None):
    return {
        "dataset_id": DATASET_ID,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": payload_hash,
        "payload_json": payload,
        "payload_json_text": json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            default=resource_hash._json_default,
        ),
        "acquired_resource_sha256": acquired_sha256,
    }


def _contract_row(resource_type, resource_id, payload, contract):
    payload_hash = resource_hash.resource_payload_sha256_for_contract(payload, contract, resource_type=resource_type)
    return _stored_row(resource_type, resource_id, payload, payload_hash)


def _all_family_rows(contract):
    family_rows = [
        _contract_row("Endpoint", "ep-1", {"resource_id": "ep-1", "address": "https://example.test/fhir"}, contract),
        _contract_row("HealthcareService", "hs-1", {"resource_id": "hs-1", "npi": "1111111111"}, contract),
        _contract_row("InsurancePlan", "ip-1", {"resource_id": "ip-1", "name": "Gold PPO"}, contract),
        _contract_row("Location", "loc-1", _location_payload("loc-1"), contract),
        _contract_row("Location", "a" * 64, _location_payload("a" * 64), contract),
        _contract_row("Location", "loc-float", _location_payload("loc-float", extra={"score": 1.25}), contract),
        _contract_row(
            "Organization", "org-ascii", _organization_payload("org-ascii", variants=["Zeta", "alpha"]), contract
        ),
        _contract_row("Organization", "org-cafe", _organization_payload("org-cafe", name="Café Health"), contract),
        _contract_row(
            "Organization",
            "org-multi-uni",
            _organization_payload("org-multi-uni", name="Café", variants=["Café", "Élan"]),
            contract,
        ),
        _contract_row(
            "OrganizationAffiliation",
            "oa-1",
            {"resource_id": "oa-1", "organization_ref": "Organization/org-ascii"},
            contract,
        ),
        _contract_row("Practitioner", "prac-1", _practitioner_payload("prac-1"), contract),
        _contract_row(
            "Practitioner",
            "prac-bigint",
            _practitioner_payload("prac-bigint", extra={"huge": 10**650}),
            contract,
        ),
        _contract_row("PractitionerRole", "pr-1", {"resource_id": "pr-1", "npi": "1234567893"}, contract),
    ]
    if resource_hash.is_semantic_resource_hash_contract(contract):
        family_rows.append(_merged_role_row(contract))
    family_rows.sort(key=lambda resource_row: (resource_row["resource_type"], resource_row["resource_id"]))
    return family_rows


def _shard_lineage_by_name(contract):
    return {
        "dataset_id": DATASET_ID,
        "endpoint_id": ENDPOINT_ID,
        "acquisition_root_run_id": ROOT_RUN_ID,
        "source_ids": SOURCE_IDS,
        "resource_hash_contract": contract,
    }


def _text_row_from_stored(stored_by_field):
    return {
        "dataset_id": DATASET_ID,
        "resource_type": stored_by_field["resource_type"],
        "resource_id": stored_by_field["resource_id"],
        "payload_hash": stored_by_field["payload_hash"],
        "payload_json": stored_by_field["payload_json_text"],
        "acquired_resource_sha256": None,
    }


def test_native_proof_exports_are_compiled_and_version_checked(monkeypatch):
    assert _compiled_export("provider_directory_proof_version")() == proof_native.EXPECTED_PROOF_CONTRACT
    _compiled_export("verify_provider_directory_content_page_v1")
    _compiled_export("build_provider_directory_proof_records_v1")
    _compiled_export("build_provider_directory_proof_records_from_text_v1")
    assert proof_native.has_native_proof_verifier() is True

    monkeypatch.setattr(ptg2_address_canon, "provider_directory_proof_version", lambda: "stale_version")
    assert proof_native.has_native_proof_verifier() is False
    assert proof_native.native_content_page_verifier() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("contract", CONTRACTS)
async def test_native_content_proof_matches_python_across_all_families_and_contracts(monkeypatch, contract):
    resource_rows = _all_family_rows(contract)
    native_verifier = _compiled_export("verify_provider_directory_content_page_v1")
    native_inputs = [
        (
            resource_row["resource_type"],
            resource_row["resource_id"],
            resource_row["payload_hash"],
            resource_row["payload_json_text"],
            False,
        )
        for resource_row in resource_rows
    ]
    _runs, fallback_indices = native_verifier(native_inputs, contract)
    fallback_ids = {resource_rows[index]["resource_id"] for index in fallback_indices}
    assert {"loc-float", "prac-bigint"}.issubset(fallback_ids)
    assert "org-cafe" not in fallback_ids
    if contract == resource_hash.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT:
        assert "org-multi-uni" in fallback_ids

    async def page(_query, *, batch_size, after_resource_type=None, after_resource_id=None, **_kwargs):
        return [
            resource_row
            for resource_row in resource_rows
            if after_resource_type is None
            or (resource_row["resource_type"], resource_row["resource_id"]) > (after_resource_type, after_resource_id)
        ][:batch_size]

    async def run_proof(use_native):
        monkeypatch.setattr(content_proof, "_native_merged_role_encoder", lambda: None)
        monkeypatch.setattr(
            content_proof, "_native_content_page_verifier", lambda: native_verifier if use_native else None
        )
        return await directory._endpoint_dataset_content_proof(
            SimpleNamespace(all=page),
            DATASET_ID,
            ALL_FAMILIES,
            verify_payload_hashes=True,
            resource_hash_contract=contract,
        )

    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 3)
    expected = await run_proof(False)
    actual = await run_proof(True)
    assert actual == expected
    assert actual.resource_count == len(resource_rows)


@pytest.mark.asyncio
async def test_native_content_proof_matches_python_for_none_contract_and_subset_rows(monkeypatch):
    v1_payload = _location_payload("loc-v1")
    v2_payload = _location_payload("loc-v2")
    v3_payload = _practitioner_payload("prac-v3")
    subset_payload = _location_payload("loc-subset")
    resource_rows = [
        _stored_row(
            "Location",
            "loc-subset",
            subset_payload,
            directory.subset_payload_sha256(resource_hash.resource_content_hash_payload(subset_payload)),
            acquired_sha256="a" * 64,
        ),
        _stored_row("Location", "loc-v1", v1_payload, resource_hash.legacy_resource_payload_sha256(v1_payload)),
        _stored_row("Location", "loc-v2", v2_payload, resource_hash.resource_payload_sha256(v2_payload)),
        _stored_row("Practitioner", "prac-v3", v3_payload, resource_hash.semantic_resource_payload_sha256(v3_payload)),
    ]
    resource_rows.sort(key=lambda resource_row: (resource_row["resource_type"], resource_row["resource_id"]))
    native_verifier = _compiled_export("verify_provider_directory_content_page_v1")
    native_inputs = [
        (
            resource_row["resource_type"],
            resource_row["resource_id"],
            resource_row["payload_hash"],
            resource_row["payload_json_text"],
            resource_row["acquired_resource_sha256"] is not None,
        )
        for resource_row in resource_rows
    ]
    _, fallback_indices = native_verifier(native_inputs, None)
    assert fallback_indices == []

    async def page(_query, *, batch_size, after_resource_type=None, after_resource_id=None, **_kwargs):
        return [
            resource_row
            for resource_row in resource_rows
            if after_resource_type is None
            or (resource_row["resource_type"], resource_row["resource_id"]) > (after_resource_type, after_resource_id)
        ][:batch_size]

    monkeypatch.setattr(content_proof, "_native_merged_role_encoder", lambda: None)
    monkeypatch.setattr(content_proof, "_native_content_page_verifier", lambda: None)
    expected = await directory._endpoint_dataset_content_proof(
        SimpleNamespace(all=page),
        DATASET_ID,
        ("Location", "Practitioner"),
        verify_payload_hashes=True,
        resource_hash_contract=None,
    )
    monkeypatch.setattr(content_proof, "_native_content_page_verifier", lambda: native_verifier)
    actual = await directory._endpoint_dataset_content_proof(
        SimpleNamespace(all=page),
        DATASET_ID,
        ("Location", "Practitioner"),
        verify_payload_hashes=True,
        resource_hash_contract=None,
    )
    assert actual == expected


@pytest.mark.asyncio
async def test_native_content_proof_errors_and_cancellation_match_python(monkeypatch):
    bad_hash_by_field = _contract_row("Location", "loc-1", _location_payload("loc-1"), CONTRACTS[3])
    bad_hash_by_field["payload_hash"] = "0" * 64
    bad_json_by_field = {**bad_hash_by_field, "payload_json_text": "{not-json"}

    for bad_row_by_field, contract, pattern in (
        (bad_hash_by_field, CONTRACTS[3], "payload_hash_mismatch"),
        (bad_json_by_field, CONTRACTS[3], "payload_invalid"),
        (bad_hash_by_field, "invalid_contract", "resource_hash_contract_invalid"),
    ):

        async def single_page(_query, *, _row=bad_row_by_field, **_kwargs):
            return [_row]

        with pytest.raises(directory.ProviderDirectoryArtifactBuildStale, match=pattern):
            await directory._endpoint_dataset_content_proof(
                SimpleNamespace(all=single_page),
                DATASET_ID,
                ("Location",),
                verify_payload_hashes=True,
                resource_hash_contract=contract,
            )

    loop = asyncio.get_running_loop()
    started, release = asyncio.Event(), Event()

    def slow_verifier(_rows, _contract):
        loop.call_soon_threadsafe(started.set)
        assert release.wait(5)
        return [], []

    task = asyncio.create_task(
        content_proof._verified_content_page(directory, [bad_hash_by_field], slow_verifier, CONTRACTS[3])
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("contract", CONTRACTS)
@pytest.mark.parametrize(
    "resource_type", ("Location", "Organization", "Practitioner", "PractitionerRole", "InsurancePlan")
)
def test_native_proof_shard_builder_is_byte_identical_to_python(monkeypatch, contract, resource_type):
    family_rows = [row for row in _all_family_rows(contract) if row["resource_type"] == resource_type]
    if resource_type == "Location":
        family_rows.append(
            _contract_row(
                "Location",
                "loc-date",
                _location_payload("loc-date", extra={"seen_on": datetime.date(2026, 11, 21)}),
                contract,
            )
        )
    family_rows.append(dict(family_rows[0]))

    lineage_by_name = _shard_lineage_by_name(contract)
    monkeypatch.setattr(proof_native, "native_proof_records_builder", lambda: None)
    py_descriptor, py_compressed = proof_store.build_dataset_proof_shard(family_rows, **lineage_by_name)
    monkeypatch.undo()
    native_descriptor, native_compressed = proof_store.build_dataset_proof_shard(family_rows, **lineage_by_name)
    assert native_descriptor == py_descriptor
    assert native_compressed == py_compressed


def test_native_proof_shard_error_parity_and_control_whitespace():
    loc_a = _contract_row("Location", "loc-1", _location_payload("loc-1"), CONTRACTS[3])
    loc_b = _contract_row("Location", "loc-1", _location_payload("loc-2"), CONTRACTS[3])
    org_a = _contract_row("Organization", "org-1", _organization_payload("org-1"), CONTRACTS[3])
    tampered_by_field = {**loc_a, "payload_hash": "f" * 64}
    whitespace_org_by_field = {
        "dataset_id": DATASET_ID,
        "resource_type": "Organization",
        "resource_id": "org-ws",
        "payload_hash": "a" * 64,
        "payload_json": {"name": "\x1c", "aliases": [], "name_variants": []},
    }
    lineage_by_name = _shard_lineage_by_name(CONTRACTS[3])
    for bad_rows, expected_error in (
        ([], "proof shard is empty"),
        ([loc_a, loc_b], "resource identity conflicts"),
        ([loc_a, org_a], "spans resource families"),
        ([tampered_by_field], "payload hash changed"),
        ([whitespace_org_by_field], "semantic proof payload is invalid"),
    ):
        with pytest.raises(proof_store.ProviderDirectoryProofStoreError, match=expected_error):
            proof_store.build_dataset_proof_shard(bad_rows, **lineage_by_name)


def _text_proof_prepare(contract, projection_date):
    candidate = SimpleNamespace(
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        resource_hash_contract=contract,
        semantic_projection_as_of=projection_date,
        import_completion=None,
        checkpoint_context=None,
    )
    prepare, _ = completion._resource_callbacks(directory, candidate)
    return prepare


def test_native_proof_shard_from_texts_matches_python(monkeypatch):
    prac_a = _contract_row(
        "Practitioner", "prac-1", _practitioner_payload("prac-1", age_as_of="2026-11-21"), CONTRACTS[3]
    )
    prac_b = _contract_row(
        "Practitioner", "prac-2", _practitioner_payload("prac-2", age_as_of="2026-11-21"), CONTRACTS[3]
    )
    text_rows = [_text_row_from_stored(prac_b), _text_row_from_stored(prac_a)]
    text_options = proof_native.ProofTextBuildOptions(
        semantic_projection_as_of="2026-11-21",
        strip_native_roles=True,
        verify_non_semantic_hash=True,
    )
    options_by_name = {
        **_shard_lineage_by_name(CONTRACTS[3]),
        "fallback_prepare_row": _text_proof_prepare(CONTRACTS[3], "2026-11-21"),
        "text_options": text_options,
    }
    native_desc, native_bytes = proof_store.build_dataset_proof_shard_from_texts(text_rows, **options_by_name)
    monkeypatch.setattr(proof_native, "native_proof_records_from_text_builder", lambda: None)
    py_desc, py_bytes = proof_store.build_dataset_proof_shard_from_texts(text_rows, **options_by_name)
    assert native_desc == py_desc
    assert native_bytes == py_bytes


def test_native_proof_shard_from_texts_rejects_projection_date_mismatch():
    wrong_date = _contract_row(
        "Practitioner", "prac-bad", _practitioner_payload("prac-bad", age_as_of="2026-11-20"), CONTRACTS[3]
    )
    text_options = proof_native.ProofTextBuildOptions(
        semantic_projection_as_of="2026-11-21",
        strip_native_roles=True,
        verify_non_semantic_hash=True,
    )
    with pytest.raises(ValueError, match="semantic_projection_as_of_mismatch"):
        proof_store.build_dataset_proof_shard_from_texts(
            [_text_row_from_stored(wrong_date)],
            **_shard_lineage_by_name(CONTRACTS[3]),
            fallback_prepare_row=_text_proof_prepare(CONTRACTS[3], "2026-11-21"),
            text_options=text_options,
        )


def _fake_native_text_builder(call_sizes, *, partial_ids=()):
    prepare = _text_proof_prepare(CONTRACTS[3], "2026-11-21")

    def builder(text_tuples, contract, _projection_as_of, _strip_roles, _verify_non_semantic):
        call_sizes.append(len(text_tuples))
        encoded_entries = []
        fallback_indices = []
        for idx, (rt, rid, ph, stored_json) in enumerate(text_tuples):
            if rid in partial_ids:
                fallback_indices.append(idx)
                continue
            prepared = prepare(
                {"resource_type": rt, "resource_id": rid, "payload_hash": ph, "payload_json": stored_json}
            )
            record = proof_store._proof_record(prepared, contract)
            encoded_entries.append((idx, record[0], record[1], record[2], proof_native._stable_record_bytes(record)))
        if fallback_indices:
            return ("partial", encoded_entries, fallback_indices)
        ordered = sorted(encoded_entries, key=lambda entry: (entry[1], entry[2]))
        uncompressed = b"\n".join(entry[4] for entry in ordered) + b"\n"
        return (
            "complete",
            uncompressed,
            proof_native.hashlib.sha256(uncompressed).hexdigest(),
            len(ordered),
            ordered[0][1],
            [ordered[0][1], ordered[0][2], ordered[0][3]],
            [ordered[-1][1], ordered[-1][2], ordered[-1][3]],
        )

    return builder


def _ordered_practitioner_text_rows(count: int):
    return [
        _text_row_from_stored(
            _contract_row(
                "Practitioner",
                f"prac-{idx:02d}",
                _practitioner_payload(f"prac-{idx:02d}", age_as_of="2026-11-21"),
                CONTRACTS[3],
            )
        )
        for idx in range(count)
    ]


def _text_sub_batch_options(monkeypatch, sample_row):
    single_row_bound = 4 * (
        len(sample_row["resource_type"])
        + len(sample_row["resource_id"])
        + len(sample_row["payload_hash"])
        + len(sample_row["payload_json"])
    )
    monkeypatch.setattr(proof_native, "MAX_NATIVE_PAGE_BYTES", single_row_bound * 2)
    return {
        **_shard_lineage_by_name(CONTRACTS[3]),
        "fallback_prepare_row": _text_proof_prepare(CONTRACTS[3], "2026-11-21"),
        "text_options": proof_native.ProofTextBuildOptions(
            semantic_projection_as_of="2026-11-21",
            strip_native_roles=True,
            verify_non_semantic_hash=True,
        ),
    }


def test_native_proof_shard_from_texts_sub_batches_and_preserves_parity(monkeypatch):
    """Split oversized ordered text shards into Rust sub-batches matching Python output byte-for-byte."""
    ordered_rows = _ordered_practitioner_text_rows(5)
    options_by_name = _text_sub_batch_options(monkeypatch, ordered_rows[0])
    monkeypatch.setattr(proof_native, "native_proof_records_from_text_builder", lambda: None)
    py_desc, py_bytes = proof_store.build_dataset_proof_shard_from_texts(ordered_rows, **options_by_name)

    call_sizes: list[int] = []
    monkeypatch.setattr(
        proof_native,
        "native_proof_records_from_text_builder",
        lambda: _fake_native_text_builder(call_sizes, partial_ids=("prac-03",)),
    )
    native_desc, native_bytes = proof_store.build_dataset_proof_shard_from_texts(ordered_rows, **options_by_name)
    assert len(call_sizes) == 3
    assert sum(call_sizes) == 5
    assert native_desc == py_desc
    assert native_bytes == py_bytes


def test_native_proof_shard_from_texts_sub_batches_handle_unsorted_and_errors(monkeypatch):
    """Fall back safely for oversized unsorted text shards and propagate later sub-batch errors."""
    ordered_rows = _ordered_practitioner_text_rows(4)
    options_by_name = _text_sub_batch_options(monkeypatch, ordered_rows[0])
    monkeypatch.setattr(
        proof_native,
        "native_proof_records_from_text_builder",
        lambda: _fake_native_text_builder([], partial_ids=("prac-05",)),
    )
    unsorted_summary = proof_native.build_proof_records_from_text_native(
        list(reversed(ordered_rows)),
        CONTRACTS[3],
        lambda row: proof_store._proof_record(_text_proof_prepare(CONTRACTS[3], "2026-11-21")(row), CONTRACTS[3]),
        proof_store.ProviderDirectoryProofStoreError,
        options=options_by_name["text_options"],
    )
    assert unsorted_summary is None

    bad_last_rows = [
        *ordered_rows,
        _text_row_from_stored(
            _contract_row(
                "Practitioner", "prac-05", _practitioner_payload("prac-05", age_as_of="2026-11-20"), CONTRACTS[3]
            )
        ),
    ]
    with pytest.raises(ValueError, match="semantic_projection_as_of_mismatch"):
        proof_store.build_dataset_proof_shard_from_texts(bad_last_rows, **options_by_name)
