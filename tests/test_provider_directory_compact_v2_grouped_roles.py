# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify spooled merged-role grouping and fail-closed guards for compact-v2 intake."""

from __future__ import annotations

import json
import multiprocessing
from concurrent.futures import ProcessPoolExecutor

import pytest

from process import provider_directory_bulk_grouping as grouping
from process import provider_directory_bulk_prepare as bulk_prepare
from process import provider_directory_bulk_spool as spool
from process import provider_directory_compact_payload as compact_payload
from process import provider_directory_compact_source_storage as compact_storage
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_role_merge as role_merge
from process.provider_directory_generic_candidate import GenericCandidateError
from process.provider_directory_resource_hash import (
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    resource_payload_sha256_for_contract,
)

SOURCE_ID = "pdfhir_aaaaaaaaaaaaaaaaaaaaaaaa"
CONTRACT = SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
DATASET_ID = "dataset_compact_grouped"
ENDPOINT_ID = "b" * 64
ROOT_RUN_ID = "run_compact_grouped"
NETWORK_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
CONTEXT = bulk_prepare.PrepareContext(
    source_id=SOURCE_ID,
    resource_type="PractitionerRole",
    run_id=ROOT_RUN_ID,
    log_identity="https://bulk.synthetic.test/<redacted>:sha256:0000000000000000",
    dataset_id=DATASET_ID,
    resource_hash_contract=CONTRACT,
    semantic_projection_as_of="2026-01-01",
    merge_roles=True,
    strict=True,
)
PROOF_SCOPE = grouping.CompactV2ProofScope(
    dataset_id=DATASET_ID,
    endpoint_id=ENDPOINT_ID,
    acquisition_root_run_id=ROOT_RUN_ID,
    source_ids=(SOURCE_ID,),
)


def _raw_role(role_id: str, practitioner: int, network: int, *, active: bool = True) -> bytes:
    return json.dumps(
        {
            "resourceType": "PractitionerRole",
            "id": role_id,
            "active": active,
            "practitioner": {"reference": f"Practitioner/p{practitioner}"},
            "organization": {"reference": "Organization/o1"},
            "location": [{"reference": f"Location/l{practitioner % 2}"}],
            "specialty": [{"coding": [{"system": "http://nucc.org/provider-taxonomy", "code": "207Q00000X"}]}],
            "extension": [{"url": NETWORK_URL, "valueReference": {"reference": f"Organization/net{network}"}}],
        }
    ).encode()


def _named_identity(source_id: str = SOURCE_ID) -> dict:
    return {
        "dataset_id": DATASET_ID,
        "endpoint_id": ENDPOINT_ID,
        "acquisition_root_run_id": ROOT_RUN_ID,
        "metadata": {
            "source_ids": [source_id],
            "canonical_api_base": "https://bulk.synthetic.test/fhir",
            "selected_resources": ["PractitionerRole"],
        },
    }


def test_compact_v2_allows_merged_role_source_only_when_spooled(monkeypatch, tmp_path) -> None:
    """Merged-role sources enter compact-v2 only when local bulk spooling is configured."""
    monkeypatch.setenv(role_merge.MERGED_ROLE_SOURCES_ENV, SOURCE_ID)
    monkeypatch.delenv(spool.SPOOL_SOURCES_ENV, raising=False)
    monkeypatch.delenv(spool.SPOOL_ROOT_ENV, raising=False)

    identity = _named_identity()
    with pytest.raises(GenericCandidateError, match="compact_role_merge_unsupported"):
        compact_storage.require_source_identity(identity, payload_format=compact_payload.COMPACT_V2_FORMAT)

    monkeypatch.setenv(spool.SPOOL_SOURCES_ENV, SOURCE_ID)
    monkeypatch.setenv(spool.SPOOL_ROOT_ENV, str(tmp_path))
    compact_storage.require_source_identity(identity, payload_format=compact_payload.COMPACT_V2_FORMAT)

    with pytest.raises(GenericCandidateError, match="compact_role_merge_unsupported"):
        compact_storage.require_source_identity(identity, payload_format=compact_payload.SHARED_BODY_FORMAT)


def test_compact_v2_rejects_unfinalized_merged_role_payloads() -> None:
    """Compact-v2 preparation refuses unstripped native_roles commitments and repeat deltas."""
    prepared = bulk_prepare.prepare_lines([_raw_role("role-1", 1, 1)], CONTEXT)
    assert prepared.error is None
    staged_row = prepared.rows[0]
    assert role_merge.NATIVE_ROLES in staged_row["payload_json"]

    with pytest.raises(GenericCandidateError, match="role_merge_unsupported"):
        compact_v2.prepare_v2_batch_rows(DATASET_ID, [staged_row])

    repeat_row_by_field = {
        **staged_row,
        "payload_json": {
            "resource_id": staged_row["resource_id"],
            "merged_role_repeat": True,
            "network_refs": ["Organization/net2"],
        },
    }
    with pytest.raises(GenericCandidateError, match="role_merge_unsupported"):
        compact_v2.prepare_v2_batch_rows(DATASET_ID, [repeat_row_by_field])


def test_native_role_verification_and_strip_prepare_compact_v2_batches(tmp_path) -> None:
    """Verified grouped outputs strip native_roles and build compact-v2 batches in worker processes."""
    outputs = [
        [_raw_role(f"role-{role_index}", role_index % 5, role_index // 5) for role_index in range(0, 15)],
        [_raw_role(f"role-{role_index}", role_index % 5, role_index // 5) for role_index in range(15, 30)],
    ]
    partitions, native_buckets = 4, 8
    for output_index, lines in enumerate(outputs):
        writer = grouping.GroupWriter(tmp_path, output_index, partitions, native_buckets=native_buckets)
        prepared_rows = bulk_prepare.prepare_lines(lines, CONTEXT).rows
        writer.write_encoded(
            [prepared_row["resource_id"] for prepared_row in prepared_rows],
            [grouping.encoded_row(prepared_row) for prepared_row in prepared_rows],
        )
        writer.finish(len(lines))

    with pytest.raises(ValueError, match="native_roles_unverified"):
        grouping.reduce_partition(tmp_path, 0, [0, 1], CONTRACT, partitions, strip_native_roles=True)

    for bucket in range(native_buckets):
        grouping.verify_native_role_bucket(tmp_path, bucket, [0, 1], partitions, native_buckets)
    grouping.mark_native_roles_verified(tmp_path)
    grouping.discard_native_roles(tmp_path)
    assert not (tmp_path / "native_roles").exists()

    all_rows = []
    mp_context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=1, mp_context=mp_context) as executor:
        for partition in range(partitions):
            prepared_batches = executor.submit(
                grouping.reduce_partition_compact_v2,
                tmp_path,
                partition,
                [0, 1],
                CONTRACT,
                partitions,
                batch_size=3,
                proof_scope=PROOF_SCOPE,
            ).result()
            for plain_rows, prepared_v2, built_proof in prepared_batches:
                assert len(prepared_v2.row_metas) == len(plain_rows)
                descriptor_by_field, compressed = built_proof
                assert descriptor_by_field["dataset_id"] == DATASET_ID
                assert descriptor_by_field["artifact_byte_count"] == len(compressed)
                all_rows.extend(plain_rows)

    assert len(all_rows) == 5
    for merged_row in all_rows:
        payload_by_field = dict(merged_row["payload_json"])
        assert role_merge.NATIVE_ROLES not in payload_by_field
        assert len(payload_by_field["network_refs"]) == 6
        expected_hash = resource_payload_sha256_for_contract(
            payload_by_field, CONTRACT, resource_type="PractitionerRole"
        )
        assert merged_row["payload_hash"] == expected_hash


def test_cross_output_conflicting_native_role_is_rejected(tmp_path) -> None:
    """One native source role arriving with two contents across outputs fails bucket verification."""
    partitions, native_buckets = 4, 8
    first_lines = [_raw_role("same-native-id", 1, 1, active=True)]
    second_lines = [_raw_role("same-native-id", 2, 2, active=False)]
    for output_index, lines in enumerate((first_lines, second_lines)):
        writer = grouping.GroupWriter(tmp_path, output_index, partitions, native_buckets=native_buckets)
        writer.write(bulk_prepare.prepare_lines(lines, CONTEXT).rows)
        writer.finish(len(lines))

    conflicts = 0
    for bucket in range(native_buckets):
        try:
            grouping.verify_native_role_bucket(tmp_path, bucket, [0, 1], partitions, native_buckets)
        except ValueError as exc:
            assert str(exc) == "provider_directory_resource_payload_conflict"
            conflicts += 1
    assert conflicts == 1


def test_nested_native_roles_key_in_available_time_is_ignored(tmp_path) -> None:
    """Extraction reads top-level payload_json.native_roles even if nested fields reuse the key."""
    partitions, native_buckets = 4, 8
    decoy_token = "a" * 40
    first_role = json.loads(_raw_role("same-native-id", 1, 1, active=True))
    first_role["availableTime"] = [{"native_roles": [decoy_token]}]
    second_role = json.loads(_raw_role("same-native-id", 2, 2, active=False))
    second_role["availableTime"] = [{"native_roles": [decoy_token]}]
    for output_index, payload_by_field in enumerate((first_role, second_role)):
        writer = grouping.GroupWriter(tmp_path, output_index, partitions, native_buckets=native_buckets)
        prepared_rows = bulk_prepare.prepare_lines([json.dumps(payload_by_field).encode()], CONTEXT).rows
        writer.write_encoded(
            [prepared_row["resource_id"] for prepared_row in prepared_rows],
            [grouping.encoded_row(prepared_row) for prepared_row in prepared_rows],
        )
        writer.finish(1)

    conflicts = 0
    for bucket in range(native_buckets):
        try:
            grouping.verify_native_role_bucket(tmp_path, bucket, [0, 1], partitions, native_buckets)
        except ValueError as exc:
            assert str(exc) == "provider_directory_resource_payload_conflict"
            conflicts += 1
    assert conflicts == 1
