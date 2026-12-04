# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for lossless proof-shard compaction before metadata sealing."""

from __future__ import annotations

import hashlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_generic_source_policy as policy_scope
from process import provider_directory_proof_compaction as compaction
from process import provider_directory_proof_store as proof_store
from process.provider_directory_generic_candidate import GenericCandidateError
from process.provider_directory_organization_hash import (
    canonical_organization_payload,
    organization_semantic_payload_sha256,
)
from process.provider_directory_proof_compaction import (
    ProofCompactionOptions,
    ProofCompactionTarget,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
    ProviderDirectoryProofStoreError,
    ProviderDirectoryStoredProofOptions,
    build_dataset_proof_shard,
    build_stored_dataset_proof,
    validate_stored_dataset_proof_metadata,
)
from process.provider_directory_resource_hash import (
    LEGACY_RESOURCE_HASH_CONTRACT,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
)

DATASET_ID = "dataset-compact"
ENDPOINT_ID = "endpoint-compact"
ROOT_RUN_ID = "root-compact"
SOURCE_IDS = ["source-a", "source-b"]
SELECTED_RESOURCES = ["Location", "Organization", "Practitioner"]


def _default_target(
    *,
    selected_resources: list[str] | None = None,
    proof_resource_scope: list[str] | None = None,
) -> ProofCompactionTarget:
    """Build a standard compaction target matching the fixture parent."""

    return ProofCompactionTarget(
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=selected_resources or SELECTED_RESOURCES,
        proof_resource_scope=proof_resource_scope,
    )


def _legacy_row(resource_type: str, resource_id: str, payload_by_field: dict[str, object]) -> dict[str, object]:
    """Build one legacy dataset row mapping with canonical payload hash."""

    return {
        "dataset_id": DATASET_ID,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": hashlib.sha256(json.dumps(payload_by_field, sort_keys=True).encode()).hexdigest(),
        "payload_json": payload_by_field,
    }


def _v4_org_row(resource_id: str, name: str, *, aliases: list[str] | None = None) -> dict[str, object]:
    """Build one semantic v4 Organization observation row."""

    organization_payload = canonical_organization_payload(
        {
            "resource_id": resource_id,
            "resource_url": f"https://a.example.test/Organization/{resource_id}",
            "fhir_meta": {
                "versionId": "1",
                "source": "https://directory.example.test/fhir",
                "lastUpdated": "2026-08-10T00:00:01Z",
            },
            "fhir_self_url": None,
            "fhir_fetch_url": "https://a.example.test/Organization?_count=100",
            "fhir_fetch_mode": "rest_bundle",
            "npi": None,
            "tax_id": None,
            "tin_status": None,
            "active": True,
            "identifiers": [{"system": "urn:example", "value": resource_id}],
            "name": name,
            "aliases": aliases or [],
            "type_codes": [],
            "telecom": [],
            "address_json": [],
            "contacts": [],
            "part_of_ref": None,
            "endpoint_refs": [],
        }
    )
    return {
        "dataset_id": DATASET_ID,
        "resource_type": "Organization",
        "resource_id": resource_id,
        "payload_hash": organization_semantic_payload_sha256(organization_payload),
        "payload_json": organization_payload,
    }


class _InMemoryCompactionStore:
    """Minimal native-asyncpg and reader test double for proof-shard compaction."""

    def __init__(
        self,
        *,
        status: str = "acquiring",
        is_current: bool = False,
        phase: str = "loading",
        resource_hash_contract: str = LEGACY_RESOURCE_HASH_CONTRACT,
        selected_resources: list[str] | None = None,
        proof_resource_scope: list[str] | None = None,
    ) -> None:
        self.shards_by_key: dict[tuple[str, str], dict[str, object]] = {}
        self.delete_calls = 0
        self.in_transaction = True
        selected_resource_types = list(selected_resources or SELECTED_RESOURCES)
        metadata_by_field: dict[str, object] = {
            "source_ids": list(SOURCE_IDS),
            "selected_resources": selected_resource_types,
            "resource_hash_contract": resource_hash_contract,
        }
        if proof_resource_scope is not None:
            metadata_by_field[PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY] = list(proof_resource_scope)
        self.parent_by_field: dict[str, object] = {
            "dataset_id": DATASET_ID,
            "endpoint_id": ENDPOINT_ID,
            "acquisition_root_run_id": ROOT_RUN_ID,
            "status": status,
            "is_current": is_current,
            "publication_metadata_json": metadata_by_field,
            "candidate_storage_json": {"phase": phase},
        }

    def is_in_transaction(self) -> bool:
        """Report active transaction state for fail-closed write guards."""

        return self.in_transaction

    def add_shard(
        self,
        dataset_rows: list[dict[str, object]],
        *,
        resource_hash_contract: str = LEGACY_RESOURCE_HASH_CONTRACT,
    ) -> dict[str, object]:
        """Build and insert one valid shard directly into memory storage."""

        descriptor_by_field, compressed = build_dataset_proof_shard(
            dataset_rows,
            dataset_id=DATASET_ID,
            endpoint_id=ENDPOINT_ID,
            acquisition_root_run_id=ROOT_RUN_ID,
            source_ids=SOURCE_IDS,
            resource_hash_contract=resource_hash_contract,
        )
        self.shards_by_key[(DATASET_ID, descriptor_by_field["shard_id"])] = {
            "shard_id": descriptor_by_field["shard_id"],
            "endpoint_id": descriptor_by_field["endpoint_id"],
            "acquisition_root_run_id": descriptor_by_field["acquisition_root_run_id"],
            "source_ids_json": descriptor_by_field["source_ids"],
            "resource_count": descriptor_by_field["resource_count"],
            "resource_counts_json": descriptor_by_field["resource_counts"],
            "first_identity_json": descriptor_by_field["first_identity"],
            "last_identity_json": descriptor_by_field["last_identity"],
            "input_sha256": descriptor_by_field["input_sha256"],
            "artifact_sha256": descriptor_by_field["artifact_sha256"],
            "artifact_byte_count": descriptor_by_field["artifact_byte_count"],
            "payload_bytes": compressed,
        }
        return descriptor_by_field

    async def fetchval(self, sql: str, dataset_id: str) -> int:
        """Return durable shard count for one dataset."""

        assert "count(*)" in sql
        return sum(1 for key in self.shards_by_key if key[0] == dataset_id)

    async def fetch(self, _sql: str, dataset_id: str, after_shard_id: str) -> list[dict[str, object]]:
        """Return keyset-ordered shard rows for compaction streaming."""

        return [
            dict(shard_row)
            for (row_dataset_id, shard_id), shard_row in sorted(self.shards_by_key.items())
            if row_dataset_id == dataset_id and shard_id > after_shard_id
        ][:512]

    async def fetchrow(self, _sql: str, dataset_id: str, shard_id: str) -> dict[str, object] | None:
        """Reload one persisted shard for replay verification."""

        shard_row = self.shards_by_key.get((dataset_id, shard_id))
        return dict(shard_row) if shard_row is not None else None

    async def execute_shard_statement(self, sql: str, *args: object) -> str:
        """Apply transactional DELETE or INSERT statements to memory shards."""

        if "DELETE FROM" in sql:
            self.delete_calls += 1
            dataset_id = str(args[0])
            self.shards_by_key = {
                shard_key: shard_row
                for shard_key, shard_row in self.shards_by_key.items()
                if shard_key[0] != dataset_id
            }
            return "DELETE"
        assert "INSERT INTO" in sql
        dataset_id, shard_id = str(args[0]), str(args[1])
        self.shards_by_key.setdefault(
            (dataset_id, shard_id),
            {
                "shard_id": shard_id,
                "endpoint_id": args[2],
                "acquisition_root_run_id": args[3],
                "source_ids_json": json.loads(str(args[4])),
                "resource_count": args[5],
                "resource_counts_json": json.loads(str(args[6])),
                "first_identity_json": json.loads(str(args[7])),
                "last_identity_json": json.loads(str(args[8])),
                "input_sha256": args[9],
                "artifact_sha256": args[10],
                "artifact_byte_count": args[11],
                "payload_bytes": args[12],
            },
        )
        return "INSERT 0 1"

    async def all(self, _sql: str, **params: object) -> list[dict[str, object]]:
        """Serve build_stored_dataset_proof reader queries over current shards."""

        dataset_id = str(params["dataset_id"])
        after_shard_id = str(params["after_shard_id"])
        return [
            dict(shard_row)
            for (row_dataset_id, shard_id), shard_row in sorted(self.shards_by_key.items())
            if row_dataset_id == dataset_id and shard_id > after_shard_id
        ][:128]


def _bind_memory_authority(monkeypatch: pytest.MonkeyPatch, store: _InMemoryCompactionStore) -> None:
    """Bind the in-memory store as the active proof publisher without touching DB custody."""

    native_connection = SimpleNamespace(
        is_in_transaction=store.is_in_transaction,
        fetchval=store.fetchval,
        fetch=store.fetch,
        fetchrow=store.fetchrow,
        execute=store.execute_shard_statement,
    )
    publisher = SimpleNamespace(connection=native_connection)

    async def _require_executor(_executor: object, _schema: str) -> object:
        return publisher

    async def _lock_parent(_publisher: object, _dataset_id: str, *, acquiring: bool) -> dict[str, object]:
        assert acquiring is False
        return dict(store.parent_by_field)

    monkeypatch.setattr(compaction, "require_proof_executor", _require_executor)
    monkeypatch.setattr(compaction, "lock_proof_parent", _lock_parent)
    monkeypatch.setattr(proof_store, "source_copy_executor", lambda executor: executor)


def _seed_fragmented_legacy_store() -> _InMemoryCompactionStore:
    """Populate 11 small shards spanning three families with duplicates and punctuation IDs."""

    store = _InMemoryCompactionStore()
    for resource_id in ("a", "a-1", "a.1", "loc-1", "loc-2"):
        store.add_shard(
            [_legacy_row("Location", resource_id, {"addresses": [{}], "latitude": "41.0", "longitude": "-87.0"})]
        )
    store.add_shard(
        [
            _legacy_row("Location", "loc-1", {"addresses": [{}], "latitude": "41.0", "longitude": "-87.0"}),
            _legacy_row("Location", "loc-2", {"addresses": [{}], "latitude": "41.0", "longitude": "-87.0"}),
        ]
    )
    for index in range(4):
        store.add_shard([_legacy_row("Practitioner", f"prac-{index}", {"npi": f"100000000{index}", "addresses": [{}]})])
    store.add_shard([_legacy_row("Organization", "org-1", {"npi": "1000000000", "address_json": [{}]})])
    return store


def _seed_v4_union_store() -> tuple[_InMemoryCompactionStore, list[str], ProviderDirectoryStoredProofOptions]:
    """Populate a failed/prepared v4 store with three semantic-union variants of one organization."""

    resource_types = ["Organization"]
    store = _InMemoryCompactionStore(
        status="failed",
        phase="prepared",
        resource_hash_contract=SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        selected_resources=resource_types,
        proof_resource_scope=resource_types,
    )
    variant_rows = (
        _v4_org_row("org-shared", "Alpha Clinic", aliases=["Beta Clinic"]),
        _v4_org_row("org-shared", "Beta Clinic", aliases=["Alpha Clinic"]),
        _v4_org_row("org-shared", "Gamma Clinic", aliases=["Alpha Clinic", "Beta Clinic"]),
    )
    for organization_row in variant_rows:
        store.add_shard([organization_row], resource_hash_contract=SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
    for index in range(4):
        store.add_shard(
            [_v4_org_row(f"org-extra-{index}", f"Clinic {index}")],
            resource_hash_contract=SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        )
    options = ProviderDirectoryStoredProofOptions(
        proof_resource_scope=resource_types,
        expected_resource_hash_contract=SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        expected_semantic_projection_as_of="2026-08-10",
    )
    return store, resource_types, options


def _assert_proof_identity_equal(
    before: proof_store.ProviderDirectoryStoredProof, after: proof_store.ProviderDirectoryStoredProof
) -> None:
    """Assert that compaction preserved every content commitment and source metric."""

    assert after.dataset_hash == before.dataset_hash
    assert after.resource_count == before.resource_count
    assert after.resource_hashes == before.resource_hashes
    assert after.resource_counts == before.resource_counts
    assert after.source_metrics == before.source_metrics
    assert after.metadata["npi_set_sha256"] == before.metadata["npi_set_sha256"]


@pytest.mark.asyncio
async def test_compaction_refuses_ambient_executor_before_any_target_io() -> None:
    """Fail closed without a bound publisher before running any SQL."""

    executor = SimpleNamespace(fetchval=AsyncMock(), fetch=AsyncMock(), execute=AsyncMock(), all=AsyncMock())
    with pytest.raises(GenericCandidateError, match="publisher_connection_required"):
        await compaction.compact_stored_dataset_proof_shards(
            executor,
            "source_schema",
            _default_target(),
            options=ProofCompactionOptions(shard_threshold=1),
        )
    executor.fetchval.assert_not_awaited()
    executor.fetch.assert_not_awaited()
    executor.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_compaction_skips_at_or_below_threshold_and_custom_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave shard sets untouched when count is within threshold or a custom table is read."""

    store = _InMemoryCompactionStore()
    for index in range(3):
        store.add_shard([_legacy_row("Location", f"loc-{index}", {"first_line": f"{index} Main"})])
    _bind_memory_authority(monkeypatch, store)
    compacted_count = await compaction.compact_stored_dataset_proof_shards(
        store,
        "mrf",
        _default_target(),
        options=ProofCompactionOptions(shard_threshold=3),
    )
    assert compacted_count == 0
    assert store.delete_calls == 0
    assert len(store.shards_by_key) == 3

    custom_count = await compaction.compact_stored_dataset_proof_shards(
        store,
        "mrf",
        _default_target(),
        options=ProofCompactionOptions(shard_threshold=1, proof_table="custom_proof_table"),
    )
    assert custom_count == 0
    assert store.delete_calls == 0


@pytest.mark.asyncio
async def test_compaction_coalesces_fragmented_shards_preserving_exact_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Coalesce single-row shards across families with duplicates and punctuation IDs bit-for-bit."""

    store = _seed_fragmented_legacy_store()
    _bind_memory_authority(monkeypatch, store)
    before = await build_stored_dataset_proof(
        store,
        "mrf",
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=SELECTED_RESOURCES,
    )
    assert before.metadata["shard_count"] == 11

    compacted_count = await compaction.compact_stored_dataset_proof_shards(
        store,
        "mrf",
        _default_target(),
        options=ProofCompactionOptions(shard_threshold=4, target_rows=3),
    )
    assert compacted_count == 5
    assert store.delete_calls == 1

    after = await build_stored_dataset_proof(
        store,
        "mrf",
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=SELECTED_RESOURCES,
    )
    assert after.metadata["shard_count"] == 5
    _assert_proof_identity_equal(before, after)
    assert all(len(shard["resource_counts"]) == 1 for shard in after.metadata["shards"])
    validate_stored_dataset_proof_metadata(
        after.metadata,
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=SELECTED_RESOURCES,
    )


@pytest.mark.asyncio
async def test_compaction_preserves_semantic_v4_union_variants_and_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retain distinct semantic-union observations across passes so union diagnostics stay exact."""

    store, resource_types, options = _seed_v4_union_store()
    _bind_memory_authority(monkeypatch, store)
    before = await build_stored_dataset_proof(
        store,
        "mrf",
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=resource_types,
        options=options,
    )
    assert before.metadata["shard_count"] == 7

    compacted_count = await compaction.compact_stored_dataset_proof_shards(
        store,
        "mrf",
        _default_target(selected_resources=resource_types, proof_resource_scope=resource_types),
        options=ProofCompactionOptions(shard_threshold=4, target_rows=10),
    )
    assert compacted_count == 3

    after = await build_stored_dataset_proof(
        store,
        "mrf",
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=resource_types,
        options=options,
    )
    assert after.metadata["shard_count"] == 3
    _assert_proof_identity_equal(before, after)
    assert after.metadata["semantic_union"] == before.metadata["semantic_union"]
    assert after.metadata["semantic_union"]["collision_identities"] == 1
    assert after.metadata["semantic_union"]["union_name_count"] == 3


@pytest.mark.asyncio
async def test_compaction_preserves_conflicting_shard_rejection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Never hide conflicting observations for the same resource identity during compaction."""

    store = _InMemoryCompactionStore()
    store.add_shard([_legacy_row("Location", "loc-conflict", {"first_line": "100 First St"})])
    store.add_shard([_legacy_row("Location", "loc-conflict", {"first_line": "200 Second St"})])
    store.add_shard([_legacy_row("Location", "loc-ok", {"first_line": "300 Third St"})])
    _bind_memory_authority(monkeypatch, store)

    compacted_count = await compaction.compact_stored_dataset_proof_shards(
        store,
        "mrf",
        _default_target(),
        options=ProofCompactionOptions(shard_threshold=2, target_rows=10),
    )
    assert compacted_count == 2
    with pytest.raises(ProviderDirectoryProofStoreError, match="conflict"):
        await build_stored_dataset_proof(
            store,
            "mrf",
            dataset_id=DATASET_ID,
            endpoint_id=ENDPOINT_ID,
            acquisition_root_run_id=ROOT_RUN_ID,
            source_ids=SOURCE_IDS,
            selected_resources=SELECTED_RESOURCES,
        )


@pytest.mark.asyncio
async def test_compaction_rejects_tampered_shard_before_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail closed during shard validation before issuing any DELETE."""

    store = _InMemoryCompactionStore()
    first = store.add_shard([_legacy_row("Location", "loc-1", {"first_line": "1 Main"})])
    store.add_shard([_legacy_row("Location", "loc-2", {"first_line": "2 Main"})])
    store.shards_by_key[(DATASET_ID, first["shard_id"])]["payload_bytes"] = b"corrupted"
    _bind_memory_authority(monkeypatch, store)

    with pytest.raises(ProviderDirectoryProofStoreError, match="artifact changed"):
        await compaction.compact_stored_dataset_proof_shards(
            store,
            "mrf",
            _default_target(),
            options=ProofCompactionOptions(shard_threshold=1),
        )
    assert store.delete_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "is_current", "phase"),
    [
        ("validated", False, "prepared"),
        ("published", True, "published"),
        ("superseded", False, "disposed"),
        ("acquiring", True, "loading"),
        ("acquiring", False, "published"),
        ("failed", False, "disposed"),
    ],
)
async def test_compaction_rejects_immutable_parent_status_or_phase(
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    is_current: bool,
    phase: str,
) -> None:
    """Refuse to rewrite shards once a candidate is validated, published, current, or disposed."""

    store = _InMemoryCompactionStore(status=status, is_current=is_current, phase=phase)
    store.add_shard([_legacy_row("Location", "loc-1", {"first_line": "1 Main"})])
    store.add_shard([_legacy_row("Location", "loc-2", {"first_line": "2 Main"})])
    _bind_memory_authority(monkeypatch, store)

    with pytest.raises(ProviderDirectoryProofStoreError, match="immutable"):
        await compaction.compact_stored_dataset_proof_shards(
            store,
            "mrf",
            _default_target(),
            options=ProofCompactionOptions(shard_threshold=1),
        )
    assert store.delete_calls == 0


@pytest.mark.asyncio
async def test_build_compacted_stored_dataset_proof_skips_when_unbound_or_custom_builder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep monkeypatched or read-only callers isolated from write-path compaction."""

    compact_spy = AsyncMock(side_effect=AssertionError("compaction should not run"))
    monkeypatch.setattr(compaction, "compact_stored_dataset_proof_shards", compact_spy)
    stub_builder = AsyncMock(return_value="sealed-proof")
    candidate = SimpleNamespace(
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        source_ids=tuple(SOURCE_IDS),
        selected_resources=tuple(SELECTED_RESOURCES),
        resource_hash_contract=LEGACY_RESOURCE_HASH_CONTRACT,
        semantic_projection_as_of=None,
    )
    assert policy_scope._PUBLISHER.get() is None
    result = await compaction.build_compacted_stored_dataset_proof(
        object(),
        "mrf",
        candidate=candidate,
        acquisition_root_run_id=ROOT_RUN_ID,
        proof_resource_scope=None,
        proof_builder=stub_builder,
    )
    assert result == "sealed-proof"
    compact_spy.assert_not_awaited()
    stub_builder.assert_awaited_once()
