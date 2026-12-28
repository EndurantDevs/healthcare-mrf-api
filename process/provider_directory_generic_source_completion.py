# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Finish isolated SOURCE keys/indexes and attach only a validated closed group."""

import asyncio
import hashlib
import logging
import time
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from process import provider_directory_compact_reader as compact_reader
from process import provider_directory_compact_source_migration as compact_migration
from process import provider_directory_generic_source_storage as storage
from process import provider_directory_uhc_scan as uhc_scan
from process.provider_directory_generic_candidate import (
    COPY_FRAME_BYTES,
    COPY_MAX_BYTES,
    COPY_MAX_ROWS,
    RESOURCE_COLUMNS,
    WITNESS_COLUMNS,
    copy_record_bytes,
    reduce_sorted_resources,
    reduce_sorted_witnesses,
)
from process.provider_directory_generic_source_policy import (
    bound_publisher,
    source_copy_session,
    source_owner_transaction,
)
from process.provider_directory_role_merge import (
    NATIVE_ROLES,
    is_role_repeat_source,
    require_observed_merged_roles,
    require_one_content_per_native_role,
)
from process.provider_directory_source_storage_binding import FHIRSourceCandidateHandoff, named_source_document

_LOGGER = logging.getLogger(__name__)
_KEYS = {
    storage.RESOURCE: ("dataset_id", "resource_type", "resource_id"),
    storage.RELATIONS[1]: ("dataset_id", "resource_id"),
    storage.RELATIONS[2]: ("dataset_id", "network_resource_id", "insurance_plan_resource_id"),
    storage.RELATIONS[3]: ("dataset_id", "participating_organization_resource_id", "affiliation_resource_id"),
    storage.WITNESS: ("dataset_id", "resource_type", "resource_id"),
    storage.RELATIONSHIP: (
        "dataset_id",
        "resource_type",
        "resource_id",
        "reference_field",
        "parent_ordinal",
        "reference_ordinal",
    ),
}
_INDEXES = {
    storage.RESOURCE: (
        '(dataset_id,resource_type COLLATE "C",resource_id COLLATE "C")',
        "(resource_type,resource_id)",
        "(dataset_id,resource_id) WHERE resource_type='InsurancePlan'",
        "(payload_hash)",
        "((payload_json::jsonb->>'npi'),dataset_id,resource_type) "
        "WHERE resource_type IN ('Practitioner','PractitionerRole')",
    ),
    storage.RELATIONS[1]: ("(dataset_id,resource_id) INCLUDE (plan_identifier) WHERE plan_active",),
    storage.RELATIONS[2]: ("(dataset_id,insurance_plan_resource_id) INCLUDE (network_resource_id)",),
    storage.RELATIONSHIP: ("(dataset_id,target_type,target_resource_id)",),
}


def _payload(row):
    value = storage._json(row["payload_json"])
    storage._require(type(value) is dict, "payload_invalid")
    return value


_SELECTION_LATEST_MODULES = ("bcbs_ma", "blue_kc", "medica", "bcbs_mi", "centene", "healthpartners")


def _selection_source_api_base(selection, source_id):
    for module_name in _SELECTION_LATEST_MODULES:
        source_module = getattr(selection, module_name, None)
        if source_module is not None and source_id == getattr(source_module, "SOURCE_ID", None):
            return source_module.API_BASE
    subject_token_module = getattr(selection, "subject_token_fhir", None)
    insurer = subject_token_module.insurer_for_source_id(source_id) if subject_token_module is not None else None
    return insurer.api_base if insurer is not None else None


def _stored_latest_observation_api_base(selection, candidate):
    """Return the canonical base when a stored candidate binds one latest-observation source."""
    if selection is None or type(candidate) is not storage._StoredCandidate:
        return None
    metadata_by_field = candidate.identity.get("metadata") if isinstance(candidate.identity, dict) else None
    source_ids = metadata_by_field.get("source_ids") if isinstance(metadata_by_field, dict) else None
    if not isinstance(source_ids, (list, tuple)) or not source_ids or is_role_repeat_source(source_ids):
        return None
    resolved_bases = [_selection_source_api_base(selection, source_id) for source_id in source_ids]
    if any(api_base is None for api_base in resolved_bases):
        return None
    api_base_set = set(resolved_bases)
    return next(iter(api_base_set)) if len(api_base_set) == 1 else None


def _latest_observation_api_bases(directory) -> tuple[str, ...]:
    """Return canonical API bases whose multi-day scans may observe differing versions of one resource."""
    api_bases: list[str] = []
    uhc_api_base = getattr(directory, "UHC_PROVIDER_DIRECTORY_BASE", None)
    if isinstance(uhc_api_base, str) and uhc_api_base:
        api_bases.append(uhc_api_base)
    for module_name in ("selecthealth", "molina"):
        source_module = getattr(directory, module_name, None)
        api_base = getattr(source_module, "API_BASE", None)
        if isinstance(api_base, str) and api_base:
            api_bases.append(api_base)
    selection = getattr(directory, "source_selection", None)
    for module_name in _SELECTION_LATEST_MODULES:
        source_module = getattr(selection, module_name, None)
        api_base = getattr(source_module, "API_BASE", None)
        if isinstance(api_base, str) and api_base:
            api_bases.append(api_base)
    return tuple(api_bases)


def is_ordered_replay_observation(directory, resource_row_by_field) -> bool:
    """Return whether one staged observation came from a replay-ordered FHIR source."""
    if not isinstance(resource_row_by_field, dict):
        return False
    if uhc_scan.has_ambiguous_resource_id_tag(resource_row_by_field):
        return False
    source_id = resource_row_by_field.get("source_id")
    if source_id and is_role_repeat_source((source_id,)):
        return False
    fetch_url = resource_row_by_field.get("fhir_fetch_url")
    if not isinstance(fetch_url, str) or not fetch_url:
        return False
    if any(
        directory._is_url_within_api_base(fetch_url, api_base) for api_base in _latest_observation_api_bases(directory)
    ):
        return True
    selection = getattr(directory, "source_selection", None)
    subject_token_module = getattr(selection, "subject_token_fhir", None)
    return bool(subject_token_module is not None and subject_token_module.is_request_url(directory, fetch_url))


def split_ordered_observation_batches(
    resource_rows: list[dict[str, Any]],
    clean_text,
) -> list[list[dict[str, Any]]]:
    """Split repeated resource IDs into ordered sub-batches preserving arrival order."""
    ordered_batches: list[list[dict[str, Any]]] = []
    current_batch_rows: list[dict[str, Any]] = []
    seen_resource_ids: set[str] = set()
    for resource_row_by_field in resource_rows:
        resource_id = clean_text(resource_row_by_field.get("resource_id"))
        if resource_id and resource_id in seen_resource_ids:
            ordered_batches.append(current_batch_rows)
            current_batch_rows = []
            seen_resource_ids = set()
        current_batch_rows.append(resource_row_by_field)
        if resource_id:
            seen_resource_ids.add(resource_id)
    if current_batch_rows:
        ordered_batches.append(current_batch_rows)
    return ordered_batches


async def persist_ordered_endpoint_dataset_rows(
    directory,
    model: type,
    resource_rows: list[dict[str, Any]],
    dataset_id: str | None,
    *,
    resource_hash_contract: str,
    semantic_projection_as_of: str | None,
) -> list[dict[str, Any]]:
    """Prepare and append one batch, splitting ordered replay conflicts into sequential sub-batches."""
    from process.provider_directory_bulk_prepare import persist_prepared_rows

    async def _persist_batch(batch_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        prepared_rows = directory._endpoint_dataset_resource_rows(
            model, batch_rows, dataset_id=dataset_id, resource_hash_contract=resource_hash_contract
        )
        prepared_rows = directory.merged_role_rows(prepared_rows, batch_rows, resource_hash_contract)
        if prepared_rows:
            directory._assert_practitioner_semantic_projection_as_of(
                model, batch_rows, resource_hash_contract, semantic_projection_as_of
            )
        return await persist_prepared_rows(
            directory,
            prepared_rows,
            dataset_id=dataset_id,
            resource_hash_contract=resource_hash_contract,
            semantic_projection_as_of=semantic_projection_as_of,
        )

    try:
        return await _persist_batch(resource_rows)
    except ValueError as error:
        if str(error) != "provider_directory_resource_payload_conflict":
            raise
        if not resource_rows or not all(
            is_ordered_replay_observation(directory, resource_row_by_field) for resource_row_by_field in resource_rows
        ):
            raise
        ordered_batches = split_ordered_observation_batches(resource_rows, directory._clean_text)
        if len(ordered_batches) <= 1:
            raise
        persisted_rows: list[dict[str, Any]] = []
        for ordered_batch in ordered_batches:
            persisted_rows.extend(await _persist_batch(ordered_batch))
        return persisted_rows


def _uses_latest_observation_merge(directory, candidate):
    """Keep the latest observation for signed postal completion or cursor replays."""
    if is_role_repeat_source(getattr(candidate, "source_ids", None)):
        return False
    selection = getattr(directory, "source_selection", None)
    context = getattr(candidate, "checkpoint_context", None)
    raw_api_base = (
        context.canonical_api_base if context is not None else _stored_latest_observation_api_base(selection, candidate)
    )
    if raw_api_base is None:
        return False
    canonical_base = directory._canonical_base(raw_api_base)
    for module_name in ("selecthealth", "molina"):
        source_module = getattr(directory, module_name, None)
        if source_module is not None and canonical_base == source_module.API_BASE:
            return True
    for module_name in _SELECTION_LATEST_MODULES:
        source_module = getattr(selection, module_name, None)
        if source_module is not None and canonical_base == source_module.API_BASE:
            return True
    subject_token_module = getattr(selection, "subject_token_fhir", None)
    if subject_token_module is not None and subject_token_module.is_api_base(canonical_base):
        return True
    return bool(
        getattr(candidate, "import_completion", None) is not None
        and canonical_base == directory.UHC_PROVIDER_DIRECTORY_BASE
    )


def _resource_callbacks(directory, candidate):
    contract = candidate.resource_hash_contract
    is_semantic = directory.is_semantic_resource_hash_contract(contract)
    uses_latest_observation = not is_semantic or _uses_latest_observation_merge(directory, candidate)

    def prepare(resource_by_field):
        """Validate the existing canonical projection/hash/date before reduction."""
        resource_by_field = {name: resource_by_field.get(name) for name in RESOURCE_COLUMNS}
        resource_by_field["payload_json"] = _payload(resource_by_field)
        # Checked against the whole input before this reduction; not part of the retained role.
        resource_by_field["payload_json"].pop(NATIVE_ROLES, None)
        expected = directory.resource_payload_sha256_for_contract(
            resource_by_field["payload_json"], contract, resource_type=resource_by_field["resource_type"]
        )
        storage._require(resource_by_field["payload_hash"] == expected, "payload_hash_changed")
        if is_semantic:
            if resource_by_field["acquired_resource_sha256"] is not None:
                raise RuntimeError("provider_directory_semantic_resource_subset_invalid")
            if resource_by_field["resource_type"] == "Practitioner":
                directory._assert_practitioner_semantic_projection_as_of(
                    directory.ProviderDirectoryPractitioner,
                    [resource_by_field["payload_json"]],
                    contract,
                    candidate.semantic_projection_as_of,
                )
        return resource_by_field

    def merge(previous, incoming):
        """Apply the existing pure family union or ordered last-observation rule."""
        if uses_latest_observation:
            return incoming
        previous_payload = previous["payload_json"]
        if previous["payload_hash"] != incoming["payload_hash"]:
            previous_payload = uhc_scan.align_replayed_resource_id_tag(
                directory, incoming["resource_type"], previous_payload, incoming["payload_json"]
            )
        merged = directory._merged_semantic_dataset_payload(
            incoming["resource_type"],
            previous_payload,
            incoming["payload_json"],
            contract,
        )
        return {
            **incoming,
            "payload_json": merged,
            "payload_hash": directory.resource_payload_sha256_for_contract(
                merged, contract, resource_type=incoming["resource_type"]
            ),
        }

    return prepare, merge


def _witness(row):
    witness_by_field = {name: row[name] for name in WITNESS_COLUMNS}
    witness_by_field["raw_payload_json"] = storage._json(witness_by_field["raw_payload_json"])
    raw = witness_by_field["raw_payload_json"]
    storage._require(
        type(raw) is dict
        and raw.get("id") == witness_by_field["resource_id"]
        and raw.get("resourceType") == witness_by_field["resource_type"],
        "raw_identity_changed",
    )
    digest = hashlib.sha256(storage._encoded(raw).encode()).hexdigest()
    storage._require(witness_by_field["raw_payload_sha256"] == digest, "raw_hash_changed")
    return witness_by_field


def _active_where(key):
    """Select observations after the locked reset cutoffs; one predicate for every reader."""
    content_filter = "AND resource_type NOT LIKE 'LU:%:pass:%' " if key == "resource_input" else ""
    return "WHERE batch_ordinal>greatest($1::bigint,coalesce(($2::jsonb->>resource_type)::bigint,0)) " + content_filter


def _active_arguments(binding_by_field):
    resets = binding_by_field["resets"]
    return resets.get("*", 0), storage._encoded(resets)


async def _active_rows(connection, policy, binding_by_field, key, columns, *, ordered=True):
    """Order complete keys for reduction. Independent validation only needs the active rows."""
    table = storage_relation(policy.schema, binding_by_field["tables"][key]["name"])
    query = f"SELECT {','.join(storage_identifier(name) for name in columns)} FROM {table} " + _active_where(key)
    if ordered:
        query += 'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",batch_ordinal,row_ordinal'
    async for row in connection.cursor(query, *_active_arguments(binding_by_field), prefetch=4096):
        yield dict(row)


# Only identical payloads may take the last-observation shortcut: the contract hash covers the
# semantic subset alone, and the ordered semantic union decides between differing provenance.
_DIVERGENCE_FIELDS = {
    "resource_input": "payload_hash,payload_json::jsonb,coalesce(acquired_resource_sha256,'')",
    "witness_input": "source_id,release_id,raw_payload_sha256,normalized_payload_hash",
}
_SET_REDUCTION_WORK_MEM = "256MB"
_RECHECK_ROWS = 10_000


async def _observed_divergence(connection, policy, binding_by_field, key):
    """Report whether any complete key observed differing payload facts."""
    table = storage_relation(policy.schema, binding_by_field["tables"][key]["name"])
    return await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {table} {_active_where(key)}"
        f"GROUP BY resource_type,resource_id HAVING count(DISTINCT ({_DIVERGENCE_FIELDS[key]}))>1)",
        *_active_arguments(binding_by_field),
    )


# A server can list two versions of one resource; the one it updated last wins over listing order.
_NEWEST_VERSION_ORDER = (
    "CASE WHEN pg_input_is_valid(payload_json->'fhir_meta'->>'lastUpdated','timestamptz') "
    "THEN (payload_json->'fhir_meta'->>'lastUpdated')::timestamptz END DESC NULLS LAST,"
)


async def _reduce_input_sql(connection, policy, binding_by_field, key, target, columns, *, is_newest_first=False):
    """Keep the last observation of every complete key with one set-based statement.

    Identical duplicates make the pure semantic union a no-op, so this equals the
    ordered Python reduction whenever no key observed differing payload facts.
    """
    table = storage_relation(policy.schema, binding_by_field["tables"][key]["name"])
    fields = ",".join(storage_identifier(name) for name in columns)
    newest_order = _NEWEST_VERSION_ORDER if is_newest_first else ""
    status = await connection.execute(
        f"INSERT INTO {storage_relation(policy.schema, target)} ({fields}) "
        f'SELECT DISTINCT ON (resource_type COLLATE "C",resource_id COLLATE "C") {fields} FROM {table} '
        + _active_where(key)
        + f'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",{newest_order}batch_ordinal DESC,row_ordinal DESC',
        *_active_arguments(binding_by_field),
    )
    storage._require(status.startswith("INSERT 0 "), "copy_incomplete")
    return int(status.rsplit(" ", 1)[1])


async def _every_row(connection, policy, name, columns, validate):
    """Re-run a per-row validator on every row; raw witness hashes have no later complete check."""
    relation = storage_relation(policy.schema, name)
    fields = ",".join(storage_identifier(column) for column in columns)
    async for row in connection.cursor(f"SELECT {fields} FROM {relation}", prefetch=1024):
        validate(dict(row))


async def _recheck_reduced_rows(connection, policy, name, columns, validate, count):
    """Re-run the existing per-row validators on every row of a small heap or a bounded sample."""
    if count <= _RECHECK_ROWS:
        await _every_row(connection, policy, name, columns, validate)
        return
    relation = storage_relation(policy.schema, name)
    fields = ",".join(storage_identifier(column) for column in columns)
    # SYSTEM sampling is page-clustered and the heap is key-ordered: shuffle the sample before LIMIT.
    percent = min(100.0, max(0.01, 300.0 * _RECHECK_ROWS / count))
    query = (
        f"SELECT {fields} FROM (SELECT {fields} FROM {relation} TABLESAMPLE SYSTEM ({percent:.4f})) sampled "
        f"ORDER BY random() LIMIT {_RECHECK_ROWS}"
    )
    async for row in connection.cursor(query, prefetch=1024):
        validate(dict(row))


async def _reduce_payloads_sql(connection, policy, previous, candidate, directory, tables_by_root, release_id):
    """Set-based reduction of both input heaps with the same raw-identity guards."""
    prepare, _ = _resource_callbacks(directory, candidate)
    # Restored below: SET LOCAL would otherwise outlive the reductions for the whole validation transaction.
    previous_work_mem = await connection.fetchval("SHOW work_mem")
    await connection.execute(f"SET LOCAL work_mem='{_SET_REDUCTION_WORK_MEM}'")
    resource_name = tables_by_root[storage.RESOURCE]["name"]
    resource_count = await _reduce_input_sql(
        connection,
        policy,
        previous,
        "resource_input",
        resource_name,
        RESOURCE_COLUMNS,
        is_newest_first=_uses_latest_observation_merge(directory, candidate),
    )
    await _recheck_reduced_rows(connection, policy, resource_name, RESOURCE_COLUMNS, prepare, resource_count)
    witness_name = tables_by_root[storage.WITNESS]["name"]
    witness_count = await _reduce_input_sql(
        connection, policy, previous, "witness_input", witness_name, WITNESS_COLUMNS
    )
    if witness_count:
        storage._require(release_id is not None, "unexpected_witness")
        witness = storage_relation(policy.schema, witness_name)
        invalid = await connection.fetchval(
            f"SELECT EXISTS(SELECT FROM {witness} WHERE source_id<>'cms-npd' OR release_id<>$1 "
            "OR raw_payload_json->>'id' IS DISTINCT FROM resource_id "
            "OR raw_payload_json->>'resourceType' IS DISTINCT FROM resource_type)",
            release_id,
        )
        storage._require(invalid is False, "raw_identity_changed")
        await _every_row(connection, policy, witness_name, WITNESS_COLUMNS, _witness)
    await connection.execute(f"SET LOCAL work_mem='{previous_work_mem}'")


# One key's observations are reduced together, so each is validated once and so is the merged result.
# The chunk bounds memory for a key observed any number of times.
_KEY_CHUNK_ROWS = 256


async def _reduced_rows(rows, *, dataset_id, prepare, merge):
    def reduced(key_rows):
        """Validate and merge rows of one key with the same identity/hash and pure semantic contracts."""
        return next(reduce_sorted_resources(key_rows, dataset_id, prepare_row=prepare, merge_rows=merge))

    def complete(key_rows):
        """Reduce the last rows of one key and validate a merged result like an observation."""
        return reduced([reduced(key_rows)]) if len(key_rows) > 1 else reduced(key_rows)

    previous_key, pending_rows, pending_bytes = None, [], COPY_FRAME_BYTES
    async for row in rows:
        key = (row["resource_type"], row["resource_id"])
        storage._require(previous_key is None or key >= previous_key, "resource_order_changed")
        if pending_rows and key != previous_key:
            yield complete(pending_rows)
            pending_rows, pending_bytes = [], COPY_FRAME_BYTES
        elif pending_rows:
            if pending_bytes == COPY_FRAME_BYTES:
                pending_bytes += _reduction_row_bytes(pending_rows[0])
            row_bytes = _reduction_row_bytes(row)
            if len(pending_rows) == _KEY_CHUNK_ROWS or pending_bytes + row_bytes > COPY_MAX_BYTES:
                pending_rows = [reduced(pending_rows)]
                pending_bytes = COPY_FRAME_BYTES + _reduction_row_bytes(pending_rows[0])
            pending_bytes += row_bytes
        pending_rows.append(row)
        previous_key = key
    if pending_rows:
        yield complete(pending_rows)


def _reduction_row_bytes(row):
    return copy_record_bytes(
        tuple(
            storage._encoded(storage._json(row[name])) if name == "payload_json" else row.get(name)
            for name in RESOURCE_COLUMNS
        )
    )


async def _reduced_witnesses(rows, dataset_id, release_id):
    previous_key, accumulated = None, None
    async for raw in rows:
        row = _witness(raw)
        key = (row["resource_type"], row["resource_id"])
        if key == previous_key:
            accumulated = next(reduce_sorted_witnesses((accumulated, row), dataset_id, release_id))
        else:
            storage._require(previous_key is None or key > previous_key, "witness_order_changed")
            if accumulated is not None:
                yield accumulated
            accumulated = next(reduce_sorted_witnesses((row,), dataset_id, release_id))
            previous_key = key
    if accumulated is not None:
        yield accumulated


async def _copy_rows(connection, policy, name, columns, rows):
    # A complete key may span any number of input cursor pages. The output COPY
    # buffer stays bounded by both encoded bytes and row count independently.
    buffer, count, buffered_bytes = [], 0, COPY_FRAME_BYTES
    async for row in rows:
        copy_values = tuple(
            storage._encoded(row[field]) if field.endswith("_json") else row.get(field) for field in columns
        )
        size = copy_record_bytes(copy_values)
        if buffer and (len(buffer) == COPY_MAX_ROWS or buffered_bytes + size > COPY_MAX_BYTES):
            count += await storage._copy(connection, policy, name, columns, buffer)
            buffer, buffered_bytes = [], COPY_FRAME_BYTES
        buffer.append(copy_values)
        buffered_bytes += size
    if buffer:
        count += await storage._copy(connection, policy, name, columns, buffer)
    return count


async def _indexes(connection, policy, root, name):
    relation = storage_relation(policy.schema, name)
    columns = ",".join(storage_identifier(column) for column in _KEYS[root])
    await connection.execute(f"ALTER TABLE {relation} ADD PRIMARY KEY ({columns})")
    for index, definition in enumerate(_INDEXES.get(root, ())):
        await connection.execute(
            f"CREATE INDEX {storage_identifier(name + '_i' + str(index))} ON {relation} {definition}"
        )
    await connection.execute(f"ANALYZE {relation}")


async def _order_indexes(connection, policy, binding_by_field):
    """Index both inputs for the ordered cursor reduction only when it runs."""
    for key in ("resource_input", "witness_input"):
        name = binding_by_field["tables"][key]["name"]
        await connection.execute(
            f"CREATE INDEX IF NOT EXISTS {storage_identifier(name + '_order')} ON {storage_relation(policy.schema, name)} "
            '(resource_type COLLATE "C",resource_id COLLATE "C",batch_ordinal,row_ordinal)'
        )


async def _reduce_payloads_python(connection, policy, previous, candidate, directory, tables_by_root, release_id):
    """Ordered cursor reduction with the pure semantic union for differing observations."""
    prepare, merge = _resource_callbacks(directory, candidate)
    await _order_indexes(connection, policy, previous)
    resources = _reduced_rows(
        _active_rows(connection, policy, previous, "resource_input", RESOURCE_COLUMNS),
        dataset_id=candidate.dataset_id,
        prepare=prepare,
        merge=merge,
    )
    await _copy_rows(connection, policy, tables_by_root[storage.RESOURCE]["name"], RESOURCE_COLUMNS, resources)
    witnesses = _active_rows(connection, policy, previous, "witness_input", WITNESS_COLUMNS)
    if release_id is not None:
        await _copy_rows(
            connection,
            policy,
            tables_by_root[storage.WITNESS]["name"],
            WITNESS_COLUMNS,
            _reduced_witnesses(witnesses, candidate.dataset_id, release_id),
        )
    else:
        async for _ in witnesses:
            raise storage.GenericCandidateError("provider_directory_generic_source_unexpected_witness")


_PROOF_SHARD_FETCH_ROWS = 5_000
_PROOF_SHARD_REBUILD_ROWS = 5_000


async def _build_rebuilt_proof_shard(candidate, chunk_rows, *, directory, prepare_row, raw_text_rows):
    """Build one single-family shard from raw text rows (native) or prepared mappings."""
    from process import provider_directory_proof_store as proof_store
    from process.provider_directory_proof_native import ProofTextBuildOptions
    from process.uhc_flex_practitioner_async_safety import drain_operation

    if not raw_text_rows:
        return proof_store.build_dataset_proof_shard(
            chunk_rows,
            dataset_id=candidate.dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=candidate.acquisition_root_run_id,
            source_ids=candidate.source_ids,
            resource_hash_contract=candidate.resource_hash_contract,
        )
    is_semantic = directory.is_semantic_resource_hash_contract(candidate.resource_hash_contract)
    if is_semantic and any(resource_row.get("acquired_resource_sha256") is not None for resource_row in chunk_rows):
        raise RuntimeError("provider_directory_semantic_resource_subset_invalid")
    expected_as_of = (
        directory._validated_semantic_projection_as_of(candidate.semantic_projection_as_of) if is_semantic else None
    )
    return await drain_operation(
        asyncio.to_thread(
            proof_store.build_dataset_proof_shard_from_texts,
            chunk_rows,
            dataset_id=candidate.dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=candidate.acquisition_root_run_id,
            source_ids=candidate.source_ids,
            resource_hash_contract=candidate.resource_hash_contract,
            fallback_prepare_row=prepare_row,
            text_options=ProofTextBuildOptions(
                semantic_projection_as_of=expected_as_of,
                strip_native_roles=True,
                verify_non_semantic_hash=True,
            ),
        ),
        preserve_cancellation=True,
    )


async def _persist_rebuilt_proof_shard(
    connection, proof_table, candidate, descriptor_by_field, compressed, proof_scope_set
):
    """Insert and replay-verify one already-built single-family proof shard."""
    from process import provider_directory_proof_store as proof_store

    if proof_scope_set is not None:
        storage._require(
            set(descriptor_by_field["resource_counts"]).issubset(proof_scope_set),
            "proof_rebuild_scope_changed",
        )
    await proof_store._insert_dataset_proof_shard(
        connection, proof_table, proof_store._proof_shard_insert_params(descriptor_by_field, compressed)
    )
    await proof_store._assert_persisted_shard_replay(
        connection, proof_table, candidate.dataset_id, descriptor_by_field, compressed
    )


async def _store_rebuilt_proof_shard(
    connection,
    proof_table,
    candidate,
    chunk_rows,
    proof_scope_set,
    *,
    directory=None,
    prepare_row=None,
    raw_text_rows=False,
):
    """Persist and replay-verify one single-family shard built from final rows."""
    descriptor_by_field, compressed = await _build_rebuilt_proof_shard(
        candidate, chunk_rows, directory=directory, prepare_row=prepare_row, raw_text_rows=raw_text_rows
    )
    await _persist_rebuilt_proof_shard(
        connection, proof_table, candidate, descriptor_by_field, compressed, proof_scope_set
    )


def _proof_shard_columns():
    """Select stored payload text: pooled connections decode json columns, which bypasses the native builder."""
    return ",".join(
        f"{storage_identifier(name)}::text AS {storage_identifier(name)}"
        if name == "payload_json"
        else storage_identifier(name)
        for name in RESOURCE_COLUMNS
    )


def _proof_shard_page_sql(output_relation, columns, *, has_lower, has_upper, include_null_cursor=False):
    clauses = ["dataset_id=$1", 'resource_type COLLATE "C"=$2::text COLLATE "C"']
    param_index = 3
    if has_lower:
        clauses.append(f'resource_id COLLATE "C">${param_index}::text COLLATE "C"')
        param_index += 1
    elif include_null_cursor:
        clauses.append(f"${param_index}::text IS NULL")
        param_index += 1
    if has_upper:
        clauses.append(f'resource_id COLLATE "C"<=${param_index}::text COLLATE "C"')
        param_index += 1
    return (
        f"SELECT {columns} FROM {output_relation} WHERE "
        + " AND ".join(clauses)
        + f' ORDER BY resource_id COLLATE "C" LIMIT ${param_index}'
    )


@dataclass(frozen=True)
class _ShardRebuildConfig:
    """Shared context for pipelined or parallel proof-shard rebuilding."""

    proof_table: str
    output_relation: str
    columns: str
    candidate: Any
    directory: Any
    resource_scope: list[str]
    proof_scope_set: set[str] | None
    prepare_row: Any
    compact_reader: Any = None
    max_in_flight: int | None = None


@dataclass
class _PendingShardBuild:
    """Track at most one in-flight shard build task on a single-connection pipeline."""

    task: asyncio.Task | None = None

    async def flush(self, connection, config: _ShardRebuildConfig):
        """Await the pending shard build task and persist its replay-checked shard."""
        if self.task is None:
            return
        in_flight, self.task = self.task, None
        descriptor_by_field, compressed = await in_flight
        await _persist_rebuilt_proof_shard(
            connection,
            config.proof_table,
            config.candidate,
            descriptor_by_field,
            compressed,
            config.proof_scope_set,
        )

    async def cancel(self):
        """Cancel and drain any pending shard build task on error or cancellation."""
        if self.task is None:
            return
        in_flight, self.task = self.task, None
        in_flight.cancel()
        await asyncio.gather(in_flight, return_exceptions=True)


async def _enqueue_pipelined_shard(connection, pending: _PendingShardBuild, shard_rows, config: _ShardRebuildConfig):
    await pending.flush(connection, config)
    pending.task = asyncio.create_task(
        _build_rebuilt_proof_shard(
            config.candidate,
            shard_rows,
            directory=config.directory,
            prepare_row=config.prepare_row,
            raw_text_rows=True,
        )
    )


async def _rebuild_family_shards_pipelined(
    connection, pending: _PendingShardBuild, resource_type, first_sql, next_sql, config: _ShardRebuildConfig
):
    after_resource_id = None
    chunk_rows = []
    while True:
        if config.compact_reader is not None:
            page_rows, after_resource_id, raw_count = await config.compact_reader.fetch_range_page(
                connection,
                resource_type,
                after_resource_id,
                None,
                _PROOF_SHARD_FETCH_ROWS,
                payload_key="payload_json",
            )
            if raw_count == 0:
                break
            chunk_rows.extend(page_rows)
        else:
            page_sql = first_sql if after_resource_id is None else next_sql
            page_records = await connection.fetch(
                page_sql, config.candidate.dataset_id, resource_type, after_resource_id, _PROOF_SHARD_FETCH_ROWS
            )
            raw_count = len(page_records)
            if raw_count == 0:
                break
            chunk_rows.extend(dict(resource_record) for resource_record in page_records)
            after_resource_id = page_records[-1]["resource_id"]
        while len(chunk_rows) >= _PROOF_SHARD_REBUILD_ROWS:
            shard_rows = chunk_rows[:_PROOF_SHARD_REBUILD_ROWS]
            chunk_rows = chunk_rows[_PROOF_SHARD_REBUILD_ROWS:]
            await _enqueue_pipelined_shard(connection, pending, shard_rows, config)
        await asyncio.sleep(0)
        if raw_count < _PROOF_SHARD_FETCH_ROWS:
            break
    if chunk_rows:
        await _enqueue_pipelined_shard(connection, pending, chunk_rows, config)
        await asyncio.sleep(0)


async def _rebuild_latest_proof_shards_pipelined(connection, config: _ShardRebuildConfig):
    """Overlap Rust/zlib shard construction with single-connection keyset page fetches."""
    first_sql = _proof_shard_page_sql(
        config.output_relation, config.columns, has_lower=False, has_upper=False, include_null_cursor=True
    )
    next_sql = _proof_shard_page_sql(config.output_relation, config.columns, has_lower=True, has_upper=False)
    pending = _PendingShardBuild()
    try:
        for resource_type in config.resource_scope:
            await _rebuild_family_shards_pipelined(connection, pending, resource_type, first_sql, next_sql, config)
        await pending.flush(connection, config)
    except BaseException:
        await pending.cancel()
        raise


async def _rebuild_latest_proof_shards_parallel(connection, database, ranges, config: _ShardRebuildConfig):
    """Build exact-boundary shards concurrently across sibling read connections."""
    from process.provider_directory_compact_reader import fetch_proof_shard_range_rows
    from process.provider_directory_stage2_parallel import ordered_parallel_source_map

    async def _build_range_shard(driver, _proxy, shard_range):
        chunk_rows = await fetch_proof_shard_range_rows(
            driver,
            config,
            shard_range,
            fetch_rows=_PROOF_SHARD_FETCH_ROWS,
            page_sql_builder=_proof_shard_page_sql,
        )
        if not chunk_rows:
            return None
        return await _build_rebuilt_proof_shard(
            config.candidate,
            chunk_rows,
            directory=config.directory,
            prepare_row=config.prepare_row,
            raw_text_rows=True,
        )

    async with ordered_parallel_source_map(
        database,
        connection,
        None,
        ranges,
        _build_range_shard,
        include_primary=False,
        max_in_flight=config.max_in_flight,
    ) as built_shards:
        async for _slot_index, built_shard in built_shards:
            if built_shard is None:
                continue
            descriptor_by_field, compressed = built_shard
            await _persist_rebuilt_proof_shard(
                connection,
                config.proof_table,
                config.candidate,
                descriptor_by_field,
                compressed,
                config.proof_scope_set,
            )


async def _rebuild_latest_proof_shards(
    connection,
    policy,
    output_relation,
    candidate,
    directory,
    *,
    database=None,
    index_relation=None,
    allow_parallel=False,
):
    """Replace multi-day raw shards with conflict-free shards over the final rows."""
    from process import provider_directory_proof_store as proof_store
    from process.provider_directory_compact_reader import active_shard_rebuild_reader, discover_family_ranges
    from process.provider_directory_stage2_parallel import available_sibling_readers

    storage._require(bool(candidate.acquisition_root_run_id), "proof_rebuild_root_required")
    proof_table = storage_relation(policy.schema, proof_store.PROVIDER_DIRECTORY_PROOF_SHARD_TABLE)
    await connection.execute(f"DELETE FROM {proof_table} WHERE dataset_id=$1", candidate.dataset_id)
    prepare_row, _ = _resource_callbacks(directory, candidate)
    resource_scope = sorted(set(candidate.proof_resource_scope or candidate.selected_resources))
    proof_scope_set = set(candidate.proof_resource_scope) if candidate.proof_resource_scope is not None else None
    columns = _proof_shard_columns()
    sibling_readers = (
        available_sibling_readers(database, include_primary=False) if allow_parallel and database is not None else 0
    )
    active_reader = active_shard_rebuild_reader()
    compact_reader = (
        active_reader
        if active_reader is not None and active_reader.is_matching_target(candidate.dataset_id, None)
        else None
    )
    config = _ShardRebuildConfig(
        proof_table,
        output_relation,
        columns,
        candidate,
        directory,
        resource_scope,
        proof_scope_set,
        prepare_row,
        compact_reader=compact_reader,
        max_in_flight=sibling_readers or None,
    )
    if sibling_readers >= 1:
        ranges = await discover_family_ranges(
            connection,
            index_relation or output_relation,
            candidate.dataset_id,
            resource_scope,
            _PROOF_SHARD_REBUILD_ROWS,
        )
        if len(ranges) > 1:
            await _rebuild_latest_proof_shards_parallel(connection, database, ranges, config)
            return
    await _rebuild_latest_proof_shards_pipelined(connection, config)


async def rebuild_latest_proof_shards_for_binding(
    publisher,
    binding_by_field,
    candidate,
    directory,
    *,
    database=None,
    allow_parallel=False,
    compact_reader=...,
):
    """Rebuild postal proof shards over a prepared candidate relation."""
    from process.provider_directory_compact_reader import (
        UNSET_COMPACT_READER,
        compact_shard_rebuild_scope,
        load_shard_rebuild_reader,
    )
    from process.provider_directory_stage2_progress import elapsed_seconds, emit_stage2_progress

    if not _uses_latest_observation_merge(directory, candidate):
        return
    started = time.monotonic()
    await emit_stage2_progress(
        "proof_rebuild",
        is_forced=True,
        logger=_LOGGER,
        log_message=f"Stage 2 proof_rebuild starting dataset_id={candidate.dataset_id} parallel={allow_parallel}",
    )
    policy = publisher.policy
    output_relation = storage_relation(policy.schema, binding_by_field["tables"][storage.RESOURCE]["name"])
    alias_table = binding_by_field["tables"].get("resource_output_aliases")
    index_relation = (
        storage_relation(policy.schema, alias_table["name"]) if alias_table is not None else output_relation
    )
    resolved_reader = (
        await load_shard_rebuild_reader(publisher.connection, policy.schema, binding_by_field, candidate.dataset_id)
        if compact_reader in (..., UNSET_COMPACT_READER)
        else compact_reader
    )
    with compact_shard_rebuild_scope(resolved_reader):
        await _rebuild_latest_proof_shards(
            publisher.connection,
            policy,
            output_relation,
            candidate,
            directory,
            database=database,
            index_relation=index_relation,
            allow_parallel=allow_parallel,
        )
    _LOGGER.info(
        "Stage 2 proof_rebuild finished dataset_id=%s elapsed=%.2fs",
        candidate.dataset_id,
        elapsed_seconds(started),
    )


async def _complete_payloads(
    connection, policy, previous, candidate, directory, tables_by_root, *, rebuild_proof_shards=True
):
    """Reduce every complete payload key before finishing its native indexes.

    Keys that never observed differing payload facts reduce with one set-based
    statement per heap; witness conflicts stay a hard error, and resources with
    differing observations fall back to the ordered semantic union.
    """
    release_id = (candidate.source_release or {}).get("vector_sha256")
    await storage.refresh_statistics(
        connection, policy.schema, [previous["tables"][key]["name"] for key in ("resource_input", "witness_input")]
    )
    if await _observed_divergence(connection, policy, previous, "witness_input"):
        raise storage.GenericCandidateError("provider_directory_generic_candidate_witness_replay_conflict")
    is_merged_role_source = is_role_repeat_source(previous["identity"]["metadata"].get("source_ids"))
    uses_latest_postal = _uses_latest_observation_merge(directory, candidate)
    if is_merged_role_source:
        await require_one_content_per_native_role(
            connection,
            storage_relation(policy.schema, previous["tables"]["resource_input"]["name"]),
            _active_where("resource_input"),
            _active_arguments(previous),
        )
    # Only the ordered reduction drops the source-role commitments, so a listed source always takes it.
    if is_merged_role_source or (
        not uses_latest_postal and await _observed_divergence(connection, policy, previous, "resource_input")
    ):
        await _reduce_payloads_python(connection, policy, previous, candidate, directory, tables_by_root, release_id)
    else:
        await _reduce_payloads_sql(connection, policy, previous, candidate, directory, tables_by_root, release_id)
    if is_merged_role_source:
        await require_observed_merged_roles(
            connection, storage_relation(policy.schema, tables_by_root[storage.RESOURCE]["name"])
        )
    for root in (storage.RESOURCE, storage.WITNESS):
        await _indexes(connection, policy, root, tables_by_root[root]["name"])
    if uses_latest_postal and rebuild_proof_shards:
        await _rebuild_latest_proof_shards(
            connection,
            policy,
            storage_relation(policy.schema, tables_by_root[storage.RESOURCE]["name"]),
            candidate,
            directory,
        )


async def complete_generic_source_candidate(database, directory, candidate, *, rebuild_proof_shards=True):
    """Close intake, reduce all observations, finish resource/witness indexes.

    Derived heaps remain private and empty for the existing set-based serving
    builders. No attached history/index is rebuilt. A failed/canceled savepoint
    leaves the exact prior loading binding and all committed input COPY batches.
    """
    identity = storage.candidate_identity(directory, candidate)
    async with source_owner_transaction(database) as publisher:
        connection, policy = publisher.connection, publisher.policy
        storage._require_candidate_storage(publisher, directory, identity)
        previous = await storage._locked(connection, policy, identity, phases=("loading", "prepared"))
        storage._require(previous is not None, "preparation_required")
        await storage._verify_tables(connection, policy, previous)
        if previous["contract"] == storage.NAMED_COMPACT_CONTRACT:
            from process.provider_directory_compact_source_completion import complete

            return await complete(
                publisher,
                previous,
                candidate,
                directory,
                database=database,
                rebuild_proof_shards=rebuild_proof_shards,
            )
        if previous["phase"] == "prepared":
            if rebuild_proof_shards and _uses_latest_observation_merge(directory, candidate):
                await _rebuild_latest_proof_shards(
                    connection,
                    policy,
                    storage_relation(policy.schema, previous["tables"][storage.RESOURCE]["name"]),
                    candidate,
                    directory,
                )
            return previous
        return await _complete_plain_candidate(
            publisher, previous, identity, candidate, directory, rebuild_proof_shards=rebuild_proof_shards
        )


async def _complete_plain_candidate(publisher, previous, identity, candidate, directory, *, rebuild_proof_shards):
    connection, policy = publisher.connection, publisher.policy
    tables_by_root = dict(previous["tables"])
    is_named_storage = previous["contract"] == storage.NAMED_ISOLATED_CONTRACT
    prefix = tables_by_root["resource_input"]["name"][:-3]
    for root in storage.RELATIONS:
        name = prefix + "_" + storage._SUFFIXES[root]
        await connection.execute(
            f"CREATE TABLE {storage_relation(policy.schema, name)} (LIKE {storage_relation(policy.schema, root)} "
            "INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING CONSTRAINTS INCLUDING STORAGE)"
            + storage.PRIVATE_HEAP_OPTIONS
        )
        await storage._close_grants(connection, policy, name)
        tables_by_root[root] = {"schema": policy.schema, "name": name}
    await _complete_payloads(
        connection,
        policy,
        previous,
        candidate,
        directory,
        tables_by_root,
        rebuild_proof_shards=rebuild_proof_shards,
    )
    from process.provider_directory_generic_source_auxiliary import prepare_identity_candidate

    auxiliary = (
        None
        if previous["contract"] == storage.CMS_ISOLATED_CONTRACT
        else await prepare_identity_candidate(publisher, identity, prefix)
    )
    if not is_named_storage:
        captured = await storage._capture(connection, policy, [table["name"] for table in tables_by_root.values()])
        tables_by_root = {key: captured[table["name"]] for key, table in tables_by_root.items()}
    binding_by_field = {
        **previous,
        "phase": "prepared",
        "auxiliary": auxiliary,
        "tables": tables_by_root,
    }
    await storage._store(connection, policy, identity, previous, binding_by_field)
    return binding_by_field


async def _validate_acquired_digest_markers(connection, policy, binding_by_field):
    """Preserve the subset acquisition marker contract with one closed-snapshot check."""
    resource = compact_reader.compact_identity_relation(policy.schema, binding_by_field)
    header_name = binding_by_field["tables"].get(storage.HEADER, {}).get("name", storage.HEADER)
    header = storage_relation(policy.schema, header_name)
    mismatch = await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {resource} r LEFT JOIN {header} h ON h.dataset_id=$1 "
        "WHERE r.dataset_id<>$1 OR h.dataset_id IS NULL OR (((h.completion_proof_required_version=3) IS TRUE) "
        "IS DISTINCT FROM (r.acquired_resource_sha256 IS NOT NULL)))",
        binding_by_field["identity"]["dataset_id"],
    )
    storage._require(mismatch is False, "acquired_digest_marker_changed")


async def _witness_relationships(connection, policy, binding_by_field):
    """Check complete candidate witness identity after its finished indexes."""
    await _validate_acquired_digest_markers(connection, policy, binding_by_field)
    resource = compact_reader.compact_identity_relation(policy.schema, binding_by_field)
    witness = storage_relation(policy.schema, binding_by_field["tables"][storage.WITNESS]["name"])
    missing = await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {witness} w WHERE NOT EXISTS(SELECT FROM {resource} r "
        "WHERE (r.dataset_id,r.resource_type,r.resource_id,r.payload_hash)="
        "(w.dataset_id,w.resource_type,w.resource_id,w.normalized_payload_hash)))"
    )
    storage._require(missing is False, "witness_relationship_changed")
    release_id = binding_by_field["identity"]["metadata"].get("source_release", {}).get("vector_sha256")
    if release_id is not None:
        missing = await connection.fetchval(
            f"SELECT EXISTS(SELECT FROM {resource} r WHERE NOT EXISTS(SELECT FROM {witness} w "
            "WHERE (r.dataset_id,r.resource_type,r.resource_id,r.payload_hash)="
            "(w.dataset_id,w.resource_type,w.resource_id,w.normalized_payload_hash) "
            "AND w.source_id='cms-npd' AND w.release_id=$1))",
            release_id,
        )
        storage._require(missing is False, "resource_witness_missing")
    return release_id


async def _relationships(connection, policy, binding_by_field):
    """Check full dataset, release, source and payload relationships as aggregates."""
    relation = lambda root: storage_relation(policy.schema, binding_by_field["tables"][root]["name"])
    dataset_id = binding_by_field["identity"]["dataset_id"]
    resource = compact_reader.compact_identity_relation(policy.schema, binding_by_field)
    witness = relation(storage.WITNESS)
    release_id = await _witness_relationships(connection, policy, binding_by_field)
    missing = await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {relation(storage.RELATIONSHIP)} edge "
        f"LEFT JOIN {resource} r ON (r.dataset_id,r.resource_type,r.resource_id,r.payload_hash)="
        "(edge.dataset_id,edge.resource_type,edge.resource_id,edge.source_payload_hash) "
        f"LEFT JOIN {witness} w ON (w.dataset_id,w.resource_type,w.resource_id,w.raw_payload_sha256)="
        "(edge.dataset_id,edge.resource_type,edge.resource_id,edge.raw_payload_sha256) "
        "WHERE edge.dataset_id<>$1 OR edge.source_id<>'cms-npd' OR edge.release_id IS DISTINCT FROM $2 "
        "OR r.resource_id IS NULL OR w.resource_id IS NULL OR w.release_id<>edge.release_id "
        "OR w.normalized_payload_hash<>edge.source_payload_hash OR (edge.resolution_status<>'unresolved' "
        f"AND NOT EXISTS(SELECT FROM {resource} target WHERE "
        "(target.dataset_id,target.resource_type,target.resource_id)="
        "(edge.dataset_id,edge.target_type,edge.target_resource_id))))",
        dataset_id,
        release_id,
    )
    storage._require(missing is False, "reference_relationship_changed")
    for root, references in (
        (storage.RELATIONS[1], (("resource_id", "InsurancePlan"),)),
        (storage.RELATIONS[2], (("insurance_plan_resource_id", "InsurancePlan"),)),
        (storage.RELATIONS[3], (("affiliation_resource_id", "OrganizationAffiliation"),)),
    ):
        for column, resource_type in references:
            missing = await connection.fetchval(
                f"SELECT EXISTS(SELECT FROM {relation(root)} edge WHERE edge.dataset_id<>$1 OR NOT EXISTS("
                f"SELECT FROM {resource} r WHERE r.dataset_id=edge.dataset_id AND r.resource_type=$2 "
                f"AND r.resource_id=edge.{storage_identifier(column)}))",
                dataset_id,
                resource_type,
            )
            storage._require(missing is False, "derived_relationship_changed")


async def _prepare_final_tables(connection, policy, binding_by_field):
    """Finish bounds and reader grants on private heaps before any publication."""
    if binding_by_field.get("contract") == storage.NAMED_COMPACT_CONTRACT:
        return await storage.compact_storage.prepare_final_tables(connection, policy, binding_by_field)
    dataset_id = binding_by_field["identity"]["dataset_id"]
    literal = "'" + dataset_id.replace("'", "''") + "'"
    for root in storage.RELATIONS:
        name = binding_by_field["tables"][root]["name"]
        relation = storage_relation(policy.schema, name)
        await connection.execute(f"ALTER TABLE {relation} ADD CHECK (dataset_id={literal})")
        await connection.execute(f"ALTER TABLE {relation} RESET (autovacuum_enabled)")
        if binding_by_field.get("contract") != storage.NAMED_ISOLATED_CONTRACT:
            await storage._close_grants(
                connection, policy, name, readable=binding_by_field.get("contract") not in storage.ISOLATED_CONTRACTS
            )


async def _attach_final_tables(connection, policy, binding_by_field):
    """Attach the verified group without committing or moving any reader pointer."""
    storage._require(binding_by_field.get("contract") not in storage.ISOLATED_CONTRACTS, "isolated_attach_forbidden")
    await _prepare_final_tables(connection, policy, binding_by_field)
    dataset_id = binding_by_field["identity"]["dataset_id"]
    literal = "'" + dataset_id.replace("'", "''") + "'"
    roots = sorted(storage_relation(policy.schema, root) for root in storage.RELATIONS)
    await connection.execute(
        "LOCK TABLE " + ",".join("ONLY " + root for root in roots) + " IN SHARE UPDATE EXCLUSIVE MODE NOWAIT"
    )
    for root in sorted(storage.RELATIONS):
        name = binding_by_field["tables"][root]["name"]
        relation = storage_relation(policy.schema, name)
        await connection.execute(
            f"ALTER TABLE {storage_relation(policy.schema, root)} ATTACH PARTITION {relation} FOR VALUES IN ({literal})"
        )


async def _finish_derived_indexes(connection, policy, binding_by_field):
    """Finish serving indexes and authenticate the already sealed CMS references."""
    for root in storage.RELATIONS[1:4]:
        await _indexes(connection, policy, root, binding_by_field["tables"][root]["name"])
    if binding_by_field["contract"] == storage.NAMED_ISOLATED_CONTRACT:
        await _indexes(
            connection, policy, storage.RELATIONSHIP, binding_by_field["tables"][storage.RELATIONSHIP]["name"]
        )
        return
    from process.provider_directory_generic_source_auxiliary import relationship_seal

    if binding_by_field["relationship_sha256"] is None:
        storage._require(
            not storage.is_cms_identity(binding_by_field["identity"])
            or binding_by_field["contract"] == storage.CMS_ISOLATED_CONTRACT,
            "relationship_seal_required",
        )
        await _indexes(
            connection, policy, storage.RELATIONSHIP, binding_by_field["tables"][storage.RELATIONSHIP]["name"]
        )
    else:
        storage._require(
            binding_by_field["relationship_sha256"]
            == relationship_seal(binding_by_field["identity"], binding_by_field["tables"][storage.RELATIONSHIP]),
            "relationship_seal_changed",
        )


async def _validated_header(publisher, binding_by_field):
    """Re-read the original protected row after complete content admission."""
    connection, policy = publisher.connection, publisher.policy
    header = await connection.fetchrow(
        f"SELECT status,is_current,dataset_hash,content_proof_admission_version,content_proof_admission_kind,"
        f"content_proof_admission_sha256,candidate_storage_json,resource_count,previous_dataset_id,"
        f"completion_proof_required_version,completion_proof_sha256,completion_proof_json,dataset_id,endpoint_id,acquisition_root_run_id,"
        f"publication_metadata_json "
        f"FROM {storage_relation(policy.schema, storage.HEADER)} "
        "WHERE dataset_id=$1 FOR UPDATE",
        binding_by_field["identity"]["dataset_id"],
    )
    storage._require(
        header is not None
        and header["status"] in {"validated", "verification_baseline", "verification_mismatch"}
        and header["is_current"] is False
        and type(header["dataset_hash"]) is str
        and len(header["dataset_hash"]) == 64
        and storage._binding_json(header["candidate_storage_json"], policy.schema) == binding_by_field,
        "validated_admission_required",
    )
    publication_metadata = storage._json(header.get("publication_metadata_json"))
    if isinstance(publication_metadata, dict) and "import_completion" in publication_metadata:
        from process.provider_directory_import_completion import validate_metadata

        resource_relation = compact_reader.compact_identity_relation(policy.schema, binding_by_field)
        resource_count_rows = await connection.fetch(
            f"SELECT resource_type, count(*) AS retained_count FROM {resource_relation} "
            "WHERE dataset_id=$1 GROUP BY resource_type",
            header["dataset_id"],
        )
        validate_metadata(
            header,
            retained_counts={
                count_row["resource_type"]: count_row["retained_count"] for count_row in resource_count_rows
            },
        )
    return header


def _validate_handoff_acquisition(header, identity):
    """Require the selected endpoint, acquisition root and every declared metadata field."""
    metadata = storage._json(header["publication_metadata_json"])
    storage._require(
        header["endpoint_id"] == identity["endpoint_id"]
        and header["acquisition_root_run_id"] == identity["acquisition_root_run_id"]
        and type(metadata) is dict
        and all(metadata.get(key) == expected_value for key, expected_value in identity["metadata"].items()),
        "acquisition_changed",
    )


async def prepare_generic_source_handoff(publisher, binding_by_field):
    """Prepare exact detached inputs; a separate publisher must close all writers."""
    storage._require(publisher is not None, "original_storage_publisher_required")
    storage._require(
        bound_publisher() is publisher and publisher.storage_binding is not None, "original_storage_publisher_required"
    )
    source_copy_session()
    storage._validate_binding(binding_by_field, binding_by_field["identity"], phases=("prepared", "ready_for_freeze"))
    storage._require(binding_by_field["contract"] in storage.ISOLATED_CONTRACTS, "isolated_storage_required")
    header = await _validated_header(publisher, binding_by_field)
    storage._require(
        header["status"] == "validated",
        "isolated_kind_unsupported",
    )
    storage.validate_handoff_completion(header)
    identity = binding_by_field["identity"]
    _validate_handoff_acquisition(header, identity)
    admission_by_field = storage.handoff_header(header)
    storage.validate_handoff_header(admission_by_field)
    connection, policy = publisher.connection, publisher.policy
    await storage._verify_tables(connection, policy, binding_by_field)
    if binding_by_field["phase"] == "ready_for_freeze":
        storage._require(binding_by_field["admission"] == admission_by_field, "admission_changed")
        await _verify_handoff_controls(connection, policy, binding_by_field)
        return FHIRSourceCandidateHandoff(storage._encoded(binding_by_field))
    from process.provider_directory_stage2_progress import emit_stage2_progress

    await emit_stage2_progress(
        "handoff:prepare",
        is_forced=True,
        logger=_LOGGER,
        log_message=f"Stage 2 handoff starting dataset_id={identity['dataset_id']}",
    )
    await _finish_derived_indexes(connection, policy, binding_by_field)
    await _relationships(connection, policy, binding_by_field)
    if binding_by_field["contract"] == storage.CMS_ISOLATED_CONTRACT:
        from process.provider_directory_cms_source_handoff import validate_cms_handoff_rows

        await validate_cms_handoff_rows(connection, policy, binding_by_field)
    await _prepare_final_tables(connection, policy, binding_by_field)
    binding_by_field = await compact_migration.release_conversion_inputs(connection, policy, binding_by_field)
    names_by_root = await _prepare_handoff_controls(connection, policy, binding_by_field)
    names_by_root.update(await _handoff_payload_names(connection, policy, binding_by_field))
    tables_by_root = {root: {"schema": policy.schema, "name": name} for root, name in names_by_root.items()}
    handoff_by_field = {
        **binding_by_field,
        "phase": "ready_for_freeze",
        "admission": admission_by_field,
        "tables": tables_by_root,
    }
    await storage._store(
        connection, policy, identity, binding_by_field, handoff_by_field, header_name=names_by_root[storage.HEADER]
    )
    await storage._store(connection, policy, binding_by_field["identity"], binding_by_field, handoff_by_field)
    await _verify_handoff_controls(connection, policy, handoff_by_field)
    return FHIRSourceCandidateHandoff(storage._encoded(handoff_by_field))


async def _handoff_payload_names(connection, policy, binding):
    """Resolve frozen payload names and retain compact observations."""
    if binding["contract"] == storage.NAMED_COMPACT_CONTRACT:
        return {root: table["name"] for root, table in binding["tables"].items()}
    for key in ("resource_input", "witness_input"):
        await connection.execute(f"DROP TABLE {storage_relation(policy.schema, binding['tables'][key]['name'])}")
    return {root: binding["tables"][root]["name"] for root in storage.RELATIONS}


async def _prepare_handoff_controls(connection, policy, binding_by_field):
    """Copy the complete selected header/proofs without freezing their shared roots."""
    dataset_id = binding_by_field["identity"]["dataset_id"]
    prefix = binding_by_field["tables"][storage.RESOURCE]["name"].removesuffix("_r")
    names_by_root = {}
    literal = "'" + dataset_id.replace("'", "''") + "'"
    for root in storage.HANDOFF_CONTROL_ROOTS:
        name = prefix + "_" + storage._SUFFIXES[root]
        source_relation, target_relation = storage_relation(policy.schema, root), storage_relation(policy.schema, name)
        await connection.execute(
            f"CREATE TABLE {target_relation} (LIKE {source_relation} INCLUDING DEFAULTS INCLUDING GENERATED "
            "INCLUDING CONSTRAINTS INCLUDING STORAGE INCLUDING INDEXES)"
        )
        await storage._close_grants(connection, policy, name)
        await connection.execute(f"ALTER TABLE {target_relation} ADD CHECK (dataset_id={literal})")
        columns = await connection.fetch(
            "SELECT attname FROM pg_attribute WHERE attrelid=$1::regclass "
            "AND attnum>0 AND NOT attisdropped AND attgenerated='' ORDER BY attnum",
            source_relation,
        )
        storage._require(bool(columns), "control_snapshot_layout_changed")
        fields = ",".join(storage_identifier(column["attname"]) for column in columns)
        copied = await connection.execute(
            f"INSERT INTO {target_relation} ({fields}) SELECT {fields} FROM {source_relation} WHERE dataset_id=$1",
            dataset_id,
        )
        storage._require(root != storage.HEADER or copied == "INSERT 0 1", "header_snapshot_changed")
        names_by_root[root] = name
    return names_by_root


async def _verify_handoff_controls(connection, policy, binding_by_field):
    """Full row-set equality prevents a short admission seal from hiding evidence drift."""
    dataset_id = binding_by_field["identity"]["dataset_id"]
    for root in storage.HANDOFF_CONTROL_ROOTS:
        source = storage_relation(policy.schema, root)
        snapshot = storage_relation(policy.schema, binding_by_field["tables"][root]["name"])
        # The header's native json has no equality operator; preserve its serialized form.
        comparison = 'row_to_json(control_row)::text COLLATE "C"' if root == storage.HEADER else "control_row.*"
        changed = await connection.fetchval(
            f"SELECT EXISTS((SELECT {comparison} FROM {source} AS control_row WHERE dataset_id=$1 "
            f"EXCEPT SELECT {comparison} FROM {snapshot} AS control_row) "
            f"UNION ALL (SELECT {comparison} FROM {snapshot} AS control_row "
            f"EXCEPT SELECT {comparison} FROM {source} AS control_row WHERE dataset_id=$1))",
            dataset_id,
        )
        storage._require(changed is False, "control_snapshot_changed")


async def _is_disposed_published_candidate(publisher, dataset_id):
    """Accept a disposed candidate on replay only when its named edition is published."""
    from process.provider_directory_source_candidate_admission import _CANDIDATE_FIELDS, _has_published_candidate

    columns = ",".join(_CANDIDATE_FIELDS)
    header = await publisher.connection.fetchrow(
        f"SELECT {columns} FROM {storage_relation(publisher.policy.schema, storage.HEADER)} "
        "WHERE dataset_id=$1 AND status='validated' AND NOT is_current FOR SHARE",
        dataset_id,
    )
    return header is not None and await _has_published_candidate(dict(header))


async def record_candidate_handoff(directory, candidate, handoffs):
    """Recover the exact committed candidate on initial completion and resume."""
    from process import provider_directory_generic_source_policy as source

    if handoffs is None or candidate is None or getattr(source._FACTORY.get(), "storage_binding", None) is None:
        return
    identity = storage.candidate_identity(directory, candidate)
    async with source.source_transaction(directory.db, isolation="repeatable read"):
        async with source_owner_transaction(directory.db) as publisher:
            binding_by_field = await storage._locked(
                publisher.connection, publisher.policy, identity, phases=("ready_for_freeze", "disposed")
            )
            storage._require(binding_by_field is not None, "handoff_missing")
            if binding_by_field["phase"] == "disposed":
                storage._require(
                    await _is_disposed_published_candidate(publisher, candidate.dataset_id), "handoff_missing"
                )
                return
            handoff = await prepare_generic_source_handoff(publisher, binding_by_field)
    # The logical document has no producer field; the receipt keeps the acquisition producer beside it.
    receipt_by_field = {
        "document": handoff.document,
        "sha256": handoff.document_sha256,
        "producer": list(source.source_producer_identity()),
    }
    storage._require(handoffs.get(candidate.dataset_id, receipt_by_field) == receipt_by_field, "handoff_changed")
    handoffs[candidate.dataset_id] = receipt_by_field


class _FrozenSourceRows:
    """Use the existing named-SQL adapter on the publisher's original transaction."""

    def __init__(self, connection):
        from process.network_cms_registry_address_capture import NativeReceiptSession

        self.connection = connection
        self.session = NativeReceiptSession(connection)

    async def all(self, query, **parameters):
        """Read a bounded proof page without substituting the physical transaction."""
        from sqlalchemy import text

        storage._require(self.connection.is_in_transaction(), "transaction_required")
        return await self.session.execute(text(query), parameters)

    async def first(self, query, **parameters):
        """Read the first row from the existing query, returning None at EOF."""
        rows = await self.all(query, **parameters)
        return rows[0] if rows else None

    async def scalar(self, query, **parameters):
        """Read a scalar through the bound session and caller parameters."""
        from sqlalchemy import text

        return await self.session.scalar(text(query), parameters)


async def _frozen_source_inventory(connection, policy, document):
    """Validate dataset isolation in each named snapshot relation."""
    for root, table in document["tables"].items():
        if compact_reader.is_compact_resource_view(document, root):
            continue
        relation = storage_relation(table["schema"], table["name"])
        invalid = await connection.fetchval(
            f"SELECT EXISTS(SELECT FROM {relation} WHERE dataset_id IS DISTINCT FROM $1)",
            document["identity"]["dataset_id"],
        )
        storage._require(invalid is False, "dataset_changed")


async def _frozen_handoff_header(connection, policy, document):
    table = storage_relation(policy.schema, document["tables"][storage.HEADER]["name"])
    header_rows = await _FrozenSourceRows(connection).all(f"SELECT * FROM {table}")
    storage._require(len(header_rows) == 1, "header_snapshot_changed")
    header, identity = dict(header_rows[0]), document["identity"]
    metadata = storage._json(header["publication_metadata_json"])
    storage._require(
        header["dataset_id"] == identity["dataset_id"]
        and header["endpoint_id"] == identity["endpoint_id"]
        and header["acquisition_root_run_id"] == identity["acquisition_root_run_id"]
        and header["status"] == "validated"
        and header["is_current"] is False
        and named_source_document(storage._json(header["candidate_storage_json"])) == document
        and storage.handoff_header(header) == document["admission"]
        and type(metadata) is dict
        and all(metadata.get(key) == expected_fact for key, expected_fact in identity["metadata"].items()),
        "header_snapshot_changed",
    )
    storage.validate_handoff_completion(header)
    return header


async def _frozen_content_proof(connection, directory, policy, document, header):
    """Verify frozen proof descriptors against ordered dataset identities before publication."""
    from process import provider_directory_proof_fast as proof_fast
    from process import provider_directory_proof_store as proof_store

    identity, reader = document["identity"], _FrozenSourceRows(connection)
    metadata = storage._json(header["publication_metadata_json"])
    contract = directory._dataset_resource_hash_contract(header)
    projection_date = directory._dataset_semantic_projection_as_of(header, contract)
    resources = tuple(identity["metadata"]["selected_resources"])
    scope = directory._dataset_proof_resource_scope(header, resources, contract)
    resource = compact_reader.compact_identity_relation(policy.schema, document)
    invalid_identity = await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {resource} WHERE resource_type<>ALL($1::text[]) "
        "OR resource_id IS DISTINCT FROM btrim(resource_id) OR resource_id='')",
        list(scope or resources),
    )
    storage._require(invalid_identity is False, "resource_identity_changed")
    proof_options = proof_store.ProviderDirectoryStoredProofOptions(
        scope, contract, projection_date, document["tables"][proof_store.PROVIDER_DIRECTORY_PROOF_SHARD_TABLE]["name"]
    )
    lineage_by_field = {**identity, "source_ids": identity["metadata"]["source_ids"], "selected_resources": resources}
    stored = await proof_fast.verify_frozen_proof_descriptors(
        proof_store,
        reader,
        policy.schema,
        lineage_by_field,
        metadata.get(proof_store.PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY),
        proof_options,
    )
    storage._require(stored is not None, "proof_changed")
    direct, coordinates = await compact_reader.run_frozen_direct_content_proof(
        reader,
        directory,
        policy,
        document,
        scope_resources=scope or resources,
        contract=contract,
        verify_payload_hashes=not compact_reader.has_verified_frozen_body_hashes(document),
    )
    for field in ("dataset_hash", "resource_count", "resource_hashes", "resource_counts"):
        storage._require(getattr(direct, field) == getattr(stored, field), "content_proof_changed")
    from process.provider_directory_import_completion import validate_metadata

    validate_metadata(header, retained_counts=direct.resource_counts)
    storage._require(
        (direct.dataset_hash, direct.resource_count) == (header["dataset_hash"], header["resource_count"]),
        "content_proof_changed",
    )
    await _frozen_subset_proof(reader, directory, document, header, direct, coordinates)
    return stored


async def _frozen_subset_proof(reader, directory, document, header, proof, coordinates):
    completion = storage._json(header["completion_proof_json"])
    if completion is None:
        return
    candidate = SimpleNamespace(
        dataset_id=document["identity"]["dataset_id"],
        selected_resources=tuple(document["identity"]["metadata"]["selected_resources"]),
    )
    acquired = await directory._subset_acquired_resource_hashes(
        reader,
        candidate,
        proof.resource_counts,
        resource_relation=coordinates,
    )
    dataset = completion["dataset"]
    storage._require(
        dataset["resource_hashes"] == proof.resource_hashes
        and dataset["resource_counts"] == proof.resource_counts
        and dataset["acquired_resource_hashes"] == acquired,
        "completion_dataset_changed",
    )


async def _frozen_projection_exact(connection, directory, policy, document):
    relation = lambda root: storage_relation(policy.schema, document["tables"][root]["name"])
    header, resource = relation(storage.HEADER), relation(storage.RESOURCE)
    parameters_by_name = dict(dataset_id=document["identity"]["dataset_id"])
    reader = _FrozenSourceRows(connection)
    projection = (
        directory._dataset_insurance_plan_projection_source_ctes(
            header,
            resource,
            relation(storage.RELATIONS[1]),
            "",
        )
        + directory._dataset_insurance_plan_projection_proof_select()
    )
    proof_rows = await reader.all(projection, **parameters_by_name)
    storage._require(
        len(proof_rows) == 1
        and proof_rows[0]["target_dataset_count"] == 1
        and proof_rows[0]["insurance_plan_resource_count"] == proof_rows[0]["plan_projection_count"]
        and proof_rows[0]["missing_or_mismatched_plan_projection_count"] == 0
        and proof_rows[0]["unexpected_plan_projection_count"] == 0,
        "plan_projection_changed",
    )
    pattern = r"(?i)(?:^|/)Organization/([A-Za-z0-9.-]{1,64})(?:/_history/[A-Za-z0-9.-]{1,64})?/?(?:[?#].*)?$"
    with compact_reader.compact_serving_scope(policy.schema, document):
        for root, source_cte, edge_cte, fields in (
            (
                storage.RELATIONS[2],
                directory._network_plan_source_ctes,
                directory._network_plan_edge_ctes,
                "network_resource_id,insurance_plan_resource_id",
            ),
            (
                storage.RELATIONS[3],
                directory._affiliation_org_source_ctes,
                directory._affiliation_org_edge_ctes,
                "participating_organization_resource_id,affiliation_resource_id",
            ),
        ):
            expected, actual = f"SELECT {fields} FROM expected_edges", f"SELECT {fields} FROM {relation(root)}"
            query = (
                source_cte(header, resource, "")
                + edge_cte(pattern)
                + (f" SELECT EXISTS(({expected} EXCEPT {actual}) UNION ALL ({actual} EXCEPT {expected})) AS changed")
            )
            proof_rows = await reader.all(query, **parameters_by_name)
            storage._require(len(proof_rows) == 1 and proof_rows[0]["changed"] is False, "derived_projection_changed")


async def validate_frozen_source_handoff(connection, directory, handoff, *, protected_owner_role):
    """Scan a closed candidate using existing proof rules; no pointer or privilege writes.

    The protected preparation caller authenticates its issued manifest and fixed
    layout before calling. This data check never grants publication authority.
    """
    storage._require(type(handoff) is FHIRSourceCandidateHandoff, "handoff_required")
    storage._require(
        handoff.document.get("contract") in {storage.ISOLATED_CONTRACT, *storage.NAMED_CONTRACTS},
        "ordinary_handoff_required",
    )
    return await _validate_frozen_source_handoff(
        connection, directory, handoff, protected_owner_role=protected_owner_role
    )


async def _validate_frozen_source_handoff(connection, directory, handoff, *, protected_owner_role):
    from process.provider_directory_stage2_parallel import disable_idle_in_transaction_timeout

    storage._require(connection.is_in_transaction(), "transaction_required")
    document = handoff.document
    storage.validate_handoff_document(document, document.get("storage"))
    policy = SimpleNamespace(schema=document["storage"]["storage_schema"])
    relations = sorted(storage_relation(table["schema"], table["name"]) for table in document["tables"].values())
    await disable_idle_in_transaction_timeout(connection)
    await connection.execute("LOCK TABLE " + ",".join(relations) + " IN ACCESS SHARE MODE NOWAIT")
    await _frozen_source_inventory(connection, policy, document)
    header = await _frozen_handoff_header(connection, policy, document)
    if document["contract"] == storage.NAMED_COMPACT_CONTRACT:
        from process import provider_directory_compact_source_completion as compact_completion

        await compact_completion.validate_frozen_output(connection, policy, document)
    stored = await _frozen_content_proof(connection, directory, policy, document, header)
    await _relationships(connection, policy, document)
    await _every_row(connection, policy, document["tables"][storage.WITNESS]["name"], WITNESS_COLUMNS, _witness)
    await _frozen_projection_exact(connection, directory, policy, document)
    return dict(
        dataset_hash=stored.dataset_hash,
        resource_count=stored.resource_count,
        resource_hashes=stored.resource_hashes,
        resource_counts=stored.resource_counts,
        proof_sha256=stored.metadata["proof_sha256"],
    )


async def attach_generic_source_candidate(publisher, binding_by_field):
    """Finish the existing validated owner scope using its issued storage contract.

    The isolated contract stops at a handoff while the Source owner retains write
    authority. Protected custody and read admission are required before activation.
    """
    if getattr(publisher, "storage_binding", None) is not None:
        return await prepare_generic_source_handoff(publisher, binding_by_field)
    connection, policy = publisher.connection, publisher.policy
    storage._require(binding_by_field["phase"] == "prepared", "completion_required")
    await _validated_header(publisher, binding_by_field)
    # Native identities remain fixed even though trusted serving builders filled
    # the derived heaps in this transaction. Authenticate before their indexes.
    await storage._verify_tables(connection, policy, binding_by_field)
    await _finish_derived_indexes(connection, policy, binding_by_field)
    await _relationships(connection, policy, binding_by_field)
    from process.provider_directory_generic_source_auxiliary import publish_identity_candidate

    published_auxiliary = await publish_identity_candidate(publisher, binding_by_field)
    await _attach_final_tables(connection, policy, binding_by_field)
    for key in ("resource_input", "witness_input"):
        await connection.execute(
            f"DROP TABLE {storage_relation(policy.schema, binding_by_field['tables'][key]['name'])}"
        )
    names = [binding_by_field["tables"][root]["name"] for root in storage.RELATIONS]
    captured = await storage._capture(connection, policy, names, private=False)
    published_by_field = {
        **binding_by_field,
        "phase": "published",
        "auxiliary": published_auxiliary,
        "tables": {root: captured[binding_by_field["tables"][root]["name"]] for root in storage.RELATIONS},
    }
    await storage._store(connection, policy, binding_by_field["identity"], binding_by_field, published_by_field)
