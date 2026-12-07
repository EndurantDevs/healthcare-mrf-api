# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Fold ordered content proof pages while keeping their payload checks bounded."""

from __future__ import annotations

import asyncio
import hashlib
import re
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from db.plan_release_storage import storage_relation
from process.provider_directory_proof_native import (
    MAX_NATIVE_PAGE_BYTES,
    native_content_page_verifier,
)
from process.provider_directory_resource_hash import is_semantic_resource_hash_contract
from process.provider_directory_stage2_parallel import (
    available_sibling_readers,
    has_frozen_reader_pool,
    ordered_parallel_source_map,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

ROLE_KIND = "PractitionerRole"
_NATIVE_VERIFY_BATCH_SIZE = 5000
_FALLBACK_VERIFY_BATCH_SIZE = 1000
_PARALLEL_PROOF_RANGE_ROWS = 50_000
_IDENTITY_OFFLOAD_MIN_ROWS = 512
_SIMPLE_IDENTITY_RE = re.compile(r"^[A-Za-z0-9._:/+-]+$")
_PARALLEL_PROOF_SCOPE: ContextVar[tuple[object, tuple[str, str], tuple[str, str] | None] | None] = ContextVar(
    "provider_directory_parallel_content_proof_scope",
    default=None,
)
_COMPACT_CONTENT_READER: ContextVar[Any | None] = ContextVar(
    "provider_directory_compact_content_reader",
    default=None,
)


@dataclass(frozen=True)
class _ProofRunConfig:
    """Shared parameters for pipelined or parallel content-proof execution."""

    directory: Any
    dataset_id: str
    batch_size: int
    encoder: Any
    verifier: Any
    verify_payload_hashes: bool
    resource_hash_contract: str | None
    resource_relation: tuple[str, str] | None
    compact_reader: Any = None


@dataclass(frozen=True)
class ParallelContentProofOptions:
    """Optional multi-connection key-range settings for committed candidate proof reads."""

    database: Any
    index_relation: tuple[str, str]
    range_rows: int = _PARALLEL_PROOF_RANGE_ROWS
    compact_reader: Any = None


@dataclass(frozen=True)
class _ParallelRangeSpec:
    """One disjoint keyset slice inside one resource family."""

    resource_type: str
    lower_id: str | None
    upper_id: str | None


@contextmanager
def compact_content_proof_scope(compact_reader):
    """Enable compact in-memory reference-token expansion for content-proof reads."""
    token = _COMPACT_CONTENT_READER.set(compact_reader)
    try:
        yield
    finally:
        _COMPACT_CONTENT_READER.reset(token)


@contextmanager
def parallel_content_proof_scope(database, index_relation, resource_relation=None, *, compact_reader=None):
    """Enable multi-connection parallel key-range reads for a committed candidate relation."""
    scope_token = _PARALLEL_PROOF_SCOPE.set((database, index_relation, resource_relation))
    reader_token = _COMPACT_CONTENT_READER.set(compact_reader) if compact_reader is not None else None
    try:
        yield
    finally:
        if reader_token is not None:
            _COMPACT_CONTENT_READER.reset(reader_token)
        _PARALLEL_PROOF_SCOPE.reset(scope_token)


def _native_merged_role_encoder():
    try:
        from ptg2_address_canon import verify_provider_directory_merged_role_page_v1
    except ImportError:
        return None
    return verify_provider_directory_merged_role_page_v1


def _native_content_page_verifier():
    return native_content_page_verifier()


def _split_bounded_slices(native_rows, byte_sizes):
    """Partition rows into contiguous slices staying within MAX_NATIVE_PAGE_BYTES."""
    slices = []
    start = 0
    current_bytes = 0
    for row_index, row_bytes in enumerate(byte_sizes):
        if row_bytes > MAX_NATIVE_PAGE_BYTES:
            return None
        if row_index > start and current_bytes + row_bytes > MAX_NATIVE_PAGE_BYTES:
            slices.append((start, native_rows[start:row_index]))
            start = row_index
            current_bytes = 0
        current_bytes += row_bytes
    if start < len(native_rows):
        slices.append((start, native_rows[start:]))
    return slices


def _prepare_merged_role_slices(resource_rows):
    native_rows = []
    byte_sizes = []
    for resource_row in resource_rows:
        fields_by_name = getattr(resource_row, "_mapping", resource_row)
        stored_json = fields_by_name.get("payload_json_text")
        role_id = fields_by_name.get("resource_id")
        stored_hash = fields_by_name.get("payload_hash")
        if (
            fields_by_name.get("resource_type") != ROLE_KIND
            or fields_by_name.get("acquired_resource_sha256") is not None
            or not all(isinstance(field, str) for field in (stored_json, role_id, stored_hash))
            or len(role_id) != 64
            or len(stored_hash) != 64
        ):
            return None
        byte_sizes.append(4 * (len(stored_json) + len(role_id) + len(stored_hash)))
        native_rows.append((role_id, stored_hash, stored_json))
    return _split_bounded_slices(native_rows, byte_sizes)


def _prepare_content_page_slices(resource_rows):
    native_rows = []
    byte_sizes = []
    for resource_row in resource_rows:
        fields_by_name = getattr(resource_row, "_mapping", resource_row)
        resource_type = fields_by_name.get("resource_type")
        resource_id = fields_by_name.get("resource_id")
        stored_hash = fields_by_name.get("payload_hash")
        stored_json = fields_by_name.get("payload_json_text")
        if not all(isinstance(field, str) for field in (resource_type, resource_id, stored_hash, stored_json)):
            return None
        byte_sizes.append(4 * (len(resource_type) + len(resource_id) + len(stored_hash) + len(stored_json)))
        native_rows.append(
            (
                resource_type,
                resource_id,
                stored_hash,
                stored_json,
                fields_by_name.get("acquired_resource_sha256") is not None,
            )
        )
    return _split_bounded_slices(native_rows, byte_sizes)


def _run_merged_role_slices(encoder, slices):
    identity_chunks = []
    fallback_indices = []
    for offset, slice_rows in slices:
        page_proof = encoder(slice_rows)
        if page_proof is None:
            return None
        encoded_identities, slice_fallbacks = page_proof
        identity_chunks.append(encoded_identities)
        fallback_indices.extend(offset + fallback_index for fallback_index in slice_fallbacks)
    return b"\n".join(identity_chunks), fallback_indices


def _run_content_page_slices(verifier, slices, resource_hash_contract):
    family_runs = []
    fallback_indices = []
    for offset, slice_rows in slices:
        slice_runs, slice_fallbacks = verifier(slice_rows, resource_hash_contract)
        family_runs.extend(slice_runs)
        fallback_indices.extend(offset + fallback_index for fallback_index in slice_fallbacks)
    return family_runs, fallback_indices


async def _run_fallback_assertions(directory, resource_rows, fallback_indices, resource_hash_contract):
    for assertion_count, fallback_index in enumerate(fallback_indices, 1):
        directory._assert_endpoint_dataset_resource_payload_hash(
            resource_rows[fallback_index], resource_hash_contract=resource_hash_contract
        )
        if assertion_count % 256 == 0:
            await asyncio.sleep(0.001)


async def _verified_merged_role_page(directory, resource_rows, encoder, resource_hash_contract):
    """Check one bounded page of stored semantic roles using the existing native role hash."""
    slices = _prepare_merged_role_slices(resource_rows)
    if slices is None:
        return None
    page_proof = await drain_operation(
        asyncio.to_thread(_run_merged_role_slices, encoder, slices), preserve_cancellation=True
    )
    if page_proof is None:
        return None
    encoded_identities, fallback_indices = page_proof
    await _run_fallback_assertions(directory, resource_rows, fallback_indices, resource_hash_contract)
    return encoded_identities


async def _verified_content_page(directory, resource_rows, verifier, resource_hash_contract):
    """Verify one bounded page of stored JSON-text rows across any family or hash contract."""
    slices = _prepare_content_page_slices(resource_rows)
    if slices is None:
        return None
    family_runs, fallback_indices = await drain_operation(
        asyncio.to_thread(_run_content_page_slices, verifier, slices, resource_hash_contract),
        preserve_cancellation=True,
    )
    await _run_fallback_assertions(directory, resource_rows, fallback_indices, resource_hash_contract)
    return family_runs


def _prepare_native_offload(resource_rows, encoder, verifier):
    """Synchronously check whether a page can offload to Rust without touching Python mocks."""
    if encoder is not None:
        role_slices = _prepare_merged_role_slices(resource_rows)
        if role_slices is not None:
            return ("role", role_slices)
    if verifier is not None:
        content_slices = _prepare_content_page_slices(resource_rows)
        if content_slices is not None:
            return ("content", content_slices)
    return None


async def _run_prepared_offload(prepared, row_count, encoder, verifier, resource_hash_contract):
    offload_mode, slices = prepared
    if offload_mode == "role":
        role_proof = await drain_operation(
            asyncio.to_thread(_run_merged_role_slices, encoder, slices),
            preserve_cancellation=True,
        )
        if role_proof is not None:
            encoded_identities, fallback_indices = role_proof
            return [(ROLE_KIND, encoded_identities, row_count)], fallback_indices
        return None
    return await drain_operation(
        asyncio.to_thread(_run_content_page_slices, verifier, slices, resource_hash_contract),
        preserve_cancellation=True,
    )


async def _verify_page_offload(resource_rows, config: _ProofRunConfig):
    """Run Rust verification in a worker thread without touching the DB connection."""
    prepared = _prepare_native_offload(resource_rows, config.encoder, config.verifier)
    if prepared is None:
        return None
    offload_output = await _run_prepared_offload(
        prepared, len(resource_rows), config.encoder, config.verifier, config.resource_hash_contract
    )
    if offload_output is not None or prepared[0] != "role" or config.verifier is None:
        return offload_output
    content_slices = _prepare_content_page_slices(resource_rows)
    if content_slices is None:
        return None
    return await _run_prepared_offload(
        ("content", content_slices),
        len(resource_rows),
        config.encoder,
        config.verifier,
        config.resource_hash_contract,
    )


class _ContentDigests:
    def __init__(self, resource_types):
        self.dataset_hash = hashlib.sha256()
        self.resource_count = 0
        self.hashers_by_type = {resource_type: hashlib.sha256() for resource_type in resource_types}
        self.counts_by_type = dict.fromkeys(resource_types, 0)

    def add_identities(self, resource_type, encoded_identities, count=1):
        """Append one ordered row or a verified page to both digests."""
        family_hasher = self.hashers_by_type.get(resource_type)
        if family_hasher is None:
            family_hasher = self.hashers_by_type[resource_type] = hashlib.sha256()
        family_count = self.counts_by_type.get(resource_type, 0)
        if self.resource_count:
            self.dataset_hash.update(b"\n")
        if family_count:
            family_hasher.update(b"\n")
        self.dataset_hash.update(encoded_identities)
        family_hasher.update(encoded_identities)
        self.resource_count += count
        self.counts_by_type[resource_type] = family_count + count


async def _fold_python_rows(directory, digests, resource_rows, verify_payload_hashes, resource_hash_contract):
    for resource_row in resource_rows:
        if verify_payload_hashes:
            directory._assert_endpoint_dataset_resource_payload_hash(
                resource_row, resource_hash_contract=resource_hash_contract
            )
        identity = directory._endpoint_dataset_hash_identity(resource_row)
        digests.add_identities(identity[0], directory._stable_identity_json(identity).encode("utf-8"))
        if digests.resource_count % 256 == 0:
            await asyncio.sleep(0.001)


def _encode_identity_page_sync(directory, page_rows):
    """Encode identity-only rows into contiguous family runs without per-row event-loop sleeps."""
    family_runs = []
    current_family = None
    current_identities = []
    match_simple = _SIMPLE_IDENTITY_RE.fullmatch
    for resource_row in page_rows:
        row_map = resource_row._mapping if hasattr(resource_row, "_mapping") else resource_row
        try:
            resource_type = row_map["resource_type"]
            resource_id = row_map["resource_id"]
            payload_hash = row_map["payload_hash"]
        except KeyError, TypeError, IndexError:
            resource_type = resource_id = payload_hash = None
        if (
            type(resource_type) is str
            and type(resource_id) is str
            and type(payload_hash) is str
            and match_simple(resource_type) is not None
            and match_simple(resource_id) is not None
            and match_simple(payload_hash) is not None
        ):
            encoded_identity = f'["{resource_type}","{resource_id}","{payload_hash}"]'.encode("ascii")
        else:
            identity = directory._endpoint_dataset_hash_identity(resource_row)
            resource_type = identity[0]
            encoded_identity = directory._stable_identity_json(identity).encode("utf-8")
        if resource_type != current_family:
            if current_identities:
                family_runs.append((current_family, b"\n".join(current_identities), len(current_identities)))
            current_family = resource_type
            current_identities = [encoded_identity]
        else:
            current_identities.append(encoded_identity)
    if current_identities:
        family_runs.append((current_family, b"\n".join(current_identities), len(current_identities)))
    return family_runs


async def _encode_identity_page_runs(directory, page_rows):
    """Run identity-only encoding in a worker thread for large pages and yield cleanly."""
    if len(page_rows) >= _IDENTITY_OFFLOAD_MIN_ROWS:
        return await drain_operation(
            asyncio.to_thread(_encode_identity_page_sync, directory, page_rows),
            preserve_cancellation=True,
        )
    encoded_runs = _encode_identity_page_sync(directory, page_rows)
    await asyncio.sleep(0)
    return encoded_runs


async def _fold_content_page(digests, resource_rows, config: _ProofRunConfig):
    if not config.verify_payload_hashes:
        for resource_type, encoded_identities, count in await _encode_identity_page_runs(
            config.directory, resource_rows
        ):
            digests.add_identities(resource_type, encoded_identities, count)
        return
    if config.encoder is not None:
        encoded_roles = await _verified_merged_role_page(
            config.directory, resource_rows, config.encoder, config.resource_hash_contract
        )
        if encoded_roles is not None:
            digests.add_identities(ROLE_KIND, encoded_roles, len(resource_rows))
            return
    if config.verifier is not None:
        family_runs = await _verified_content_page(
            config.directory, resource_rows, config.verifier, config.resource_hash_contract
        )
        if family_runs is not None:
            for resource_type, encoded_identities, count in family_runs:
                digests.add_identities(resource_type, encoded_identities, count)
            return
    await _fold_python_rows(
        config.directory,
        digests,
        resource_rows,
        config.verify_payload_hashes,
        config.resource_hash_contract,
    )


def _range_page_sql(relation, *, include_payload_json, has_lower, has_upper):
    payload_projection = (
        ", CAST(payload_json AS text) AS payload_json_text, acquired_resource_sha256" if include_payload_json else ""
    )
    clauses = ["dataset_id=$1", 'resource_type COLLATE "C"=$2::text COLLATE "C"']
    param_index = 3
    if has_lower:
        clauses.append(f'resource_id COLLATE "C">${param_index}::text COLLATE "C"')
        param_index += 1
    if has_upper:
        clauses.append(f'resource_id COLLATE "C"<=${param_index}::text COLLATE "C"')
        param_index += 1
    return (
        f"SELECT resource_type,resource_id,payload_hash{payload_projection} FROM {relation} WHERE "
        + " AND ".join(clauses)
        + f' ORDER BY resource_id COLLATE "C" LIMIT ${param_index}'
    )


async def _discover_content_proof_ranges(driver, index_relation_sql, dataset_id, range_rows):
    """Partition active rows into exact COLLATE C ranges using index-only boundary scans."""
    family_rows = await driver.fetch(
        f'SELECT DISTINCT resource_type COLLATE "C" AS resource_type FROM {index_relation_sql} '
        "WHERE dataset_id=$1 AND resource_type NOT LIKE 'LU:%:pass:%' "
        "ORDER BY 1",
        dataset_id,
    )
    boundary_sql = (
        "WITH numbered AS ("
        'SELECT resource_id,row_number() OVER (ORDER BY resource_id COLLATE "C") AS rn '
        f'FROM {index_relation_sql} WHERE dataset_id=$1 AND resource_type COLLATE "C"=$2::text COLLATE "C") '
        "SELECT resource_id FROM numbered WHERE rn % $3 = 0 ORDER BY rn"
    )
    ranges = []
    for family_row in family_rows:
        resource_type = family_row["resource_type"]
        boundaries = await driver.fetch(boundary_sql, dataset_id, resource_type, range_rows)
        lower_id = None
        for boundary in boundaries:
            upper_id = boundary["resource_id"]
            ranges.append(_ParallelRangeSpec(resource_type, lower_id, upper_id))
            lower_id = upper_id
        ranges.append(_ParallelRangeSpec(resource_type, lower_id, None))
    return ranges


async def _encode_python_page_runs(page_rows, config: _ProofRunConfig):
    """Verify and encode one fallback page into compact identity runs so raw payloads are freed."""
    family_runs = []
    current_family = None
    current_identities = []
    for row_index, resource_row in enumerate(page_rows, 1):
        if config.verify_payload_hashes:
            config.directory._assert_endpoint_dataset_resource_payload_hash(
                resource_row, resource_hash_contract=config.resource_hash_contract
            )
        identity = config.directory._endpoint_dataset_hash_identity(resource_row)
        encoded_identity = config.directory._stable_identity_json(identity).encode("utf-8")
        if identity[0] != current_family:
            if current_identities:
                family_runs.append((current_family, b"\n".join(current_identities), len(current_identities)))
            current_family = identity[0]
            current_identities = [encoded_identity]
        else:
            current_identities.append(encoded_identity)
        if row_index % 256 == 0:
            await asyncio.sleep(0.001)
    if current_identities:
        family_runs.append((current_family, b"\n".join(current_identities), len(current_identities)))
    return family_runs


async def _encode_driver_page(page_rows, config: _ProofRunConfig):
    """Verify one driver-fetched page in Rust or Python and return compact identity runs only."""
    if not config.verify_payload_hashes:
        return await _encode_identity_page_runs(config.directory, page_rows)
    if config.encoder is not None or config.verifier is not None:
        offloaded = await _verify_page_offload(page_rows, config)
        if offloaded is not None:
            page_runs, page_fallbacks = offloaded
            await _run_fallback_assertions(config.directory, page_rows, page_fallbacks, config.resource_hash_contract)
            return page_runs
    return await _encode_python_page_runs(page_rows, config)


async def _verify_native_compact_page(raw_entries, config: _ProofRunConfig):
    """Verify raw compact SQL entries directly in Rust and fall back only for unverified indices."""
    page_runs, page_fallbacks = await drain_operation(
        asyncio.to_thread(config.compact_reader.verify_raw_page_native, raw_entries, config.resource_hash_contract),
        preserve_cancellation=True,
    )
    if page_fallbacks:
        fallback_rows = config.compact_reader.assemble_fallback_rows(
            raw_entries, page_fallbacks, payload_key="payload_json_text"
        )
        if len(fallback_rows) != len(page_fallbacks):
            raise RuntimeError("provider_directory_compact_native_fallback_unassembled")
        await _run_fallback_assertions(
            config.directory, fallback_rows, list(range(len(fallback_rows))), config.resource_hash_contract
        )
    return page_runs


async def _verify_compact_range_on_driver(driver, range_spec: _ParallelRangeSpec, config: _ProofRunConfig):
    """Stream one disjoint key range via the compact in-memory token reader."""
    cursor_id = range_spec.lower_id
    range_runs = []
    use_native_compact = config.compact_reader.has_native_verifier()
    while True:
        if use_native_compact:
            raw_entries, next_cursor_id, raw_count = await config.compact_reader.fetch_raw_range_page(
                driver,
                range_spec.resource_type,
                cursor_id,
                range_spec.upper_id,
                config.batch_size,
            )
            if raw_count == 0:
                break
            cursor_id = next_cursor_id
            range_runs.extend(await _verify_native_compact_page(raw_entries, config))
        else:
            page_rows, next_cursor_id, raw_count = await config.compact_reader.fetch_range_page(
                driver,
                range_spec.resource_type,
                cursor_id,
                range_spec.upper_id,
                config.batch_size,
                payload_key="payload_json_text",
            )
            if raw_count == 0:
                break
            cursor_id = next_cursor_id
            if page_rows:
                range_runs.extend(await _encode_driver_page(page_rows, config))
        if raw_count < config.batch_size or (
            range_spec.upper_id is not None and cursor_id is not None and cursor_id >= range_spec.upper_id
        ):
            break
    return range_runs


async def _verify_content_range_on_driver(
    driver, relation_sql, range_spec: _ParallelRangeSpec, config: _ProofRunConfig
):
    """Stream one disjoint key range on one reader connection and return verified identity runs."""
    if config.compact_reader is not None and config.verify_payload_hashes:
        return await _verify_compact_range_on_driver(driver, range_spec, config)
    first_sql = _range_page_sql(
        relation_sql,
        include_payload_json=config.verify_payload_hashes,
        has_lower=range_spec.lower_id is not None,
        has_upper=range_spec.upper_id is not None,
    )
    next_sql = _range_page_sql(
        relation_sql,
        include_payload_json=config.verify_payload_hashes,
        has_lower=True,
        has_upper=range_spec.upper_id is not None,
    )
    cursor_id = range_spec.lower_id
    is_first_page = True
    range_runs = []
    while True:
        query_args = [config.dataset_id, range_spec.resource_type]
        if cursor_id is not None:
            query_args.append(cursor_id)
        if range_spec.upper_id is not None:
            query_args.append(range_spec.upper_id)
        query_args.append(config.batch_size)
        page_records = await driver.fetch(first_sql if is_first_page else next_sql, *query_args)
        is_first_page = False
        if not page_records:
            break
        cursor_id = page_records[-1]["resource_id"]
        page_rows = [dict(page_record) for page_record in page_records]
        range_runs.extend(await _encode_driver_page(page_rows, config))
        if len(page_records) < config.batch_size or (
            range_spec.upper_id is not None and cursor_id >= range_spec.upper_id
        ):
            break
    return range_runs


def _fold_range_runs(digests, range_runs):
    """Fold one ordered range's verified identity runs into the running dataset digests."""
    for family, encoded_identities, count in range_runs:
        digests.add_identities(family, encoded_identities, count)


async def _has_completed_parallel_content_proof(
    digests,
    parallel_database,
    index_relation,
    config: _ProofRunConfig,
    *,
    range_rows: int,
    primary_driver=None,
) -> bool:
    """Verify disjoint key ranges in parallel and fold their results in exact order."""
    from process import provider_directory_generic_source_policy as policy_scope

    publisher = policy_scope.bound_publisher() if primary_driver is None else None
    driver = primary_driver if primary_driver is not None else getattr(publisher, "connection", None)
    if driver is None or config.resource_relation is None:
        return False
    index_sql = storage_relation(*index_relation)
    relation_sql = storage_relation(*config.resource_relation)
    ranges = await _discover_content_proof_ranges(driver, index_sql, config.dataset_id, range_rows)
    if len(ranges) <= 1:
        return False

    async def _run_range(worker_driver, _proxy, range_spec):
        return await _verify_content_range_on_driver(worker_driver, relation_sql, range_spec, config)

    async with ordered_parallel_source_map(
        parallel_database,
        driver,
        None,
        ranges,
        _run_range,
        include_primary=True,
    ) as range_results:
        async for _slot_index, range_runs in range_results:
            _fold_range_runs(digests, range_runs)
    return True


def _resolve_parallel_proof_config(resource_relation, parallel_options: ParallelContentProofOptions | None):
    parallel_database = parallel_options.database if parallel_options is not None else None
    parallel_index_relation = parallel_options.index_relation if parallel_options is not None else None
    range_rows = parallel_options.range_rows if parallel_options is not None else _PARALLEL_PROOF_RANGE_ROWS
    scoped = _PARALLEL_PROOF_SCOPE.get()
    if parallel_database is None and parallel_index_relation is None and scoped is not None:
        parallel_database, parallel_index_relation, scoped_resource_relation = scoped
        if resource_relation is None:
            resource_relation = scoped_resource_relation
    if (
        (parallel_database is None and not has_frozen_reader_pool())
        or parallel_index_relation is None
        or resource_relation is None
    ):
        return None
    if available_sibling_readers(parallel_database, include_primary=True) < 1:
        return None
    return parallel_database, parallel_index_relation, resource_relation, max(1, int(range_rows))


def _resolve_compact_reader(dataset_id, resource_relation, parallel_options: ParallelContentProofOptions | None):
    reader = parallel_options.compact_reader if parallel_options is not None else None
    if reader is None:
        reader = _COMPACT_CONTENT_READER.get()
    if reader is None or not reader.is_matching_target(dataset_id, resource_relation):
        return None
    return reader


def _compact_fetch_driver(connection):
    if hasattr(connection, "fetch"):
        return connection
    underlying = getattr(connection, "connection", None)
    return underlying if hasattr(underlying, "fetch") else None


async def _fetch_content_page_with_cursor(connection, config: _ProofRunConfig, after_type, after_id):
    if config.compact_reader is not None and config.verify_payload_hashes:
        driver = _compact_fetch_driver(connection)
        if driver is not None:
            rows, next_cursor, raw_count = await config.compact_reader.fetch_dataset_page(
                driver,
                after_type,
                after_id,
                config.batch_size,
                payload_key="payload_json_text",
            )
            return rows, next_cursor, raw_count >= config.batch_size
    page_kwargs = {"resource_relation": config.resource_relation} if config.resource_relation is not None else {}
    rows = await config.directory._endpoint_dataset_content_page(
        connection,
        config.dataset_id,
        config.batch_size,
        after_type,
        after_id,
        include_payload_json=config.verify_payload_hashes,
        **page_kwargs,
    )
    if not rows:
        return [], None, False
    last_type, last_id, _ = config.directory._endpoint_dataset_hash_identity(rows[-1])
    return rows, (last_type, last_id), len(rows) >= config.batch_size


async def _fold_offloaded_or_python(digests, resource_rows, offloaded, config: _ProofRunConfig):
    if offloaded is None:
        await _fold_python_rows(
            config.directory,
            digests,
            resource_rows,
            config.verify_payload_hashes,
            config.resource_hash_contract,
        )
        return
    family_runs, fallback_indices = offloaded
    await _run_fallback_assertions(config.directory, resource_rows, fallback_indices, config.resource_hash_contract)
    for family, encoded_identities, count in family_runs:
        digests.add_identities(family, encoded_identities, count)


async def _run_pipelined_native_compact_proof(driver, digests, config: _ProofRunConfig):
    """Overlap native Rust compact-page verification with the next single-connection DB fetch."""
    raw_entries, next_cursor, raw_count = await config.compact_reader.fetch_raw_dataset_page(
        driver, None, None, config.batch_size
    )
    has_more = raw_count >= config.batch_size
    while next_cursor is not None:
        after_type, after_id = next_cursor
        if has_more:
            verify_task = asyncio.create_task(_verify_native_compact_page(raw_entries, config))
            try:
                next_entries, next_cursor, next_count = await config.compact_reader.fetch_raw_dataset_page(
                    driver, after_type, after_id, config.batch_size
                )
                page_runs = await verify_task
            except BaseException:
                if not verify_task.done():
                    verify_task.cancel()
                await asyncio.gather(verify_task, return_exceptions=True)
                raise
            _fold_range_runs(digests, page_runs)
            raw_entries = next_entries
            has_more = next_count >= config.batch_size
            continue
        _fold_range_runs(digests, await _verify_native_compact_page(raw_entries, config))
        break


async def _run_pipelined_content_proof(connection, digests, config: _ProofRunConfig):
    """Overlap native Rust page verification with the next single-connection DB fetch."""
    if (
        config.verify_payload_hashes
        and config.compact_reader is not None
        and config.compact_reader.has_native_verifier()
    ):
        driver = _compact_fetch_driver(connection)
        if driver is not None:
            await _run_pipelined_native_compact_proof(driver, digests, config)
            return
    resource_rows, next_cursor, has_more = await _fetch_content_page_with_cursor(connection, config, None, None)
    while next_cursor is not None:
        after_type, after_id = next_cursor
        if not resource_rows:
            if not has_more:
                break
            resource_rows, next_cursor, has_more = await _fetch_content_page_with_cursor(
                connection, config, after_type, after_id
            )
            continue
        prepared = (
            _prepare_native_offload(resource_rows, config.encoder, config.verifier)
            if config.verify_payload_hashes
            else None
        )
        if prepared is not None and has_more:
            verify_task = asyncio.create_task(_verify_page_offload(resource_rows, config))
            try:
                next_rows, next_cursor, has_more = await _fetch_content_page_with_cursor(
                    connection, config, after_type, after_id
                )
                offloaded = await verify_task
            except BaseException:
                if not verify_task.done():
                    verify_task.cancel()
                await asyncio.gather(verify_task, return_exceptions=True)
                raise
            await _fold_offloaded_or_python(digests, resource_rows, offloaded, config)
            resource_rows = next_rows
            continue
        await _fold_content_page(digests, resource_rows, config)
        if not has_more:
            break
        resource_rows, next_cursor, has_more = await _fetch_content_page_with_cursor(
            connection, config, after_type, after_id
        )


def _proof_run_configs(
    directory,
    dataset_id,
    verify_payload_hashes,
    resource_hash_contract,
    resource_relation,
    compact_reader=None,
):
    configured_batch = max(1, directory.ENDPOINT_DATASET_HASH_BATCH_SIZE)
    batch_size = min(configured_batch, _FALLBACK_VERIFY_BATCH_SIZE) if verify_payload_hashes else configured_batch
    verifier = _native_content_page_verifier() if verify_payload_hashes else None
    encoder = (
        _native_merged_role_encoder()
        if verify_payload_hashes and is_semantic_resource_hash_contract(resource_hash_contract)
        else None
    )
    parallel_batch = (
        min(configured_batch, _NATIVE_VERIFY_BATCH_SIZE)
        if verify_payload_hashes and verifier is not None
        else batch_size
    )
    pipelined = _ProofRunConfig(
        directory,
        dataset_id,
        parallel_batch if compact_reader is not None and verifier is not None else batch_size,
        encoder,
        verifier,
        verify_payload_hashes,
        resource_hash_contract,
        resource_relation,
        compact_reader=compact_reader,
    )
    return pipelined, parallel_batch


async def endpoint_dataset_content_proof(
    directory,
    connection,
    dataset_id,
    resource_types,
    *,
    verify_payload_hashes,
    resource_hash_contract,
    resource_relation,
    parallel_options: ParallelContentProofOptions | None = None,
):
    """Hash a complete dataset and each resource family in stable keyset order."""
    digests = _ContentDigests(resource_types)
    parallel_config = _resolve_parallel_proof_config(resource_relation, parallel_options)
    effective_resource = parallel_config[2] if parallel_config is not None else resource_relation
    compact_reader = _resolve_compact_reader(dataset_id, effective_resource, parallel_options)
    pipelined_run, parallel_batch = _proof_run_configs(
        directory,
        dataset_id,
        verify_payload_hashes,
        resource_hash_contract,
        effective_resource,
        compact_reader=compact_reader,
    )
    has_completed_parallel = False
    if parallel_config is not None:
        resolved_db, resolved_index, resolved_resource, range_rows = parallel_config
        parallel_run = _ProofRunConfig(
            directory,
            dataset_id,
            parallel_batch,
            pipelined_run.encoder,
            pipelined_run.verifier,
            verify_payload_hashes,
            resource_hash_contract,
            resolved_resource,
            compact_reader=compact_reader,
        )
        has_completed_parallel = await _has_completed_parallel_content_proof(
            digests,
            resolved_db,
            resolved_index,
            parallel_run,
            range_rows=range_rows,
            primary_driver=_compact_fetch_driver(connection),
        )
    if not has_completed_parallel:
        await _run_pipelined_content_proof(connection, digests, pipelined_run)
    return directory._completed_endpoint_dataset_content_proof(
        digests.dataset_hash, digests.resource_count, digests.hashers_by_type, digests.counts_by_type
    )
