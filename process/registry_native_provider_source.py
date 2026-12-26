# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed native provider-only inputs, without office approvals or inferred locations."""

import asyncio
import hashlib
import importlib
import json
import os
import re
import struct
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass, field, replace
from tempfile import SpooledTemporaryFile, TemporaryFile
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4, uuid5

import asyncpg

from db.plan_release_storage import storage_identifier
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_fhir_source_witness_contract import digest
from process.network_fhir_typed_office_lookup import (
    _relation_block_count,
    copy_bytes_chunks,
    copy_from_query_to_consumer,
)
from process.network_phase_transactions import (
    build_settings_scope,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    optional_build_settings_scope,
)
from process.provider_directory_profile import valid_npi_sql
from process.registry_imported_catalog_bindings import (
    batch_native_binding_sql,
    published_catalog_binding_query,
    require_valid_catalog_bindings,
    resolve_published_catalog_batch,
)
from process.registry_native_network_catalog import native_network_definitions, validate_native_catalog_descriptor
from process.registry_network_import_progress import network_source_mapped
from process.uhc_flex_practitioner_async_safety import drain_operation

PREFIX = "registry_native_provider_"
CONTRACT = "registry-native-provider-capture-v1"
_NAMESPACE = UUID("3495d033-771b-5c88-b21c-2529e125f954")
_COPY_HEADER = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
_COPY_TRAILER = b"\xff\xff"
_COPY_SPOOL_MAX_BYTES = 16 * 1024 * 1024
_BATCH_SPOOL_MAX_BYTES = 4 * 1024 * 1024
_MAX_CAPTURE_BYTES = 2 * 1024**3
_EMPTY_MAPPING_SHA256 = hashlib.sha256(b"[]").hexdigest()
_FACT_STREAM_SCHEMA_CHUNK = 32
_FACT_DRAIN_BATCH_ROWS = 200_000
_FACT_COPY_COLUMNS = ("network_id", "provider_system", "provider_id", "evidence_id", "source_slot")
SPOOL_RELATION_PREFIX = "provider_only_spool:"
_SPOOL_RELATION_PATTERN = re.compile(r"^provider_only_spool:[0-9a-f]{32}$")
_SPOOL_FLUSH_ROWS = 500_000
_PARALLEL_STREAM_WORKERS = 6
_LARGE_SCHEMA_ROWS = 500_000
_CTID_CHUNK_BLOCKS = 16_384


@dataclass(frozen=True)
class PinnedNativeProviderMembershipSource:
    """Logical native edition and a named immutable provider-fact snapshot."""

    capture: dict
    coordinates: RegistryNetworkSourceCoordinates
    catalog_generation: str

    def __post_init__(self):
        if type(self.coordinates) is not RegistryNetworkSourceCoordinates or self.coordinates.source_system not in {
            "aca",
            "ptg",
        }:
            raise ValueError("registry_native_provider_pin_invalid")
        document = self.capture
        if (
            type(document) is not dict
            or set(document) != {"contract", "schema_name", "source_data", "rows", "content_sha256", "capture_sha256"}
            or document["contract"] != CONTRACT
            or type(document["rows"]) is not int
            or document["rows"] < 0
        ):
            raise ValueError("registry_native_provider_pin_invalid")
        for hashed in (self.catalog_generation, document["content_sha256"], document["capture_sha256"]):
            if (
                type(hashed) is not str
                or len(hashed) != 64
                or any(character not in "0123456789abcdef" for character in hashed)
            ):
                raise ValueError("registry_native_provider_pin_invalid")
        expected = PREFIX + uuid5(_NAMESPACE, digest(document["source_data"])).hex
        if (
            document["schema_name"] != expected
            or digest({key: entry for key, entry in document.items() if key != "capture_sha256"})
            != document["capture_sha256"]
        ):
            raise ValueError("registry_native_provider_pin_invalid")
        if document["source_data"].get("coordinates") != dict(
            zip(self.coordinates.__dataclass_fields__, self.coordinates.sql_parameters, strict=True)
        ):
            raise ValueError("registry_native_provider_pin_invalid")
        object.__setattr__(self, "capture", json.loads(json.dumps(document, sort_keys=True)))

    @property
    def generation_id(self):
        """Retain the captured provider data identity without claiming an office match."""
        return self.capture["capture_sha256"]

    @property
    def source_id(self):
        """Return the exact native source identifier."""
        return self.coordinates.source_id

    @property
    def schema_name(self):
        """Return the source namespace, distinct from the provider capture schema."""
        return self.coordinates.dataset_schema

    @property
    def dataset_id(self):
        """Return the committed native source edition."""
        return self.coordinates.dataset_id


@dataclass(frozen=True)
class NativeProviderStage:
    """A temporary mapped provider relation; independent verification rebuilds it from Source."""

    recipe_sha256: str
    capture_sha256: str
    catalog_generation: str
    mapping_sha256: str
    provider_only_table: str
    source_rows: int
    catalog_scope: object
    source_manifest: object = None


def native_provider_source_data(descriptor):
    """Describe only provider input semantics, excluding display labels and plan-pointer arrays."""
    source = descriptor["input"]
    selectors_by_key = (
        {key: definition["checksum"] for key, definition in native_network_definitions(descriptor).items()}
        if source["source_system"] == "aca"
        else source["graph"]
    )
    return {"coordinates": descriptor["coordinates"], "policy": source["policy"], "selectors": selectors_by_key}


def native_provider_query(descriptor):
    """Select published native NPI scope only; never expand NPIs into office addresses."""
    source = descriptor["input"]
    namespace = storage_identifier(source["schema_name"])
    if source["source_system"] == "aca":
        definitions = native_network_definitions(descriptor)
        plans = source["definitions"]
        return (
            'SELECT DISTINCT wanted.source_key COLLATE "C" AS source_key,raw.npi FROM '
            + namespace
            + ".plan_npi_raw raw "
            "JOIN unnest($1::text[],$2::bigint[]) wanted(source_key,checksum) ON wanted.checksum=raw.checksum_network "
            "WHERE raw.issuer_id=$3 AND raw.year=$4 AND raw.npi BETWEEN 1000000000 AND 2999999999 "
            "ORDER BY source_key,raw.npi",
            (
                list(definitions),
                [definition["checksum"] for definition in definitions.values()],
                int(plans[0]["issuer_id"]),
                plans[0]["plan_year"],
            ),
        )
    table = source["graph"].get("npi_scope_table", "ptg2_v3_npi_scope")
    if table not in {"ptg2_v3_npi_scope", "ptg2_v4_npi_scope"}:
        raise ValueError("registry_native_provider_scope_invalid")
    return (
        "SELECT $2::text AS source_key,npi FROM " + namespace + "." + table + " WHERE snapshot_key=$1 ORDER BY npi",
        (source["graph"]["snapshot_key"], "PTGProviderSet/" + source["source_id"]),
    )


async def provider_content(connection, query, parameters=(), *, output=None):
    """Fold bounded native COPY packets and optionally forward them to a caller-owned spool."""
    folded = hashlib.sha256((CONTRACT + ":binary:").encode())
    copy_stats_by_field = {"bytes": 0}

    async def consume(packet):
        """Hash and bound each native packet before forwarding it to the spool."""
        copy_stats_by_field["bytes"] += len(packet)
        if copy_stats_by_field["bytes"] > 2 * 1024**3:
            raise ValueError("registry_native_provider_copy_bounds")
        folded.update(packet)
        if output is not None:
            output.write(packet)

    status = await connection.copy_from_query(query, *parameters, output=consume, format="binary")
    return int(status.removeprefix("COPY ")), folded.hexdigest()


async def require_native_source_head(source, descriptor):
    """Select the exact completed native head in the Source read snapshot."""
    document = descriptor["input"]
    namespace = storage_identifier(document["schema_name"])
    if document["source_system"] == "aca":
        from process.registry_imported_source_inventory import lock_aca_source_tables

        await lock_aca_source_tables(source, document["schema_name"], ("plan_npi_raw",))
        matches = await source.fetchval(
            f"SELECT state='complete' AND import_id=$1 FROM {namespace}.mrf_publication_receipt WHERE singleton",
            document["edition_id"],
        )
    else:
        matches = await source.fetchval(
            f"SELECT snapshot.status='published' AND binding.snapshot_key=$3 FROM {namespace}.ptg2_current_source_snapshot current "
            f"JOIN {namespace}.ptg2_snapshot snapshot USING(snapshot_id) JOIN {namespace}.ptg2_v3_snapshot_binding binding USING(snapshot_id) "
            "WHERE current.source_key=$1 AND current.snapshot_id=$2",
            document["source_id"],
            document["edition_id"],
            document["graph"]["snapshot_key"],
        )
    if matches is not True:
        raise ValueError("registry_native_provider_source_changed")
    if document["source_system"] == "ptg":
        await require_ptg_complete_provider_scope(source, descriptor)


async def require_ptg_complete_provider_scope(source_connection, descriptor):
    """Require exact raw-input set equality before selecting a complete published provider scope."""
    from process.ptg_parts.ptg2_shared_source_set import shared_source_set_metadata

    document = descriptor["input"]
    namespace = storage_identifier(document["schema_name"])
    selected = await source_connection.fetchrow(
        "SELECT layout.state,layout.generation,layout.layout_manifest->'serving_index'->'source_witness' AS source_inputs,"
        "snapshot.manifest->'serving_index'->'source_set' AS source_set "
        f"FROM {namespace}.ptg2_snapshot snapshot JOIN {namespace}.ptg2_v3_snapshot_binding binding USING(snapshot_id) "
        f"JOIN {namespace}.ptg2_v3_snapshot_layout layout USING(snapshot_key) WHERE snapshot.snapshot_id=$1 AND binding.snapshot_key=$2",
        document["edition_id"],
        document["graph"]["snapshot_key"],
    )
    if (
        selected is None
        or selected["state"] != "sealed"
        or selected["generation"] not in {"shared_blocks_v3", "shared_blocks_v4"}
    ):
        raise ValueError("registry_native_provider_scope_unavailable")
    assignments = await source_connection.fetch(
        f"SELECT raw_container_sha256 FROM {namespace}.ptg2_v3_snapshot_source WHERE snapshot_id=$1 ORDER BY source_key LIMIT 129",
        document["edition_id"],
    )
    if not 1 <= len(assignments) <= 128:
        raise ValueError("registry_native_provider_scope_bounds")
    actual_by_field = shared_source_set_metadata(
        assignment_row["raw_container_sha256"] for assignment_row in assignments
    )
    logical_by_field = (
        json.loads(selected["source_set"]) if type(selected["source_set"]) is str else selected["source_set"]
    )
    published_by_field = (
        json.loads(selected["source_inputs"]) if type(selected["source_inputs"]) is str else selected["source_inputs"]
    )
    if (
        actual_by_field != logical_by_field
        or actual_by_field != document["graph"]["source_set"]
        or type(published_by_field) is not dict
        or published_by_field.get("source_count") != actual_by_field["source_count"]
        or published_by_field.get("source_set_digest") != actual_by_field["raw_container_sha256_digest"]
    ):
        raise ValueError("registry_native_provider_scope_changed")
    table = "ptg2_v4_npi_scope" if selected["generation"] == "shared_blocks_v4" else "ptg2_v3_npi_scope"
    if document["graph"].get("npi_scope_table", "ptg2_v3_npi_scope") != table:
        raise ValueError("registry_native_provider_scope_changed")


@dataclass(frozen=True)
class _NativeCaptureSpec:
    """Target coordinates and schema identity for one native provider capture."""

    original_index: int
    descriptor: dict
    source_data: dict
    schema: str
    coordinates: RegistryNetworkSourceCoordinates


def _decode_existing_native_recipe(encoded_metadata, source_data, coordinates, descriptor):
    if type(encoded_metadata) is not str or not encoded_metadata.startswith(CONTRACT + ":"):
        raise ValueError("registry_native_provider_existing_invalid")
    capture_by_field = json.loads(encoded_metadata[len(CONTRACT) + 1 :])
    pin = PinnedNativeProviderMembershipSource(capture_by_field, coordinates, digest(descriptor))
    if pin.capture["source_data"] != source_data:
        raise ValueError("registry_native_provider_existing_invalid")
    return pin


_ACA_COMMIT_BATCH_MAX_SCHEMAS = 16
_ACA_COMMIT_BATCH_MAX_ROWS = 1_000_000
_ACA_STREAM_BUFFER_BYTES = 4 * 1024 * 1024
_ACA_SHARD_MIN_KEYS_PER_WORKER = 16
_ACA_SHARD_MAX_WORKERS = 4
_ACA_CAPTURE_INDEX_SETTINGS = (("maintenance_work_mem", "1GB"), ("max_parallel_maintenance_workers", "4"))


async def _commit_provider_fact_capture(
    writer, spec, spool, summary, *, owner_role, runtime_roles, settings_preapplied: bool = False
):
    """Load provider_fact unindexed, enforce counts, add PK, freeze schema, and record metadata."""
    import asyncpg

    from process.network_phase_transactions import optional_build_settings_scope
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    provider_rows, content_digest = summary
    namespace = storage_identifier(spec.schema)
    await writer.execute(f"CREATE SCHEMA {namespace}")
    await writer.execute(
        f'CREATE TABLE {namespace}.provider_fact(source_key text COLLATE "C" NOT NULL,npi bigint NOT NULL)'
    )
    spool.seek(0)
    is_live_conn = isinstance(writer, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy))
    copy_kwargs = {"freeze": True} if is_live_conn and writer.is_in_transaction() else {}
    status = await drain_operation(
        writer.copy_to_table(
            "provider_fact",
            schema_name=spec.schema,
            columns=("source_key", "npi"),
            source=spool,
            format="binary",
            **copy_kwargs,
        ),
        preserve_cancellation=True,
    )
    if int(status.removeprefix("COPY ")) != provider_rows:
        raise ValueError("registry_native_provider_copy_changed")
    if (
        spec.descriptor["input"]["source_system"] == "ptg"
        and provider_rows != spec.descriptor["input"]["graph"]["provider_graph"]["npi_count"]
    ):
        raise ValueError("registry_native_provider_graph_scope_changed")
    pk_sql = f"ALTER TABLE {namespace}.provider_fact ADD PRIMARY KEY(source_key,npi) WITH (fillfactor = 100)"
    if settings_preapplied:
        await writer.execute(pk_sql)
    else:
        async with optional_build_settings_scope(writer, extra_settings=_ACA_CAPTURE_INDEX_SETTINGS):
            await writer.execute(pk_sql)
    capture_by_field = {
        "contract": CONTRACT,
        "schema_name": spec.schema,
        "source_data": spec.source_data,
        "rows": provider_rows,
        "content_sha256": content_digest,
    }
    capture_by_field["capture_sha256"] = digest(capture_by_field)
    await freeze_native_provider_snapshot(writer, spec.schema, owner_role, runtime_roles)
    encoded = CONTRACT + ":" + json.dumps(capture_by_field, sort_keys=True, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > 262_144:
        raise ValueError("registry_native_provider_capture_changed")
    await writer.execute(f"COMMENT ON SCHEMA {namespace} IS '" + encoded.replace("'", "''") + "'")
    pin = PinnedNativeProviderMembershipSource(capture_by_field, spec.coordinates, digest(spec.descriptor))
    return RegistrySourceMembershipRecipe(pin, spec.coordinates), True


async def prepare_native_provider_recipe(writer, descriptor, *, owner_role, runtime_roles):
    """Capture native provider data once; committed completed editions remain reusable after publication failure."""
    from process.registry_imported_source_inventory import native_imported_source_reader
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    source_data = native_provider_source_data(descriptor)
    schema = PREFIX + uuid5(_NAMESPACE, digest(source_data)).hex
    coordinates = RegistryNetworkSourceCoordinates(**descriptor["coordinates"])
    spec = _NativeCaptureSpec(0, descriptor, source_data, schema, coordinates)
    metadata = await writer.fetchrow(
        "SELECT CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 THEN obj_description(n.oid,'pg_namespace') END AS metadata "
        "FROM pg_namespace n WHERE n.nspname=$1",
        schema,
    )
    if metadata is not None:
        pin = _decode_existing_native_recipe(metadata["metadata"], source_data, coordinates, descriptor)
        await require_native_provider_capture(writer, pin, verify_content=False)
        return RegistrySourceMembershipRecipe(pin, coordinates), False
    with SpooledTemporaryFile(max_size=_COPY_SPOOL_MAX_BYTES, mode="w+b") as spool:
        async with native_imported_source_reader() as source_connection:
            await require_native_source_head(source_connection, descriptor)
            query, parameters = native_provider_query(descriptor)
            summary = await provider_content(source_connection, query, parameters, output=spool)
        return await _commit_provider_fact_capture(
            writer, spec, spool, summary, owner_role=owner_role, runtime_roles=runtime_roles
        )


def _is_duplicate_schema_error(error: BaseException) -> bool:
    return isinstance(error, asyncpg.DuplicateSchemaError) or (
        isinstance(error, asyncpg.UniqueViolationError)
        and getattr(error, "constraint_name", None) == "pg_namespace_nspname_index"
    )


async def _try_reuse_existing_native_spec(writer, spec: _NativeCaptureSpec):
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    existing = await writer.fetchrow(
        "SELECT CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 "
        "THEN obj_description(n.oid,'pg_namespace') END AS metadata "
        "FROM pg_namespace n WHERE n.nspname=$1",
        spec.schema,
    )
    if existing is None:
        return None
    pin = _decode_existing_native_recipe(existing["metadata"], spec.source_data, spec.coordinates, spec.descriptor)
    await require_native_provider_capture(writer, pin, verify_content=False)
    return RegistrySourceMembershipRecipe(pin, spec.coordinates), False


def _standalone_spec_npi_hint(spec: _NativeCaptureSpec) -> int:
    raw = spec.descriptor.get("input", {}).get("graph", {}).get("provider_graph", {}).get("npi_count", 0)
    return int(raw) if isinstance(raw, int) and raw > 0 else 0


async def _stream_and_commit_standalone_spec(
    capture_transaction, spec: _NativeCaptureSpec, *, owner_role, runtime_roles
):
    """Stream standalone native provider facts before acquiring a capture write transaction."""
    from process.registry_imported_source_inventory import native_imported_source_reader

    with SpooledTemporaryFile(max_size=_COPY_SPOOL_MAX_BYTES, mode="w+b") as spool:
        async with native_imported_source_reader() as source_connection:
            await require_native_source_head(source_connection, spec.descriptor)
            query, parameters = native_provider_query(spec.descriptor)
            summary = await provider_content(source_connection, query, parameters, output=spool)
        try:
            async with capture_transaction() as writer:
                reused = await _try_reuse_existing_native_spec(writer, spec)
                if reused is not None:
                    return reused
                return await _commit_provider_fact_capture(
                    writer, spec, spool, summary, owner_role=owner_role, runtime_roles=runtime_roles
                )
        except Exception as exc:
            if not _is_duplicate_schema_error(exc):
                raise
            async with capture_transaction() as writer:
                reused = await _try_reuse_existing_native_spec(writer, spec)
                if reused is not None:
                    return reused
            raise


async def _drain_cancelled_tasks(tasks) -> None:
    """Cancel unfinished tasks and await their completion without masking the primary error."""
    for task in tasks:
        if not task.done():
            task.cancel()

    async def _finish() -> None:
        await asyncio.gather(*tasks, return_exceptions=True)

    with suppress(BaseException):
        await drain_operation(_finish(), preserve_cancellation=True)


async def prepare_standalone_native_provider_batch(
    capture_transaction, indexed_descriptors, *, owner_role, runtime_roles, max_writers=1
):
    """Batch-check existing standalone native schemas and decouple Source streaming from write transactions."""
    if not indexed_descriptors:
        return {}
    specs = []
    for original_index, descriptor in indexed_descriptors:
        source_data = native_provider_source_data(descriptor)
        schema = PREFIX + uuid5(_NAMESPACE, digest(source_data)).hex
        coordinates = RegistryNetworkSourceCoordinates(**descriptor["coordinates"])
        specs.append(_NativeCaptureSpec(original_index, descriptor, source_data, schema, coordinates))
    prepared_by_index, missing_specs = await _load_existing_native_schemas(capture_transaction, specs)
    if not missing_specs:
        return prepared_by_index
    missing_specs.sort(key=_standalone_spec_npi_hint, reverse=True)
    worker_count = min(max(1, int(max_writers)), len(missing_specs))
    if worker_count <= 1:
        for spec in missing_specs:
            prepared_by_index[spec.original_index] = await _stream_and_commit_standalone_spec(
                capture_transaction, spec, owner_role=owner_role, runtime_roles=runtime_roles
            )
        return prepared_by_index
    pending_specs = list(reversed(missing_specs))

    async def _worker():
        while pending_specs:
            spec = pending_specs.pop()
            prepared_by_index[spec.original_index] = await _stream_and_commit_standalone_spec(
                capture_transaction, spec, owner_role=owner_role, runtime_roles=runtime_roles
            )

    tasks = [asyncio.create_task(_worker()) for _ in range(worker_count)]
    try:
        await asyncio.gather(*(asyncio.shield(task) for task in tasks))
    except BaseException:
        pending_specs.clear()
        await _drain_cancelled_tasks(tasks)
        raise
    return prepared_by_index


class _SlotBinarySpool:
    """One ACA issuer-year binary COPY frame spool plus incremental content digest."""

    def __init__(self):
        self.spool = SpooledTemporaryFile(max_size=_BATCH_SPOOL_MAX_BYTES, mode="w+b")
        self._digest = hashlib.sha256((CONTRACT + ":binary:").encode())
        self.row_count = 0
        self.byte_count = 0
        self._write(_COPY_HEADER)

    def _write(self, packet):
        self.byte_count += len(packet)
        if self.byte_count > _MAX_CAPTURE_BYTES:
            raise ValueError("registry_native_provider_copy_bounds")
        self._digest.update(packet)
        self.spool.write(packet)

    def append_tuple(self, two_col_payload):
        """Append one 2-column binary COPY tuple to the slot spool and digest."""
        self._write(b"\x00\x02")
        self._write(two_col_payload)
        self.row_count += 1

    def finalize(self):
        """Write the binary COPY trailer and return the slot row count and digest."""
        self._write(_COPY_TRAILER)
        return self.row_count, self._digest.hexdigest()

    def close(self):
        """Close and release the slot spool file."""
        self.spool.close()


def _native_extension_class(class_name):
    """Load an optional compiled Rust extension class from ptg2_address_canon."""
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    return getattr(native_module, class_name, None)


class _OrderedFileSlotReader:
    """Positional reader over one contiguous slot extent inside a shared temporary file."""

    def __init__(self, shared_file, start, length):
        self._file = shared_file
        self._start = start
        self._length = length
        self._pos = 0
        self._closed = False

    def seek(self, offset):
        """Rewind this positional slot reader back to byte offset 0."""
        if self._closed or offset != 0:
            raise ValueError("registry_native_provider_copy_changed")
        self._pos = 0
        return 0

    def read(self, size=-1):
        """Read framed PostgreSQL binary COPY bytes for this slot without altering shared file offset."""
        if self._closed or self._file is None:
            raise ValueError("registry_native_provider_copy_changed")
        header_len = len(_COPY_HEADER)
        body_end = header_len + self._length
        total_len = body_end + len(_COPY_TRAILER)
        if self._pos >= total_len or size == 0:
            return b""
        remaining = total_len - self._pos if size < 0 else min(size, total_len - self._pos)
        out = bytearray()
        fd = self._file.fileno()
        while len(out) < remaining and self._pos < total_len:
            want = remaining - len(out)
            if self._pos < header_len:
                take = min(want, header_len - self._pos)
                out.extend(_COPY_HEADER[self._pos : self._pos + take])
                self._pos += take
            elif self._pos < body_end:
                take = min(want, body_end - self._pos)
                chunk = os.pread(fd, take, self._start + (self._pos - header_len))
                if not chunk:
                    raise ValueError("registry_native_provider_copy_changed")
                out.extend(chunk)
                self._pos += len(chunk)
            else:
                off = self._pos - body_end
                take = min(want, len(_COPY_TRAILER) - off)
                out.extend(_COPY_TRAILER[off : off + take])
                self._pos += take
        return bytes(out)

    def close(self):
        """Mark this slot reader closed and release its reference to the shared backing file."""
        self._closed = True
        self._file = None


@dataclass
class _OrderedSlotState:
    start: int
    length: int
    has_started: bool
    folded: Any
    row_count: int
    byte_count: int


class _ACABinaryDemuxer:
    """Demultiplex a single 3-column binary COPY stream into per-slot 2-column provider_fact spools."""

    def __init__(self, slot_count, *, ordered=False):
        native_cls = _native_extension_class("AcaBinaryDemuxer")
        self._slot_count = slot_count
        self._ordered = bool(ordered)
        self._native = None
        if native_cls is not None:
            try:
                self._native = native_cls(slot_count, _MAX_CAPTURE_BYTES, _BATCH_SPOOL_MAX_BYTES, self._ordered)
            except TypeError:
                self._native = native_cls(slot_count, _MAX_CAPTURE_BYTES, _BATCH_SPOOL_MAX_BYTES)
        self._shared_file = None
        self._ordered_meta: list[_OrderedSlotState] | None = None
        self._last_slot = None
        self._ordered_file_len = 0
        if self._native is not None:
            self.spools = []
        elif self._ordered and hasattr(os, "pread"):
            self._shared_file = TemporaryFile()
            self._ordered_meta = []
            for _ in range(slot_count):
                folded = hashlib.sha256((CONTRACT + ":binary:").encode())
                folded.update(_COPY_HEADER)
                self._ordered_meta.append(_OrderedSlotState(0, 0, False, folded, 0, len(_COPY_HEADER)))
            self.spools = []
        else:
            self.spools = [_SlotBinarySpool() for _ in range(slot_count)]
        self._buffer = bytearray()
        self._is_header_done = False
        self._is_eof = False

    def _consume_header(self, data_view):
        if len(data_view) < 19:
            return None
        if data_view[:11] != _COPY_HEADER[:11]:
            raise ValueError("registry_native_provider_copy_changed")
        flags, ext_len = struct.unpack_from("!II", data_view, 11)
        if (flags & 0xFFFF0000) != 0:
            raise ValueError("registry_native_provider_copy_changed")
        header_end = 19 + ext_len
        return header_end if len(data_view) >= header_end else None

    def _append_ordered_tuple(self, slot_index, payload_view):
        if self._last_slot is not None and slot_index < self._last_slot:
            raise ValueError("registry_native_provider_copy_changed")
        if self._ordered_meta is None or self._shared_file is None:
            raise ValueError("registry_native_provider_copy_changed")
        self._last_slot = slot_index
        slot_state = self._ordered_meta[slot_index]
        tuple_len = 2 + len(payload_view)
        if slot_state.byte_count + tuple_len > _MAX_CAPTURE_BYTES:
            raise ValueError("registry_native_provider_copy_bounds")
        if not slot_state.has_started:
            slot_state.start = self._ordered_file_len
            slot_state.has_started = True
        self._shared_file.write(b"\x00\x02")
        self._shared_file.write(payload_view)
        self._ordered_file_len += tuple_len
        slot_state.length += tuple_len
        slot_state.folded.update(b"\x00\x02")
        slot_state.folded.update(payload_view)
        slot_state.row_count += 1
        slot_state.byte_count += tuple_len

    def _parse_buffer(self):
        pos = 0
        with memoryview(self._buffer) as data_view:
            if not self._is_header_done:
                header_end = self._consume_header(data_view)
                if header_end is None:
                    return
                self._is_header_done = True
                pos = header_end
            total_len = len(data_view)
            while not self._is_eof and total_len - pos >= 2:
                (field_count,) = struct.unpack_from("!h", data_view, pos)
                if field_count == -1:
                    pos += 2
                    self._is_eof = True
                    break
                if field_count != 3:
                    raise ValueError("registry_native_provider_copy_changed")
                if total_len - pos < 14:
                    break
                slot_len, slot_index, key_len = struct.unpack_from("!iii", data_view, pos + 2)
                if slot_len != 4 or key_len < 0 or not 0 <= slot_index < self._slot_count:
                    raise ValueError("registry_native_provider_copy_changed")
                tuple_end = pos + 14 + key_len + 12
                if total_len < tuple_end:
                    break
                (npi_len,) = struct.unpack_from("!i", data_view, pos + 14 + key_len)
                if npi_len != 8:
                    raise ValueError("registry_native_provider_copy_changed")
                if self._ordered_meta is not None:
                    self._append_ordered_tuple(slot_index, data_view[pos + 10 : tuple_end])
                else:
                    self.spools[slot_index].append_tuple(data_view[pos + 10 : tuple_end])
                pos = tuple_end
        if pos:
            del self._buffer[:pos]

    async def consume(self, packet):
        """Ingest one binary COPY packet from the source query into slot spools."""
        if self._native is not None:
            self._native.feed_copy_bytes(packet)
            return
        if self._is_eof and packet:
            raise ValueError("registry_native_provider_copy_changed")
        self._buffer.extend(packet)
        self._parse_buffer()

    def finish(self):
        """Verify COPY EOF and finalize all slot spools."""
        if self._native is not None:
            summaries = self._native.finish()
            self.spools = [SimpleNamespace(spool=self._native.take_slot_reader(idx)) for idx in range(self._slot_count)]
            return summaries
        if not self._is_eof or self._buffer:
            raise ValueError("registry_native_provider_copy_changed")
        if self._ordered_meta is not None:
            if self._shared_file is None:
                raise ValueError("registry_native_provider_copy_changed")
            self._shared_file.flush()
            summaries = []
            readers = []
            for slot_state in self._ordered_meta:
                if slot_state.byte_count + len(_COPY_TRAILER) > _MAX_CAPTURE_BYTES:
                    raise ValueError("registry_native_provider_copy_bounds")
                slot_state.folded.update(_COPY_TRAILER)
                summaries.append((slot_state.row_count, slot_state.folded.hexdigest()))
                readers.append(
                    SimpleNamespace(
                        spool=_OrderedFileSlotReader(self._shared_file, slot_state.start, slot_state.length)
                    )
                )
            self.spools = readers
            self._ordered_meta = None
            return summaries
        return [slot_spool.finalize() for slot_spool in self.spools]

    def close_all(self):
        """Close every slot spool unconditionally."""
        if self._native is not None:
            for slot_holder in self.spools:
                slot_holder.spool.close()
            self._native.close_all()
            return
        for slot_holder in self.spools:
            target = getattr(slot_holder, "spool", slot_holder)
            target.close()
        if self._shared_file is not None:
            self._shared_file.close()
            self._shared_file = None


class _ACASortedCaptureHolder:
    """Adapter wrapping Rust AcaSortedCapture to match the _ACABinaryDemuxer spool lifecycle."""

    def __init__(self, native_capture, slot_count: int) -> None:
        self._native = native_capture
        self._slot_count = slot_count
        self.spools: list[SimpleNamespace] = []

    def populate_readers(self) -> None:
        """Bind one independent slot reader per finalized ACA capture slot."""
        self.spools = [SimpleNamespace(spool=self._native.take_slot_reader(idx)) for idx in range(self._slot_count)]

    def close_all(self) -> None:
        """Close every slot reader and release underlying Rust capture buffers."""
        for slot_holder in self.spools:
            with suppress(Exception):
                slot_holder.spool.close()
        self.spools.clear()
        with suppress(Exception):
            self._native.close_all()


async def _inspect_aca_raw_scan_profile(source_connection, namespace: str) -> tuple[int, int, bool]:
    """Return (rel_pages, all_visible, has_covering_issuer_btree_index) for plan_npi_raw."""
    profile_row = await source_connection.fetchrow(
        """SELECT
          COALESCE(c.relpages, 0)::bigint AS rel_pages,
          COALESCE(c.relallvisible, 0)::bigint AS all_visible,
          EXISTS (
            SELECT 1
            FROM pg_catalog.pg_index i
            JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
            JOIN pg_catalog.pg_am am ON am.oid = ic.relam
            JOIN pg_catalog.pg_attribute a0 ON a0.attrelid = i.indrelid AND a0.attnum = i.indkey[0]
            JOIN pg_catalog.pg_attribute a1 ON a1.attrelid = i.indrelid AND a1.attnum = i.indkey[1]
            JOIN pg_catalog.pg_attribute a2 ON a2.attrelid = i.indrelid AND a2.attnum = i.indkey[2]
            JOIN pg_catalog.pg_attribute an ON an.attrelid = i.indrelid AND an.attname = 'npi' AND NOT an.attisdropped
            WHERE i.indrelid = c.oid
              AND am.amname = 'btree'
              AND i.indisvalid AND i.indisready AND i.indislive
              AND i.indpred IS NULL AND i.indexprs IS NULL
              AND i.indnkeyatts >= 3
              AND a0.attname = 'issuer_id'
              AND a1.attname = 'year'
              AND a2.attname = 'checksum_network'
              AND an.attnum = ANY(i.indkey::smallint[])
          ) AS has_issuer_index
        FROM pg_catalog.pg_class c
        WHERE c.oid = to_regclass($1::text)""",
        f"{namespace}.plan_npi_raw",
    )
    if profile_row is None:
        return 0, 0, False
    return (
        int(profile_row["rel_pages"]),
        int(profile_row["all_visible"]),
        bool(profile_row.get("has_issuer_index", True)),
    )


async def _needs_low_visibility_hash_scan(source_connection, namespace: str, wanted_count: int) -> bool:
    """Return True when plan_npi_raw is large and low-visibility so a parallel hash scan beats index probes."""
    if wanted_count < 16:
        return False
    rel_pages, all_visible, has_covering_index = await _inspect_aca_raw_scan_profile(source_connection, namespace)
    return rel_pages >= 10_000 and (not has_covering_index or all_visible * 2 < rel_pages)


def _build_aca_ordinal_selectors(missing_specs) -> tuple[list[list[str]], list[tuple[int, int, int, int]]]:
    """Build C-sorted per-slot key lists and (issuer_id, year, checksum, ord) selectors sorted by B-tree key."""
    slot_source_keys: list[list[str]] = []
    wanted_rows: list[tuple[int, int, int, int]] = []
    next_ord = 0
    for spec in missing_specs:
        definitions = native_network_definitions(spec.descriptor)
        plan_entry = spec.descriptor["input"]["definitions"][0]
        issuer_id, plan_year = int(plan_entry["issuer_id"]), int(plan_entry["plan_year"])
        sorted_items = sorted(definitions.items(), key=lambda pair: pair[0].encode("utf-8"))
        slot_keys: list[str] = []
        for source_key, definition in sorted_items:
            slot_keys.append(source_key)
            wanted_rows.append((issuer_id, plan_year, int(definition["checksum"]), next_ord))
            next_ord += 1
        slot_source_keys.append(slot_keys)
    wanted_rows.sort()
    return slot_source_keys, wanted_rows


def _aca_compact_unsorted_query(namespace: str) -> str:
    return (
        f"SELECT wanted.ord,raw.npi FROM {namespace}.plan_npi_raw raw "
        "JOIN unnest($1::integer[],$2::integer[],$3::bigint[],$4::integer[]) "
        "wanted(issuer_id,year,checksum,ord) "
        "ON wanted.issuer_id=raw.issuer_id AND wanted.year=raw.year AND wanted.checksum=raw.checksum_network "
        "WHERE raw.npi BETWEEN 1000000000 AND 2999999999"
    )


async def _await_feed_task(task: asyncio.Task) -> None:
    await task


async def _drain_feed_slot(active_feeds: list[asyncio.Task], consumer_errors: list[Exception]) -> None:
    if not active_feeds:
        return
    feed_task = active_feeds[0]
    try:
        await drain_operation(_await_feed_task(feed_task), preserve_cancellation=True)
    except Exception as err:
        if not consumer_errors:
            consumer_errors.append(err)
        raise
    finally:
        if active_feeds and active_feeds[0] is feed_task:
            active_feeds.pop()


async def _copy_shard_cancellable(source_connection, query: str, shard_args: tuple, capture, shard_id: int) -> None:
    """Stream one read-only COPY shard off-loop while staying immediately cancellable on sibling failures."""
    pending_buf = bytearray()
    active_feeds: list[asyncio.Task] = []
    consumer_errors: list[Exception] = []

    async def _flush_buffer() -> None:
        await _drain_feed_slot(active_feeds, consumer_errors)
        if not pending_buf or consumer_errors:
            pending_buf.clear()
            return
        payload = bytes(pending_buf)
        pending_buf.clear()
        active_feeds.append(asyncio.create_task(asyncio.to_thread(capture.feed_shard_copy_bytes, shard_id, payload)))

    async def _on_packet(packet: bytes) -> None:
        if active_feeds and active_feeds[0].done():
            await _drain_feed_slot(active_feeds, consumer_errors)
        pending_buf.extend(packet)
        if len(pending_buf) >= _ACA_STREAM_BUFFER_BYTES:
            await _flush_buffer()

    try:
        await source_connection.copy_from_query(query, *shard_args, output=_on_packet, format="binary")
        await _flush_buffer()
        await _drain_feed_slot(active_feeds, consumer_errors)
    except asyncio.CancelledError:
        if active_feeds:
            with suppress(Exception):
                await _drain_feed_slot(active_feeds, consumer_errors)
        raise
    except BaseException:
        if active_feeds:
            with suppress(Exception):
                await _drain_feed_slot(active_feeds, consumer_errors)
        if consumer_errors:
            raise consumer_errors[0] from None
        raise


async def _stream_aca_shard(
    source_connection,
    query: str,
    shard_rows: list[tuple[int, int, int, int]],
    capture,
    shard_id: int,
    *,
    extra_settings: tuple[tuple[str, str], ...] = (),
) -> int:
    shard_args = (
        [selector[0] for selector in shard_rows],
        [selector[1] for selector in shard_rows],
        [selector[2] for selector in shard_rows],
        [selector[3] for selector in shard_rows],
    )
    async with build_settings_scope(source_connection, extra_settings=extra_settings):
        await _copy_shard_cancellable(source_connection, query, shard_args, capture, shard_id)
    return int(await drain_operation(asyncio.to_thread(capture.finish_shard, shard_id), preserve_cancellation=True))


async def _stream_aca_batch_legacy_ordered(source_connection, missing_specs, namespace: str):
    """Fallback ordered SQL DISTINCT + _ACABinaryDemuxer path when AcaSortedCapture is unavailable."""
    issuer_ids, years, checksums, source_keys, slot_indices = [], [], [], [], []
    for batch_slot, spec in enumerate(missing_specs):
        definitions = native_network_definitions(spec.descriptor)
        plan_entry = spec.descriptor["input"]["definitions"][0]
        issuer_id, plan_year = int(plan_entry["issuer_id"]), plan_entry["plan_year"]
        for source_key, definition in definitions.items():
            issuer_ids.append(issuer_id)
            years.append(plan_year)
            checksums.append(definition["checksum"])
            source_keys.append(source_key)
            slot_indices.append(batch_slot)
    rel_pages, all_visible, _has_idx = await _inspect_aca_raw_scan_profile(source_connection, namespace)
    use_hash_scan = len(issuer_ids) >= 16 and rel_pages >= 10_000 and all_visible * 2 < rel_pages
    extra_settings = (
        (("enable_indexonlyscan", "off"), ("enable_indexscan", "off"), ("enable_bitmapscan", "off"))
        if use_hash_scan
        else ()
    )
    demuxer = _ACABinaryDemuxer(len(missing_specs), ordered=True)
    query = (
        'SELECT DISTINCT wanted.slot,wanted.source_key COLLATE "C" AS source_key,raw.npi FROM '
        + namespace
        + ".plan_npi_raw raw "
        "JOIN unnest($1::integer[],$2::integer[],$3::bigint[],$4::text[],$5::integer[]) "
        "wanted(issuer_id,year,checksum,source_key,slot) "
        "ON wanted.issuer_id=raw.issuer_id AND wanted.year=raw.year AND wanted.checksum=raw.checksum_network "
        "WHERE raw.npi BETWEEN 1000000000 AND 2999999999 "
        "ORDER BY wanted.slot,source_key,raw.npi"
    )
    try:
        async with build_settings_scope(source_connection, extra_settings=extra_settings):
            await source_connection.copy_from_query(
                query, issuer_ids, years, checksums, source_keys, slot_indices, output=demuxer.consume, format="binary"
            )
        summaries = demuxer.finish()
    except BaseException:
        demuxer.close_all()
        raise
    return demuxer, summaries


def _partition_aca_shards(
    wanted_rows: list[tuple[int, int, int, int]], worker_count: int
) -> list[list[tuple[int, int, int, int]]]:
    total = len(wanted_rows)
    shards: list[list[tuple[int, int, int, int]]] = []
    for idx in range(worker_count):
        start = (total * idx) // worker_count
        end = (total * (idx + 1)) // worker_count
        if end > start:
            shards.append(wanted_rows[start:end])
    return shards


def _choose_aca_stream_plan(
    scan_profile: tuple[int, int, bool], wanted_count: int, reader_concurrency: int
) -> tuple[int, tuple[tuple[str, str], ...]]:
    rel_pages, all_visible, has_issuer_index = scan_profile
    is_large_low_vis = rel_pages >= 10_000 and (not has_issuer_index or all_visible * 2 < rel_pages)
    can_shard_index_only = (
        has_issuer_index
        and rel_pages >= 10_000
        and all_visible * 2 >= rel_pages
        and reader_concurrency > 1
        and wanted_count >= _ACA_SHARD_MIN_KEYS_PER_WORKER * 2
    )
    shard_count = (
        min(reader_concurrency, _ACA_SHARD_MAX_WORKERS, wanted_count // _ACA_SHARD_MIN_KEYS_PER_WORKER)
        if can_shard_index_only
        else 1
    )
    if shard_count > 1:
        extra_settings: tuple[tuple[str, str], ...] = (
            ("max_parallel_workers_per_gather", "0"),
            ("enable_seqscan", "off"),
        )
    elif is_large_low_vis and wanted_count >= 16:
        extra_settings = (
            ("enable_indexonlyscan", "off"),
            ("enable_indexscan", "off"),
            ("enable_bitmapscan", "off"),
            ("enable_nestloop", "off"),
        )
    else:
        extra_settings = ()
    return shard_count, extra_settings


_PG_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+$")


class _AcaSnapshotExportAbortedError(RuntimeError):
    """Raised when pg_export_snapshot() aborts the coordinator transaction so capture restarts cleanly."""


async def _try_export_aca_snapshot_id(source_connection, reader_factory) -> str | None:
    """Export the coordinator's REPEATABLE READ snapshot when extra shard readers can import it."""
    import inspect

    try:
        reader_params = inspect.signature(reader_factory).parameters
    except TypeError, ValueError:
        return None
    if "snapshot_id" not in reader_params:
        return None
    if not isinstance(source_connection, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy)):
        return None
    try:
        if not source_connection.is_in_transaction():
            return None
        is_exportable = await source_connection.fetchval(
            "SELECT pg_catalog.pg_current_xact_id_if_assigned() IS NULL "
            "AND NOT pg_catalog.pg_is_in_recovery() "
            "AND pg_catalog.current_setting('transaction_isolation') IN ('repeatable read', 'serializable') "
            "AND pg_catalog.has_function_privilege('pg_catalog.pg_export_snapshot()', 'EXECUTE')"
        )
        if is_exportable is not True:
            return None
        snapshot_id = str(await source_connection.fetchval("SELECT pg_catalog.pg_export_snapshot()") or "")
    except asyncpg.PostgresError as exc:
        raise _AcaSnapshotExportAbortedError("aca_snapshot_export_aborted") from exc
    except asyncpg.InterfaceError:
        return None
    return snapshot_id if _PG_SNAPSHOT_ID_RE.fullmatch(snapshot_id) else None


async def _run_aca_sharded_streams(
    source_connection,
    query: str,
    wanted_rows: list[tuple[int, int, int, int]],
    native_capture,
    first_descriptor,
    shard_count: int,
    *,
    snapshot_id: str,
    extra_settings: tuple[tuple[str, str], ...] = (),
) -> int:
    from process.registry_imported_source_inventory import native_imported_source_reader

    shards = _partition_aca_shards(wanted_rows, shard_count)
    shard_ids = [native_capture.open_shard() for _ in shards]

    async def _run_extra_shard(idx: int) -> int:
        async with native_imported_source_reader(snapshot_id=snapshot_id) as extra_conn:
            await require_native_source_head(extra_conn, first_descriptor)
            return await _stream_aca_shard(
                extra_conn, query, shards[idx], native_capture, shard_ids[idx], extra_settings=extra_settings
            )

    tasks = [
        asyncio.create_task(
            _stream_aca_shard(
                source_connection, query, shards[0], native_capture, shard_ids[0], extra_settings=extra_settings
            )
        ),
        *[asyncio.create_task(_run_extra_shard(idx)) for idx in range(1, len(shards))],
    ]
    try:
        shard_counts = await asyncio.gather(*(asyncio.shield(task) for task in tasks))
    except BaseException:
        await _drain_cancelled_tasks(tasks)
        raise
    return sum(shard_counts)


async def _resolve_aca_stream_plan(
    source_connection, namespace: str, wanted_count: int, *, allow_sharding: bool = True
) -> tuple[int, str | None, tuple[tuple[str, str], ...]]:
    from process.registry_imported_source_inventory import (
        current_source_reader_concurrency,
        native_imported_source_reader,
    )

    scan_profile = await _inspect_aca_raw_scan_profile(source_connection, namespace)
    reader_concurrency = current_source_reader_concurrency() if allow_sharding else 1
    shard_count, extra_settings = _choose_aca_stream_plan(scan_profile, wanted_count, reader_concurrency)
    snapshot_id = (
        await _try_export_aca_snapshot_id(source_connection, native_imported_source_reader) if shard_count > 1 else None
    )
    if snapshot_id is None:
        shard_count = 1
    return shard_count, snapshot_id, extra_settings


async def _stream_aca_batch_unsorted_native(
    source_connection, missing_specs, namespace: str, capture_cls, *, allow_sharding: bool = True
):
    """Stream compact unsorted (ord, npi) rows into Rust AcaSortedCapture with adaptive scan/sharding."""
    import time

    from process.registry_network_import_progress import log_substep_elapsed

    started = time.monotonic()
    slot_source_keys, wanted_rows = _build_aca_ordinal_selectors(missing_specs)
    shard_count, snapshot_id, extra_settings = await _resolve_aca_stream_plan(
        source_connection, namespace, len(wanted_rows), allow_sharding=allow_sharding
    )
    query = _aca_compact_unsorted_query(namespace)
    native_capture = capture_cls(slot_source_keys, _MAX_CAPTURE_BYTES, _BATCH_SPOOL_MAX_BYTES)
    holder = _ACASortedCaptureHolder(native_capture, len(missing_specs))
    try:
        if shard_count <= 1:
            shard_id = native_capture.open_shard()
            parsed_total = await _stream_aca_shard(
                source_connection, query, wanted_rows, native_capture, shard_id, extra_settings=extra_settings
            )
        else:
            assert snapshot_id is not None
            parsed_total = await _run_aca_sharded_streams(
                source_connection,
                query,
                wanted_rows,
                native_capture,
                missing_specs[0].descriptor,
                shard_count,
                snapshot_id=snapshot_id,
                extra_settings=extra_settings,
            )
        summaries, input_rows, unique_rows = await drain_operation(
            asyncio.to_thread(native_capture.finish), preserve_cancellation=True
        )
        if int(input_rows) != parsed_total or sum(summary[0] for summary in summaries) != int(unique_rows):
            raise ValueError("registry_native_provider_copy_changed")
        holder.populate_readers()
    except BaseException:
        holder.close_all()
        raise
    log_substep_elapsed(
        "aca_batch_stream",
        time.monotonic() - started,
        metrics={
            "slots": len(missing_specs),
            "wanted_keys": len(wanted_rows),
            "input_rows": int(input_rows),
            "unique_rows": int(unique_rows),
            "shards": shard_count,
        },
    )
    return holder, summaries


async def _stream_aca_batch(source_connection, missing_specs, *, allow_sharding: bool = True):
    """Stream all uncached ACA issuer-year provider facts in a single mrf.plan_npi_raw scan."""
    await require_native_source_head(source_connection, missing_specs[0].descriptor)
    namespace = storage_identifier(missing_specs[0].descriptor["input"]["schema_name"])
    capture_cls = _native_extension_class("AcaSortedCapture")
    if capture_cls is not None:
        return await _stream_aca_batch_unsorted_native(
            source_connection, missing_specs, namespace, capture_cls, allow_sharding=allow_sharding
        )
    return await _stream_aca_batch_legacy_ordered(source_connection, missing_specs, namespace)


async def _load_existing_native_schemas(capture_transaction, specs):
    """Batch-check pg_namespace for already-committed native capture schemas."""
    if not specs:
        return {}, []
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    schema_names = [spec.schema for spec in specs]
    reused_by_index, missing_specs = {}, []
    async with capture_transaction() as writer:
        existing_entries = await writer.fetch(
            "SELECT n.nspname,"
            "CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 "
            "THEN obj_description(n.oid,'pg_namespace') END AS metadata "
            "FROM pg_namespace n WHERE n.nspname=ANY($1::text[])",
            schema_names,
        )
        metadata_by_schema = {entry["nspname"]: entry["metadata"] for entry in existing_entries}
        for spec in specs:
            if spec.schema in metadata_by_schema:
                pin = _decode_existing_native_recipe(
                    metadata_by_schema[spec.schema], spec.source_data, spec.coordinates, spec.descriptor
                )
                pin.__post_init__()
                reused_by_index[spec.original_index] = (RegistrySourceMembershipRecipe(pin, spec.coordinates), False)
            else:
                missing_specs.append(spec)
    return reused_by_index, missing_specs


def _group_aca_commit_batches(work_entries, *, max_writers: int = 1):
    """Pack ACA commit entries descending by row count across balanced bounded multi-schema batches."""
    ordered_entries = sorted(work_entries, key=lambda entry: int(entry[2][0]), reverse=True)
    if not ordered_entries:
        return []
    writers = max(1, int(max_writers))
    batch_schema_cap = min(_ACA_COMMIT_BATCH_MAX_SCHEMAS, max(1, (len(ordered_entries) + writers - 1) // writers))
    batches: list[list] = [[] for _ in range(min(writers, len(ordered_entries)))]
    loads: list[int] = [0] * len(batches)
    for entry in ordered_entries:
        entry_rows = int(entry[2][0])
        chosen_idx = None
        for idx, batch in enumerate(batches):
            if len(batch) >= batch_schema_cap:
                continue
            if batch and loads[idx] + entry_rows > _ACA_COMMIT_BATCH_MAX_ROWS:
                continue
            if chosen_idx is None or loads[idx] < loads[chosen_idx]:
                chosen_idx = idx
        if chosen_idx is None:
            batches.append([entry])
            loads.append(entry_rows)
        else:
            batches[chosen_idx].append(entry)
            loads[chosen_idx] += entry_rows
    loaded_batches = [(load, batch) for load, batch in zip(loads, batches, strict=True) if batch]
    loaded_batches.sort(key=lambda pair: pair[0], reverse=True)
    return [batch for _load, batch in loaded_batches]


def _close_spool_entries(entries) -> None:
    for _spec, slot_spool, _summary in entries:
        if slot_spool.spool is not None:
            with suppress(Exception):
                slot_spool.spool.close()


async def _fetch_existing_schemas_in_tx(writer, batch_entries) -> dict[str, str | None]:
    schema_names = [spec.schema for spec, _spool, _summary in batch_entries if hasattr(spec, "schema")]
    if not schema_names or not hasattr(writer, "fetch"):
        return {}
    rows = await writer.fetch(
        "SELECT n.nspname,"
        "CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 "
        "THEN obj_description(n.oid,'pg_namespace') END AS metadata "
        "FROM pg_namespace n WHERE n.nspname=ANY($1::text[])",
        schema_names,
    )
    return {row["nspname"]: row["metadata"] for row in rows}


async def _commit_one_single_entry_with_recovery(
    capture_transaction, spec, slot_spool, summary, *, owner_role, runtime_roles
):
    try:
        async with capture_transaction() as writer:
            reused = await _try_reuse_existing_native_spec(writer, spec)
            if reused is not None:
                return reused
            return await _commit_provider_fact_capture(
                writer, spec, slot_spool.spool, summary, owner_role=owner_role, runtime_roles=runtime_roles
            )
    except Exception as exc:
        if not _is_duplicate_schema_error(exc):
            raise
        async with capture_transaction() as writer:
            reused = await _try_reuse_existing_native_spec(writer, spec)
            if reused is not None:
                return reused
        raise


async def _run_aca_batch_tx(capture_transaction, batch_entries, *, owner_role, runtime_roles) -> dict[int, tuple]:
    from process.network_phase_transactions import optional_build_settings_scope
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

    committed_by_index: dict[int, tuple] = {}
    async with capture_transaction() as writer:
        existing_by_schema = await _fetch_existing_schemas_in_tx(writer, batch_entries)
        async with optional_build_settings_scope(writer, extra_settings=_ACA_CAPTURE_INDEX_SETTINGS):
            for spec, slot_spool, summary in batch_entries:
                schema_name = getattr(spec, "schema", None)
                if schema_name is not None and schema_name in existing_by_schema:
                    pin = _decode_existing_native_recipe(
                        existing_by_schema[schema_name], spec.source_data, spec.coordinates, spec.descriptor
                    )
                    await require_native_provider_capture(writer, pin, verify_content=False)
                    committed_by_index[spec.original_index] = (
                        RegistrySourceMembershipRecipe(pin, spec.coordinates),
                        False,
                    )
                    continue
                committed_by_index[spec.original_index] = await _commit_provider_fact_capture(
                    writer,
                    spec,
                    slot_spool.spool,
                    summary,
                    owner_role=owner_role,
                    runtime_roles=runtime_roles,
                    settings_preapplied=True,
                )
    return committed_by_index


async def _commit_aca_batch_group(capture_transaction, batch_entries, prepared_by_index, *, owner_role, runtime_roles):
    try:
        try:
            committed_by_index = await _run_aca_batch_tx(
                capture_transaction, batch_entries, owner_role=owner_role, runtime_roles=runtime_roles
            )
            prepared_by_index.update(committed_by_index)
        except Exception as exc:
            if not _is_duplicate_schema_error(exc):
                raise
            for spec, slot_spool, summary in batch_entries:
                prepared_by_index[spec.original_index] = await _commit_one_single_entry_with_recovery(
                    capture_transaction, spec, slot_spool, summary, owner_role=owner_role, runtime_roles=runtime_roles
                )
    finally:
        _close_spool_entries(batch_entries)


async def _commit_aca_batch_spools(
    capture_transaction, work_entries, prepared_by_index, *, owner_role, runtime_roles, max_writers
):
    """Commit demuxed ACA provider_fact spools using LPT-ordered bounded multi-schema transactions."""
    batches = _group_aca_commit_batches(work_entries, max_writers=max_writers)
    if not batches:
        return
    worker_count = min(max(1, int(max_writers)), len(batches))
    if worker_count <= 1:
        for batch_entries in batches:
            await _commit_aca_batch_group(
                capture_transaction,
                batch_entries,
                prepared_by_index,
                owner_role=owner_role,
                runtime_roles=runtime_roles,
            )
        return
    pending_batches = list(reversed(batches))

    async def _worker():
        while pending_batches:
            batch_entries = pending_batches.pop()
            await _commit_aca_batch_group(
                capture_transaction,
                batch_entries,
                prepared_by_index,
                owner_role=owner_role,
                runtime_roles=runtime_roles,
            )

    tasks = [asyncio.create_task(_worker()) for _ in range(worker_count)]
    try:
        await asyncio.gather(*(asyncio.shield(task) for task in tasks))
    except BaseException:
        pending_batches.clear()
        await _drain_cancelled_tasks(tasks)
        for batch_entries in batches:
            _close_spool_entries(batch_entries)
        raise


async def prepare_aca_native_provider_batch(
    capture_transaction, indexed_descriptors, *, owner_role, runtime_roles, max_writers=1
):
    """Capture a group of ACA descriptors sharing one MRF edition in a single source scan."""
    if not indexed_descriptors:
        return {}
    from process.registry_imported_source_inventory import native_imported_source_reader

    specs = []
    for original_index, descriptor in indexed_descriptors:
        source_data = native_provider_source_data(descriptor)
        schema = PREFIX + uuid5(_NAMESPACE, digest(source_data)).hex
        coordinates = RegistryNetworkSourceCoordinates(**descriptor["coordinates"])
        specs.append(_NativeCaptureSpec(original_index, descriptor, source_data, schema, coordinates))
    prepared_by_index, missing_specs = await _load_existing_native_schemas(capture_transaction, specs)
    if not missing_specs:
        return prepared_by_index
    demuxer = None
    try:
        try:
            async with native_imported_source_reader() as source_connection:
                demuxer, summaries = await _stream_aca_batch(source_connection, missing_specs)
        except _AcaSnapshotExportAbortedError:
            async with native_imported_source_reader() as source_connection:
                demuxer, summaries = await _stream_aca_batch(source_connection, missing_specs, allow_sharding=False)
        work_entries = list(zip(missing_specs, demuxer.spools, summaries, strict=True))
        await _commit_aca_batch_spools(
            capture_transaction,
            work_entries,
            prepared_by_index,
            owner_role=owner_role,
            runtime_roles=runtime_roles,
            max_writers=max_writers,
        )
    finally:
        if demuxer is not None:
            demuxer.close_all()
    return prepared_by_index


async def require_native_provider_capture(connection, pin, *, verify_content=True):
    """Verify the selected named data and its content, without database/role identity checks."""
    pin.__post_init__()
    encoded = await connection.fetchval(
        "SELECT CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 THEN obj_description(n.oid,'pg_namespace') END "
        "FROM pg_namespace n WHERE n.nspname=$1",
        pin.capture["schema_name"],
    )
    if (
        type(encoded) is not str
        or not encoded.startswith(CONTRACT + ":")
        or json.loads(encoded[len(CONTRACT) + 1 :]) != pin.capture
    ):
        raise ValueError("registry_native_provider_capture_changed")
    if not verify_content:
        return
    schema = storage_identifier(pin.capture["schema_name"])
    rows, content = await provider_content(
        connection, f'SELECT source_key,npi FROM {schema}.provider_fact ORDER BY source_key COLLATE "C",npi'
    )
    if (rows, content) != (pin.capture["rows"], pin.capture["content_sha256"]):
        raise ValueError("registry_native_provider_capture_changed")


async def _catalog_descriptor(connection, pin, scope, control_schema, *, catalog_schema_by_generation=None):
    cache_key = (control_schema, scope.metadata_generation)
    catalog_schema = catalog_schema_by_generation.get(cache_key) if catalog_schema_by_generation is not None else None
    if catalog_schema is None:
        catalog_entry = await connection.fetchrow(
            f"SELECT schema_name FROM {storage_identifier(control_schema)}.registry_fhir_catalog_snapshot WHERE metadata_generation=$1",
            scope.metadata_generation,
        )
        if catalog_entry is None:
            raise ValueError("registry_native_provider_catalog_unavailable")
        catalog_schema = catalog_entry["schema_name"]
        if catalog_schema_by_generation is not None:
            catalog_schema_by_generation[cache_key] = catalog_schema
    encoded = await connection.fetchval(
        f"SELECT descriptor_json::text FROM {storage_identifier(catalog_schema)}.registry_fhir_catalog_source WHERE source_generation=$1",
        pin.catalog_generation,
    )
    descriptor = validate_native_catalog_descriptor(json.loads(encoded))
    if descriptor["coordinates"] != dict(
        zip(pin.coordinates.__dataclass_fields__, pin.coordinates.sql_parameters, strict=True)
    ):
        raise ValueError("registry_native_provider_catalog_changed")
    return descriptor


async def verify_native_provider_source(pin, descriptor):
    """Independently reread the native committed input, rather than trusting a producer fact table."""
    from process.registry_imported_source_inventory import native_imported_source_reader

    if native_provider_source_data(descriptor) != pin.capture["source_data"]:
        raise ValueError("registry_native_provider_source_changed")
    async with native_imported_source_reader() as source:
        await require_native_source_head(source, descriptor)
        query, parameters = native_provider_query(descriptor)
        rows, content = await provider_content(source, query, parameters)
    if (rows, content) != (pin.capture["rows"], pin.capture["content_sha256"]):
        raise ValueError("registry_native_provider_source_changed")


def _native_mapping_selection(descriptor):
    definitions = native_network_definitions(descriptor)
    keys = list(definitions)
    checksums = [definition.get("checksum") for definition in definitions.values()]
    selected = (
        "SELECT wanted.source_key,approved.network_id FROM approved_network_bindings approved "
        "JOIN unnest($8::text[],$9::bigint[]) wanted(source_key,checksum) ON "
        "(approved.source_scope->>'checksum_network')::bigint=wanted.checksum "
        "WHERE approved.source_scope->>'source_generation'=$10"
        if descriptor["coordinates"]["source_system"] == "aca"
        else "SELECT ($8::text[])[1] AS source_key,network_id FROM approved_network_bindings "
        "WHERE source_scope->>'source_generation'=$10 AND $9::bigint[] IS NOT NULL"
    )
    return keys, checksums, selected


@dataclass(frozen=True)
class RetainedNativeProviderCaptures:
    """One pass's indexed data identities, resolved from its pinned published inventory."""

    source_manifest: object
    capture_keys: frozenset


def _native_capture_key(pin):
    return (pin.generation_id, *pin.coordinates.sql_parameters)


async def load_retained_native_provider_captures(connection, source_manifest, control_schema):
    """Resolve and validate the complete predecessor inventory once for this pass."""
    from process.registry_source_recipe_store import resolve_retained_registry_source_recipes

    previous = (
        ()
        if source_manifest is None
        else await resolve_retained_registry_source_recipes(connection, source_manifest, control_schema=control_schema)
    )
    capture_keys = frozenset(
        _native_capture_key(recipe.source_pin)
        for recipe in previous
        if type(recipe.source_pin) is PinnedNativeProviderMembershipSource
    )
    return RetainedNativeProviderCaptures(source_manifest, capture_keys)


def _has_retained_native_capture(pin, retained_captures, source_manifest):
    if (
        type(retained_captures) is not RetainedNativeProviderCaptures
        or retained_captures.source_manifest != source_manifest
    ):
        raise ValueError("registry_native_provider_predecessor_changed")
    return _native_capture_key(pin) in retained_captures.capture_keys


async def _native_provider_inputs(
    connection,
    pin,
    catalog_scope,
    control_schema,
    source_manifest,
    retained_captures,
    should_verify,
    *,
    catalog_schema_by_generation=None,
):
    descriptor = await _catalog_descriptor(
        connection, pin, catalog_scope, control_schema, catalog_schema_by_generation=catalog_schema_by_generation
    )
    if native_provider_source_data(descriptor) != pin.capture["source_data"]:
        raise ValueError("registry_native_provider_source_changed")
    if retained_captures is None:
        retained_captures = await load_retained_native_provider_captures(connection, source_manifest, control_schema)
    has_retained_capture = _has_retained_native_capture(pin, retained_captures, source_manifest)
    await require_native_provider_capture(connection, pin, verify_content=False)
    if should_verify and not has_retained_capture:
        await verify_native_provider_source(pin, descriptor)
    return descriptor


def is_native_provider_batch(relation):
    """Recognize a connection-local provider mapping batch before interpolating its name."""
    return (
        type(relation) is str and re.fullmatch(r'pg_temp\."native_provider_batch_[0-9a-f]{32}"', relation) is not None
    )


def is_native_provider_spool(relation):
    """Recognize an in-process sorted provider-only spool token."""
    return type(relation) is str and _SPOOL_RELATION_PATTERN.fullmatch(relation) is not None


@dataclass
class ProviderOnlySpoolBundle:
    """In-process sorted provider-only spool and recovery metadata owned by one native staging build."""

    token: str
    spool: Any
    native_recipes: tuple
    clean_native_triples: tuple[tuple[int, str, int], ...] = ()
    ingested_relations: set[str] = field(default_factory=set)
    is_clean_rebuilt: bool = False
    _is_closed: bool = False

    def close(self) -> None:
        """Close the backing Rust spool idempotently."""
        if not self._is_closed:
            self._is_closed = True
            self.spool.close()


def native_provider_batch_keys(relation):
    """Return the producer-owned recipe lookup belonging to this mapped evidence batch."""
    if not is_native_provider_batch(relation):
        raise ValueError("registry_native_provider_stage_invalid")
    return relation[:-1] + '_keys"'


async def _record_native_provider_batch_keys(connection, relation, stages):
    recipe_keys = [bytes.fromhex(native.recipe_sha256) for native in stages]
    status = await connection.execute(
        f"CREATE TEMP TABLE {native_provider_batch_keys(relation)} AS "
        "SELECT (ordinal-1)::integer AS source_slot,recipe_sha256 FROM unnest($1::bytea[]) "
        "WITH ORDINALITY AS recipe(recipe_sha256,ordinal)",
        recipe_keys,
    )
    if status != f"SELECT {len(recipe_keys)}":
        raise ValueError("registry_native_provider_stage_invalid")


@asynccontextmanager
async def _native_mapping_table(connection, *, shared=False):
    """Keep producer evidence on this connection across the approval and copy transactions."""
    prefix = "native_provider_batch_" if shared else "native_provider_mapped_"
    relation = "pg_temp." + storage_identifier(prefix + uuid4().hex)
    scope = ", source_slot integer NOT NULL" if shared else ""
    async with connection.transaction():
        await connection.execute(
            f"CREATE TEMP TABLE {relation}(network_id integer,provider_system text,provider_id text,evidence_id text{scope})"
        )
        yield relation


async def _map_native_provider_facts(connection, bindings, selected, name, capture, arguments, source_slot):
    """Insert admitted facts and hash their selected networks from the same scoped binding result."""
    result = await connection.fetchrow(
        "WITH "
        + bindings
        # Facts are unique per (source_key,npi), so distinct pairs here keep the fact rows distinct without a sort.
        + ", selected AS MATERIALIZED (SELECT DISTINCT * FROM ("
        + selected
        + ") candidates WHERE NOT (SELECT invalid FROM binding_check)), mapped AS (INSERT INTO "
        + name
        + " SELECT selected.network_id,'npi',fact.npi::text,encode(sha256(convert_to(jsonb_build_array($11::text,"
        "fact.source_key,'npi',fact.npi::text,selected.network_id)::text,'UTF8')),'hex')"
        + (", $12::integer" if source_slot is not None else "")
        + f" FROM {capture} fact JOIN selected USING(source_key) WHERE {valid_npi_sql('fact.npi')}) "
        "SELECT invalid,(SELECT encode(sha256(convert_to(coalesce(jsonb_agg(DISTINCT jsonb_build_array(source_key,network_id) "
        "ORDER BY jsonb_build_array(source_key,network_id))::text,'[]'),'UTF8')),'hex') FROM selected) AS mapping FROM binding_check",
        *arguments,
        *((source_slot,) if source_slot is not None else ()),
    )
    require_valid_catalog_bindings(result["invalid"])
    return result["mapping"]


async def rebuild_native_provider_stage(
    connection,
    recipe,
    approved,
    *,
    catalog_scope,
    control_schema,
    verify_source=False,
    source_manifest=None,
    retained_captures=None,
):
    """Build a standalone mapped table and roll back its allocation on any error."""
    async with _native_mapping_table(connection) as relation:
        return await _project_native_provider(
            connection,
            recipe,
            approved,
            (relation, None),
            (catalog_scope, control_schema),
            verify_source=verify_source,
            source_manifest=source_manifest,
            retained_captures=retained_captures,
        )


async def _project_native_provider(
    connection,
    recipe,
    approved,
    mapping_target,
    scope,
    *,
    verify_source,
    source_manifest,
    retained_captures,
):
    """Write one exact source and return its mapping and capture identity."""
    from process.registry_source_recipe_store import canonical_registry_source_recipes

    relation, source_slot = mapping_target
    if len(scope) == 3:
        catalog_scope, control_schema, catalog_schema_by_generation = scope
    else:
        catalog_scope, control_schema = scope
        catalog_schema_by_generation = None
    pin = recipe.source_pin
    if type(pin) is not PinnedNativeProviderMembershipSource:
        raise ValueError("registry_native_provider_pin_invalid")
    descriptor = await _native_provider_inputs(
        connection,
        pin,
        catalog_scope,
        control_schema,
        source_manifest,
        retained_captures,
        verify_source,
        catalog_schema_by_generation=catalog_schema_by_generation,
    )
    bindings = await published_catalog_binding_query(
        connection, catalog_scope, approved, recipe.binding_coordinates, descriptor, control_schema=control_schema
    )
    keys, checksums, selected = _native_mapping_selection(descriptor)
    arguments = (
        approved.approved_revision,
        *pin.coordinates.sql_parameters,
        keys,
        checksums,
        pin.catalog_generation,
        pin.generation_id,
    )
    capture = storage_identifier(pin.capture["schema_name"]) + ".provider_fact"
    recipe_hash = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
    mapping = await _map_native_provider_facts(
        connection, bindings, selected, relation, capture, arguments, source_slot
    )
    return NativeProviderStage(
        recipe_hash,
        pin.generation_id,
        pin.catalog_generation,
        mapping,
        relation,
        pin.capture["rows"],
        catalog_scope,
        source_manifest,
    )


async def _load_batch_native_descriptors(connection, native_recipes, catalog_scope, control_schema):
    """Fetch and validate all native catalog descriptors in one SQL query."""
    catalog_entry = await connection.fetchrow(
        f"SELECT schema_name FROM {storage_identifier(control_schema)}.registry_fhir_catalog_snapshot "
        "WHERE metadata_generation=$1",
        catalog_scope.metadata_generation,
    )
    if catalog_entry is None:
        raise ValueError("registry_native_provider_catalog_unavailable")
    catalog_schema = catalog_entry["schema_name"]
    generations = list({recipe.source_pin.catalog_generation for recipe in native_recipes})
    stored_entries = await connection.fetch(
        f"SELECT source_generation,descriptor_json::text AS encoded "
        f"FROM {storage_identifier(catalog_schema)}.registry_fhir_catalog_source "
        "WHERE source_generation=ANY($1::text[])",
        generations,
    )
    encoded_by_generation = {entry["source_generation"]: entry["encoded"] for entry in stored_entries}
    descriptors = []
    for recipe in native_recipes:
        pin = recipe.source_pin
        if type(pin) is not PinnedNativeProviderMembershipSource:
            raise ValueError("registry_native_provider_pin_invalid")
        pin.__post_init__()
        encoded = encoded_by_generation.get(pin.catalog_generation)
        if encoded is None:
            raise ValueError("registry_native_provider_catalog_changed")
        descriptor = validate_native_catalog_descriptor(json.loads(encoded))
        expected_by_field = dict(zip(pin.coordinates.__dataclass_fields__, pin.coordinates.sql_parameters, strict=True))
        if descriptor["coordinates"] != expected_by_field:
            raise ValueError("registry_native_provider_catalog_changed")
        if native_provider_source_data(descriptor) != pin.capture["source_data"]:
            raise ValueError("registry_native_provider_source_changed")
        descriptors.append(descriptor)
    return descriptors


async def _verify_batch_native_captures(
    connection, native_recipes, descriptors, *, verify_source, source_manifest, retained_captures
):
    """Batch-check schema comments for all native captures and verify unretained sources when requested."""
    schema_names = list({recipe.source_pin.capture["schema_name"] for recipe in native_recipes})
    metadata_entries = await connection.fetch(
        "SELECT n.nspname,"
        "CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 "
        "THEN obj_description(n.oid,'pg_namespace') END AS metadata "
        "FROM pg_namespace n WHERE n.nspname=ANY($1::text[])",
        schema_names,
    )
    metadata_by_schema = {entry["nspname"]: entry["metadata"] for entry in metadata_entries}
    for recipe, descriptor in zip(native_recipes, descriptors, strict=True):
        pin = recipe.source_pin
        encoded = metadata_by_schema.get(pin.capture["schema_name"])
        if (
            type(encoded) is not str
            or not encoded.startswith(CONTRACT + ":")
            or json.loads(encoded[len(CONTRACT) + 1 :]) != pin.capture
        ):
            raise ValueError("registry_native_provider_capture_changed")
        has_retained = _has_retained_native_capture(pin, retained_captures, source_manifest)
        if verify_source and not has_retained:
            await verify_native_provider_source(pin, descriptor)


def _build_batch_binding_arguments(native_recipes, descriptors):
    """Build unnest column arrays for the batched native binding resolution query."""
    coord_columns = tuple([] for _ in range(8))
    wanted_columns = tuple([] for _ in range(4))
    for slot, (recipe, descriptor) in enumerate(zip(native_recipes, descriptors, strict=True)):
        pin = recipe.source_pin
        slot_values = (slot, *pin.coordinates.sql_parameters, pin.catalog_generation)
        for col_list, entry_val in zip(coord_columns, slot_values, strict=True):
            col_list.append(entry_val)
        is_aca = descriptor["coordinates"]["source_system"] == "aca"
        for source_key, definition in native_network_definitions(descriptor).items():
            for col_list, entry_val in zip(
                wanted_columns, (slot, source_key, definition.get("checksum"), is_aca), strict=True
            ):
                col_list.append(entry_val)
    return (*coord_columns, *wanted_columns)


async def _resolve_batch_native_bindings(
    connection, native_recipes, descriptors, approved, catalog_scope, control_schema
):
    """Resolve approved (slot, source_key, network_id) triples and mapping hashes in one SQL pass."""
    control, catalog = await resolve_published_catalog_batch(
        connection,
        catalog_scope,
        approved,
        [(recipe.binding_coordinates, desc) for recipe, desc in zip(native_recipes, descriptors, strict=True)],
        control_schema=control_schema,
    )
    arguments = _build_batch_binding_arguments(native_recipes, descriptors)
    query = batch_native_binding_sql(control, catalog, catalog_scope.metadata_generation)
    async with optional_build_settings_scope(connection):
        binding_summary = await connection.fetchrow(query, approved.approved_revision, *arguments)
    require_valid_catalog_bindings(binding_summary["invalid"])
    return json.loads(binding_summary["selected_json"]), json.loads(binding_summary["hashes_json"])


async def _copy_mapped_native_facts_rust(connection, relation, native_recipes, selected_triples, mapper_cls):
    """Stream native provider_fact tables through Rust NativeProviderFactMapper and COPY to pg_temp."""
    mapper = mapper_cls(True)
    active_slots = set()
    for slot, source_key, network_id in selected_triples:
        mapper.register_binding(slot, source_key, network_id, native_recipes[slot].source_pin.generation_id)
        active_slots.add(slot)
    ordered_slots = sorted(active_slots)
    bare_table = relation.removeprefix('pg_temp."').removesuffix('"')
    for offset in range(0, len(ordered_slots), _FACT_STREAM_SCHEMA_CHUNK):
        chunk_slots = ordered_slots[offset : offset + _FACT_STREAM_SCHEMA_CHUNK]
        union_sql = " UNION ALL ".join(
            f"SELECT {slot}::integer AS source_slot,source_key,npi "
            f"FROM {storage_identifier(native_recipes[slot].source_pin.capture['schema_name'])}.provider_fact"
            for slot in chunk_slots
        )
        mapper.begin_stream()
        async with optional_build_settings_scope(connection):
            await copy_from_query_to_consumer(connection, union_sql, consume=mapper.feed_copy_bytes)

        async def _await_drain(task):
            return await task

        pending_drain = asyncio.create_task(asyncio.to_thread(mapper.drain_copy_batch, _FACT_DRAIN_BATCH_ROWS))
        try:
            while True:
                current_task = pending_drain
                pending_drain = None
                copy_bytes, batch_rows = await drain_operation(_await_drain(current_task), preserve_cancellation=True)
                if not batch_rows:
                    break
                pending_drain = asyncio.create_task(asyncio.to_thread(mapper.drain_copy_batch, _FACT_DRAIN_BATCH_ROWS))
                status = await drain_operation(
                    connection.copy_to_table(
                        bare_table,
                        schema_name="pg_temp",
                        columns=_FACT_COPY_COLUMNS,
                        source=copy_bytes_chunks(copy_bytes),
                        format="binary",
                    ),
                    preserve_cancellation=True,
                )
                copy_bytes = None
                if status != f"COPY {batch_rows}":
                    raise ValueError("registry_native_provider_copy_changed")
        finally:
            if pending_drain is not None:
                from contextlib import suppress

                with suppress(BaseException):
                    await drain_operation(_await_drain(pending_drain), preserve_cancellation=True)


async def _insert_mapped_native_facts_sql(connection, relation, native_recipes, selected_triples):
    """SQL fallback inserting mapped native provider facts when the Rust mapper is unavailable."""
    pairs_by_slot = {}
    for slot, source_key, network_id in selected_triples:
        pairs_by_slot.setdefault(slot, []).append((source_key, network_id))
    async with optional_build_settings_scope(connection):
        for slot, pairs in sorted(pairs_by_slot.items()):
            pin = native_recipes[slot].source_pin
            capture = storage_identifier(pin.capture["schema_name"]) + ".provider_fact"
            await connection.execute(
                f"INSERT INTO {relation} "
                "SELECT sel.network_id,'npi',fact.npi::text,"
                "encode(sha256(convert_to(jsonb_build_array($3::text,fact.source_key,'npi',"
                "fact.npi::text,sel.network_id)::text,'UTF8')),'hex'),$4::integer "
                f"FROM {capture} fact JOIN unnest($1::text[],$2::integer[]) sel(source_key,network_id) "
                f"USING(source_key) WHERE {valid_npi_sql('fact.npi')}",
                [pair[0] for pair in pairs],
                [pair[1] for pair in pairs],
                pin.generation_id,
                slot,
            )


async def _project_native_provider_batch(
    connection,
    native_recipes,
    approved,
    relation,
    read_context,
    *,
    control_schema,
    verify_source,
    retained_captures,
):
    """Batch-validate and project all native recipes into the shared pg_temp batch relation."""
    from process.registry_source_recipe_store import canonical_registry_source_recipes

    catalog_scope = read_context.source_witness_runtime.catalog_bindings
    source_manifest = read_context.source_manifest
    descriptors = await _load_batch_native_descriptors(connection, native_recipes, catalog_scope, control_schema)
    await _verify_batch_native_captures(
        connection,
        native_recipes,
        descriptors,
        verify_source=verify_source,
        source_manifest=source_manifest,
        retained_captures=retained_captures,
    )
    selected_triples, hashes_by_slot = await _resolve_batch_native_bindings(
        connection, native_recipes, descriptors, approved, catalog_scope, control_schema
    )
    if selected_triples:
        mapper_cls = _native_extension_class("NativeProviderFactMapper")
        if mapper_cls is not None and hasattr(connection, "copy_from_query") and hasattr(connection, "copy_to_table"):
            await _copy_mapped_native_facts_rust(connection, relation, native_recipes, selected_triples, mapper_cls)
        else:
            await _insert_mapped_native_facts_sql(connection, relation, native_recipes, selected_triples)
    mapped_stages = []
    for slot, recipe in enumerate(native_recipes):
        pin = recipe.source_pin
        recipe_hash = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
        mapping_sha256 = hashes_by_slot.get(str(slot), _EMPTY_MAPPING_SHA256)
        mapped_stages.append(
            NativeProviderStage(
                recipe_hash,
                pin.generation_id,
                pin.catalog_generation,
                mapping_sha256,
                relation,
                pin.capture["rows"],
                catalog_scope,
                source_manifest,
            )
        )
        await network_source_mapped(batch=True)
    return mapped_stages


_DEFAULT_PROJECT_NATIVE_PROVIDER = _project_native_provider


def _can_batch_native_provider_stages(connection):
    """Use batched binding resolution and streaming COPY unless a caller patched per-source projection."""
    return _project_native_provider is _DEFAULT_PROJECT_NATIVE_PROVIDER and hasattr(connection, "fetchrow")


async def _project_native_provider_serial(
    connection, native_recipes, approved, relation, read_context, *, control_schema, verify_source, retained_captures
):
    """Fallback per-source projection used when tests replace _project_native_provider."""
    mapped_stages = []
    catalog_schema_by_generation = {}
    for source_slot, recipe in enumerate(native_recipes):
        mapped_stages.append(
            await _project_native_provider(
                connection,
                recipe,
                approved,
                (relation, source_slot),
                (read_context.source_witness_runtime.catalog_bindings, control_schema, catalog_schema_by_generation),
                verify_source=verify_source,
                source_manifest=read_context.source_manifest,
                retained_captures=retained_captures,
            )
        )
        await network_source_mapped(batch=True)
    return mapped_stages


@dataclass(frozen=True, slots=True)
class _NativeStreamJob:
    slots: tuple[int, ...]
    start_block: int | None = None
    end_block: int | None = None


async def _plan_native_fact_jobs(connection, native_recipes, active_slots: set[int]) -> list[_NativeStreamJob]:
    """Pack active native schemas into LPT-balanced full-schema and ctid-chunk stream jobs."""
    sorted_slots = sorted(
        active_slots, key=lambda slot: int(native_recipes[slot].source_pin.capture["rows"]), reverse=True
    )
    jobs: list[_NativeStreamJob] = []
    small_slots: list[int] = []
    for slot in sorted_slots:
        capture = native_recipes[slot].source_pin.capture
        row_count = int(capture["rows"])
        if row_count >= _LARGE_SCHEMA_ROWS:
            blocks = await _relation_block_count(
                connection, f"{storage_identifier(capture['schema_name'])}.provider_fact"
            )
            if blocks > _CTID_CHUNK_BLOCKS:
                for start_block in range(0, blocks, _CTID_CHUNK_BLOCKS):
                    next_block = start_block + _CTID_CHUNK_BLOCKS
                    jobs.append(_NativeStreamJob((slot,), start_block, next_block if next_block < blocks else None))
            else:
                jobs.append(_NativeStreamJob((slot,)))
        else:
            small_slots.append(slot)
    batch_slots: list[int] = []
    batch_rows = 0
    for slot in small_slots:
        row_count = int(native_recipes[slot].source_pin.capture["rows"])
        if batch_slots and (
            len(batch_slots) >= _FACT_STREAM_SCHEMA_CHUNK or batch_rows + row_count > _LARGE_SCHEMA_ROWS
        ):
            jobs.append(_NativeStreamJob(tuple(batch_slots)))
            batch_slots = []
            batch_rows = 0
        batch_slots.append(slot)
        batch_rows += row_count
    if batch_slots:
        jobs.append(_NativeStreamJob(tuple(batch_slots)))
    return jobs


async def _verify_worker_schema_captures(worker_conn, native_recipes, slots: tuple[int, ...]) -> None:
    """Verify frozen capture comments inside a worker snapshot before reading provider_fact."""
    schema_names = list({native_recipes[slot].source_pin.capture["schema_name"] for slot in slots})
    entries = await worker_conn.fetch(
        "SELECT n.nspname, "
        "CASE WHEN octet_length(obj_description(n.oid,'pg_namespace'))<=262144 "
        "THEN obj_description(n.oid,'pg_namespace') END AS metadata "
        "FROM pg_namespace n WHERE n.nspname=ANY($1::text[])",
        schema_names,
    )
    meta_by_schema = {entry["nspname"]: entry["metadata"] for entry in entries}
    for slot in slots:
        pin = native_recipes[slot].source_pin
        encoded = meta_by_schema.get(pin.capture["schema_name"])
        if (
            type(encoded) is not str
            or not encoded.startswith(CONTRACT + ":")
            or json.loads(encoded[len(CONTRACT) + 1 :]) != pin.capture
        ):
            raise ValueError("registry_native_provider_capture_changed")


def _native_stream_job_sql(native_recipes, job: _NativeStreamJob) -> str:
    if job.start_block is not None:
        slot = job.slots[0]
        ns = storage_identifier(native_recipes[slot].source_pin.capture["schema_name"])
        upper = "" if job.end_block is None else f" AND ctid < '({job.end_block},0)'::tid"
        return (
            f"SELECT {slot}::integer AS source_slot, source_key, npi "
            f"FROM ONLY {ns}.provider_fact WHERE ctid >= '({job.start_block},0)'::tid{upper}"
        )
    return " UNION ALL ".join(
        f"SELECT {slot}::integer AS source_slot, source_key, npi "
        f"FROM ONLY {storage_identifier(native_recipes[slot].source_pin.capture['schema_name'])}.provider_fact"
        for slot in job.slots
    )


async def _stream_one_native_job(worker_conn, worker_mapper, native_recipes, job: _NativeStreamJob, *, verify: bool):
    """Stream one job's provider_fact rows through worker_mapper into the shared sorted spool."""
    if verify:
        await _verify_worker_schema_captures(worker_conn, native_recipes, job.slots)
    query = _native_stream_job_sql(native_recipes, job)
    worker_mapper.begin_stream()

    def _consume_and_flush(packet) -> None:
        worker_mapper.feed_copy_bytes(packet)
        if worker_mapper.pending_len() >= _SPOOL_FLUSH_ROWS:
            worker_mapper.flush_into_spool(False)

    await copy_from_query_to_consumer(worker_conn, query, consume=_consume_and_flush)
    await drain_operation(asyncio.to_thread(worker_mapper.flush_into_spool, True), preserve_cancellation=True)


async def _cancel_and_drain_stream_tasks(tasks: list[asyncio.Task]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def stream_native_facts_into_spool(
    connection,
    spool,
    native_recipes,
    selected_triples,
    *,
    pool_factory=None,
    reset_bindings: bool = False,
) -> dict[int, int]:
    """Stream selected native provider facts in parallel into ProviderOnlySortedSpool."""
    if reset_bindings:
        spool.clear_bindings()
    active_slots: set[int] = set()
    for slot, source_key, network_id in selected_triples:
        spool.register_binding(slot, source_key, network_id, native_recipes[slot].source_pin.generation_id)
        active_slots.add(slot)
    if not active_slots:
        return {int(key): int(val) for key, val in spool.coarse_counts_by_network().items()}
    jobs = await _plan_native_fact_jobs(connection, native_recipes, active_slots)
    if pool_factory is None or len(jobs) <= 1:
        worker_mapper = spool.new_worker_mapper()
        async with optional_build_settings_scope(connection):
            for job in jobs:
                await _stream_one_native_job(connection, worker_mapper, native_recipes, job, verify=False)
        del worker_mapper
        return {int(key): int(val) for key, val in spool.coarse_counts_by_network().items()}

    job_queue: asyncio.Queue[_NativeStreamJob] = asyncio.Queue()
    for job in jobs:
        job_queue.put_nowait(job)
    worker_count = max(1, min(_PARALLEL_STREAM_WORKERS, len(jobs)))

    async def _worker(pool) -> None:
        worker_mapper = spool.new_worker_mapper()
        try:
            async with pool.acquire() as worker_conn:
                while True:
                    try:
                        job = job_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    async with worker_conn.transaction(isolation="repeatable_read", readonly=True):
                        await disable_coordinator_timeouts(worker_conn)
                        await _stream_one_native_job(worker_conn, worker_mapper, native_recipes, job, verify=True)
        finally:
            del worker_mapper

    async with pool_factory(max_workers=worker_count) as pool:
        tasks = [asyncio.create_task(_worker(pool)) for _ in range(worker_count)]
        try:
            await asyncio.gather(*(asyncio.shield(task) for task in tasks))
        except BaseException:
            await drain_operation(_cancel_and_drain_stream_tasks(tasks), preserve_cancellation=True)
            raise
    return {int(key): int(val) for key, val in spool.coarse_counts_by_network().items()}


def _partition_native_triples_for_carry(selected_triples, carry_plan):
    """Split selected native (slot, source_key, network_id) triples into active dirty vs skipped clean sets."""
    normalized_triples = [(int(slot), str(source_key), int(net_id)) for slot, source_key, net_id in selected_triples]
    if carry_plan is None:
        return normalized_triples, ()
    dirty_net_ids = carry_plan.dirty_network_ids
    active_triples = [triple for triple in normalized_triples if triple[2] in dirty_net_ids]
    clean_triples = tuple(triple for triple in normalized_triples if triple[2] not in dirty_net_ids)
    return active_triples, clean_triples


async def _build_spool_mapped_stages(native_recipes, hashes_by_slot, spool_token, catalog_scope, source_manifest):
    from process.registry_source_recipe_store import canonical_registry_source_recipes

    mapped_stages = []
    for slot, recipe in enumerate(native_recipes):
        pin = recipe.source_pin
        recipe_hash = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
        mapping_sha256 = hashes_by_slot.get(str(slot), _EMPTY_MAPPING_SHA256)
        mapped_stages.append(
            NativeProviderStage(
                recipe_hash,
                pin.generation_id,
                pin.catalog_generation,
                mapping_sha256,
                spool_token,
                pin.capture["rows"],
                catalog_scope,
                source_manifest,
            )
        )
        await network_source_mapped(batch=True)
    return mapped_stages


async def _project_native_provider_spool(
    connection,
    native_recipes,
    approved,
    read_context,
    *,
    control_schema,
    retained_captures,
    spool_cls,
):
    """Validate all native captures/bindings and stream dirty (or all) facts into ProviderOnlySortedSpool."""
    catalog_scope = read_context.source_witness_runtime.catalog_bindings
    source_manifest = read_context.source_manifest
    descriptors = await _load_batch_native_descriptors(connection, native_recipes, catalog_scope, control_schema)
    await _verify_batch_native_captures(
        connection,
        native_recipes,
        descriptors,
        verify_source=False,
        source_manifest=source_manifest,
        retained_captures=retained_captures,
    )
    selected_triples, hashes_by_slot = await _resolve_batch_native_bindings(
        connection, native_recipes, descriptors, approved, catalog_scope, control_schema
    )
    active_triples, clean_triples = _partition_native_triples_for_carry(
        selected_triples, getattr(read_context, "provider_only_carry", None)
    )
    spool_token = SPOOL_RELATION_PREFIX + uuid4().hex
    bundle = ProviderOnlySpoolBundle(spool_token, spool_cls(), tuple(native_recipes), clean_triples)
    try:
        native_po_counts = await stream_native_facts_into_spool(
            connection,
            bundle.spool,
            native_recipes,
            active_triples,
            pool_factory=current_worker_pool_factory(),
        )
    except BaseException:
        bundle.close()
        raise
    mapped_stages = await _build_spool_mapped_stages(
        native_recipes, hashes_by_slot, spool_token, catalog_scope, source_manifest
    )
    return mapped_stages, bundle, native_po_counts


def is_native_provider_spool_enabled(connection, *, verify_source: bool) -> bool:
    """Return True when native provider staging can stream into the in-process Rust sorted spool."""
    return (
        not verify_source
        and isinstance(connection, asyncpg.Connection)
        and _can_batch_native_provider_stages(connection)
        and _native_extension_class("ProviderOnlySortedSpool") is not None
    )


def _can_spool_native_provider_stages(connection, base, *, verify_source: bool):
    from process.registry_typed_source_stage import is_typed_source_stage

    return (
        is_native_provider_spool_enabled(connection, verify_source=verify_source)
        and is_typed_source_stage(base)
        and not base.office_matches.legacy_stages
    )


async def _stage_native_provider_rows(
    connection, native_recipes, approved, base, read_context, *, control_schema, verify_source, retained_captures
):
    if not native_recipes:
        return [], None, None
    if _can_spool_native_provider_stages(connection, base, verify_source=verify_source):
        return await _project_native_provider_spool(
            connection,
            native_recipes,
            approved,
            read_context,
            control_schema=control_schema,
            retained_captures=retained_captures,
            spool_cls=_native_extension_class("ProviderOnlySortedSpool"),
        )
    async with _native_mapping_table(connection, shared=True) as relation:
        projector = (
            _project_native_provider_batch
            if _can_batch_native_provider_stages(connection)
            else _project_native_provider_serial
        )
        mapped_stages = await projector(
            connection,
            native_recipes,
            approved,
            relation,
            read_context,
            control_schema=control_schema,
            verify_source=verify_source,
            retained_captures=retained_captures,
        )
        await _record_native_provider_batch_keys(connection, relation, mapped_stages)
    return mapped_stages, None, None


async def append_native_provider_stages(
    connection, recipes, approved, base, *, read_context, control_schema, verify_source
):
    """Add provider-only evidence without changing office or FHIR contribution accounting."""
    from process.registry_native_provider_office_derivation import native_provider_office_derivation
    from process.registry_source_recipe_composition import _source_stage_generation, _source_stage_recipes

    runtime = read_context.source_witness_runtime
    if runtime is None or runtime.catalog_bindings is None:
        raise ValueError("registry_native_provider_catalog_unavailable")
    retained_captures = await load_retained_native_provider_captures(
        connection, read_context.source_manifest, control_schema
    )
    native_recipes = tuple(
        recipe for recipe in recipes if type(recipe.source_pin) is PinnedNativeProviderMembershipSource
    )
    mapped_stages, spool_bundle, native_po_counts = await _stage_native_provider_rows(
        connection,
        native_recipes,
        approved,
        base,
        read_context,
        control_schema=control_schema,
        verify_source=verify_source,
        retained_captures=retained_captures,
    )
    if getattr(read_context, "provider_only_carry", None) is not None and spool_bundle is None:
        raise RuntimeError("provider_only_carry_requires_native_spool")
    try:
        _, recipe_hash = _source_stage_recipes(recipes, True)
        generations = base.source_generations + tuple(
            digest([stage.capture_sha256, stage.mapping_sha256]) for stage in mapped_stages
        )
        matches = base.office_matches
        if matches is not None and hasattr(matches, "recipe_sha256"):
            matches = replace(matches, recipe_sha256=recipe_hash)
        return replace(
            base,
            generation_sha256=_source_stage_generation(
                recipe_hash, approved, generations, base.membership_rows, base.omitted_rows
            ),
            source_generations=generations,
            office_matches=matches,
            native_provider_stages=tuple(mapped_stages),
            office_derivations=base.office_derivations
            + tuple(native_provider_office_derivation(recipe) for recipe in native_recipes),
            provider_only_carry=getattr(read_context, "provider_only_carry", None)
            if spool_bundle is not None
            else None,
            provider_only_spool=spool_bundle,
            native_po_counts_by_network=native_po_counts,
        )
    except BaseException:
        if spool_bundle is not None:
            spool_bundle.close()
        raise


async def freeze_native_provider_snapshot(writer, schema, owner_role, runtime_roles):
    """Apply the common named-snapshot closure supplied by the accepted source baseline."""
    from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

    await freeze_fhir_source_snapshot(
        writer, schema, namespace_owner=owner_role, reader_roles=runtime_roles, application_roles=runtime_roles
    )


async def drop_native_provider_stages(connection, stage):
    """Remove only this stage's exact connection-local mapped tables and close any in-process spool."""
    spool_bundle = getattr(stage, "provider_only_spool", None)
    try:
        relations = set()
        for native in getattr(stage, "native_provider_stages", ()):
            if type(native) is not NativeProviderStage:
                raise ValueError("registry_native_provider_stage_invalid")
            relation = native.provider_only_table
            if is_native_provider_spool(relation):
                continue
            if not is_native_provider_batch(relation) and (
                type(relation) is not str
                or re.fullmatch(r'pg_temp\."native_provider_mapped_[0-9a-f]{32}"', relation) is None
            ):
                raise ValueError("registry_native_provider_stage_invalid")
            relations.add(relation)
        for relation in relations:
            drop_targets = (
                relation + "," + native_provider_batch_keys(relation)
                if is_native_provider_batch(relation)
                else relation
            )
            await connection.execute("DROP TABLE IF EXISTS " + drop_targets)
    finally:
        if spool_bundle is not None:
            with suppress(Exception):
                spool_bundle.close()
