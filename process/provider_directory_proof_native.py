# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Optional native verification and proof-shard building for Provider Directory datasets."""

from __future__ import annotations

import hashlib
import json
import zlib
from dataclasses import dataclass
from typing import Any, Callable, Mapping

EXPECTED_PROOF_CONTRACT = "provider_directory_proof_v1"
MAX_NATIVE_PAGE_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class NativeProofSummary:
    """Framed single-family shard output ready for Python zlib compression."""

    uncompressed: bytes
    input_sha256: str
    resource_count: int
    resource_type: str
    first_identity: list[str]
    last_identity: list[str]


@dataclass(frozen=True)
class ProofTextBuildOptions:
    """Optional row-validation rules when building shards from raw JSON text."""

    semantic_projection_as_of: str | None = None
    strip_native_roles: bool = False
    verify_non_semantic_hash: bool = False


def _native_module():
    try:
        import ptg2_address_canon as native
    except ImportError:
        return None
    version = getattr(native, "provider_directory_proof_version", None)
    if not callable(version) or version() != EXPECTED_PROOF_CONTRACT:
        return None
    return native


def native_content_page_verifier():
    """Return the native ordered content-proof page verifier when built and current."""
    native = _native_module()
    if native is None:
        return None
    verifier = getattr(native, "verify_provider_directory_content_page_v1", None)
    return verifier if callable(verifier) else None


def native_proof_records_builder():
    """Return the native dict-row proof-shard record builder when built and current."""
    native = _native_module()
    if native is None:
        return None
    builder = getattr(native, "build_provider_directory_proof_records_v1", None)
    return builder if callable(builder) else None


def native_proof_records_from_text_builder():
    """Return the native JSON-text proof-shard record builder when built and current."""
    native = _native_module()
    if native is None:
        return None
    builder = getattr(native, "build_provider_directory_proof_records_from_text_v1", None)
    return builder if callable(builder) else None


def has_native_proof_verifier() -> bool:
    """Report whether every native provider-directory proof export is loaded."""
    return all(
        export is not None
        for export in (
            native_content_page_verifier(),
            native_proof_records_builder(),
            native_proof_records_from_text_builder(),
        )
    )


def compress_proof_shard_summary(
    summary: NativeProofSummary,
    cleaned_lineage: tuple[str, str, str, list[str]],
    json_hash_fn: Callable[[Any], str],
) -> tuple[dict[str, Any], bytes]:
    """Compress framed shard bytes with Python zlib and return its descriptor."""
    cleaned_dataset_id, cleaned_endpoint_id, cleaned_root_run_id, cleaned_source_ids = cleaned_lineage
    compressed = zlib.compress(summary.uncompressed, level=1)
    artifact_sha256 = hashlib.sha256(compressed).hexdigest()
    descriptor_by_field = {
        "shard_id": json_hash_fn(
            [
                cleaned_dataset_id,
                cleaned_endpoint_id,
                cleaned_root_run_id,
                cleaned_source_ids,
                summary.input_sha256,
            ]
        ),
        "dataset_id": cleaned_dataset_id,
        "endpoint_id": cleaned_endpoint_id,
        "acquisition_root_run_id": cleaned_root_run_id,
        "source_ids": cleaned_source_ids,
        "resource_count": summary.resource_count,
        "resource_counts": {summary.resource_type: summary.resource_count},
        "first_identity": summary.first_identity,
        "last_identity": summary.last_identity,
        "input_sha256": summary.input_sha256,
        "artifact_sha256": artifact_sha256,
        "artifact_byte_count": len(compressed),
    }
    return descriptor_by_field, compressed


def _stable_record_bytes(proof_record_fields: list[Any]) -> bytes:
    return json.dumps(proof_record_fields, sort_keys=True, separators=(",", ":")).encode()


def _merge_partial_proof_records(
    dataset_rows: list[Any],
    encoded_entries: list[tuple[int, str, str, str, bytes]],
    fallback_indices: list[int],
    fallback_record_fn: Callable[[Any], list[Any]],
    error_type: type[Exception],
) -> NativeProofSummary:
    """Merge native-encoded records with Python fallback rows preserving exact order and conflicts."""
    encoded_by_index = {index: (rt, rid, ph, line) for index, rt, rid, ph, line in encoded_entries}
    fallback_set = set(fallback_indices)
    records_by_key: dict[tuple[str, str], tuple[str, bytes]] = {}
    resource_types: set[str] = set()
    for index, dataset_row in enumerate(dataset_rows):
        if index in fallback_set:
            proof_fields = fallback_record_fn(dataset_row)
            rt, rid, ph = proof_fields[0], proof_fields[1], proof_fields[2]
            line = _stable_record_bytes(proof_fields)
        else:
            rt, rid, ph, line = encoded_by_index[index]
        key = (rt, rid)
        existing = records_by_key.get(key)
        if existing is not None and existing[1] != line:
            raise error_type("provider directory batch resource identity conflicts")
        records_by_key[key] = (ph, line)
        resource_types.add(rt)
    if not records_by_key:
        raise error_type("provider directory proof shard is empty")
    if len(resource_types) != 1:
        raise error_type("provider directory proof shard spans resource families")
    sorted_keys = sorted(records_by_key)
    uncompressed = b"\n".join(records_by_key[key][1] for key in sorted_keys) + b"\n"
    input_sha256 = hashlib.sha256(uncompressed).hexdigest()
    first_key, last_key = sorted_keys[0], sorted_keys[-1]
    return NativeProofSummary(
        uncompressed=uncompressed,
        input_sha256=input_sha256,
        resource_count=len(sorted_keys),
        resource_type=first_key[0],
        first_identity=[first_key[0], first_key[1], records_by_key[first_key][0]],
        last_identity=[last_key[0], last_key[1], records_by_key[last_key][0]],
    )


def _interpret_native_proof_result(
    native_result: tuple[Any, ...],
    dataset_rows: list[Any],
    fallback_record_fn: Callable[[Any], list[Any]],
    error_type: type[Exception],
) -> NativeProofSummary:
    kind = native_result[0]
    if kind == "complete":
        _, uncompressed, input_sha256, resource_count, resource_type, first_identity, last_identity = native_result
        return NativeProofSummary(
            uncompressed=uncompressed,
            input_sha256=input_sha256,
            resource_count=resource_count,
            resource_type=resource_type,
            first_identity=first_identity,
            last_identity=last_identity,
        )
    if kind == "error":
        raise error_type(native_result[1])
    _, encoded_entries, fallback_indices = native_result
    return _merge_partial_proof_records(dataset_rows, encoded_entries, fallback_indices, fallback_record_fn, error_type)


def build_proof_records_native(
    dataset_rows: list[Mapping[str, Any]],
    resource_hash_contract: str,
    fallback_record_fn: Callable[[Mapping[str, Any]], list[Any]],
    error_type: type[Exception],
) -> NativeProofSummary | None:
    """Build framed proof-shard bytes from Python mapping rows using Rust when available."""
    builder = native_proof_records_builder()
    if builder is None:
        return None
    native_result = builder(dataset_rows, resource_hash_contract)
    return _interpret_native_proof_result(native_result, dataset_rows, fallback_record_fn, error_type)


@dataclass(frozen=True)
class _TextProofBuildContext:
    """Shared parameters for invoking the native text proof-shard builder."""

    builder: Callable[..., tuple[Any, ...]]
    resource_hash_contract: str
    options: ProofTextBuildOptions
    fallback_record_fn: Callable[[Mapping[str, Any]], list[Any]]
    error_type: type[Exception]


def _is_strictly_ordered_row(
    resource_type: str,
    resource_id: str,
    first_rt: str | None,
    prev_rid: str | None,
) -> bool:
    if not resource_type or not resource_id:
        return False
    if resource_type != resource_type.strip() or resource_id != resource_id.strip():
        return False
    if first_rt is not None and resource_type != first_rt:
        return False
    return prev_rid is None or prev_rid < resource_id


def _partition_text_proof_batches(
    dataset_rows: list[Mapping[str, Any]],
) -> tuple[list[tuple[int, int, list[tuple[str, str, str, str]]]], bool] | None:
    """Partition text proof rows into contiguous sub-batches within MAX_NATIVE_PAGE_BYTES."""
    if not dataset_rows:
        return [(0, 0, [])], True
    batches: list[tuple[int, int, list[tuple[str, str, str, str]]]] = []
    batch_start = 0
    batch_tuples: list[tuple[str, str, str, str]] = []
    current_bytes = 0
    first_rt: str | None = None
    prev_rid: str | None = None
    is_ordered_single_family = True
    for index, dataset_row in enumerate(dataset_rows):
        rt = dataset_row.get("resource_type")
        rid = dataset_row.get("resource_id")
        ph = dataset_row.get("payload_hash")
        stored_json = dataset_row.get("payload_json")
        if not all(isinstance(field, str) for field in (rt, rid, ph, stored_json)):
            return None
        row_bytes = 4 * (len(rt) + len(rid) + len(ph) + len(stored_json))
        if row_bytes > MAX_NATIVE_PAGE_BYTES:
            return None
        is_ordered_single_family = is_ordered_single_family and _is_strictly_ordered_row(rt, rid, first_rt, prev_rid)
        if is_ordered_single_family:
            first_rt, prev_rid = first_rt or rt, rid
        if batch_tuples and current_bytes + row_bytes > MAX_NATIVE_PAGE_BYTES:
            batches.append((batch_start, index, batch_tuples))
            batch_start = index
            batch_tuples = []
            current_bytes = 0
        batch_tuples.append((rt, rid, ph, stored_json))
        current_bytes += row_bytes
    batches.append((batch_start, len(dataset_rows), batch_tuples))
    return batches, is_ordered_single_family


def _run_text_proof_batch(
    context: _TextProofBuildContext,
    batch_rows: list[Mapping[str, Any]],
    batch_tuples: list[tuple[str, str, str, str]],
) -> NativeProofSummary:
    native_result = context.builder(
        batch_tuples,
        context.resource_hash_contract,
        context.options.semantic_projection_as_of,
        context.options.strip_native_roles,
        context.options.verify_non_semantic_hash,
    )
    return _interpret_native_proof_result(native_result, batch_rows, context.fallback_record_fn, context.error_type)


def _merge_ordered_text_summaries(
    context: _TextProofBuildContext,
    dataset_rows: list[Mapping[str, Any]],
    batches: list[tuple[int, int, list[tuple[str, str, str, str]]]],
) -> NativeProofSummary | None:
    summaries: list[NativeProofSummary] = []
    for batch_start, batch_end, batch_tuples in batches:
        summary = _run_text_proof_batch(context, dataset_rows[batch_start:batch_end], batch_tuples)
        if summaries and (
            summary.resource_type != summaries[0].resource_type
            or summary.first_identity[1] <= summaries[-1].last_identity[1]
        ):
            return None
        summaries.append(summary)
    uncompressed = b"".join(part.uncompressed for part in summaries)
    return NativeProofSummary(
        uncompressed=uncompressed,
        input_sha256=hashlib.sha256(uncompressed).hexdigest(),
        resource_count=sum(part.resource_count for part in summaries),
        resource_type=summaries[0].resource_type,
        first_identity=summaries[0].first_identity,
        last_identity=summaries[-1].last_identity,
    )


def build_proof_records_from_text_native(
    dataset_rows: list[Mapping[str, Any]],
    resource_hash_contract: str,
    fallback_record_fn: Callable[[Mapping[str, Any]], list[Any]],
    error_type: type[Exception],
    *,
    options: ProofTextBuildOptions | None = None,
) -> NativeProofSummary | None:
    """Build framed proof-shard bytes from raw JSON-text rows using Rust when available."""
    builder = native_proof_records_from_text_builder()
    if builder is None:
        return None
    partitioned = _partition_text_proof_batches(dataset_rows)
    if partitioned is None:
        return None
    batches, is_ordered_single_family = partitioned
    context = _TextProofBuildContext(
        builder=builder,
        resource_hash_contract=resource_hash_contract,
        options=options or ProofTextBuildOptions(),
        fallback_record_fn=fallback_record_fn,
        error_type=error_type,
    )
    if len(batches) == 1:
        return _run_text_proof_batch(context, dataset_rows, batches[0][2])
    if not is_ordered_single_family:
        return None
    return _merge_ordered_text_summaries(context, dataset_rows, batches)
