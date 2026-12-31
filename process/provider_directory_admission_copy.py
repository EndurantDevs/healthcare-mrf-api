# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Raw-COPY orchestration for streamed Provider Directory proof admission."""

from __future__ import annotations

import io
import json
import struct
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import ijson
from ijson.backends import python as ijson_python

from process import provider_directory_admission_stream as admission_stream
from process import provider_directory_admission_validation as admission_validation
from process.provider_directory_admission_seal import (
    ADMISSION_METADATA_SUMMARY_MAX_BYTES,
    AdmissionSealError,
    ProviderDirectoryAdmissionSeal,
)
from process.provider_directory_admission_stream import (
    _copy_field_reader,
    _GenericProofStream,
)
from process.provider_directory_admission_validation import (
    _AdmissionCopyExpectation,
    _validate_finished_stream,
)
from process.provider_directory_fhir_subset_canonical import canonical_payload_json

try:
    import ptg2_address_canon as _native_stream
except ImportError:
    _native_stream = None

_DEFAULT_NORMALIZED_RESOURCE_TYPES = admission_stream._normalized_resource_types
_DEFAULT_VALIDATED_SHARD_DESCRIPTOR = admission_validation.proof_store._validated_shard_descriptor


class _PrecomputedHexDigest:
    def __init__(self, hex_value: str) -> None:
        self._hex_value = hex_value

    def hexdigest(self) -> str:
        """Return the precomputed hex digest string."""

        return self._hex_value


class _NativeProofStreamState:
    def __init__(self, parsed_tuple: tuple[Any, ...]) -> None:
        (
            seen_root_keys,
            root_entries_json,
            proof_header_json,
            shard_count,
            shard_set_hex,
            proof_hex,
            resource_count,
            resource_counts,
            shard_source_ids,
            first_shard_error,
        ) = parsed_tuple
        self.descriptor_file = io.BytesIO()
        self.complete = True
        self.mode = "root"
        self.capture = None
        self.is_native_validated = True
        self.seen_root_keys = set(seen_root_keys)
        self.metadata: dict[str, Any] = {}
        self.root_summary_bytes = 2
        for root_key, encoded_json in root_entries_json:
            self._store_root_entry(root_key, json.loads(encoded_json))
        self.proof_header = json.loads(proof_header_json)
        self.shard_count = int(shard_count)
        self.shard_set_digest = _PrecomputedHexDigest(shard_set_hex)
        self._proof_hex = str(proof_hex)
        self.resource_count = int(resource_count)
        self.resource_counts = {key: int(cnt) for key, cnt in resource_counts}
        if self.resource_counts:
            admission_stream._normalized_resource_types(self.resource_counts)
        self.shard_source_ids = shard_source_ids
        self.first_shard_error = first_shard_error

    def _store_root_entry(self, key: str, captured_entry: object) -> None:
        try:
            entry_size = (
                len(canonical_payload_json(key).encode("utf-8"))
                + 1
                + len(canonical_payload_json(captured_entry).encode("utf-8"))
                + bool(self.metadata)
            )
        except (TypeError, ValueError) as error:
            raise AdmissionSealError("provider_directory_admission_metadata_summary_invalid") from error
        self.root_summary_bytes += entry_size
        if self.root_summary_bytes > ADMISSION_METADATA_SUMMARY_MAX_BYTES:
            raise AdmissionSealError("provider_directory_admission_metadata_summary_unbounded")
        self.metadata[key] = captured_entry

    def _proof_digest(self) -> str:
        return self._proof_hex

    def close(self) -> None:
        """No-op stream cleanup matching `_GenericProofStream.close()`."""
        return None


def _completion_expectation(
    *,
    dataset_id: str,
    endpoint_id: str,
    evidence_run_id: str,
    dataset_hash: str,
    resource_count: int,
    completion_summaries: Mapping[str, Any],
) -> _AdmissionCopyExpectation:
    allowed_summary_keys = {
        "expected_resource_hashes",
        "expected_resource_counts",
    }
    unknown_summary_keys = set(completion_summaries) - allowed_summary_keys
    if unknown_summary_keys:
        unknown_key = sorted(unknown_summary_keys)[0]
        raise TypeError(f"validate_generic_admission_copy() got an unexpected keyword argument '{unknown_key}'")
    return _AdmissionCopyExpectation(
        dataset_id=dataset_id,
        endpoint_id=endpoint_id,
        evidence_run_id=evidence_run_id,
        dataset_hash=dataset_hash,
        resource_count=resource_count,
        expected_resource_hashes=completion_summaries.get("expected_resource_hashes"),
        expected_resource_counts=completion_summaries.get("expected_resource_counts"),
    )


def _can_use_native_admission_copy() -> bool:
    return (
        getattr(_native_stream, "parse_provider_directory_admission_copy", None) is not None
        and admission_stream._normalized_resource_types is _DEFAULT_NORMALIZED_RESOURCE_TYPES
        and admission_validation.proof_store._validated_shard_descriptor is _DEFAULT_VALIDATED_SHARD_DESCRIPTOR
    )


def _validate_generic_admission_copy(
    copy_path: Path,
    *,
    dataset_id: str,
    endpoint_id: str,
    evidence_run_id: str,
    dataset_hash: str,
    resource_count: int,
    scratch_directory: Path,
    completion_summaries: Mapping[str, Any],
) -> ProviderDirectoryAdmissionSeal:
    expected = _completion_expectation(
        dataset_id=dataset_id,
        endpoint_id=endpoint_id,
        evidence_run_id=evidence_run_id,
        dataset_hash=dataset_hash,
        resource_count=resource_count,
        completion_summaries=completion_summaries,
    )
    native_parser = getattr(_native_stream, "parse_provider_directory_admission_copy", None)
    if _can_use_native_admission_copy() and callable(native_parser):
        try:
            parsed_tuple = native_parser(
                copy_path,
                dataset_id,
                endpoint_id,
                evidence_run_id,
                scratch_directory,
            )
        except ValueError as error:
            raise AdmissionSealError(str(error)) from error
        native_stream = _NativeProofStreamState(parsed_tuple)
        return _validate_finished_stream(native_stream, expected)
    proof_stream = _GenericProofStream(scratch_directory)
    copy_source: Any = None
    try:
        copy_source, field_reader = _copy_field_reader(copy_path)
        for parser_event in ijson_python.parse(field_reader):
            proof_stream.event(*parser_event)
        if field_reader.remaining != 0 or copy_source.read(2) != struct.pack("!h", -1):
            raise AdmissionSealError("provider_directory_admission_copy_trailer_invalid")
        if copy_source.read(1):
            raise AdmissionSealError("provider_directory_admission_copy_trailer_invalid")
        return _validate_finished_stream(proof_stream, expected)
    except AdmissionSealError:
        raise
    except (ijson.JSONError, OSError, ValueError) as error:
        raise AdmissionSealError("provider_directory_admission_copy_parse_invalid") from error
    finally:
        if copy_source is not None:
            copy_source.close()
        proof_stream.close()
