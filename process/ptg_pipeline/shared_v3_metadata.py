# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared V3/V4 layout reuse contract validation, identity binding, and source-dictionary publication."""

from __future__ import annotations

import datetime
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from db.models import PTG2SourceTraceSet
from process.ptg_parts.domain import PTG2DownloadedJob, PTG2FileProcessResult
from process.ptg_parts.frozen_rate_binding import INVALID_PRICE_EXCLUSION_POLICY_FIELD
from process.ptg_parts.import_rows import _ptg2_plan_rows
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_invalid_price_exclusion import (
    invalid_price_exclusion_evidence,
    invalid_price_exclusion_source_evidence,
    invalid_price_exclusion_source_expectation,
    validate_invalid_price_exclusion_evidence,
    validate_invalid_price_exclusion_policy,
    validate_invalid_price_exclusion_source_evidence,
)
from process.ptg_parts.ptg2_provider_quarantine import (
    combine_provider_identifier_quarantines,
    validate_provider_identifier_quarantine,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_blocks import (
    PTG2_V3_COLD_LOOKUP_CONTRACT,
    PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS,
    PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS,
    PTG2_V3_SHARED_GENERATION,
)
from process.ptg_parts.ptg2_shared_finalize import attach_v3_dictionary_contract, attach_v3_source_run_contract
from process.ptg_parts.ptg2_shared_reuse import (
    SharedPhysicalArtifactIdentity,
    logical_plan_fields_for_job,
    normalized_physical_artifact_identity,
    shared_snapshot_source_assignments,
    shared_source_set_metadata,
)
from process.ptg_parts.ptg2_shared_snapshot_publish import publish_shared_v3_snapshot_sources
from process.ptg_parts.ptg2_source_witness_contract import validate_source_witness_manifest
from process.ptg_parts.ptg2_v4_finalizer_maps import (
    PTG2_V4_FINALIZER_MAP_CONTRACT,
    PTG2_V4_FINALIZER_PACKED_OBJECT_KINDS,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_MAP_FORMAT, PTG2_V4_SHARED_GENERATION
from process.ptg_parts.rust_scanner import _verify_v4_tin_only_audit
from process.ptg_parts.screen import _emit_screen_line
from process.ptg_pipeline.compat import ptg_override
from process.ptg_pipeline.fenced_persistence import (
    _persist_plan_months_and_catalog_request,
    _push_ptg2_objects,
)

_SHARED_V3_PHYSICAL_SERVING_INDEX_KEYS = frozenset(
    {
        "storage",
        "type",
        "snapshot_scoped",
        "arch_version",
        "storage_generation",
        "cold_lookup_contract",
        "price_membership_semantics",
        "serving_multiplicity_semantics",
        "shared_snapshot_key",
        "provider_scope_strategy",
        "id_storage",
        "serving_table_layout",
        "shared_block_layout",
        "source_count",
        "code_count",
        "serving_rates",
        "rate_count",
        "atom_key_bits",
        "price_atom_constant_keys",
        "price_atom_constant_values",
        "price_stage",
        "serving_binary",
        "provider_graph",
        "provider_identifier_quarantine",
        "finalizer_block_copy",
        "storage_bytes",
        "timings",
        "audit_sample",
        "source_witness",
        "snapshot_map",
        "finalizer_mapping",
        "invalid_price_exclusion",
    }
)
_V4_FINALIZER_MANIFEST_FIELDS = {
    "contract",
    "map_format",
    "map_digest",
    "object_kinds",
    "object_kind_count",
    "map_pack_count",
    "coordinate_count",
    "entry_count",
    "logical_byte_count",
    "stored_map_byte_count",
    "target_block_count",
    "canonical_mapping_digest",
    "canonical_byte_count",
    "target_identity_digest",
}


def _shared_reuse_generation(expected_generation: str) -> tuple[str, str]:
    generation = str(expected_generation or "").strip().lower()
    if generation not in {
        PTG2_V3_SHARED_GENERATION,
        PTG2_V4_SHARED_GENERATION,
    }:
        raise RuntimeError("reusable shared layout requested an unsupported generation")
    expected_layout = "packed_snapshot_maps_v4" if generation == PTG2_V4_SHARED_GENERATION else "dense_shared_blocks_v3"
    return generation, expected_layout


def _validate_reused_shared_contract(
    serving_index: Mapping[str, Any],
    *,
    generation: str,
    expected_layout: str,
) -> None:
    if str(serving_index.get("arch_version") or "").strip().lower() != "postgres_binary_v3":
        raise RuntimeError("reusable strict V3 layout has an incompatible architecture")
    if (
        str(serving_index.get("storage_generation") or "").strip().lower() != generation
        or str(serving_index.get("cold_lookup_contract") or "").strip().lower() != PTG2_V3_COLD_LOOKUP_CONTRACT
        or str(serving_index.get("price_membership_semantics") or "").strip().lower()
        != PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS
        or str(serving_index.get("serving_multiplicity_semantics") or "").strip().lower()
        != PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS
        or str(serving_index.get("shared_block_layout") or "").strip().lower() != expected_layout
    ):
        raise RuntimeError("reusable strict V3 layout is missing the shared cold-read contract")


def _validate_reused_v4_contract(serving_index: Mapping[str, Any]) -> None:
    snapshot_map = serving_index.get("snapshot_map")
    serving_binary = serving_index.get("serving_binary")
    provider_graph = serving_binary.get("provider_graph_v4") if isinstance(serving_binary, Mapping) else None
    if (
        serving_index.get("type") != "ptg2_shared_blocks_v4"
        or serving_index.get("provider_scope_strategy") != "postgres_packed_graph_v4"
        or not isinstance(snapshot_map, Mapping)
        or not isinstance(provider_graph, Mapping)
        or provider_graph.get("contract") != "ptg2_provider_graph_v4"
    ):
        raise RuntimeError("reusable PTG V4 layout is missing its packed graph contract")
    _validate_reused_v4_finalizer_manifest(serving_index)


def _validated_v4_finalizer_manifest_fields(
    raw_manifest: Any,
) -> Mapping[str, Any]:
    """Require one exact versioned finalizer-manifest field set."""

    if not isinstance(raw_manifest, Mapping) or set(raw_manifest) != _V4_FINALIZER_MANIFEST_FIELDS:
        raise RuntimeError("reusable PTG V4 finalizer mapping contract is incompatible")
    return raw_manifest


def _is_lower_sha256_text(digest_value: Any) -> bool:
    return (
        isinstance(digest_value, str)
        and len(digest_value) == 64
        and not any(character not in "0123456789abcdef" for character in digest_value)
    )


def _validate_v4_finalizer_manifest_identity(
    finalizer_manifest: Mapping[str, Any],
) -> None:
    """Validate the packed kind set and every reader-facing digest."""

    digest = finalizer_manifest.get("map_digest")
    object_kinds = finalizer_manifest.get("object_kinds")
    if (
        finalizer_manifest.get("contract") != PTG2_V4_FINALIZER_MAP_CONTRACT
        or finalizer_manifest.get("map_format") != PTG2_V4_MAP_FORMAT
        or tuple(object_kinds or ()) != PTG2_V4_FINALIZER_PACKED_OBJECT_KINDS
        or not _is_lower_sha256_text(digest)
    ):
        raise RuntimeError("reusable PTG V4 finalizer mapping contract is incompatible")
    for field_name in ("canonical_mapping_digest", "target_identity_digest"):
        if not _is_lower_sha256_text(finalizer_manifest.get(field_name)):
            raise RuntimeError("reusable PTG V4 finalizer native receipt is incompatible")


def _validated_v4_finalizer_manifest_counts(
    finalizer_manifest: Mapping[str, Any],
    summary_field_names: set[str],
) -> dict[str, int]:
    """Require exact non-negative integer summaries without bool coercion."""

    count_by_name = {}
    for field_name in summary_field_names:
        count_value = finalizer_manifest.get(field_name)
        if isinstance(count_value, bool) or not isinstance(count_value, int) or count_value < 0:
            raise RuntimeError("reusable PTG V4 finalizer mapping counts are invalid")
        count_by_name[field_name] = count_value
    return count_by_name


def _validate_reused_v4_finalizer_manifest(
    serving_index: Mapping[str, Any],
) -> None:
    """Accept legacy absence or validate one explicit packed finalizer manifest."""

    if "finalizer_mapping" not in serving_index:
        return
    finalizer_manifest = _validated_v4_finalizer_manifest_fields(serving_index.get("finalizer_mapping"))
    _validate_v4_finalizer_manifest_identity(finalizer_manifest)
    count_by_name = _validated_v4_finalizer_manifest_counts(
        finalizer_manifest,
        _V4_FINALIZER_MANIFEST_FIELDS
        - {
            "contract",
            "map_format",
            "map_digest",
            "object_kinds",
            "canonical_mapping_digest",
            "target_identity_digest",
        },
    )
    if (
        count_by_name["object_kind_count"] != len(PTG2_V4_FINALIZER_PACKED_OBJECT_KINDS)
        or count_by_name["map_pack_count"] < count_by_name["object_kind_count"]
        or count_by_name["coordinate_count"] < count_by_name["map_pack_count"]
        or not 0 < count_by_name["target_block_count"] <= count_by_name["coordinate_count"]
        or count_by_name["stored_map_byte_count"] <= 0
        or count_by_name["canonical_byte_count"] <= 0
    ):
        raise RuntimeError("reusable PTG V4 finalizer mapping counts are invalid")


def _validated_reused_source_evidence(
    serving_index: dict[str, Any],
) -> None:
    raw_source_count = serving_index.get("source_count")
    if raw_source_count is None:
        raise RuntimeError("reusable strict V3 layout is missing source_count")
    try:
        source_count = int(raw_source_count)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("reusable strict V3 layout is missing source_count") from exc
    if source_count <= 0:
        raise RuntimeError("reusable strict V3 layout has an invalid source_count")
    serving_index["source_count"] = source_count
    try:
        serving_index["source_witness"] = ptg_override(
            "validate_source_witness_manifest", validate_source_witness_manifest
        )(
            serving_index.get("source_witness"),
            expected_source_count=source_count,
        )
    except ValueError as exc:
        raise RuntimeError("reusable strict V3 layout has incompatible source witness evidence") from exc
    try:
        serving_index["provider_identifier_quarantine"] = ptg_override(
            "validate_provider_identifier_quarantine", validate_provider_identifier_quarantine
        )(serving_index.get("provider_identifier_quarantine"))
    except ValueError as exc:
        raise RuntimeError("reusable strict V3 layout has invalid provider identifier quarantine evidence") from exc


def _validate_reused_code_count(serving_index: Mapping[str, Any]) -> None:
    raw_code_count = serving_index.get("code_count")
    if raw_code_count is None:
        raise RuntimeError("reusable strict V3 layout is missing code_count")
    try:
        code_count = int(raw_code_count)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("reusable strict V3 layout is missing code_count") from exc
    if code_count < 0:
        raise RuntimeError("reusable strict V3 layout has an invalid code_count")


def _bind_reused_invalid_price_exclusion(
    serving_index_by_name: dict[str, Any],
    expected_sha256: str | None,
) -> None:
    """Retain exclusion evidence only for the exact physical input policy."""

    raw_evidence = serving_index_by_name.get("invalid_price_exclusion")
    if expected_sha256 is None:
        if raw_evidence is not None:
            raise RuntimeError("reusable strict V3 layout has unauthorized invalid-price evidence")
        return
    try:
        evidence_by_name = validate_invalid_price_exclusion_evidence(raw_evidence)
    except ValueError as exc:
        raise RuntimeError("reusable strict V3 layout has invalid invalid-price evidence") from exc
    if evidence_by_name["sha256"] != expected_sha256:
        raise RuntimeError("reusable strict V3 layout invalid-price evidence changed")
    serving_index_by_name["invalid_price_exclusion"] = evidence_by_name


def _reused_shared_v3_serving_index(
    layout_manifest: Mapping[str, Any] | None,
    *,
    source_key: str,
    shared_snapshot_key: int,
    expected_generation: str = PTG2_V3_SHARED_GENERATION,
    expected_invalid_price_exclusion_sha256: str | None = None,
) -> dict[str, Any]:
    """Bind source-scoped metadata to one already sealed physical layout."""

    layout_manifest_map = dict(layout_manifest or {})
    raw_serving_index = layout_manifest_map.get("serving_index", layout_manifest_map)
    if not isinstance(raw_serving_index, Mapping):
        raise RuntimeError("reusable strict V3 layout is missing its serving manifest")
    serving_index: dict[str, Any] = {
        key: raw_serving_index[key] for key in _SHARED_V3_PHYSICAL_SERVING_INDEX_KEYS if key in raw_serving_index
    }
    generation, expected_layout = _shared_reuse_generation(expected_generation)
    ptg_override("_validate_reused_shared_contract", _validate_reused_shared_contract)(
        serving_index,
        generation=generation,
        expected_layout=expected_layout,
    )
    if generation == PTG2_V4_SHARED_GENERATION:
        _validate_reused_v4_contract(serving_index)
    _validated_reused_source_evidence(serving_index)
    _validate_reused_code_count(serving_index)
    _bind_reused_invalid_price_exclusion(
        serving_index,
        expected_invalid_price_exclusion_sha256,
    )
    serving_index.update(
        {
            "source_key": source_key,
            "shared_snapshot_key": int(shared_snapshot_key),
            "storage_generation": generation,
            "cold_lookup_contract": PTG2_V3_COLD_LOOKUP_CONTRACT,
            "price_membership_semantics": PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS,
            "serving_multiplicity_semantics": PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS,
            "serving_binary_table": None,
            "table": None,
            "materialized_tables": {},
        }
    )
    return serving_index


def _bind_v3_entry_identity(
    entries: Any,
    *,
    identity_payload: Mapping[str, str],
    label: str,
) -> list[dict[str, Any]]:
    """Bind one homogeneous V3 metadata list to a physical source identity."""

    if not isinstance(entries, list):
        raise RuntimeError(f"strict V3 {label} metadata must be a list")
    for entry in entries:
        if not isinstance(entry, dict):
            raise RuntimeError(f"strict V3 {label} metadata must contain objects")
        for field_name, identity_value in identity_payload.items():
            previous = entry.setdefault(field_name, identity_value)
            if previous != identity_value:
                raise RuntimeError(f"strict V3 {label} entry has conflicting physical identity")
    return entries


def _bind_provider_metadata_contract(
    copy_files_by_kind: dict[str, Any],
    *,
    identity_payload: Mapping[str, str],
    source_run_contract_sha256: str,
) -> None:
    provider_metadata_entries = _bind_v3_entry_identity(
        copy_files_by_kind.get("provider_set_metadata") or [],
        identity_payload=identity_payload,
        label="provider-set metadata",
    )
    for provider_metadata_entry in provider_metadata_entries:
        existing_digest = provider_metadata_entry.setdefault(
            "source_run_contract_sha256",
            source_run_contract_sha256,
        )
        if existing_digest != source_run_contract_sha256:
            raise RuntimeError("strict V3 provider-set metadata has a conflicting source-run contract")
    copy_files_by_kind["provider_set_metadata"] = provider_metadata_entries


def _annotate_v3_result_identity(
    file_result: PTG2FileProcessResult,
    identity: SharedPhysicalArtifactIdentity,
    artifact_metadata: Mapping[str, Any],
) -> PTG2FileProcessResult:
    """Attach post-scan physical identity without changing scanner scheduling."""

    if not file_result.success or not isinstance(file_result.summary, dict):
        return file_result
    manifest = file_result.summary.get("manifest")
    if not isinstance(manifest, dict):
        raise RuntimeError("strict V3 successful file result is missing its manifest")
    identity_payload = identity.as_dict()
    manifest["physical_artifact_identity"] = identity_payload
    manifest["logical_artifact_provenance"] = dict(artifact_metadata)
    copy_files = manifest.get("copy_files")
    if not isinstance(copy_files, dict):
        if file_result.skipped:
            return file_result
        raise RuntimeError("strict V3 successful scan is missing deferred COPY files")
    serving_entries = _bind_v3_entry_identity(
        copy_files.get("serving_run") or [],
        identity_payload=identity_payload,
        label="serving-run",
    )
    scanner = file_result.summary.get("scanner")
    scanner_summary = scanner.get("summary") if isinstance(scanner, Mapping) else None
    scanner_config = scanner.get("config") if isinstance(scanner, Mapping) else None
    if not isinstance(scanner_summary, Mapping) or not isinstance(scanner_config, Mapping):
        # Synthetic callers may annotate before scanner metadata is assembled. The
        # strict finalizer still rejects these entries because they lack a contract.
        return file_result
    contracted_serving_entries = attach_v3_source_run_contract(
        serving_entries,
        source_identity=identity,
        scanner_summary=scanner_summary,
        scanner_config=scanner_config,
    )
    copy_files["serving_run"] = contracted_serving_entries
    source_run_contract_sha256 = str(contracted_serving_entries[0].get("source_run_contract_sha256") or "")
    copy_files["serving_code_dictionary"] = attach_v3_dictionary_contract(
        copy_files.get("serving_code_dictionary") or [],
        source_identity=identity,
        source_run_contract_sha256=source_run_contract_sha256,
        scanner_summary=scanner_summary,
    )
    _bind_provider_metadata_contract(
        copy_files,
        identity_payload=identity_payload,
        source_run_contract_sha256=source_run_contract_sha256,
    )
    return file_result


_annotate_v3_file_result_source_identity = _annotate_v3_result_identity


def _shared_v3_identity_traces(
    file_results: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    pairs: list[dict[str, Any]] = []
    for file_result in file_results:
        summary = file_result.get("summary")
        manifest = summary.get("manifest") if isinstance(summary, Mapping) else None
        if not isinstance(manifest, Mapping):
            continue
        identity_payload = manifest.get("physical_artifact_identity")
        artifact_metadata = manifest.get("logical_artifact_provenance")
        source_trace_hash = str(manifest.get("source_trace_hash") or "").strip()
        if (
            not isinstance(identity_payload, Mapping)
            or not isinstance(artifact_metadata, Mapping)
            or not source_trace_hash
        ):
            raise RuntimeError("strict V3 logical source result is missing identity/trace metadata")
        pairs.append(
            {
                **normalized_physical_artifact_identity(identity_payload).as_dict(),
                **dict(artifact_metadata),
                "source_trace_hash": source_trace_hash,
            }
        )
    return pairs


_shared_v3_identity_trace_pairs_from_results = _shared_v3_identity_traces


def _shared_v3_provider_identifier_quarantine(
    file_results: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    payloads: list[Mapping[str, Any]] = []
    for file_result in file_results:
        if file_result.get("skipped"):
            continue
        summary = file_result.get("summary")
        scanner = summary.get("scanner") if isinstance(summary, Mapping) else None
        scanner_summary = scanner.get("summary") if isinstance(scanner, Mapping) else None
        quarantine_record = (
            scanner_summary.get("provider_identifier_quarantine") if isinstance(scanner_summary, Mapping) else None
        )
        if not isinstance(quarantine_record, Mapping):
            raise RuntimeError("strict V3 scanner omitted provider identifier quarantine evidence")
        payloads.append(quarantine_record)
    if not payloads:
        raise RuntimeError("strict V3 publication has no provider identifier quarantine evidence")
    return combine_provider_identifier_quarantines(payloads)


def _sum_v4_tin_only_audits(
    source_file_results: Iterable[Mapping[str, Any]],
) -> int:
    """Combine exact V4 normalization counts across scanned source files."""

    normalization_total = 0
    observed_source_count = 0
    for source_file_result in source_file_results:
        if source_file_result.get("skipped"):
            continue
        file_summary = source_file_result.get("summary")
        scanner_record = file_summary.get("scanner") if isinstance(file_summary, Mapping) else None
        scanner_summary = scanner_record.get("summary") if isinstance(scanner_record, Mapping) else None
        normalization_audit = (
            scanner_summary.get("empty_npi_tin_only_normalization") if isinstance(scanner_summary, Mapping) else None
        )
        source_normalization_count = _verify_v4_tin_only_audit(normalization_audit)
        normalization_total += source_normalization_count
        observed_source_count += 1
        if normalization_total > 2**63 - 1:
            raise RuntimeError("PTG V4 empty-NPI normalization count overflow")
    if observed_source_count == 0:
        raise RuntimeError("PTG V4 publication has no empty-NPI normalization evidence")
    return normalization_total


def _invalid_price_exclusion_observation(
    source_file_result: Mapping[str, Any],
) -> tuple[str, Any] | None:
    """Return one scanner's raw-source binding and exclusion evidence."""

    if source_file_result.get("skipped"):
        return None
    file_summary = source_file_result.get("summary")
    if not isinstance(file_summary, Mapping):
        return "", None
    scanner_record = file_summary.get("scanner")
    scanner_summary = scanner_record.get("summary") if isinstance(scanner_record, Mapping) else None
    observed = scanner_summary.get("invalid_price_exclusion") if isinstance(scanner_summary, Mapping) else None
    return str(file_summary.get("raw_sha256") or ""), observed


def _invalid_price_exclusion_publication_evidence(
    policy: Mapping[str, Any] | None,
    source_file_results: Iterable[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Verify every exact source observation before sealing public evidence."""

    if policy is None:
        return None
    canonical_policy = validate_invalid_price_exclusion_policy(policy)
    expected_by_source = {
        source_by_field["raw_source_sha256"]: invalid_price_exclusion_source_evidence(
            invalid_price_exclusion_source_expectation(
                canonical_policy,
                source_by_field["raw_source_sha256"],
            )
        )
        for source_by_field in canonical_policy["sources"]
    }
    observed_sources: set[str] = set()
    for source_file_result in source_file_results:
        observation = _invalid_price_exclusion_observation(source_file_result)
        if observation is None:
            continue
        raw_source_sha256, observed = observation
        expected = expected_by_source.get(raw_source_sha256)
        if expected is None:
            if observed is not None:
                raise RuntimeError("strict V3 publication has unauthorized invalid-price exclusion evidence")
            continue
        try:
            observed = validate_invalid_price_exclusion_source_evidence(observed)
        except ValueError as exc:
            raise RuntimeError("strict V3 publication has invalid invalid-price exclusion evidence") from exc
        if observed != expected:
            raise RuntimeError("strict V3 publication invalid-price exclusion evidence changed")
        observed_sources.add(raw_source_sha256)
    if observed_sources != set(expected_by_source):
        raise RuntimeError("strict V3 publication did not observe every invalid-price exclusion source")
    return invalid_price_exclusion_evidence(canonical_policy)


def _source_invalid_price_exclusion_expectation(
    options_by_name: Mapping[str, Any],
    downloaded: PTG2DownloadedJob,
) -> dict[str, Any] | None:
    """Return the exact policy slice for one authenticated raw artifact."""

    policy = options_by_name.get(INVALID_PRICE_EXCLUSION_POLICY_FIELD)
    if policy is None:
        return None
    assert downloaded.raw_artifact is not None
    return invalid_price_exclusion_source_expectation(
        policy,
        downloaded.raw_artifact.raw_sha256,
    )


def _shared_v3_source_set_metadata(
    identity_trace_pairs: Iterable[Mapping[str, Any]],
    *,
    expected_source_count: int,
) -> dict[str, Any]:
    """Seal the distinct raw containers from the complete publication input."""

    raw_hashes = {str(pair.get("raw_container_sha256") or "").strip().lower() for pair in identity_trace_pairs}
    metadata = shared_source_set_metadata(raw_hashes)
    if int(metadata["source_count"]) != int(expected_source_count):
        raise RuntimeError("strict V3 source-set seal does not match the complete physical input")
    return metadata


async def _publish_shared_v3_source_dictionary(
    *,
    shared_input_identity: Any,
    identity_trace_pairs: Iterable[Mapping[str, Any]],
    snapshot_id: str,
    expected_source_set: Mapping[str, Any],
) -> tuple[Any, ...]:
    assignments, trace_set_rows = ptg_override(
        "shared_snapshot_source_assignments", shared_snapshot_source_assignments
    )(
        identity_trace_pairs,
        expected_identities=shared_input_identity.source_identities,
    )
    now = ptg_override("_utcnow", _utcnow)()
    await ptg_override("_push_ptg2_objects", _push_ptg2_objects)(
        [{**trace_set_row, "created_at": now} for trace_set_row in trace_set_rows],
        PTG2SourceTraceSet,
        rewrite=True,
    )
    published_source_records = await ptg_override(
        "publish_shared_v3_snapshot_sources", publish_shared_v3_snapshot_sources
    )(
        schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
        snapshot_id=snapshot_id,
        plan_scopes=shared_input_identity.logical_plans,
        coverage_scope_id=shared_input_identity.coverage_scope_id,
        assignments=assignments,
    )
    published_source_set = shared_source_set_metadata(
        source_record["raw_container_sha256"] for source_record in published_source_records
    )
    if published_source_set != dict(expected_source_set):
        raise RuntimeError("strict V3 logical snapshot source-set seal changed during publication")
    return assignments


async def _publish_shared_v3_plan_rows(
    *,
    shared_input_identity: Any,
    snapshot_id: str,
    import_month: datetime.date,
) -> None:
    """Persist source-local plan months before bounded catalog compatibility."""

    plan_rows: list[dict[str, Any]] = []
    plan_month_rows: list[dict[str, Any]] = []
    all_alias_rows: list[dict[str, Any]] = []
    for plan_fields in shared_input_identity.logical_plan_fields_by_scope:
        plan_row, alias_rows, plan_month_row = _ptg2_plan_rows(
            dict(plan_fields),
            snapshot_id,
            import_month,
        )
        plan_month_rows.append(plan_month_row)
        plan_rows.append(plan_row)
        all_alias_rows.extend(alias_rows)
    catalog_status = await ptg_override(
        "_persist_plan_months_and_catalog_request", _persist_plan_months_and_catalog_request
    )(
        snapshot_id=snapshot_id,
        plan_month_rows=plan_month_rows,
        plan_rows=plan_rows,
        alias_rows=all_alias_rows,
    )
    ptg_override("_emit_screen_line", _emit_screen_line)(f"PTG2_PLAN_CATALOG\tstatus={catalog_status}")


def _is_shared_v3_preflight_eligible(
    downloaded_jobs: Sequence[PTG2DownloadedJob],
) -> bool:
    """Return whether downloads carry enough metadata for a scan-free rebind."""

    if not downloaded_jobs:
        return False
    for downloaded in downloaded_jobs:
        if (
            downloaded.error
            or downloaded.raw_artifact is None
            or downloaded.logical_artifact is None
            or str(downloaded.job.get("type") or "").strip().lower() != "in_network"
        ):
            return False
        job = downloaded.job
        if not logical_plan_fields_for_job(job):
            return False
    return True


_shared_v3_preflight_eligible = _is_shared_v3_preflight_eligible
