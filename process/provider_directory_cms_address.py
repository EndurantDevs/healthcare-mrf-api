# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bind a full native address preparation to the admitted CMS serving inputs."""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import text

from process import entity_address_prepared_doctors as source_dependencies
from process.cms_doctors_source_provenance import (
    doctors_source_provenance_digest,
    read_doctors_source_provenance,
)
from process.entity_address_candidate_preparation import (
    _RELATION_OVERRIDES,
    ProviderDirectoryAddressDatasetPin,
    ProviderDirectoryAddressPreparationInput,
    cleanup_prepared_entity_address_generation,
    prepare_provider_directory_entity_address,
    validate_preparation_input,
)
from process.provider_directory_cms_native_inputs import (
    capture_native_address_input_fence,
    require_supported_native_address_inputs,
)
from process.provider_directory_cms_preparation import desired_fence_hash
from process.provider_directory_cms_serving_receipt import capture_native_dependencies
from process.reference_family_result_generation import RELATION_NAMES_BY_IMPORTER

_DOMAIN = b"provider-directory-cms-native-address-input-v1\0"
_RECIPE = {"refresh_mode": "full", "serving_only_refresh": False, "test_mode": False, "publish": True}
_MODULES = (
    "process.provider_directory_fhir",
    "process.importers.provider_directory",
    "process.importers.provider_directory.acquisition",
    "process.importers.provider_directory.acquisition.census",
    "process.importers.provider_directory.acquisition.http_fetch",
    "process.importers.provider_directory.acquisition.last_updated_plan",
    "process.importers.provider_directory.acquisition.last_updated_proof",
    "process.importers.provider_directory.acquisition.last_updated_runner",
    "process.importers.provider_directory.acquisition.last_updated_staging",
    "process.importers.provider_directory.acquisition.linked_resources",
    "process.importers.provider_directory.acquisition.pagination_links",
    "process.importers.provider_directory.acquisition.partition_fetch",
    "process.importers.provider_directory.acquisition.probing",
    "process.importers.provider_directory.acquisition.resource_fetch",
    "process.importers.provider_directory.acquisition.resource_fetch_models",
    "process.importers.provider_directory.acquisition.resource_fetch_page",
    "process.importers.provider_directory.acquisition.resource_fetch_setup",
    "process.importers.provider_directory.acquisition.scan_roles",
    "process.importers.provider_directory.acquisition.uhc_plan_graph",
    "process.importers.provider_directory.artifact_sql",
    "process.importers.provider_directory.artifact_sql.baseline_proof_sql",
    "process.importers.provider_directory.artifact_sql.candidate_universe_sql",
    "process.importers.provider_directory.artifact_sql.content_proof_sql",
    "process.importers.provider_directory.artifact_sql.corroboration_sql",
    "process.importers.provider_directory.artifact_sql.dataset_options_sql",
    "process.importers.provider_directory.artifact_sql.eligibility_sql",
    "process.importers.provider_directory.artifact_sql.fence_dataset_sql",
    "process.importers.provider_directory.artifact_sql.location_sql",
    "process.importers.provider_directory.artifact_sql.publication_sql",
    "process.importers.provider_directory.artifact_sql.receipt_normalization",
    "process.importers.provider_directory.artifact_sql.resource_projection_sql",
    "process.importers.provider_directory.artifact_sql.selection_projection_sql",
    "process.importers.provider_directory.artifact_sql.source_contract_sql",
    "process.importers.provider_directory.artifact_sql.subset_proof_sql",
    "process.importers.provider_directory.artifacts",
    "process.importers.provider_directory.artifacts.artifact_locks",
    "process.importers.provider_directory.artifacts.bundle_cutover",
    "process.importers.provider_directory.artifacts.bundle_orchestration",
    "process.importers.provider_directory.artifacts.dataset_contracts",
    "process.importers.provider_directory.artifacts.dataset_resolution",
    "process.importers.provider_directory.artifacts.dataset_serving_rebuild",
    "process.importers.provider_directory.artifacts.fence_verification",
    "process.importers.provider_directory.artifacts.profile_delta_commit",
    "process.importers.provider_directory.artifacts.profile_delta_deletion",
    "process.importers.provider_directory.artifacts.profile_delta_forecast",
    "process.importers.provider_directory.artifacts.profile_delta_receipt",
    "process.importers.provider_directory.artifacts.profile_followup",
    "process.importers.provider_directory.artifacts.scope_batches",
    "process.importers.provider_directory.artifacts.scope_layout",
    "process.importers.provider_directory.artifacts.scope_lifecycle",
    "process.importers.provider_directory.artifacts.serving_artifacts",
    "process.importers.provider_directory.artifacts.stage_promotion",
    "process.importers.provider_directory.bulk_export",
    "process.importers.provider_directory.bulk_export.capability_refresh",
    "process.importers.provider_directory.bulk_export.checkpoint_manifest",
    "process.importers.provider_directory.bulk_export.checkpoint_runner",
    "process.importers.provider_directory.bulk_export.checkpoint_store",
    "process.importers.provider_directory.bulk_export.checkpoint_streaming",
    "process.importers.provider_directory.bulk_export.http_probe",
    "process.importers.provider_directory.bulk_export.legacy_fetch",
    "process.importers.provider_directory.bulk_export.manifest",
    "process.importers.provider_directory.bulk_export.output_state_sql",
    "process.importers.provider_directory.bulk_export.output_stream",
    "process.importers.provider_directory.bulk_export.output_validators",
    "process.importers.provider_directory.bulk_export.polling",
    "process.importers.provider_directory.bulk_export.security",
    "process.importers.provider_directory.candidate_seeds",
    "process.importers.provider_directory.candidate_seeds.catalog_parsers",
    "process.importers.provider_directory.candidate_seeds.cms_sma",
    "process.importers.provider_directory.candidate_seeds.contact_backfill",
    "process.importers.provider_directory.candidate_seeds.copy_upsert",
    "process.importers.provider_directory.candidate_seeds.resource_rows",
    "process.importers.provider_directory.candidate_seeds.reviewed_seeds",
    "process.importers.provider_directory.candidate_seeds.seed_loader",
    "process.importers.provider_directory.candidate_seeds.seed_utils",
    "process.importers.provider_directory.candidate_seeds.stale_builds",
    "process.importers.provider_directory.candidate_seeds.upsert_expressions",
    "process.importers.provider_directory.capacity",
    "process.importers.provider_directory.capacity.admission",
    "process.importers.provider_directory.capacity.batch_plan",
    "process.importers.provider_directory.capacity.build_resolution",
    "process.importers.provider_directory.capacity.catalog",
    "process.importers.provider_directory.capacity.checkpoints",
    "process.importers.provider_directory.capacity.control_wal",
    "process.importers.provider_directory.capacity.geometry",
    "process.importers.provider_directory.capacity.observation",
    "process.importers.provider_directory.capacity.preflight",
    "process.importers.provider_directory.capacity.preflight_receipts",
    "process.importers.provider_directory.capacity.preflight_state",
    "process.importers.provider_directory.capacity.replay",
    "process.importers.provider_directory.capacity.serving_adoption",
    "process.importers.provider_directory.capacity.serving_state",
    "process.importers.provider_directory.capacity.wal_budget",
    "process.importers.provider_directory.compat",
    "process.importers.provider_directory.endpoint_verification",
    "process.importers.provider_directory.endpoint_verification.candidate_admission",
    "process.importers.provider_directory.endpoint_verification.catalog_cleanup",
    "process.importers.provider_directory.endpoint_verification.checkpoint_scope",
    "process.importers.provider_directory.endpoint_verification.dataset_orphan",
    "process.importers.provider_directory.endpoint_verification.dataset_writes",
    "process.importers.provider_directory.endpoint_verification.progress",
    "process.importers.provider_directory.endpoint_verification.resource_stats",
    "process.importers.provider_directory.endpoint_verification.source_grouping",
    "process.importers.provider_directory.endpoint_verification.subset_proofs",
    "process.importers.provider_directory.endpoint_verification.twin_root_proofs",
    "process.importers.provider_directory.endpoint_verification.verification_sql",
    "process.importers.provider_directory.ingestion",
    "process.importers.provider_directory.ingestion.alohr_stream",
    "process.importers.provider_directory.ingestion.checkpoints",
    "process.importers.provider_directory.ingestion.dataset_candidates",
    "process.importers.provider_directory.ingestion.dataset_network_plan",
    "process.importers.provider_directory.ingestion.dataset_preparation",
    "process.importers.provider_directory.ingestion.dataset_proof",
    "process.importers.provider_directory.ingestion.dataset_storage",
    "process.importers.provider_directory.ingestion.dataset_validation",
    "process.importers.provider_directory.ingestion.group_import",
    "process.importers.provider_directory.ingestion.resource_import",
    "process.importers.provider_directory.ingestion.resource_import_models",
    "process.importers.provider_directory.ingestion.scan_runner",
    "process.importers.provider_directory.ingestion.source_group_prep",
    "process.importers.provider_directory.normalization",
    "process.importers.provider_directory.normalization.alohr",
    "process.importers.provider_directory.normalization.credentials",
    "process.importers.provider_directory.normalization.fhir_fields",
    "process.importers.provider_directory.normalization.fhir_profiles",
    "process.importers.provider_directory.normalization.fhir_resources",
    "process.importers.provider_directory.normalization.payer_overrides",
    "process.importers.provider_directory.normalization.primitives",
    "process.importers.provider_directory.normalization.seed_rows",
    "process.importers.provider_directory.normalization.source_selection",
    "process.importers.provider_directory.normalization.urls",
    "process.importers.provider_directory.options",
    "process.importers.provider_directory.orchestration",
    "process.importers.provider_directory.orchestration.address_overlay_publish",
    "process.importers.provider_directory.orchestration.address_overlay_schema",
    "process.importers.provider_directory.orchestration.address_overlay_sql",
    "process.importers.provider_directory.orchestration.artifact_publication",
    "process.importers.provider_directory.orchestration.dataset_rehydrate",
    "process.importers.provider_directory.orchestration.location_archive",
    "process.importers.provider_directory.orchestration.network_catalog",
    "process.importers.provider_directory.orchestration.run_import_stage",
    "process.importers.provider_directory.orchestration.run_models",
    "process.importers.provider_directory.orchestration.run_modes",
    "process.importers.provider_directory.orchestration.run_orchestrator",
    "process.importers.provider_directory.orchestration.table_bootstrap",
    "process.importers.provider_directory.orchestration.worker_lifecycle",
    "process.importers.provider_directory.pagination",
    "process.importers.provider_directory.pagination.models",
    "process.importers.provider_directory.pagination.urls",
    "process.importers.provider_directory.projection",
    "process.importers.provider_directory.projection.affected_npi",
    "process.importers.provider_directory.projection.bucket_index",
    "process.importers.provider_directory.projection.compact_batch",
    "process.importers.provider_directory.projection.compact_stage",
    "process.importers.provider_directory.projection.evidence_batch",
    "process.importers.provider_directory.projection.evidence_stage",
    "process.importers.provider_directory.projection.profile_publish",
    "process.importers.provider_directory.publication",
    "process.importers.provider_directory.publication.models",
    "process.importers.provider_directory.publication.sql_builders",
    "process.importers.provider_directory.reverse_lookup",
    "process.importers.provider_directory.reverse_lookup.checkpoints",
    "process.importers.provider_directory.reverse_lookup.models",
    "process.importers.provider_directory.reverse_lookup.partition_config",
    "process.importers.provider_directory.reverse_lookup.partitions",
    "process.importers.provider_directory.reverse_lookup.seeds",
    "process.importers.provider_directory.sql_templates",
    "process.importers.provider_directory.sql_templates.expressions",
    "process.importers.provider_directory.sql_templates.payer_constants",
    "process.importers.provider_directory.sql_templates.protocol_constants",
    "process.importers.provider_directory.sql_templates.rendering",
    "process.importers.provider_directory.sql_templates.schema_constants",
    "process.provider_directory_address_overlay_collapse",
    "process.provider_directory_address_overlay_components",
    "process.provider_directory_cms_overlay_projection",
    "process.provider_directory_cms_native_projection",
    "process.provider_directory_cms_typed_offices",
    "process.network_cms_provider_identity",
    "process.provider_directory_cms_native_inputs",
    "process.provider_directory_cms_archive",
    "process.provider_directory_cms_desired_fence",
    "process.entity_address_unified",
    "process.addresses",
    "process.addresses.compat",
    "process.addresses.constants",
    "process.addresses.runtime",
    "process.addresses.sql_templates",
    "process.addresses.inference_sql",
    "process.addresses.facility_candidate_sql",
    "process.addresses.source_select_sql",
    "process.addresses.normalization",
    "process.addresses.normalization.sql_exprs",
    "process.addresses.staging",
    "process.addresses.staging.profiles",
    "process.addresses.staging.compaction",
    "process.addresses.staging.stage_indexes",
    "process.addresses.staging.post_publish_indexes",
    "process.addresses.staging.support_indexes",
    "process.addresses.staging.sharding",
    "process.addresses.staging.raw_sql",
    "process.addresses.staging.materialize_sql",
    "process.addresses.publish",
    "process.addresses.publish.schema_ops",
    "process.addresses.publish.validation",
    "process.addresses.publish.cutover",
    "process.addresses.publish.generation",
    "process.addresses.pipeline",
    "process.addresses.pipeline.alias_integrity",
    "process.addresses.pipeline.coordinates",
    "process.addresses.pipeline.enrichment_sql",
    "process.addresses.pipeline.evidence_fast",
    "process.addresses.pipeline.evidence_sql",
    "process.addresses.pipeline.geo_assurance",
    "process.addresses.pipeline.ingest_phase",
    "process.addresses.pipeline.init_phase",
    "process.addresses.pipeline.post_materialize_phase",
    "process.addresses.pipeline.provider_directory_partial",
    "process.addresses.pipeline.provider_directory_scope",
    "process.addresses.pipeline.raw_enrich_fast",
    "process.addresses.pipeline.rust_unified_pipeline",
    "process.addresses.pipeline.source_prep_phase",
    "process.addresses.pipeline.state",
    "process.addresses.pipeline.support_sql",
    "process.addresses.pipeline.support_stage",
    "process.address_corroboration_phase",
    "process.address_corroboration_scoring",
    "process.address_corroboration_aliases",
    "process.address_corroboration_deferred_apply",
    "process.address_corroboration_rust_aliases",
    "process.entity_address_batch",
    "process.entity_address_aggregation_batch",
    "process.entity_address_source_sharding",
    "process.entity_address_rows_native",
    "process.entity_address_rows_preparation",
    "process.entity_address_candidate_preparation",
    "process.entity_address_preparation_admission",
    "process.provider_directory_cms_preparation",
    "process.provider_directory_cms_inventory",
    "process.entity_address_source_preparation",
    "process.entity_address_prepared_doctors",
    "process.cms_doctors_preparation",
    "process.cms_doctors_source_provenance",
    "process.cms_doctors",
    "process.cms_doctors_artifact",
    "process.cms_doctors_education",
    "process.cms_doctors_groups",
    "process.cms_doctors_rows",
    "process.cms_doctors_organizations",
    "process.cms_doctors_sites",
    "process.entity_address_cutover_contract",
    "process.entity_address_result_generation",
    "process.ext.address_alias_sql",
    "process.ext.address_batch",
    "process.ext.address_batch_copy",
    "process.ext.address_batch_stage",
    "process.ext.address_canon",
    "process.ext.address_format",
    "api.ptg2_geo_projection",
    "api.ptg2_geo_policy",
    "db.models.schema_helpers",
)
_REGISTRY_SOURCE_MODULES = (
    "process.provider_directory_cms_address",
    "process.provider_directory_cms_source_runtime",
    "process.provider_directory_cms_preparation",
    "process.provider_directory_cms_publication",
    "process.network_registry_cms_prepared_pair",
    "process.network_registry_cms_prepared_cleanup",
    "process.network_registry_cms_capture_lock",
    "process.network_registry_cms_source_attempt",
    "process.network_registry_cms_prepared_address",
    "process.network_cms_registry_source_pair",
    "process.network_cms_registry_address_capture",
    "process.network_cms_registry_address_equivalence",
    "process.network_fhir_source_epoch",
    "process.network_fhir_source_custody",
    "process.network_fhir_membership_source",
    "process.network_cms_provider_identity",
    "process.network_membership_writer_closure",
    "process.network_address_projection",
    "process.network_custom_address_source",
    "process.registry_source_recipe_store",
    "process.entity_address_snapshot_ownership",
    "process.entity_address_snapshot_receipt",
    "process.entity_address_snapshot_source",
)
_SEMANTIC_OPTIONS = frozenset({"HLTHPRT_IMPORT_NODE_ID"})


def _native():
    return importlib.import_module("process.entity_address_unified")


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _mapping_digest(*, registry_source=False) -> str:
    """Bind mapper code and serving model definitions without local paths in the identity."""
    native = _native()
    modules = set(_MODULES) | {
        model.__module__
        for model in (
            native.EntityAddressUnified,
            *native.SUPPORT_TABLE_MODELS,
            *source_dependencies._doctors_preparation()._models(),
        )
    }
    if registry_source:
        modules.update(_REGISTRY_SOURCE_MODULES)
    hashes_by_module = {}
    for name in sorted(modules):
        source_path = importlib.import_module(name).__file__
        if source_path is None or not source_path.endswith(".py"):
            raise RuntimeError("cms_address_mapper_source_unavailable")
        hashes_by_module[name] = hashlib.sha256(Path(source_path).read_bytes()).hexdigest()
    sql_templates = importlib.import_module("process.addresses.sql_templates")
    sql_paths = sql_templates.entity_address_sql_template_paths()
    if not sql_paths:
        raise RuntimeError("cms_address_mapper_source_unavailable")
    for sql_path in sql_paths:
        hashes_by_module[f"sql/{sql_path.name}"] = hashlib.sha256(sql_path.read_bytes()).hexdigest()
    hashes_by_module["native_entity_address_rows"] = importlib.import_module(
        "process.entity_address_rows_native"
    ).native_preparation_identity()
    return hashlib.sha256(_DOMAIN + _json(hashes_by_module).encode("ascii")).hexdigest()


def _dataset_pins(fence) -> tuple[ProviderDirectoryAddressDatasetPin, ...]:
    """Carry the complete desired vector, preserving acquisition ownership."""
    return tuple(
        ProviderDirectoryAddressDatasetPin(
            dataset.source_id, dataset.endpoint_id, dataset.dataset_id, dataset.dataset_hash, dataset.evidence_run_id
        )
        for dataset in sorted(fence.datasets, key=lambda item: item.source_id)
    )


_BOOL_OPTION_SPECS: tuple[tuple[str, bool | str], ...] = (
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SOURCE_RECORD_IDS", "DEFAULT_AGGREGATE_SOURCE_RECORD_IDS"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_CODE_BRIDGES", "DEFAULT_BUILD_CODE_BRIDGES"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_FACILITY_CANDIDATES", "DEFAULT_BUILD_FACILITY_CANDIDATES"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_NETWORK_BRIDGE", "DEFAULT_BUILD_NETWORK_BRIDGE"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CHUNKED_LOAD", True),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "DEFAULT_COMPACT_SOURCE_RECORD_IDS"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_DEFER_PUBLISH_VALIDATION", "DEFAULT_DEFER_PUBLISH_VALIDATION"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_FINAL_SUMMARY_COUNTS", "DEFAULT_FINAL_SUMMARY_COUNTS"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_INLINE_SOURCE_EVIDENCE", "DEFAULT_INLINE_SOURCE_EVIDENCE"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_KEY_V2", False),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENTLY", "DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE", "DEFAULT_REQUIRE_INLINE_SOURCE_EVIDENCE"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SPLIT_ARRAY_AGGREGATES", "DEFAULT_SPLIT_ARRAY_AGGREGATES"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY", True),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_EVIDENCE_STAGE", True),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_RAW_STAGE", True),
)
_INT_OPTION_SPECS: tuple[tuple[str, int | str, int], ...] = (
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_CONCURRENCY", "DEFAULT_AGGREGATE_CONCURRENCY", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SHARDS", "DEFAULT_AGGREGATE_SHARDS", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_ATTEMPTS", "DEFAULT_CUTOVER_RETRY_ATTEMPTS", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_BACKOFF_MS", "DEFAULT_CUTOVER_RETRY_BACKOFF_MS", 0),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_MAX_BACKOFF_MS", "DEFAULT_CUTOVER_RETRY_MAX_BACKOFF_MS", 0),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_ENRICH_CONCURRENCY", "DEFAULT_ENRICH_CONCURRENCY", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_ENRICH_SHARDS", "DEFAULT_ENRICH_SHARDS", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_CONCURRENCY", "DEFAULT_EVIDENCE_CONCURRENCY", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "DEFAULT_EVIDENCE_SHARDS", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SOURCE_CONCURRENCY", "DEFAULT_SOURCE_CONCURRENCY", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SOURCE_TABLE_SHARDS", "DEFAULT_SOURCE_TABLE_SHARDS", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_CONCURRENCY", "DEFAULT_SUPPORT_STAGE_CONCURRENCY", 1),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_INDEX_CONCURRENCY", "DEFAULT_SUPPORT_INDEX_CONCURRENCY", 1),
)
_SQL_OPTION_SPECS: tuple[tuple[str, str | None], ...] = (
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_JIT", "DEFAULT_SQL_JIT"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_LOCK_TIMEOUT", "DEFAULT_SQL_LOCK_TIMEOUT"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_MAINTENANCE_WORK_MEM", "DEFAULT_SQL_MAINTENANCE_WORK_MEM"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STATEMENT_TIMEOUT", "DEFAULT_SQL_STATEMENT_TIMEOUT"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SYNCHRONOUS_COMMIT", "DEFAULT_SQL_SYNCHRONOUS_COMMIT"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TEMP_FILE_LIMIT", "DEFAULT_SQL_TEMP_FILE_LIMIT"),
    ("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", "DEFAULT_SQL_WORK_MEM"),
)
_OPTIONAL_TEXT_OPTIONS = ("HLTHPRT_IMPORT_NODE_ID",)


def _native_default(native, spec_default: Any) -> Any:
    return getattr(native, spec_default) if isinstance(spec_default, str) else spec_default


def _resolved_bool_runtime_options(native) -> dict[str, bool]:
    """Resolve effective boolean entity-address options so omitted keys equal explicit defaults."""
    resolved_by_name = {
        name: native._is_env_enabled(name, _native_default(native, spec_default))
        for name, spec_default in _BOOL_OPTION_SPECS
    }
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_PROTECTED_PUBLICATION"] = (
        os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PROTECTED_PUBLICATION", "false").strip().lower() == "true"
    )
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_STAGE"] = True
    return resolved_by_name


def _resolved_int_runtime_options(native) -> dict[str, int]:
    """Resolve effective integer entity-address options against their canonical defaults."""
    resolved_by_name = {
        name: native._env_int(name, _native_default(native, spec_default), minimum=minimum)
        for name, spec_default, minimum in _INT_OPTION_SPECS
    }
    stage_index_concurrency = native._env_int(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY",
        native.DEFAULT_STAGE_INDEX_CONCURRENCY,
        minimum=1,
    )
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY"] = stage_index_concurrency
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENCY"] = native._env_int(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENCY",
        stage_index_concurrency,
        minimum=1,
    )
    return resolved_by_name


def _resolved_text_runtime_options(native) -> dict[str, str | None]:
    """Resolve effective string and SQL entity-address options against canonical defaults."""
    resolved_by_name: dict[str, str | None] = {
        name: native._env_sql_setting(name, _native_default(native, spec_default))
        for name, spec_default in _SQL_OPTION_SPECS
    }
    for name in _OPTIONAL_TEXT_OPTIONS:
        resolved_by_name[name] = native._clean_optional(os.getenv(name))
    raw_stage_profile = (
        (os.getenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE") or native.DEFAULT_STAGE_INDEX_PROFILE)
        .strip()
        .lower()
    )
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_PROFILE"] = (
        raw_stage_profile if raw_stage_profile in native.STAGE_INDEX_PROFILES else native.DEFAULT_STAGE_INDEX_PROFILE
    )
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE"] = native._post_publish_index_profile()
    resolved_by_name["HLTHPRT_ENTITY_ADDRESS_UNIFIED_RAW_GROUP_INDEX_PROFILE"] = native._raw_group_index_profile()
    return resolved_by_name


def _runtime_recipe() -> dict[str, Any]:
    """Reject limited/reused builds and bind resolved semantic entity-address options."""
    native = _native()
    if native.DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE:
        raise RuntimeError("cms_address_full_owned_build_required")
    if not native._is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_STAGE", native.DEFAULT_UNLOGGED_STAGE):
        raise RuntimeError("cms_address_unlogged_preparation_required")
    options_by_name: dict[str, Any] = {
        **_resolved_bool_runtime_options(native),
        **_resolved_int_runtime_options(native),
        **_resolved_text_runtime_options(native),
    }
    known_names = set(options_by_name)
    for name, raw_value in os.environ.items():
        if (
            name.startswith("HLTHPRT_ENTITY_ADDRESS_UNIFIED_") or name in _SEMANTIC_OPTIONS
        ) and name not in known_names:
            options_by_name[name] = raw_value
    return options_by_name


def _desired_doctors(fhir, doctors):
    """Bind complete source evidence and declared prepared names without physical metadata."""
    if doctors is None:
        return None
    source_dependencies._validate_doctors(fhir.db, fhir._schema(), doctors, doctors.relation_overrides)
    return {
        "source_provenance": read_doctors_source_provenance(doctors.source_provenance_json),
        "source_provenance_sha256": doctors_source_provenance_digest(doctors.source_provenance_json),
        "stage_relations": source_dependencies._doctors_preparation().prepared_stage_relations(doctors),
    }


def _desired_geo_bindings(schema, native_input_fence, doctors, dependency_bindings):
    """Keep the incumbent logical fence and substitute only the declared prepared source."""
    expected_by_name = source_dependencies._validate_bindings(
        schema,
        None,
        native_input_fence["geo_bindings"],
        **({"tiger_captured": native_input_fence["tiger_captured"]} if "tiger_captured" in native_input_fence else {}),
    )
    if doctors is not None:
        _target, stage = source_dependencies._doctors_preparation().prepared_stage_relations(doctors)[0]
        expected_by_name[f"{schema}.doctor_clinician_address"] = {"schema_name": schema, "table_name": stage}
        if dependency_bindings is None:
            raise RuntimeError("cms_address_desired_geo_bindings_required")
    supplied_by_name = source_dependencies._named_bindings(
        schema, expected_by_name if dependency_bindings is None else dependency_bindings
    )
    if supplied_by_name != expected_by_name:
        raise RuntimeError("cms_address_desired_geo_bindings_changed")
    return supplied_by_name


def _build_input(
    fhir,
    execution,
    fence,
    dependencies,
    native_input_fence,
    worker_count: int,
    temp_limit: int,
) -> str:
    """Bind source stages and semantics while excluding newly generated address output identities."""
    if (
        type(worker_count) is not int
        or worker_count <= 0
        or type(temp_limit) is not int
        or temp_limit <= 0
        or temp_limit % 1024
    ):
        raise ValueError("cms_address_execution_bounds_invalid")
    attestation = execution.attestation
    require_supported_native_address_inputs(native_input_fence)
    if attestation.operation != "publish" or not any(pin.source_id == "cms-npd" for pin in _dataset_pins(fence)):
        raise RuntimeError("cms_address_publish_selection_required")
    desired_geo_bindings = _desired_geo_bindings(fhir._schema(), native_input_fence, None, None)
    return _json(
        {
            "contract_id": "provider-directory-cms-native-address-input.v1",
            "database_schema": _native()._validate_schema_name(fhir._schema()),
            "desired_fence_hash": desired_fence_hash(fence),
            "dataset_pins": [asdict(pin) for pin in _dataset_pins(fence)],
            "source_context_digest": attestation.source_context_digest,
            "profile_as_of": attestation.desired_profile_as_of,
            "native_dependencies": dependencies,
            "native_input_fence": native_input_fence,
            "desired_doctors": None,
            "desired_geo_bindings": desired_geo_bindings,
            "native_targets": sorted(_native().result_generation.RELATION_NAMES),
            "mapper_digest": _mapping_digest(),
            "recipe": _RECIPE,
            "runtime_options": _runtime_recipe(),
            "worker_count": worker_count,
            "temp_file_limit_bytes_per_backend": temp_limit,
            "max_parallel_workers_per_gather": 0,
            "max_parallel_maintenance_workers": 0,
        }
    )


def _with_doctors_input(fhir, input_json, doctors, dependency_bindings):
    """Extend a serving input with a sealed source; this confers no source-build admission."""
    if doctors is None:
        raise RuntimeError("cms_address_prepared_doctors_required")
    input_by_field = json.loads(input_json)
    input_by_field["desired_doctors"] = _desired_doctors(fhir, doctors)
    input_by_field["desired_geo_bindings"] = _desired_geo_bindings(
        fhir._schema(), input_by_field["native_input_fence"], doctors, dependency_bindings
    )
    return _json(input_by_field)


def _with_registry_source_retention_input(input_json, execution, raw_policy, source_as_of):
    """Bind a closed retention request to this factory's actual fence and selection."""
    from process.provider_directory_cms_capacity_contract import validated_registry_source_retention_policy

    policy = validated_registry_source_retention_policy(raw_policy)
    inputs = json.loads(input_json)
    pin = policy["source_pin"]
    cms_pins = [item for item in inputs["dataset_pins"] if item["source_id"] == "cms-npd"]
    if (
        len(cms_pins) != 1
        or pin["schema_name"] != inputs["database_schema"]
        or pin["as_of"] != source_as_of
        or inputs["profile_as_of"] != execution.attestation.desired_profile_as_of
        or policy["selection_proof_id"] != getattr(execution.attestation, "proof_id", None)
        or any(pin[name] != cms_pins[0][name] for name in ("source_id", "endpoint_id", "dataset_id"))
        or pin["dataset_sha256"] != cms_pins[0]["dataset_hash"]
    ):
        raise ValueError("cms_address_retention_scope_changed")
    inputs["registry_source_retention"] = policy
    inputs["mapper_digest"] = _mapping_digest(registry_source=True)
    return _json(inputs)


@dataclass(frozen=True)
class CMSAddressPreparation:
    """Internal factory consumed by the full serving preparation context."""

    fhir: Any
    execution: Any
    run_id: str
    input_json: str
    doctors: Any = None
    cms_source_as_of: str | None = None

    @property
    def input_hash(self) -> str:
        """Identify the complete native recipe and its admitted semantic inputs."""
        return hashlib.sha256(_DOMAIN + self.input_json.encode("ascii")).hexdigest()

    @property
    def native_targets(self) -> tuple[str, ...]:
        """Return the closed native family required by the capacity reservation."""
        return tuple(json.loads(self.input_json)["native_targets"])

    @property
    def source_relation_overrides(self) -> dict[str, str]:
        """Expose all three signed source inputs for full/Profile preparation."""
        desired = json.loads(self.input_json)["desired_doctors"]
        if desired is None:
            return {}
        relations = desired.get("stage_relations")
        if relations is None:
            relations = tuple((target, stage) for target, stage, _old in desired["stage_oids"])
        return dict(relations)

    def with_prepared_doctors(self, doctors, dependency_bindings) -> CMSAddressPreparation:
        """Bind independently prepared source inputs before the serving capacity plan is signed."""
        return CMSAddressPreparation(
            self.fhir,
            self.execution,
            self.run_id,
            _with_doctors_input(self.fhir, self.input_json, doctors, dependency_bindings),
            doctors,
            self.cms_source_as_of,
        )

    def with_registry_source_retention(self, policy) -> CMSAddressPreparation:
        """Include the validated source policy before capacity input hashing and signing."""
        return CMSAddressPreparation(
            self.fhir,
            self.execution,
            self.run_id,
            _with_registry_source_retention_input(self.input_json, self.execution, policy, self.cms_source_as_of),
            self.doctors,
            self.cms_source_as_of,
        )

    def _current_input(self, fence, expected):
        """Recompute semantic inputs and the desired physical source without changing its incumbent fence."""
        input_json = _build_input(
            self.fhir,
            self.execution,
            fence,
            expected["native_dependencies"],
            expected["native_input_fence"],
            expected["worker_count"],
            expected["temp_file_limit_bytes_per_backend"],
        )
        if self.doctors is not None:
            input_json = _with_doctors_input(self.fhir, input_json, self.doctors, expected["desired_geo_bindings"])
        if "registry_source_retention" in expected:
            input_json = _with_registry_source_retention_input(
                input_json, self.execution, expected["registry_source_retention"], _cms_source_as_of(fence)
            )
        return input_json

    def _assert_inputs(self, fence, admission):
        expected = json.loads(self.input_json)
        try:
            current_input = self._current_input(fence, expected)
        except ValueError:
            raise RuntimeError("cms_address_admitted_inputs_changed") from None
        if (
            admission.plan.native_address_input_hash != self.input_hash
            or admission.plan.native_address_targets != self.native_targets
            or admission.plan.worker_count != expected["worker_count"]
            or admission.plan.temp_file_limit_bytes_per_backend != expected["temp_file_limit_bytes_per_backend"]
            or current_input != self.input_json
        ):
            raise RuntimeError("cms_address_admitted_inputs_changed")
        return expected

    async def _assert_dependencies(self, expected, admission=None):
        """Compare every native input in one repeatable, read-only snapshot."""
        from process.provider_directory_generic_source_policy import is_source_storage_required

        if is_source_storage_required():
            from process.entity_address_source_preparation import source_dependency_session

            async with source_dependency_session(self.fhir.db, admission, self.input_hash) as session:
                actual = await capture_native_dependencies(session, self.fhir._schema())
                native_input_fence = await capture_native_address_input_fence(session, self.fhir._schema())
        else:
            async with self.fhir.db.session() as session:
                await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
                actual = await capture_native_dependencies(session, self.fhir._schema())
                native_input_fence = await capture_native_address_input_fence(session, self.fhir._schema())
        if actual != expected["native_dependencies"] or native_input_fence != expected["native_input_fence"]:
            raise RuntimeError("cms_address_native_dependencies_changed")

    @asynccontextmanager
    async def __call__(self, fence, relation_overrides, overlay, admission, *, archive=None):
        """Prepare the complete desired address family before Profile materialization."""
        if self.fhir.db is not _native().db or self.fhir.db._transaction_binding() is not None:
            raise RuntimeError("cms_address_preparation_requires_shared_unbound_database")
        expected = self._assert_inputs(fence, admission)
        await self._assert_dependencies(expected, admission)
        overrides_by_name = dict(relation_overrides)
        for name in RELATION_NAMES_BY_IMPORTER["cms-doctors"]:
            stage = self.source_relation_overrides.get(name)
            if name in overrides_by_name and overrides_by_name[name] != stage:
                raise RuntimeError("cms_address_doctors_override_unproved")
            if stage is not None:
                overrides_by_name[name] = stage
        inputs = _preparation_inputs(
            fence, overrides_by_name, overlay, expected["native_dependencies"], expected["profile_as_of"]
        )
        await self._assert_prepared_dependencies(inputs, expected, admission, archive)
        context = await _new_context(self.run_id, self.fhir._schema())
        prepared = await prepare_provider_directory_entity_address(
            context,
            dict(_RECIPE),
            preparation_input=inputs,
            admission=admission,
            native_input_hash=self.input_hash,
            doctors=self.doctors,
            dependency_bindings=expected["desired_geo_bindings"],
            archive=archive,
        )
        if prepared is None:
            raise RuntimeError("cms_address_preparation_incomplete")
        try:
            self._assert_inputs(fence, admission)
            await self._assert_dependencies(expected, admission)
            if tuple(sorted(table for table, _stage in prepared.stage_relations)) != self.native_targets:
                raise RuntimeError("cms_address_native_targets_changed")
            prepared.context["cms_native_address_input_json"] = self.input_json
            from process.provider_directory_generic_source_policy import is_source_storage_required

            if is_source_storage_required():
                from process.entity_address_source_preparation import require_source_generation

                require_source_generation(prepared, admission)
            yield prepared
        finally:
            await cleanup_prepared_entity_address_generation(prepared)

    async def _assert_prepared_dependencies(self, inputs, expected, admission, archive):
        """Keep the complete desired input verifier before stage creation on its actual actor."""
        from process.provider_directory_generic_source_policy import is_source_storage_required

        options_by_name = dict(
            doctors=self.doctors, dependency_bindings=expected["desired_geo_bindings"], archive=archive
        )
        if is_source_storage_required():
            from process.entity_address_source_preparation import source_dependency_transaction

            async with source_dependency_transaction(self.fhir.db, admission, self.input_hash):
                await source_dependencies.capture_dependencies(
                    self.fhir.db, self.fhir._schema(), inputs.relation_overrides, **options_by_name
                )
        else:
            await source_dependencies.capture_dependencies(
                self.fhir.db, self.fhir._schema(), inputs.relation_overrides, **options_by_name
            )


def _preparation_inputs(fence, overrides, overlay, dependencies, semantic_as_of):
    if overlay is None or type(overlay.relation) is not str or not overlay.relation:
        raise RuntimeError("cms_address_staged_overlay_required")
    inputs = ProviderDirectoryAddressPreparationInput(
        _dataset_pins(fence),
        overlay.relation,
        dependencies["alias_generation"],
        tuple((name, overrides[name]) for name in sorted(_RELATION_OVERRIDES) if name in overrides),
        semantic_as_of=semantic_as_of,
    )
    validate_preparation_input(inputs)
    return inputs


async def _new_context(run_id: str, schema: str) -> dict[str, Any]:
    """Use a unique suffix and refuse every occupied native stage name before building."""
    native = _native()
    context_by_field = {"control_run_id": run_id}
    await native.startup(context_by_field)
    context_by_field["import_date"] = "cms" + uuid.uuid4().hex[:20]
    stage_table_names = [
        native.make_class(model, context_by_field["import_date"]).__tablename__
        for model in (native.EntityAddressUnified, *native.SUPPORT_TABLE_MODELS)
    ]
    from process import address_corroboration_scoring as payer_corroboration

    stage_table_names.extend(
        builder(stage_table_names[0])
        for builder in (
            native._raw_stage_table_name,
            native._evidence_stage_table_name,
            native._compact_stage_table_name,
            payer_corroboration.payer_corroboration_table_name,
            payer_corroboration.corroboration_alias_table_name,
            payer_corroboration.hospital_buildings_table_name,
            payer_corroboration.score_load_table_name,
        )
    )
    for name in stage_table_names:
        if (
            await native.db.scalar("SELECT to_regclass(:relation)::oid::bigint", relation=f"{schema}.{name}")
            is not None
        ):
            raise RuntimeError("cms_address_stage_name_occupied")
    return context_by_field


def _cms_source_as_of(fence):
    """Read the exact CMS date already bound by the authenticated desired fence."""
    datasets = [dataset for dataset in fence.datasets if dataset.source_id == "cms-npd"]
    return getattr(datasets[0], "semantic_projection_as_of", None) if len(datasets) == 1 else None


def cms_address_preparation(
    fhir,
    execution,
    fence,
    native_dependencies,
    *,
    native_input_fence: dict,
    run_id: str,
    worker_count: int,
    temp_file_limit_bytes_per_backend: int,
) -> CMSAddressPreparation:
    """Build the deterministic input used by both capacity geometry and native preparation."""
    if not isinstance(run_id, str) or not re.fullmatch(r"run_[0-9a-f]{32}", run_id):
        raise ValueError("cms_address_control_run_invalid")
    return CMSAddressPreparation(
        fhir,
        execution,
        run_id,
        _build_input(
            fhir,
            execution,
            fence,
            native_dependencies,
            native_input_fence,
            worker_count,
            temp_file_limit_bytes_per_backend,
        ),
        cms_source_as_of=_cms_source_as_of(fence),
    )


def admitted_native_input_fence(prepared, address, native_dependencies) -> dict:
    """Recover the native fence only from this prepared family's signed input."""
    admission = prepared.nonprofile_admission
    input_json = address.context.get("cms_native_address_input_json")
    if (
        admission is None
        or not isinstance(input_json, str)
        or (
            hashlib.sha256(_DOMAIN + input_json.encode("ascii")).hexdigest() != admission.plan.native_address_input_hash
        )
    ):
        raise RuntimeError("cms_address_admitted_input_proof_required")
    archive = getattr(prepared, "archive_delta", None)
    address_archive = getattr(getattr(address, "native_dependencies", None), "archive", None)
    if (archive is not None or address_archive is not None) and (
        archive is not address_archive
        or archive.admission is not admission
        or archive.native_input_hash != admission.plan.native_address_input_hash
    ):
        raise RuntimeError("cms_address_prepared_archive_changed")
    input_by_field = json.loads(input_json)
    if input_by_field["native_dependencies"] != native_dependencies:
        raise RuntimeError("cms_address_admitted_native_dependencies_changed")
    native_input_fence = input_by_field["native_input_fence"]
    require_supported_native_address_inputs(native_input_fence)
    return native_input_fence
