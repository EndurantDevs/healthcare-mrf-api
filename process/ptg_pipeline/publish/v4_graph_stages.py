# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage planning, unlogged DDL/COPY loading, diagnostics, and metadata for V4 graph publication."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from api.ptg2_code_filters import INFERRED_PROVIDER_TAXONOMY_RULES
from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_block_build_pins import SharedBlockBuildPinLease
from process.ptg_parts.ptg2_shared_publish import _copy_binary_file_to_stage
from process.ptg_parts.ptg2_v4_graph_compiler import V4GraphCompilationResult
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS,
    PTG2_V4_GRAPH_RESOURCE_FIELDS,
    PTG2_V4_NPI_TABLE,
    publish_v4_heavy_owners,
    publish_v4_relation_manifests,
)
from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
    V4InferredTaxonomyPublication,
    publish_prepared_v4_inferred_taxonomy_candidates,
)
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import (
    _progress_callback_kwargs,
    _V4AtomicPublishContext,
    _V4DenseDictionaryStage,
    _V4TaxIdentityContract,
)
from process.ptg_pipeline.publish.v4_dictionaries import _cleanup_v4_dictionary_attempt
from process.ptg_pipeline.publish.v4_references import _v4_compiler_artifact
from process.ptg_pipeline.publish.v4_tax_identity import (
    _v4_tax_artifact_byte_count,
    _validated_v4_tax_identity_contract,
)

_V4_SUMMARY_INT_DIAGNOSTICS = (
    "max_set_patterns_per_set",
    "max_set_components_per_fallback_set",
    "max_online_group_keys_per_set",
    "max_online_source_owners_per_set",
    "max_online_source_members_per_set",
    "max_online_source_pages_per_set",
    "max_online_source_bytes_per_set",
    "online_group_npi_batch_size",
    "max_online_group_npi_members_per_set",
    "max_online_group_npi_locator_pages_per_set",
    "max_online_group_npi_member_pages_per_set",
    "max_online_group_npi_bytes_per_set",
    "max_online_group_npi_batches_per_set",
    "provider_expansion_rate_page_rows",
    "max_online_provider_expansion_rate_rows",
    "max_online_provider_expansion_provider_sets",
    "max_online_provider_expansion_graph_batches",
)
_V4_OBSERVE_INT_DIAGNOSTICS = (
    ("maximum_group_npi_member_work", "maximum_online_group_npi_member_work"),
    ("maximum_group_npi_locator_page_work", "maximum_online_group_npi_locator_page_work"),
    ("maximum_group_npi_member_page_work", "maximum_online_group_npi_member_page_work"),
    ("maximum_group_npi_byte_work", "maximum_online_group_npi_byte_work"),
    ("maximum_group_npi_batch_work", "maximum_online_group_npi_batch_work"),
    ("group_unsafe_set_count", "npi_prefix_group_unsafe_set_count"),
    ("physical_unsafe_set_count", "npi_prefix_physical_unsafe_set_count"),
    ("simulated_set_count", "npi_prefix_simulated_set_count"),
    ("override_raw_bytes", "npi_prefix_override_raw_bytes"),
    ("worst_groups_to_target", "npi_prefix_worst_groups_to_target"),
    ("worst_member_count", "npi_prefix_worst_member_count"),
    ("worst_source_owner_work", "npi_prefix_worst_source_owner_work"),
    ("worst_source_member_work", "npi_prefix_worst_source_member_work"),
    ("worst_source_page_work", "npi_prefix_worst_source_page_work"),
    ("worst_source_byte_work", "npi_prefix_worst_source_byte_work"),
    ("worst_group_npi_member_work", "npi_prefix_worst_group_npi_member_work"),
    ("worst_group_npi_locator_page_work", "npi_prefix_worst_group_npi_locator_page_work"),
    ("worst_group_npi_member_page_work", "npi_prefix_worst_group_npi_member_page_work"),
    ("worst_group_npi_byte_work", "npi_prefix_worst_group_npi_byte_work"),
    ("worst_group_npi_batch_work", "npi_prefix_worst_group_npi_batch_work"),
    ("worst_online_groups_to_target", "npi_prefix_worst_online_groups_to_target"),
    ("worst_online_group_work_bound", "npi_prefix_worst_online_group_work_bound"),
    ("worst_online_member_count", "npi_prefix_worst_online_member_count"),
    ("worst_online_source_owner_work", "npi_prefix_worst_online_source_owner_work"),
    ("worst_online_source_member_work", "npi_prefix_worst_online_source_member_work"),
    ("worst_online_source_page_work", "npi_prefix_worst_online_source_page_work"),
    ("worst_online_source_byte_work", "npi_prefix_worst_online_source_byte_work"),
    ("worst_online_group_npi_member_work", "npi_prefix_worst_online_group_npi_member_work"),
    ("worst_online_group_npi_locator_page_work", "npi_prefix_worst_online_group_npi_locator_page_work"),
    ("worst_online_group_npi_member_page_work", "npi_prefix_worst_online_group_npi_member_page_work"),
    ("worst_online_group_npi_byte_work", "npi_prefix_worst_online_group_npi_byte_work"),
    ("worst_online_group_npi_batch_work", "npi_prefix_worst_online_group_npi_batch_work"),
)
_V4_OBSERVE_BOOL_DIAGNOSTICS = (
    ("worst_uses_override", "npi_prefix_worst_provider_set_uses_override"),
    ("worst_uses_component_fallback", "npi_prefix_worst_uses_component_fallback"),
    ("worst_online_groups_to_target_exact", "npi_prefix_worst_online_groups_to_target_exact"),
    ("worst_online_uses_component_fallback", "npi_prefix_worst_online_uses_component_fallback"),
)
_V4_OBSERVE_RAW_DIAGNOSTICS = (
    ("worst_provider_set_key", "npi_prefix_worst_provider_set_key"),
    ("worst_online_provider_set_key", "npi_prefix_worst_online_provider_set_key"),
)
_V4_OBSERVE_HEX_DIAGNOSTICS = (
    ("worst_member_digest", "npi_prefix_worst_member_digest"),
    ("worst_online_member_digest", "npi_prefix_worst_online_member_digest"),
)


@dataclass(frozen=True)
class _V4DictionaryStagePlan:
    """Randomized unlogged stage tables and validation specs for one V4 attempt."""

    schema: str
    root_representation: str
    root_pattern_count: int
    expected_npi_count: int
    expected_prefix_owner_count: int
    expected_prefix_member_count: int
    prefix_target: int
    group_stage: str
    component_stage: str
    npi_stage: str
    pattern_stage: str
    prefix_stage: str
    tax_identity_stage: str
    group_tax_identity_stage: str
    stages: tuple[str, ...]
    create_statements: tuple[str, ...]
    dictionary_stages: tuple[_V4DenseDictionaryStage, ...]
    tax_dictionary_stage: _V4DenseDictionaryStage
    tax_identity_contract: _V4TaxIdentityContract
    tax_identity_artifact_bytes: int
    taxonomy_artifact: Any
    reference_artifact: Any


@dataclass
class _V4PinLeaseHolder:
    """Track whether an active CAS build pin lease still needs closing on exit."""

    lease: SharedBlockBuildPinLease
    closed: bool = False


@dataclass(frozen=True)
class _V4ResourceEvidence:
    """Authenticated V4 resource accounting carried into graph diagnostics."""

    compressed_acquisition_bytes: int
    empty_npi_tin_only_normalization_count: int


def _v4_stage_names(token: str) -> dict[str, str]:
    return {
        "group": f"ptg2_v4_group_stage_{token}",
        "component": f"ptg2_v4_component_stage_{token}",
        "npi": f"ptg2_v4_npi_stage_{token}",
        "pattern": f"ptg2_v4_pattern_stage_{token}",
        "prefix": f"ptg2_v4_npi_prefix_stage_{token}",
        "tax_identity": f"ptg2_v4_tax_identity_stage_{token}",
        "group_tax": f"ptg2_v4_group_tax_identity_stage_{token}",
    }


def _v4_stage_create_statements(
    *,
    schema: str,
    stage_names: Mapping[str, str],
    prefix_target: int,
    include_pattern: bool,
) -> tuple[str, ...]:
    """Build unlogged stage DDL statements in creation order."""
    statements = [
        f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['group'])} "
        "(provider_group_key integer PRIMARY KEY CHECK (provider_group_key >= 0), "
        " provider_group_global_id_128 bytea NOT NULL UNIQUE "
        " CHECK (octet_length(provider_group_global_id_128) = 16))",
        f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['component'])} "
        "(component_key integer PRIMARY KEY CHECK (component_key >= 0), "
        " component_global_id_128 bytea NOT NULL "
        " CHECK (octet_length(component_global_id_128) = 16))",
        f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['npi'])} "
        "(npi_key integer PRIMARY KEY CHECK (npi_key >= 0), "
        " npi bigint NOT NULL UNIQUE CHECK (npi BETWEEN 1000000000 AND 9999999999))",
        f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['prefix'])} "
        "(provider_set_key integer PRIMARY KEY CHECK (provider_set_key >= 0), "
        f" member_count integer NOT NULL CHECK (member_count BETWEEN 0 AND {prefix_target}), "
        " member_digest bytea NOT NULL CHECK (octet_length(member_digest) = 32))",
        f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['tax_identity'])} "
        "(tin_key integer PRIMARY KEY CHECK (tin_key >= 0), "
        " tin_id_128 bytea NOT NULL CHECK (octet_length(tin_id_128) = 16), "
        " tin_hmac_sha256 bytea NOT NULL UNIQUE CHECK (octet_length(tin_hmac_sha256) = 32))",
        f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['group_tax'])} "
        "(provider_group_global_id_128 bytea PRIMARY KEY "
        " CHECK (octet_length(provider_group_global_id_128) = 16), "
        " tax_identity_state text NOT NULL, tin_key integer, source_bitmap bytea NOT NULL)",
    ]
    if include_pattern:
        statements.append(
            f"CREATE UNLOGGED TABLE {schema}.{_quote_ident(stage_names['pattern'])} "
            "(pattern_key integer PRIMARY KEY CHECK (pattern_key >= 0), "
            " pattern_digest bytea NOT NULL CHECK (octet_length(pattern_digest) = 32), "
            " set_count bigint NOT NULL CHECK (set_count >= 0))"
        )
    return tuple(statements)


def _v4_core_dictionary_stages(
    compilation: V4GraphCompilationResult,
    stage_names: Mapping[str, str],
    prefix_target: int,
) -> list[_V4DenseDictionaryStage]:
    npi_table = publish_override("PTG2_V4_NPI_TABLE", PTG2_V4_NPI_TABLE)
    return [
        _V4DenseDictionaryStage(
            stage_table=stage_names["group"],
            key_name="provider_group_key",
            expected_count=int(compilation.observe.get("group_count") or 0),
            target_table="ptg2_v3_provider_group",
            columns=("provider_group_key", "provider_group_global_id_128"),
            value_predicate="octet_length(provider_group_global_id_128) = 16",
        ),
        _V4DenseDictionaryStage(
            stage_table=stage_names["component"],
            key_name="component_key",
            expected_count=int(compilation.observe.get("component_count") or 0),
            target_table="ptg2_v4_provider_component",
            columns=("component_key", "component_global_id_128"),
            value_predicate="octet_length(component_global_id_128) = 16",
        ),
        _V4DenseDictionaryStage(
            stage_table=stage_names["npi"],
            key_name="npi_key",
            expected_count=int(compilation.observe.get("npi_count") or 0),
            target_table=npi_table,
            columns=("npi_key", "npi"),
            value_predicate="npi BETWEEN 1000000000 AND 9999999999",
        ),
        _V4DenseDictionaryStage(
            stage_table=stage_names["prefix"],
            key_name="provider_set_key",
            expected_count=int(compilation.observe.get("npi_prefix_override_owner_count") or 0),
            target_table="ptg2_v4_provider_set_npi_prefix",
            columns=("provider_set_key", "member_count", "member_digest"),
            value_predicate=f"member_count BETWEEN 0 AND {prefix_target} AND octet_length(member_digest) = 32",
            sum_expression="member_count",
            expected_sum=int(compilation.observe.get("npi_prefix_override_member_count") or 0),
            dense_keys=False,
        ),
    ]


def _build_v4_dictionary_stages(
    compilation: V4GraphCompilationResult,
    *,
    stage_names: Mapping[str, str],
    prefix_target: int,
    root_pattern_count: int,
    tax_identity_contract: _V4TaxIdentityContract,
) -> tuple[tuple[_V4DenseDictionaryStage, ...], _V4DenseDictionaryStage]:
    """Construct dense and sparse validation specs for one V4 graph attempt."""
    stages = _v4_core_dictionary_stages(compilation, stage_names, prefix_target)
    if compilation.pattern_copy_path is not None:
        stages.append(
            _V4DenseDictionaryStage(
                stage_table=stage_names["pattern"],
                key_name="pattern_key",
                expected_count=root_pattern_count,
                target_table="ptg2_v4_pattern",
                columns=("pattern_key", "pattern_digest", "set_count"),
                value_predicate="octet_length(pattern_digest) = 32 AND set_count >= 0",
            )
        )
    tax_stage = _V4DenseDictionaryStage(
        stage_table=stage_names["tax_identity"],
        key_name="tin_key",
        expected_count=tax_identity_contract.tax_identity_count,
        target_table="ptg2_provider_tax_identity",
        columns=("tin_key", "tin_id_128", "tin_hmac_sha256"),
        value_predicate=(
            "octet_length(tin_id_128) = 16 "
            "AND octet_length(tin_hmac_sha256) = 32 "
            "AND tin_id_128 = substring(tin_hmac_sha256 FROM 1 FOR 16)"
        ),
    )
    return tuple(stages), tax_stage


def _ordered_v4_stage_tables(stage_names: Mapping[str, str], include_pattern: bool) -> tuple[str, ...]:
    stage_tables = [
        stage_names["group"],
        stage_names["component"],
        stage_names["npi"],
        stage_names["prefix"],
        stage_names["tax_identity"],
        stage_names["group_tax"],
    ]
    if include_pattern:
        stage_tables.append(stage_names["pattern"])
    return tuple(stage_tables)


def _build_v4_stage_plan(
    compilation: V4GraphCompilationResult,
    schema_name: str,
) -> _V4DictionaryStagePlan:
    """Validate compiler contracts and assemble randomized stage definitions."""
    validate_tax = publish_override("_validated_v4_tax_identity_contract", _validated_v4_tax_identity_contract)
    tax_bytes_fn = publish_override("_v4_tax_artifact_byte_count", _v4_tax_artifact_byte_count)
    compiler_artifact = publish_override("_v4_compiler_artifact", _v4_compiler_artifact)
    schema = _quote_ident(schema_name)
    root_representation = "pattern_v1" if compilation.selected_layout == "pattern" else "direct_v1"
    root_pattern_count = (
        int(compilation.observe.get("pattern_count") or 0) if root_representation == "pattern_v1" else 0
    )
    tax_identity_contract = validate_tax(compilation)
    tax_identity_artifact_bytes = tax_bytes_fn(compilation)
    taxonomy_artifact = compiler_artifact(compilation, "inferred_taxonomy_candidates")
    reference_artifact = compiler_artifact(compilation, "graph_references")
    prefix_target = int(compilation.summary["npi_prefix_target"])
    stage_names = _v4_stage_names(uuid.uuid4().hex[:20])
    include_pattern = compilation.pattern_copy_path is not None
    dictionary_stages, tax_dictionary_stage = _build_v4_dictionary_stages(
        compilation,
        stage_names=stage_names,
        prefix_target=prefix_target,
        root_pattern_count=root_pattern_count,
        tax_identity_contract=tax_identity_contract,
    )
    return _V4DictionaryStagePlan(
        schema=schema,
        root_representation=root_representation,
        root_pattern_count=root_pattern_count,
        expected_npi_count=int(compilation.observe.get("npi_count") or 0),
        expected_prefix_owner_count=int(compilation.observe.get("npi_prefix_override_owner_count") or 0),
        expected_prefix_member_count=int(compilation.observe.get("npi_prefix_override_member_count") or 0),
        prefix_target=prefix_target,
        group_stage=stage_names["group"],
        component_stage=stage_names["component"],
        npi_stage=stage_names["npi"],
        pattern_stage=stage_names["pattern"],
        prefix_stage=stage_names["prefix"],
        tax_identity_stage=stage_names["tax_identity"],
        group_tax_identity_stage=stage_names["group_tax"],
        stages=_ordered_v4_stage_tables(stage_names, include_pattern),
        create_statements=_v4_stage_create_statements(
            schema=schema,
            stage_names=stage_names,
            prefix_target=prefix_target,
            include_pattern=include_pattern,
        ),
        dictionary_stages=dictionary_stages,
        tax_dictionary_stage=tax_dictionary_stage,
        tax_identity_contract=tax_identity_contract,
        tax_identity_artifact_bytes=tax_identity_artifact_bytes,
        taxonomy_artifact=taxonomy_artifact,
        reference_artifact=reference_artifact,
    )


async def _create_v4_dictionary_stages(
    stage_plan: _V4DictionaryStagePlan,
    *,
    prepared_tax_identity_source: Any,
    progress_callback: Callable[[str, int], None] | None,
) -> None:
    """Create randomized unlogged stages and clean partial creations on failure."""
    active_db = publish_override("db", db)
    cleanup_attempt = publish_override("_cleanup_v4_dictionary_attempt", _cleanup_v4_dictionary_attempt)
    created_stages: list[str] = []
    try:
        for stage_name, statement in zip(stage_plan.stages, stage_plan.create_statements, strict=True):
            await active_db.status(statement)
            created_stages.append(stage_name)
            if progress_callback is not None:
                progress_callback("publish_batches", 1)
    except BaseException:
        await cleanup_attempt(
            schema=stage_plan.schema,
            stages=created_stages,
            prepared_tax_identity_source=prepared_tax_identity_source,
            preserve_primary_error=True,
        )
        raise


async def _copy_v4_dictionary_stages(
    compilation: V4GraphCompilationResult,
    *,
    schema_name: str,
    stage_plan: _V4DictionaryStagePlan,
    progress_callback: Callable[[str, int], None] | None,
) -> None:
    """Stream all authenticated compiler COPY files into their unlogged stages."""
    copy_binary = publish_override("_copy_binary_file_to_stage", _copy_binary_file_to_stage)
    progress_kwargs = _progress_callback_kwargs(progress_callback)
    copy_jobs: list[tuple[Any, str, tuple[str, ...]]] = [
        (compilation.group_copy_path, stage_plan.group_stage, ("provider_group_key", "provider_group_global_id_128")),
        (
            compilation.component_copy_path,
            stage_plan.component_stage,
            ("component_key", "component_global_id_128"),
        ),
        (compilation.npi_copy_path, stage_plan.npi_stage, ("npi_key", "npi")),
        (
            compilation.provider_set_npi_prefix_override_copy_path,
            stage_plan.prefix_stage,
            ("provider_set_key", "member_count", "member_digest"),
        ),
        (
            compilation.provider_tax_identity_copy_path,
            stage_plan.tax_identity_stage,
            ("tin_key", "tin_id_128", "tin_hmac_sha256"),
        ),
        (
            compilation.provider_group_tax_identity_copy_path,
            stage_plan.group_tax_identity_stage,
            ("provider_group_global_id_128", "tax_identity_state", "tin_key", "source_bitmap"),
        ),
    ]
    if compilation.pattern_copy_path is not None:
        copy_jobs.append(
            (compilation.pattern_copy_path, stage_plan.pattern_stage, ("pattern_key", "pattern_digest", "set_count"))
        )
    for copy_path, stage_table, columns in copy_jobs:
        await copy_binary(
            copy_path,
            schema_name=schema_name,
            stage_table=stage_table,
            columns=columns,
            **progress_kwargs,
        )


def _v4_graph_diagnostic_params(
    *,
    snapshot_key: int,
    compilation: V4GraphCompilationResult,
    stage_plan: _V4DictionaryStagePlan,
    resource_evidence: _V4ResourceEvidence,
) -> dict[str, Any]:
    """Assemble exact diagnostic parameters from compiler summary and observations."""
    params: dict[str, Any] = {
        "snapshot_key": int(snapshot_key),
        "compressed_acquisition_bytes": int(resource_evidence.compressed_acquisition_bytes),
        "input_factor_bytes": int(compilation.resource_admission["input_factor_bytes"]),
        "factor_edge_count": int(compilation.resource_admission["factor_edge_count"]),
        "empty_npi_tin_only_normalization_count": int(resource_evidence.empty_npi_tin_only_normalization_count),
        "npi_prefix_target": stage_plan.prefix_target,
        "override_owner_count": stage_plan.expected_prefix_owner_count,
        "override_member_count": stage_plan.expected_prefix_member_count,
    }
    for column_name in _V4_SUMMARY_INT_DIAGNOSTICS:
        params[column_name] = int(compilation.summary[column_name])
    for column_name, observe_key in _V4_OBSERVE_INT_DIAGNOSTICS:
        params[column_name] = int(compilation.observe[observe_key])
    for column_name, observe_key in _V4_OBSERVE_BOOL_DIAGNOSTICS:
        params[column_name] = bool(compilation.observe[observe_key])
    for column_name, observe_key in _V4_OBSERVE_RAW_DIAGNOSTICS:
        params[column_name] = compilation.observe[observe_key]
    for column_name, observe_key in _V4_OBSERVE_HEX_DIAGNOSTICS:
        raw_digest = compilation.observe.get(observe_key)
        params[column_name] = bytes.fromhex(str(raw_digest)) if raw_digest is not None else None
    return params


async def _reject_unexpected_v4_patterns(session: Any, schema: str, snapshot_key: int) -> None:
    active_db = publish_override("db", db)
    has_unexpected = await session.scalar(
        active_db.text(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v4_pattern
                 WHERE snapshot_key = :snapshot_key
                 LIMIT 1
            )
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    if bool(has_unexpected):
        raise RuntimeError("PTG V4 persisted dictionary rows changed")


async def _publish_v4_graph_diagnostics(
    session: Any,
    *,
    snapshot_key: int,
    compilation: V4GraphCompilationResult,
    stage_plan: _V4DictionaryStagePlan,
    resource_evidence: _V4ResourceEvidence,
) -> None:
    """Persist and re-verify graph diagnostics plus absence of unexpected patterns."""
    active_db = publish_override("db", db)
    resource_fields = publish_override("PTG2_V4_GRAPH_RESOURCE_FIELDS", PTG2_V4_GRAPH_RESOURCE_FIELDS)
    diagnostic_fields = publish_override("PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS", PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS)
    diagnostic_parameters_by_name = _v4_graph_diagnostic_params(
        snapshot_key=snapshot_key,
        compilation=compilation,
        stage_plan=stage_plan,
        resource_evidence=resource_evidence,
    )
    diagnostic_columns = (*resource_fields, *diagnostic_fields)
    diagnostic_column_sql = ", ".join(diagnostic_columns)
    diagnostic_value_sql = ", ".join(f":{column}" for column in diagnostic_columns)
    await session.execute(
        active_db.text(
            f"""
            INSERT INTO {stage_plan.schema}.ptg2_v4_provider_graph_diagnostic
                (snapshot_key, {diagnostic_column_sql})
            VALUES
                (:snapshot_key, {diagnostic_value_sql})
            ON CONFLICT DO NOTHING
            """
        ),
        diagnostic_parameters_by_name,
    )
    diagnostic_result = await session.execute(
        active_db.text(
            f"""
            SELECT {diagnostic_column_sql}
              FROM {stage_plan.schema}.ptg2_v4_provider_graph_diagnostic
             WHERE snapshot_key = :snapshot_key
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    if tuple(diagnostic_result.one()) != tuple(diagnostic_parameters_by_name[column] for column in diagnostic_columns):
        raise RuntimeError("PTG V4 persisted graph diagnostics changed")
    if compilation.pattern_copy_path is None:
        await _reject_unexpected_v4_patterns(session, stage_plan.schema, snapshot_key)


async def _publish_v4_graph_metadata(
    session: Any,
    *,
    publication_context: _V4AtomicPublishContext,
    compilation: V4GraphCompilationResult,
    stage_plan: _V4DictionaryStagePlan,
    taxonomy_stage: Any,
    progress_callback: Callable[[str, int], None] | None,
) -> V4InferredTaxonomyPublication:
    """Publish relation manifests, heavy-owner bitmaps, and taxonomy candidates."""
    publish_relations = publish_override("publish_v4_relation_manifests", publish_v4_relation_manifests)
    publish_heavy = publish_override("publish_v4_heavy_owners", publish_v4_heavy_owners)
    publish_taxonomy = publish_override(
        "publish_prepared_v4_inferred_taxonomy_candidates",
        publish_prepared_v4_inferred_taxonomy_candidates,
    )
    rules = publish_override("INFERRED_PROVIDER_TAXONOMY_RULES", INFERRED_PROVIDER_TAXONOMY_RULES)
    schema_name = publication_context.schema_name
    snapshot_key = int(publication_context.snapshot_key)
    build_token = publication_context.build_token

    await publish_relations(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        build_token=build_token,
        entries=tuple(sorted(compilation.relation_summaries, key=lambda entry: entry["relation"])),
    )
    await publish_heavy(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        build_token=build_token,
        entries=tuple(
            {**dict(bitmap_summary), "fragment_count": int(bitmap_summary["block_count"])}
            for bitmap_summary in sorted(
                compilation.heavy_bitmaps,
                key=lambda summary: (summary["relation"], int(summary["owner_key"])),
            )
        ),
    )
    taxonomy_publication = await publish_taxonomy(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        build_token=build_token,
        stage_table=taxonomy_stage.table_name,
        rules=rules,
        npi_count=stage_plan.expected_npi_count,
        pattern_count=stage_plan.root_pattern_count,
    )
    if progress_callback is not None:
        progress_callback(
            "published_dictionary_rows",
            int(taxonomy_publication.rule_count) + int(taxonomy_publication.observe_only_rule_count),
        )
        progress_callback("publish_batches", 1)
    return taxonomy_publication
