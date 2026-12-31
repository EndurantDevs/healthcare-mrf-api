# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed native archive mechanics for replacement-style reference families.

This module does not register importers or infer publication authority. It
only pins, clones, validates, and activates reviewed replacement families. The
caller owns native ``pg_dump``/``pg_restore`` execution and the transaction
that makes a validated stage live.
"""

from __future__ import annotations

import asyncio as asyncio
import hashlib as hashlib
import json as json
import logging
import math as math
import re as re
from collections.abc import Awaitable as Awaitable
from collections.abc import Callable as Callable
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as AbstractSequence
from contextlib import asynccontextmanager as asynccontextmanager
from contextvars import ContextVar as ContextVar
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from dataclasses import replace as replace
from tempfile import TemporaryFile as TemporaryFile
from typing import Any
from uuid import UUID as UUID
from uuid import uuid4 as uuid4

from sqlalchemy import (
    Column as Column,
)
from sqlalchemy import (
    DefaultClause as DefaultClause,
)
from sqlalchemy import (
    ForeignKeyConstraint as ForeignKeyConstraint,
)
from sqlalchemy import (
    PrimaryKeyConstraint as PrimaryKeyConstraint,
)
from sqlalchemy import (
    Sequence as Sequence,
)
from sqlalchemy import (
    Table as Table,
)
from sqlalchemy import (
    UniqueConstraint as UniqueConstraint,
)
from sqlalchemy import (
    text,
)
from sqlalchemy.dialects import postgresql as postgresql
from sqlalchemy.schema import CreateSequence as CreateSequence
from sqlalchemy.schema import CreateTable as CreateTable
from sqlalchemy.schema import MetaData as MetaData
from sqlalchemy.sql.elements import TextClause as TextClause

from db import models as models
from db.tiger_models import Zip_zcta5 as Zip_zcta5
from db.tiger_models import ZipState as ZipState
from process import entity_address_snapshot_receipt as _catalog_identity_module
from process.cms_doctors_immutable import (
    capture_doctors_serving_generation as capture_doctors_serving_generation,
)
from process.cms_doctors_immutable import (
    doctors_capture_contract as doctors_capture_contract,
)
from process.cms_doctors_immutable import (
    doctors_manifest_spec as doctors_manifest_spec,
)
from process.cms_doctors_immutable import (
    protected_reference_family_publication as protected_reference_family_publication,
)
from process.cms_doctors_immutable import (
    require_doctors_storage as require_doctors_storage,
)
from process.entity_address_snapshot_receipt import (
    _projected_row_identity as _projected_row_identity,
)
from process.ext.address_canon import archive_table_name as archive_table_name
from process.geo_source_archive import (
    create_model_family_archive_schema as create_model_family_archive_schema,
)
from process.geo_source_archive import (
    create_model_family_export_clone as create_model_family_export_clone,
)
from process.geo_source_archive import (
    create_model_family_predecessor_schema as create_model_family_predecessor_schema,
)
from process.geo_source_archive import (
    geo_cut_savepoint as _geo_cut_savepoint,
)
from process.geo_source_archive import (
    has_compatible_geo_indexes as has_compatible_geo_indexes,
)
from process.geo_source_archive import (
    model_family_publisher_owner as model_family_publisher_owner,
)
from process.geo_source_archive import (
    preserve_geo_cut_reads as preserve_geo_cut_reads,
)
from process.geo_source_archive import (
    seal_model_family_relation as seal_model_family_relation,
)
from process.mrf_address_publication import (
    ACCOUNTED_MODEL_CLOSURE_CONTRACT as ACCOUNTED_MODEL_CLOSURE_CONTRACT,
)
from process.mrf_address_publication import (
    ADDRESS_COVERAGE_CONTRACT as ADDRESS_COVERAGE_CONTRACT,
)
from process.mrf_address_publication import (
    MODEL_CLOSURE_CONTRACT as MODEL_CLOSURE_CONTRACT,
)
from process.mrf_address_publication import (
    MODEL_CLOSURE_CONTRACTS as MODEL_CLOSURE_CONTRACTS,
)
from process.mrf_address_publication import (
    STAGE_TABLE as STAGE_TABLE,
)
from process.mrf_address_publication import (
    _clone_model_table as _clone_model_table,
)
from process.mrf_address_publication import (
    canonical_contribution_model as canonical_contribution_model,
)
from process.mrf_address_publication import (
    canonical_reference_filter as canonical_reference_filter,
)
from process.mrf_address_publication import (
    canonical_schema_identity as canonical_schema_identity,
)
from process.mrf_address_publication import (
    merge_canonical_contribution as merge_canonical_contribution,
)
from process.mrf_address_publication import (
    referenced_address_filter as referenced_address_filter,
)
from process.mrf_address_publication import (
    require_native_read_catalog as require_native_read_catalog,
)
from process.mrf_address_publication import (
    validate_canonical_closure as validate_canonical_closure,
)
from process.mrf_publication_receipt import (
    require_completed_publication as require_completed_publication,
)
from process.native_copy_cleanup import (
    cleanup_interrupted_copy as cleanup_interrupted_copy,
)
from process.native_copy_cleanup import (
    native_model_copy_driver as native_model_copy_driver,
)
from process.nucc_retention_read_view import (
    require_nucc_unretained_rotation as require_nucc_unretained_rotation,
)
from process.provider_quality_parts.table_helpers import (
    _index_name_for_table as _index_name_for_table,
)
from process.reference_archive import (
    _CAPTURE_TIMEOUT as _CAPTURE_TIMEOUT,
)
from process.reference_archive import (
    _CLAIMS_DICTIONARY_SOURCE as _CLAIMS_DICTIONARY_SOURCE,
)
from process.reference_archive import (
    _CUTOVER_WAIT_SECONDS as _CUTOVER_WAIT_SECONDS,
)
from process.reference_archive import (
    _FROZEN_CUTOVER as _FROZEN_CUTOVER,
)
from process.reference_archive import (
    _IDENTIFIER as _IDENTIFIER,
)
from process.reference_archive import (
    _LOCK_TIMEOUT as _LOCK_TIMEOUT,
)
from process.reference_archive import (
    _MAX_METADATA_BYTES as _MAX_METADATA_BYTES,
)
from process.reference_archive import (
    _OWNED_SEQUENCES as _OWNED_SEQUENCES,
)
from process.reference_archive import (
    _PREDECESSOR_PREFIX as _PREDECESSOR_PREFIX,
)
from process.reference_archive import (
    _SNAPSHOT as _SNAPSHOT,
)
from process.reference_archive import (
    _SPECS as _SPECS,
)
from process.reference_archive import (
    _STAGE_PREFIX as _STAGE_PREFIX,
)
from process.reference_archive import (
    CAPTURED_TIGER_CONTRACT as CAPTURED_TIGER_CONTRACT,
)
from process.reference_archive import (
    CAPTURED_TIGER_SNAPSHOT_CONTRACT as CAPTURED_TIGER_SNAPSHOT_CONTRACT,
)
from process.reference_archive import (
    CONTRACT as CONTRACT,
)
from process.reference_archive import (
    GUARDED_SOURCE_CAPTURE_CONTRACT as GUARDED_SOURCE_CAPTURE_CONTRACT,
)
from process.reference_archive import (
    IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT as IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT,
)
from process.reference_archive import (
    MRF_CONTRACT as MRF_CONTRACT,
)
from process.reference_archive import (
    NUCC_ABANDONMENT_CONTRACT as NUCC_ABANDONMENT_CONTRACT,
)
from process.reference_archive import (
    NUCC_CLEANUP_CONTRACT as NUCC_CLEANUP_CONTRACT,
)
from process.reference_archive import (
    NUCC_CONTRACT as NUCC_CONTRACT,
)
from process.reference_archive import (
    NUCC_HANDOFF_CONTRACT as NUCC_HANDOFF_CONTRACT,
)
from process.reference_archive import (
    NUCC_HANDOFF_PHASE as NUCC_HANDOFF_PHASE,
)
from process.reference_archive import (
    NUCC_IMMUTABLE_HANDOFF_CONTRACT as NUCC_IMMUTABLE_HANDOFF_CONTRACT,
)
from process.reference_archive import (
    NUCC_IMMUTABLE_PUBLICATION_CONTRACT as NUCC_IMMUTABLE_PUBLICATION_CONTRACT,
)
from process.reference_archive import (
    NUCC_PUBLICATION_CONTRACT as NUCC_PUBLICATION_CONTRACT,
)
from process.reference_archive import (
    TERMINAL_CAPTURE_CONTRACT as TERMINAL_CAPTURE_CONTRACT,
)
from process.reference_archive import (
    TERMINAL_CAPTURE_IMPORTERS as TERMINAL_CAPTURE_IMPORTERS,
)
from process.reference_archive import (
    TYPED_MRF_CONTRACT as TYPED_MRF_CONTRACT,
)
from process.reference_archive import (
    VALIDATION_CONTRACT as VALIDATION_CONTRACT,
)
from process.reference_archive import (
    ReferenceFamilyActivationReceipt as ReferenceFamilyActivationReceipt,
)
from process.reference_archive import (
    ReferenceFamilyArchiveError as ReferenceFamilyArchiveError,
)
from process.reference_archive import (
    ReferenceFamilyCutoverAuthority as ReferenceFamilyCutoverAuthority,
)
from process.reference_archive import (
    ReferenceFamilyIncumbent as ReferenceFamilyIncumbent,
)
from process.reference_archive import (
    ReferenceFamilyManifest as ReferenceFamilyManifest,
)
from process.reference_archive import (
    ReferenceFamilyPreparedSource as ReferenceFamilyPreparedSource,
)
from process.reference_archive import (
    ReferenceFamilySourceCapture as ReferenceFamilySourceCapture,
)
from process.reference_archive import (
    ReferenceFamilySourceCopy as ReferenceFamilySourceCopy,
)
from process.reference_archive import (
    ReferenceFamilySpec as ReferenceFamilySpec,
)
from process.reference_archive import (
    ReferenceFamilyStageCapture as ReferenceFamilyStageCapture,
)
from process.reference_archive import (
    ReferenceFamilyStageOwnership as ReferenceFamilyStageOwnership,
)
from process.reference_archive import (
    ReferenceFamilyValidationReceipt as ReferenceFamilyValidationReceipt,
)
from process.reference_archive import (
    ReferenceTableReceipt as ReferenceTableReceipt,
)
from process.reference_archive import (
    _activation_receipt as _activation_receipt,
)
from process.reference_archive import (
    _activation_source_generation as _activation_source_generation,
)
from process.reference_archive import (
    _apply_validated_contribution as _apply_validated_contribution,
)
from process.reference_archive import (
    _bounded_capture as _bounded_capture,
)
from process.reference_archive import (
    _canonical_json as _canonical_json,
)
from process.reference_archive import (
    _canonical_table_receipt as _canonical_table_receipt,
)
from process.reference_archive import (
    _capture_model_family_ownership as _capture_model_family_ownership,
)
from process.reference_archive import (
    _capture_native_projection as _capture_native_projection,
)
from process.reference_archive import (
    _capture_reference_family_source as _capture_reference_family_source,
)
from process.reference_archive import (
    _capture_source_dependencies as _capture_source_dependencies,
)
from process.reference_archive import (
    _capture_source_generation as _capture_source_generation,
)
from process.reference_archive import (
    _cleanup_model_family_stage as _cleanup_model_family_stage,
)
from process.reference_archive import (
    _clone_source as _clone_source,
)
from process.reference_archive import (
    _cms_group_constraint_orders as _cms_group_constraint_orders,
)
from process.reference_archive import (
    _cms_group_index_schema_hashes as _cms_group_index_schema_hashes,
)
from process.reference_archive import (
    _complete_validated_stage_activation as _complete_validated_stage_activation,
)
from process.reference_archive import (
    _copy_model_run_scope as _copy_model_run_scope,
)
from process.reference_archive import (
    _copy_native_projection as _copy_native_projection,
)
from process.reference_archive import (
    _copy_nucc_source_model as _copy_nucc_source_model,
)
from process.reference_archive import (
    _copy_source_projection as _copy_source_projection,
)
from process.reference_archive import (
    _copy_source_tables as _copy_source_tables,
)
from process.reference_archive import (
    _create_model_family as _create_model_family,
)
from process.reference_archive import (
    _create_model_heaps as _create_model_heaps,
)
from process.reference_archive import (
    _cutover_source_generation as _cutover_source_generation,
)
from process.reference_archive import (
    _declared_owner_columns as _declared_owner_columns,
)
from process.reference_archive import (
    _defer_table_constraints as _defer_table_constraints,
)
from process.reference_archive import (
    _dependency_packages as _dependency_packages,
)
from process.reference_archive import (
    _drop_empty_stage_schema as _drop_empty_stage_schema,
)
from process.reference_archive import (
    _execute_model_statement as _execute_model_statement,
)
from process.reference_archive import (
    _expected_model_family_sequences as _expected_model_family_sequences,
)
from process.reference_archive import (
    _family_manifest as _family_manifest,
)
from process.reference_archive import (
    _family_schema_identity as _family_schema_identity,
)
from process.reference_archive import (
    _finish_nucc_native_attempt as _finish_nucc_native_attempt,
)
from process.reference_archive import (
    _frozen_activation_lock_wait as _frozen_activation_lock_wait,
)
from process.reference_archive import (
    _frozen_source_manifest as _frozen_source_manifest,
)
from process.reference_archive import (
    _frozen_source_query as _frozen_source_query,
)
from process.reference_archive import (
    _generation_relation_oids as _generation_relation_oids,
)
from process.reference_archive import (
    _has_compatible_cms_group_indexes as _has_compatible_cms_group_indexes,
)
from process.reference_archive import (
    _has_matching_family_manifest as _has_matching_family_manifest,
)
from process.reference_archive import (
    _has_matching_manifest_stage_tables as _has_matching_manifest_stage_tables,
)
from process.reference_archive import (
    _has_source_generation_authority as _has_source_generation_authority,
)
from process.reference_archive import (
    _incumbent_pairs as _incumbent_pairs,
)
from process.reference_archive import (
    _is_legacy_cms_manifest as _is_legacy_cms_manifest,
)
from process.reference_archive import (
    _is_model_table_equal as _is_model_table_equal,
)
from process.reference_archive import (
    _legacy_cms_group_columns as _legacy_cms_group_columns,
)
from process.reference_archive import (
    _legacy_cms_group_constraints as _legacy_cms_group_constraints,
)
from process.reference_archive import (
    _legacy_cms_group_indexes as _legacy_cms_group_indexes,
)
from process.reference_archive import (
    _lock_and_verify_activation as _lock_and_verify_activation,
)
from process.reference_archive import (
    _lock_family as _lock_family,
)
from process.reference_archive import (
    _lock_source_family as _lock_source_family,
)
from process.reference_archive import (
    _manifest_family_spec as _manifest_family_spec,
)
from process.reference_archive import (
    _manifest_table_receipts as _manifest_table_receipts,
)
from process.reference_archive import (
    _merge_mrf_canonical_address as _merge_mrf_canonical_address,
)
from process.reference_archive import (
    _model_family_names as _model_family_names,
)
from process.reference_archive import (
    _mrf_archive_projection_sql as _mrf_archive_projection_sql,
)
from process.reference_archive import (
    _mrf_auxiliary_receipt as _mrf_auxiliary_receipt,
)
from process.reference_archive import (
    _namespace_relations as _namespace_relations,
)
from process.reference_archive import (
    _native_model_copy_driver as _native_model_copy_driver,
)
from process.reference_archive import (
    _nucc_abandonment as _nucc_abandonment,
)
from process.reference_archive import (
    _nucc_catalog_search_path as _nucc_catalog_search_path,
)
from process.reference_archive import (
    _nucc_locked_attempt as _nucc_locked_attempt,
)
from process.reference_archive import (
    _nucc_native_stage as _nucc_native_stage,
)
from process.reference_archive import (
    _nucc_record_handoff_run as _nucc_record_handoff_run,
)
from process.reference_archive import (
    _nucc_source_contract as _nucc_source_contract,
)
from process.reference_archive import (
    _owned_sequences as _owned_sequences,
)
from process.reference_archive import (
    _prepare_source_clone as _prepare_source_clone,
)
from process.reference_archive import (
    _publish_canonical_contribution as _publish_canonical_contribution,
)
from process.reference_archive import (
    _quoted as _quoted,
)
from process.reference_archive import (
    _rebase_mrf_sequences as _rebase_mrf_sequences,
)
from process.reference_archive import (
    _rebase_owned_sequences as _rebase_owned_sequences,
)
from process.reference_archive import (
    _require_automatic_cutover_generation as _require_automatic_cutover_generation,
)
from process.reference_archive import (
    _require_canonical_source_catalog as _require_canonical_source_catalog,
)
from process.reference_archive import (
    _require_cutover_authority as _require_cutover_authority,
)
from process.reference_archive import (
    _require_frozen_source_capture as _require_frozen_source_capture,
)
from process.reference_archive import (
    _require_legacy_cms_group_schema as _require_legacy_cms_group_schema,
)
from process.reference_archive import (
    _require_model_family_namespace as _require_model_family_namespace,
)
from process.reference_archive import (
    _require_model_family_spec as _require_model_family_spec,
)
from process.reference_archive import (
    _require_native_source_copy as _require_native_source_copy,
)
from process.reference_archive import (
    _require_ndc_model_targets as _require_ndc_model_targets,
)
from process.reference_archive import (
    _require_nucc_cleanup_custody as _require_nucc_cleanup_custody,
)
from process.reference_archive import (
    _require_nucc_cleanup_run as _require_nucc_cleanup_run,
)
from process.reference_archive import (
    _require_nucc_cleanup_terminal as _require_nucc_cleanup_terminal,
)
from process.reference_archive import (
    _require_nucc_handoff_stage as _require_nucc_handoff_stage,
)
from process.reference_archive import (
    _require_nucc_native_columns as _require_nucc_native_columns,
)
from process.reference_archive import (
    _require_nucc_native_location as _require_nucc_native_location,
)
from process.reference_archive import (
    _require_nucc_sealed_handoff as _require_nucc_sealed_handoff,
)
from process.reference_archive import (
    _require_published_generation_binding as _require_published_generation_binding,
)
from process.reference_archive import (
    _require_transaction as _require_transaction,
)
from process.reference_archive import (
    _require_validated_cutover_binding as _require_validated_cutover_binding,
)
from process.reference_archive import (
    _restored_mrf_auxiliary_identity as _restored_mrf_auxiliary_identity,
)
from process.reference_archive import (
    _return_manual_mrf_ownership as _return_manual_mrf_ownership,
)
from process.reference_archive import (
    _schema_digest as _schema_digest,
)
from process.reference_archive import (
    _schema_name as _schema_name,
)
from process.reference_archive import (
    _schema_oid as _schema_oid,
)
from process.reference_archive import (
    _selected_canonical_relations as _selected_canonical_relations,
)
from process.reference_archive import (
    _selected_canonical_sources as _selected_canonical_sources,
)
from process.reference_archive import (
    _selected_mrf_relations as _selected_mrf_relations,
)
from process.reference_archive import (
    _set_local_timeout as _set_local_timeout,
)
from process.reference_archive import (
    _shielded_cleanup as _shielded_cleanup,
)
from process.reference_archive import (
    _source_capture_options as _source_capture_options,
)
from process.reference_archive import (
    _source_metadata as _source_metadata,
)
from process.reference_archive import (
    _source_owned_sequence as _source_owned_sequence,
)
from process.reference_archive import (
    _source_serving_generation as _source_serving_generation,
)
from process.reference_archive import (
    _table_receipt as _table_receipt,
)
from process.reference_archive import (
    _timeout_value as _timeout_value,
)
from process.reference_archive import (
    _validate_frozen_source_clone as _validate_frozen_source_clone,
)
from process.reference_archive import (
    _validate_manifest_authority as _validate_manifest_authority,
)
from process.reference_archive import (
    _validate_model_foreign_keys as _validate_model_foreign_keys,
)
from process.reference_archive import (
    _validate_mrf_canonical_address_merge as _validate_mrf_canonical_address_merge,
)
from process.reference_archive import (
    _validate_nucc_source_clone as _validate_nucc_source_clone,
)
from process.reference_archive import (
    _validate_nucc_table_set as _validate_nucc_table_set,
)
from process.reference_archive import (
    _validate_source_clone_sets as _validate_source_clone_sets,
)
from process.reference_archive import (
    _validate_stage_canonical_closure as _validate_stage_canonical_closure,
)
from process.reference_archive import (
    _validate_stage_manifest as _validate_stage_manifest,
)
from process.reference_archive import (
    _validated_activation_inputs as _validated_activation_inputs,
)
from process.reference_archive import (
    _validated_reference_publication as _validated_reference_publication,
)
from process.reference_archive import (
    _validation_digest as _validation_digest,
)
from process.reference_archive import (
    _validation_receipt_names as _validation_receipt_names,
)
from process.reference_archive import (
    _validation_receipt_spec as _validation_receipt_spec,
)
from process.reference_archive import (
    _validation_tables as _validation_tables,
)
from process.reference_archive import (
    _verify_incumbent as _verify_incumbent,
)
from process.reference_archive import (
    activate_reference_family_stage as activate_reference_family_stage,
)
from process.reference_archive import (
    activate_validated_reference_family_stage as activate_validated_reference_family_stage,
)
from process.reference_archive import (
    bind_nucc_native_attempt as bind_nucc_native_attempt,
)
from process.reference_archive import (
    bound_cutover_wait as bound_cutover_wait,
)
from process.reference_archive import (
    capture_model_family_stage_ownership as capture_model_family_stage_ownership,
)
from process.reference_archive import (
    capture_reference_family_incumbent as capture_reference_family_incumbent,
)
from process.reference_archive import (
    capture_reference_family_source as capture_reference_family_source,
)
from process.reference_archive import (
    capture_reference_family_stage_ownership as capture_reference_family_stage_ownership,
)
from process.reference_archive import (
    capture_terminal_reference_source as capture_terminal_reference_source,
)
from process.reference_archive import (
    cleanup_model_family_stage as cleanup_model_family_stage,
)
from process.reference_archive import (
    cleanup_nucc_native_handoff as cleanup_nucc_native_handoff,
)
from process.reference_archive import (
    cleanup_nucc_retained_publication as cleanup_nucc_retained_publication,
)
from process.reference_archive import (
    cleanup_reference_family_stage as cleanup_reference_family_stage,
)
from process.reference_archive import (
    complete_ndc_model_heaps as complete_ndc_model_heaps,
)
from process.reference_archive import (
    complete_nucc_native_handoff as complete_nucc_native_handoff,
)
from process.reference_archive import (
    complete_reference_family_restore as complete_reference_family_restore,
)
from process.reference_archive import (
    copy_nucc_native_batch as copy_nucc_native_batch,
)
from process.reference_archive import (
    cutover_wait_deadline as cutover_wait_deadline,
)
from process.reference_archive import (
    export_prepared_reference_family_archive as export_prepared_reference_family_archive,
)
from process.reference_archive import (
    export_reference_family_archive as export_reference_family_archive,
)
from process.reference_archive import (
    is_nucc_native_handoff_required as is_nucc_native_handoff_required,
)
from process.reference_archive import (
    model_family_roles as model_family_roles,
)
from process.reference_archive import (
    native_copy_projection as native_copy_projection,
)
from process.reference_archive import (
    native_copy_record_batch as native_copy_record_batch,
)
from process.reference_archive import (
    ndc_model_family_spec as ndc_model_family_spec,
)
from process.reference_archive import (
    nucc_native_digest as nucc_native_digest,
)
from process.reference_archive import (
    precreate_model_family_stage as precreate_model_family_stage,
)
from process.reference_archive import (
    precreate_ndc_model_heaps as precreate_ndc_model_heaps,
)
from process.reference_archive import (
    precreate_reference_family_restore as precreate_reference_family_restore,
)
from process.reference_archive import (
    prepare_nucc_reference_archive_source as prepare_nucc_reference_archive_source,
)
from process.reference_archive import (
    prepare_reference_family_activation as prepare_reference_family_activation,
)
from process.reference_archive import (
    prepare_reference_family_archive_source as prepare_reference_family_archive_source,
)
from process.reference_archive import (
    read_nucc_native_handoff as read_nucc_native_handoff,
)
from process.reference_archive import (
    read_nucc_native_publication as read_nucc_native_publication,
)
from process.reference_archive import (
    reconcile_nucc_native_handoff as reconcile_nucc_native_handoff,
)
from process.reference_archive import (
    record_nucc_native_handoff as record_nucc_native_handoff,
)
from process.reference_archive import (
    reference_family_predecessor_schema as reference_family_predecessor_schema,
)
from process.reference_archive import (
    reference_family_profile_contract as reference_family_profile_contract,
)
from process.reference_archive import (
    reference_family_spec as reference_family_spec,
)
from process.reference_archive import (
    reference_family_stage_schema as reference_family_stage_schema,
)
from process.reference_archive import (
    rename_nucc_published_indexes as rename_nucc_published_indexes,
)
from process.reference_archive import (
    require_nucc_native_handoff as require_nucc_native_handoff,
)
from process.reference_archive import (
    seal_model_family_storage as seal_model_family_storage,
)
from process.reference_archive import (
    selected_mrf_canonical_archive as selected_mrf_canonical_archive,
)
from process.reference_archive import (
    validate_nucc_native_handoff as validate_nucc_native_handoff,
)
from process.reference_archive import (
    validate_nucc_native_publication as validate_nucc_native_publication,
)
from process.reference_archive import (
    validate_nucc_reference_set as validate_nucc_reference_set,
)
from process.reference_archive import (
    validate_reference_family_manifest as validate_reference_family_manifest,
)
from process.reference_archive import (
    validate_reference_family_stage as validate_reference_family_stage,
)
from process.reference_archive import (
    validate_reference_family_validation_receipt as validate_reference_family_validation_receipt,
)
from process.reference_archive import (
    verify_model_family_stage_ownership as verify_model_family_stage_ownership,
)
from process.reference_archive import (
    verify_reference_family_stage_ownership as verify_reference_family_stage_ownership,
)
from process.reference_family_composition import (
    ReferenceModelContribution as ReferenceModelContribution,
)
from process.reference_family_composition import (
    _is_model_projection_equal as _is_model_projection_equal,
)
from process.reference_family_composition import (
    compose_model_family_stage as compose_model_family_stage,
)
from process.reference_family_dictionary import (
    _CLAIMS_SCOPED_MODELS as _CLAIMS_SCOPED_MODELS,
)
from process.reference_family_dictionary import (
    _DRUG_EFFECT_MODELS as _DRUG_EFFECT_MODELS,
)
from process.reference_family_dictionary import (
    _DRUG_SCOPED_MODELS as _DRUG_SCOPED_MODELS,
)
from process.reference_family_dictionary import (
    TERMINAL_CAPABILITIES as TERMINAL_CAPABILITIES,
)
from process.reference_family_dictionary import (
    ClaimsCodeCatalog as ClaimsCodeCatalog,
)
from process.reference_family_dictionary import (
    ClaimsCodeCrosswalk as ClaimsCodeCrosswalk,
)
from process.reference_family_dictionary import (
    DrugClaimsCodeCatalog as DrugClaimsCodeCatalog,
)
from process.reference_family_dictionary import (
    DrugClaimsCodeCrosswalk as DrugClaimsCodeCrosswalk,
)
from process.reference_family_dictionary import (
    _dictionary_key_join as _dictionary_key_join,
)
from process.reference_family_dictionary import (
    _ownership_spec as _ownership_spec,
)
from process.reference_family_dictionary import (
    _require_terminal_manual_cutover as _require_terminal_manual_cutover,
)
from process.reference_family_dictionary import (
    _source_model_name as _source_model_name,
)
from process.reference_family_dictionary import (
    _source_model_predicate as _source_model_predicate,
)
from process.reference_family_dictionary import (
    apply_reference_dictionary_effects as apply_reference_dictionary_effects,
)
from process.reference_family_dictionary import (
    is_code_catalog_page_index as _is_code_catalog_page_index,
)
from process.reference_family_dictionary import (
    prepare_reference_dictionary_effects as prepare_reference_dictionary_effects,
)
from process.reference_family_dictionary import (
    reference_family_receive_spec as reference_family_receive_spec,
)
from process.reference_family_dictionary import (
    replace_claims_dictionary_slice as replace_claims_dictionary_slice,
)
from process.reference_family_dictionary import (
    terminal_incumbent_presence as terminal_incumbent_presence,
)
from process.reference_family_dictionary import (
    validate_claims_dictionary_closure as validate_claims_dictionary_closure,
)
from process.reference_family_dictionary import (
    validate_prescription_dictionary_closure as validate_prescription_dictionary_closure,
)
from process.reference_family_dictionary import (
    validate_reference_dictionary_effects as validate_reference_dictionary_effects,
)
from process.reference_family_model_indexes import (
    _additional_index_sql as _additional_index_sql,
)
from process.reference_family_model_indexes import (
    _create_model_indexes as _create_model_indexes,
)
from process.reference_family_model_indexes import (
    _create_table_constraints as _create_table_constraints,
)
from process.reference_family_model_indexes import (
    _declared_index_statements as _declared_index_statements,
)
from process.reference_family_model_indexes import (
    _is_reviewed_index_element as _is_reviewed_index_element,
)
from process.reference_family_model_indexes import (
    _model_index_catalog_inputs as _model_index_catalog_inputs,
)
from process.reference_family_model_indexes import (
    _model_index_catalog_plan as _model_index_catalog_plan,
)
from process.reference_family_model_indexes import (
    _model_index_input as _model_index_input,
)
from process.reference_family_model_indexes import (
    _reviewed_index_where as _reviewed_index_where,
)
from process.reference_family_model_indexes import (
    _validate_declared_model_relationships as _validate_declared_model_relationships,
)
from process.reference_family_model_indexes import (
    _witness_index_element as _witness_index_element,
)
from process.reference_family_model_indexes import (
    complete_model_family_stage as complete_model_family_stage,
)
from process.reference_family_mrf_receipts import (
    _AUX_NATIVE_SET_CONTRACT as _AUX_NATIVE_SET_CONTRACT,
)
from process.reference_family_mrf_receipts import (
    _AUX_SCHEMA as _AUX_SCHEMA,
)
from process.reference_family_mrf_receipts import (
    _canonical_model_receipt as _canonical_model_receipt,
)
from process.reference_family_mrf_receipts import (
    _manifest_auxiliary as _manifest_auxiliary,
)
from process.reference_family_mrf_receipts import (
    _validate_mrf_auxiliary_receipt as _validate_mrf_auxiliary_receipt,
)
from process.reference_family_mrf_receipts import (
    mrf_publication_digest as mrf_publication_digest,
)
from process.reference_family_result_generation import (
    RELATION_NAMES_BY_IMPORTER as RELATION_NAMES_BY_IMPORTER,
)
from process.reference_family_result_generation import (
    TABLE_NAME as _GENERATION_TABLE_NAME,
)
from process.reference_family_result_generation import (
    ReferenceFamilyServingGeneration as ReferenceFamilyServingGeneration,
)
from process.reference_family_result_generation import (
    _activate_manual_reference_stage as _activate_manual_reference_stage,
)
from process.reference_family_result_generation import (
    _activate_verified_reference_family as _activate_verified_reference_family,
)
from process.reference_family_result_generation import (
    _adopt_validated_family_generation as _adopt_validated_family_generation,
)
from process.reference_family_result_generation import (
    _nucc_attempt as _nucc_attempt,
)
from process.reference_family_result_generation import (
    _nucc_precreated_stage_value as _nucc_precreated_stage_value,
)
from process.reference_family_result_generation import (
    _nucc_result_authority as _nucc_result_authority,
)
from process.reference_family_result_generation import (
    _persist_nucc_stage as _persist_nucc_stage,
)
from process.reference_family_result_generation import (
    _precreate_nucc_attempt as _precreate_nucc_attempt,
)
from process.reference_family_result_generation import (
    _publish_nucc_handoff_generation as _publish_nucc_handoff_generation,
)
from process.reference_family_result_generation import (
    _read_immutable_activation_predecessor as _read_immutable_activation_predecessor,
)
from process.reference_family_result_generation import (
    _require_nucc_handoff_fields as _require_nucc_handoff_fields,
)
from process.reference_family_result_generation import (
    _require_nucc_native_builder as _require_nucc_native_builder,
)
from process.reference_family_result_generation import (
    _require_nucc_precreated_handoff_binding as _require_nucc_precreated_handoff_binding,
)
from process.reference_family_result_generation import (
    _require_nucc_precreated_stage as _require_nucc_precreated_stage,
)
from process.reference_family_result_generation import (
    _rotate_family_relations as _rotate_family_relations,
)
from process.reference_family_result_generation import (
    capture_reference_family_serving_generation as capture_reference_family_serving_generation,
)
from process.reference_family_result_generation import (
    cleanup_nucc_native_stage as cleanup_nucc_native_stage,
)
from process.reference_family_result_generation import (
    publish_adopted_reference_family_generation as publish_adopted_reference_family_generation,
)
from process.reference_family_result_generation import (
    read_reference_family_result_generation_authority as read_reference_family_result_generation_authority,
)
from process.reference_family_result_generation import (
    require_reference_family_automatic_generation_order as require_reference_family_automatic_generation_order,
)
from process.reference_family_result_generation import (
    validate_reference_family_serving_generation as validate_reference_family_serving_generation,
)
from process.reference_family_source_capture_contract import (
    _validate_source_capture_contract as _validate_source_capture_contract,
)
from process.reference_family_terminal_rollback import (
    TerminalArchiveRollback as TerminalArchiveRollback,
)
from process.reference_family_terminal_rollback import (
    rollback_terminal_archive as rollback_terminal_archive,
)
from process.selected_canonical_archive import (
    selected_canonical_archive as selected_canonical_archive,
)

# Preserve historical module-level aliases without altering __all__.
catalog_identity = _catalog_identity_module
_doctors_cut_savepoint = _geo_cut_savepoint
is_page_index = _is_code_catalog_page_index
GENERATION_TABLE = _GENERATION_TABLE_NAME

logger = logging.getLogger(__name__)


async def _relation_oid(session: Any, schema_name: str, table_name: str) -> int | None:
    value = await session.scalar(
        text(
            "SELECT relation.oid FROM pg_catalog.pg_class AS relation "
            "JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid=relation.relnamespace "
            "WHERE namespace.nspname=:schema_name AND relation.relname=:table_name "
            "AND relation.relkind='r' AND relation.relpersistence='p' "
            "AND NOT relation.relrowsecurity AND NOT relation.relforcerowsecurity"
        ),
        {"schema_name": schema_name, "table_name": table_name},
    )
    if value is None:
        return None
    if type(value) is not int or value <= 0:
        raise ReferenceFamilyArchiveError("reference family relation is unavailable")
    return value


async def prepare_nucc_native_publication_stage(
    session: Any,
    *,
    stage_model: Any,
    schema_name: str,
    native_stage: Any = None,
) -> dict[str, Any]:
    """Complete and validate the isolated named model before atomic cutover."""
    _require_transaction(session)
    schema, table = _schema_name(schema_name), stage_model.__tablename__
    if (
        not isinstance(table, str)
        or not table.startswith(models.NUCCTaxonomy.__tablename__ + "_")
        or _IDENTIFIER.fullmatch(table) is None
    ):
        raise ReferenceFamilyArchiveError("NUCC native candidate name is invalid")
    await session.execute(text(f"LOCK TABLE ONLY {_quoted(schema)}.{_quoted(table)} IN SHARE MODE NOWAIT"))
    oid = await _relation_oid(session, schema, table)
    if oid is None:
        raise ReferenceFamilyArchiveError("NUCC native candidate is missing")
    if native_stage is not None:
        await _require_nucc_precreated_stage(session, native_stage)
        if (native_stage["schema_name"], native_stage["stage"]["table_name"]) != (schema, table):
            raise ReferenceFamilyArchiveError("NUCC native candidate differs from attempt declaration")
    predicate = (
        "NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=relation.oid AND contype!='n') "
        if native_stage is not None
        else "EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=relation.oid AND contype='p' AND conkey=ARRAY[CAST(:code_attnum AS smallint)] AND convalidated AND NOT condeferrable AND NOT condeferred) "
    )
    accepted = await session.scalar(
        text(
            "SELECT relkind='r' AND relpersistence='p' AND NOT relispartition AND NOT relrowsecurity AND NOT relforcerowsecurity "
            "AND NOT EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=relation.oid OR inhparent=relation.oid) "
            "AND NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=relation.oid AND NOT tgisinternal) "
            "AND NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=relation.oid AND contype NOT IN ('p','n')) AND "
            + predicate
            + "FROM pg_class relation WHERE relation.oid=:oid"
        ),
        {"oid": oid, "code_attnum": list(models.NUCCTaxonomy.__table__.columns.keys()).index("code") + 1},
    )
    if accepted is not True:
        raise ReferenceFamilyArchiveError("NUCC native candidate catalog differs")
    await _require_nucc_native_columns(session, oid)
    index_options: dict[str, Any] = {"create_constraints": True} if native_stage is not None else {}
    await _create_model_indexes(session, ReferenceFamilySpec("nucc", (stage_model,)), schema, **index_options)
    evidence = await _validate_nucc_table_set(session, schema, table)
    if (
        await session.scalar(
            text(
                "SELECT NOT EXISTS(SELECT 1 FROM pg_index WHERE indrelid=:oid AND (NOT indisvalid OR NOT indisready))"
            ),
            {"oid": oid},
        )
        is not True
    ):
        raise ReferenceFamilyArchiveError("NUCC native candidate indexes differ")
    return {"relation": (schema, table), "row_count": evidence["row_count"]}


def _validate_nucc_native_relation(stage: Any, suffix: str) -> None:
    """Validate the recorded isolated name and bounded semantic index definitions."""
    fields = {"table_name", "indexes"}
    if (
        type(stage) is not dict
        or set(stage) not in (fields, fields | {"relation_oid", "relfilenode", "owner_oid"})
        or stage["table_name"] != "nucc_taxonomy_" + suffix
    ):
        raise ReferenceFamilyArchiveError("NUCC native relation differs")
    _validate_nucc_native_indexes(stage)


def _validate_nucc_native_indexes(stage: Mapping[str, Any]) -> None:
    indexes = stage["indexes"]
    if type(indexes) is not list or not 1 <= len(indexes) <= 16:
        raise ReferenceFamilyArchiveError("NUCC native indexes differ")
    definitions: list[str] = []
    names: list[str] = []
    for index in indexes:
        if (
            type(index) is not dict
            or set(index) not in ({"index_name", "definition"}, {"index_oid", "relfilenode", "definition"})
            or type(index["definition"]) is not str
            or not 0 < len(index["definition"]) <= 8192
        ):
            raise ReferenceFamilyArchiveError("NUCC native indexes differ")
        definitions.append(index["definition"])
        if "index_name" in index:
            names.append(_schema_name(index["index_name"]))
    if len(definitions) != len(set(definitions)) or len(names) != len(set(names)):
        raise ReferenceFamilyArchiveError("NUCC native indexes repeat")
    if names and names != sorted(names):
        raise ReferenceFamilyArchiveError("NUCC native indexes are unordered")


async def _observe_nucc_native_stage(
    session: Any,
    schema_name: str,
    table_name: str,
    *,
    native_revision: bool = False,
) -> dict[str, Any]:
    """Observe native layout and index definitions by the declared relation name."""
    schema, table = _schema_name(schema_name), _schema_name(table_name)
    hook_name = None
    has_native_hook = native_revision and await session.scalar(
        text("SELECT EXISTS(SELECT FROM pg_trigger WHERE tgrelid=to_regclass(:relation) AND NOT tgisinternal)"),
        {"relation": f"{_quoted(schema)}.{_quoted(table)}"},
    )
    if has_native_hook:
        from process import provider_directory_cms_native_registration as registration

        driver = await _native_model_copy_driver(
            session, ("fetch", "fetchrow", "fetchval", "execute", "is_in_transaction")
        )
        evidence = await registration.capture_native_input_adoption(
            driver, ledger_schema=schema, candidate=registration.NativeInputCandidate(schema, table, schema, table)
        )
        if evidence is not None:
            hook_name = "cms_native_input_mutation"
    oid = await session.scalar(
        text(
            "SELECT oid::bigint FROM pg_catalog.pg_class candidate WHERE oid=to_regclass(:relation) "
            "AND relkind='r' AND relpersistence='p' AND NOT relispartition AND NOT relrowsecurity AND NOT relforcerowsecurity "
            "AND NOT EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=candidate.oid OR inhparent=candidate.oid) "
            "AND NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=candidate.oid AND NOT tgisinternal AND tgname IS DISTINCT FROM :hook) "
            "AND NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=candidate.oid AND contype NOT IN ('p','n')) "
            "AND NOT EXISTS(SELECT 1 FROM pg_index WHERE indrelid=candidate.oid AND (NOT indisvalid OR NOT indisready OR NOT indislive))"
        ),
        {"relation": f"{_quoted(schema)}.{_quoted(table)}", "hook": hook_name},
    )
    if oid is None:
        raise ReferenceFamilyArchiveError("NUCC native candidate is missing")
    await _require_nucc_native_columns(session, oid)
    await require_native_read_catalog(session, (oid,), allowed_type_oids=())
    indexes = (
        (
            await session.execute(
                text(
                    "SELECT relation.relname AS index_name,pg_catalog.pg_get_indexdef(indexrelid) AS definition "
                    "FROM pg_catalog.pg_index index_entry JOIN pg_catalog.pg_class relation ON relation.oid=indexrelid "
                    "WHERE indrelid=:oid ORDER BY relation.relname"
                ),
                {"oid": oid},
            )
        )
        .mappings()
        .all()
    )
    return {"table_name": table, "indexes": [dict(index) for index in indexes]}


def _nucc_retained_inventory(inventory: Any) -> dict[str, Any]:
    """Decode one recorded retained QName; old physical fields remain opaque."""
    fields = {"schema_name", "relation_name"}
    legacy_fields = {"relation_oid", "relfilenode", "owner_oid", "schema_oid", "schema_owner_oid"}
    if type(inventory) is not dict or set(inventory) not in ({"relations"}, {"database_oid", "relations"}):
        raise ReferenceFamilyArchiveError("NUCC retained inventory differs")
    relations = inventory["relations"]
    if (
        type(relations) is not list
        or len(relations) != 1
        or type(relations[0]) is not dict
        or set(relations[0]) not in (fields, fields | legacy_fields)
    ):
        raise ReferenceFamilyArchiveError("NUCC retained family differs")
    relation = relations[0]
    if (
        relation["relation_name"] != models.NUCCTaxonomy.__tablename__
        or type(relation["schema_name"]) is not str
        or re.fullmatch(_PREDECESSOR_PREFIX + r"[0-9a-f]{32}", relation["schema_name"]) is None
    ):
        raise ReferenceFamilyArchiveError("NUCC retained location differs")
    return json.loads(_canonical_json(inventory))


async def _require_nucc_retained_physical(
    session: Any,
    inventory: Mapping[str, Any],
    owner_oid: Any = None,
) -> None:
    """Validate the named native retained model and its complete isolated namespace."""
    relation = inventory["relations"][0]
    schema, table = relation["schema_name"], relation["relation_name"]
    safe = await session.scalar(
        text(
            "SELECT relkind='r' AND relpersistence='p' AND NOT relispartition AND NOT relrowsecurity AND NOT relforcerowsecurity "
            "AND NOT EXISTS(SELECT FROM pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid) "
            "AND NOT EXISTS(SELECT FROM mrf.reference_family_result_generation WHERE serving_schema=:schema AND :name=ANY(serving_relation_names)) "
            "AND (SELECT count(*) FROM pg_index WHERE indrelid=c.oid) BETWEEN 1 AND 16 "
            "AND NOT EXISTS(SELECT FROM pg_index i WHERE i.indrelid=c.oid AND (NOT i.indisvalid OR NOT i.indisready OR NOT i.indislive)) "
            "AND NOT EXISTS(SELECT FROM pg_class other WHERE other.relnamespace=c.relnamespace AND other.oid<>c.oid "
            "AND NOT EXISTS(SELECT FROM pg_index i WHERE i.indrelid=c.oid AND i.indexrelid=other.oid)) "
            "FROM pg_class c WHERE c.oid=to_regclass(:relation)"
        ),
        {"schema": schema, "name": table, "relation": f"{_quoted(schema)}.{_quoted(table)}"},
    )
    if safe is not True:
        raise ReferenceFamilyArchiveError("NUCC retained layout or serving authority differs")
    await _nucc_native_stage(session, schema, table)


async def _require_selected_mrf_catalog(session: Any, relations: AbstractSequence[Mapping[str, str]]) -> None:
    """Check complete named heap/index shape after reader locks, without ACL identity checks."""
    for relation in relations:
        name = f"{_quoted(_schema_name(relation['schema_name']))}.{_quoted(relation['relation_name'])}"
        accepted = await session.scalar(
            text("""
            SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relispartition
              AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
              AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
              AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_index WHERE indrelid=c.oid AND (NOT indisvalid OR NOT indisready OR NOT indislive))
              AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=c.oid AND contype NOT IN ('p','u','n','c'))
            FROM pg_catalog.pg_class c WHERE c.oid=pg_catalog.to_regclass(:relation)
        """),
            {"relation": name},
        )
        if accepted is not True:
            raise ReferenceFamilyArchiveError("selected MRF locked catalog differs")


__all__ = [
    "CONTRACT",
    "NUCC_CONTRACT",
    "VALIDATION_CONTRACT",
    "ReferenceFamilyActivationReceipt",
    "ReferenceFamilyArchiveError",
    "ReferenceFamilyCutoverAuthority",
    "ReferenceFamilySourceCopy",
    "ReferenceFamilyIncumbent",
    "ReferenceFamilyManifest",
    "ReferenceFamilyPreparedSource",
    "ReferenceFamilySourceCapture",
    "ReferenceFamilyStageCapture",
    "ReferenceFamilyStageOwnership",
    "ReferenceFamilyValidationReceipt",
    "ReferenceFamilySpec",
    "ReferenceTableReceipt",
    "activate_reference_family_stage",
    "activate_validated_reference_family_stage",
    "rollback_terminal_archive",
    "protected_reference_family_publication",
    "capture_reference_family_incumbent",
    "capture_reference_family_source",
    "capture_reference_family_stage_ownership",
    "capture_model_family_stage_ownership",
    "cleanup_reference_family_stage",
    "cleanup_model_family_stage",
    "export_reference_family_archive",
    "export_prepared_reference_family_archive",
    "precreate_reference_family_restore",
    "complete_reference_family_restore",
    "precreate_model_family_stage",
    "complete_model_family_stage",
    "prepare_reference_family_archive_source",
    "prepare_nucc_reference_archive_source",
    "prepare_reference_family_activation",
    "reference_family_spec",
    "reference_family_predecessor_schema",
    "reference_family_stage_schema",
    "validate_reference_family_manifest",
    "validate_reference_family_validation_receipt",
    "validate_reference_family_stage",
    "validate_nucc_reference_set",
    "verify_reference_family_stage_ownership",
    "verify_model_family_stage_ownership",
]
