# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage validation, incumbent capture, and atomic family cutover activation."""

from __future__ import annotations

import asyncio
import hashlib
import re
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

from sqlalchemy import text

from process.cms_doctors_immutable import protected_reference_family_publication, require_doctors_storage
from process.ext.address_canon import archive_table_name
from process.mrf_address_publication import STAGE_TABLE, merge_canonical_contribution
from process.reference_family_dictionary import (
    _ownership_spec,
    _require_terminal_manual_cutover,
    reference_family_receive_spec,
    terminal_incumbent_presence,
)
from process.reference_family_result_generation import (
    RELATION_NAMES_BY_IMPORTER,
    _activate_manual_reference_stage,
    _activate_verified_reference_family,
    _rotate_family_relations,
    read_reference_family_result_generation_authority,
    require_reference_family_automatic_generation_order,
    validate_reference_family_serving_generation,
)

from .catalog_utils import (
    _bounded_capture,
    _canonical_json,
    _family_manifest,
    _lock_family,
    _quoted,
    _require_transaction,
    _schema_name,
    _set_local_timeout,
    _table_receipt,
    _timeout_value,
    reference_family_profile_contract,
)
from .compat import archive_attr, archive_override
from .manifests import (
    _validation_digest,
    validate_reference_family_manifest,
    validate_reference_family_validation_receipt,
)
from .models import (
    _CUTOVER_WAIT_SECONDS,
    _FROZEN_CUTOVER,
    _LOCK_TIMEOUT,
    GUARDED_SOURCE_CAPTURE_CONTRACT,
    IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT,
    TERMINAL_CAPTURE_IMPORTERS,
    VALIDATION_CONTRACT,
    ReferenceFamilyActivationReceipt,
    ReferenceFamilyArchiveError,
    ReferenceFamilyCutoverAuthority,
    ReferenceFamilyIncumbent,
    ReferenceFamilyManifest,
    ReferenceFamilySpec,
    ReferenceFamilyStageOwnership,
    ReferenceFamilyValidationReceipt,
    ReferenceTableReceipt,
    reference_family_spec,
)
from .mrf_canonical import _merge_mrf_canonical_address
from .nucc_handoff import is_nucc_native_handoff_required
from .stage_ownership import (
    _has_matching_family_manifest,
    _has_matching_manifest_stage_tables,
    _is_legacy_cms_manifest,
    _validate_stage_manifest,
    verify_reference_family_stage_ownership,
)


async def validate_reference_family_stage(
    session: Any,
    *,
    ownership: ReferenceFamilyStageOwnership,
    manifest: Mapping[str, Any] | ReferenceFamilyManifest,
) -> tuple[ReferenceTableReceipt, ...]:
    """Validate restored schema/count semantics under an exact ownership lock."""
    bounded_capture_fn = archive_override("_bounded_capture", _bounded_capture)
    lock_family_fn = archive_override("_lock_family", _lock_family)
    ownership_spec_fn = archive_override("_ownership_spec", _ownership_spec)
    verify_fn = archive_override("verify_reference_family_stage_ownership", verify_reference_family_stage_ownership)
    validate_stage_fn = archive_override("_validate_stage_manifest", _validate_stage_manifest)

    _require_transaction(session)
    validated_manifest = archive_override("validate_reference_family_manifest", validate_reference_family_manifest)(
        manifest
    )
    async with bounded_capture_fn(session):
        await lock_family_fn(
            session,
            ownership.schema_name,
            ownership_spec_fn(ownership).archive_names,
            "ACCESS SHARE",
        )
        ownership = await verify_fn(session, ownership)
    return await validate_stage_fn(
        session,
        ownership=ownership,
        manifest=validated_manifest,
    )


async def prepare_reference_family_activation(
    session: Any,
    *,
    ownership: ReferenceFamilyStageOwnership,
    manifest: Mapping[str, Any] | ReferenceFamilyManifest,
    package_id: str,
    profile_contract: str,
    sealed_owner_oid: Any = None,
    roles: Any = None,
) -> ReferenceFamilyValidationReceipt:
    """Perform long validation over an already publisher-frozen stage."""
    verify_fn = archive_override("verify_reference_family_stage_ownership", verify_reference_family_stage_ownership)
    validate_stage_fn = archive_override("_validate_stage_manifest", _validate_stage_manifest)

    _require_transaction(session)
    validated_manifest = archive_override("validate_reference_family_manifest", validate_reference_family_manifest)(
        manifest
    )
    if (
        profile_contract
        != archive_override("reference_family_profile_contract", reference_family_profile_contract)(validated_manifest)
        or re.fullmatch(r"[0-9a-f]{64}", str(package_id)) is None
        or validated_manifest.importer_id != ownership.importer_id
    ):
        raise ReferenceFamilyArchiveError("reference family validation scope differs")
    ownership = await verify_fn(session, ownership)
    table_receipts = await validate_stage_fn(session, ownership=ownership, manifest=validated_manifest)
    validation_by_field: dict[str, Any] = {
        "contract": archive_override("VALIDATION_CONTRACT", VALIDATION_CONTRACT),
        "importer_id": ownership.importer_id,
        "package_id": package_id,
        "profile_contract": profile_contract,
        "stage_schema": ownership.schema_name,
        "relations": [
            {"schema_name": ownership.schema_name, "relation_name": name} for name in ownership.relation_names
        ],
        "manifest_sha256": hashlib.sha256(_canonical_json(validated_manifest.as_dict())).hexdigest(),
        "tables": [table.as_dict() for table in table_receipts],
    }
    return archive_override(
        "validate_reference_family_validation_receipt", validate_reference_family_validation_receipt
    )(
        {
            **validation_by_field,
            "validation_sha256": archive_override("_validation_digest", _validation_digest)(validation_by_field),
        }
    )


async def capture_reference_family_incumbent(
    session: Any,
    *,
    importer_id: str,
    schema_name: str,
    canonical: bool = False,
) -> ReferenceFamilyIncumbent:
    """Capture all-present or all-absent live relation OIDs for later CAS."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    receive_spec_fn = archive_override("reference_family_receive_spec", reference_family_receive_spec)
    bounded_capture_fn = archive_override("_bounded_capture", _bounded_capture)
    incumbent_pairs_fn = archive_override("_incumbent_pairs", _incumbent_pairs)
    terminal_presence_fn = archive_override("terminal_incumbent_presence", terminal_incumbent_presence)
    lock_family_fn = archive_override("_lock_family", _lock_family)

    _require_transaction(session)
    spec = spec_fn(importer_id, canonical=canonical)
    if importer_id == "drug-claims":
        spec = receive_spec_fn(importer_id)
    schema = _schema_name(schema_name)
    async with bounded_capture_fn(session):
        pairs = await incumbent_pairs_fn(session, spec, schema)
        present_flags = [oid is not None for name, oid in pairs if name != STAGE_TABLE]
        if importer_id in TERMINAL_CAPTURE_IMPORTERS:
            present_flags = terminal_presence_fn(importer_id, pairs)
        if any(present_flags) and not all(present_flags):
            raise ReferenceFamilyArchiveError("reference family incumbent is incomplete")
        if all(present_flags):
            await lock_family_fn(session, schema, tuple(name for name, oid in pairs if oid is not None), "ACCESS SHARE")
            if tuple((name, oid is not None) for name, oid in await incumbent_pairs_fn(session, spec, schema)) != tuple(
                (name, oid is not None) for name, oid in pairs
            ):
                raise ReferenceFamilyArchiveError("reference family incumbent changed during capture")
    companion_generation = None
    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
        from process.reference_family_dictionary import archive_companion_generation

        companion_generation = await archive_companion_generation(session, schema, spec.importer_id)
    return ReferenceFamilyIncumbent(spec.importer_id, schema, pairs, companion_generation)


async def _incumbent_pairs(
    session: Any,
    spec: ReferenceFamilySpec,
    schema_name: str,
) -> tuple[tuple[str, int | None], ...]:
    relation_oid_fn = archive_attr("_relation_oid")
    relation_oids: list[tuple[str, int | None]] = []
    for table_name in spec.table_names:
        relation_oids.append((table_name, await relation_oid_fn(session, schema_name, table_name)))
    return tuple(relation_oids)


async def _verify_incumbent(session: Any, expected: ReferenceFamilyIncumbent) -> None:
    spec_fn = archive_override("reference_family_spec", reference_family_spec)
    receive_spec_fn = archive_override("reference_family_receive_spec", reference_family_receive_spec)
    incumbent_pairs_fn = archive_override("_incumbent_pairs", _incumbent_pairs)

    spec = spec_fn(
        expected.importer_id, canonical=expected.importer_id == "mrf" and STAGE_TABLE in dict(expected.relation_oids)
    )
    if expected.importer_id == "drug-claims":
        spec = receive_spec_fn(expected.importer_id)
    observed_oids = await incumbent_pairs_fn(session, spec, expected.schema_name)
    if tuple((name, oid is not None) for name, oid in observed_oids) != tuple(
        (name, oid is not None) for name, oid in expected.relation_oids
    ):
        raise ReferenceFamilyArchiveError("reference family incumbent changed")


async def _lock_and_verify_activation(
    session: Any,
    spec: ReferenceFamilySpec,
    ownership: ReferenceFamilyStageOwnership,
    expected_incumbent: ReferenceFamilyIncumbent,
    *,
    wait_for_readers: bool = False,
    stage_read_only: bool = False,
) -> ReferenceFamilyStageOwnership:
    """Read-lock frozen stages; mutable/manual callers retain exclusive verification."""
    bounded_capture_fn = archive_override("_bounded_capture", _bounded_capture)
    lock_family_fn = archive_override("_lock_family", _lock_family)
    verify_stage_fn = archive_override(
        "verify_reference_family_stage_ownership", verify_reference_family_stage_ownership
    )
    verify_incumbent_fn = archive_override("_verify_incumbent", _verify_incumbent)

    lock_mode = "ACCESS SHARE" if stage_read_only else "ACCESS EXCLUSIVE"
    if spec.importer_id == "geo" and not stage_read_only:
        lock_mode = "SHARE"
    async with bounded_capture_fn(session):
        await lock_family_fn(session, ownership.schema_name, spec.archive_names, lock_mode, nowait=True)
        incumbent_names = tuple(name for name, oid in expected_incumbent.relation_oids if oid is not None)
        if incumbent_names and spec.importer_id == "geo":
            await lock_family_fn(session, expected_incumbent.schema_name, incumbent_names, "ACCESS SHARE", nowait=True)
        elif incumbent_names and wait_for_readers and not stage_read_only:
            from process.entity_address_cutover_contract import lock_live_serving_relations

            await lock_live_serving_relations(
                lambda sql: session.execute(text(sql)), expected_incumbent.schema_name, incumbent_names
            )
        elif incumbent_names:
            await lock_family_fn(session, expected_incumbent.schema_name, incumbent_names, lock_mode, nowait=True)
        ownership = await verify_stage_fn(session, ownership)
        await verify_incumbent_fn(session, expected_incumbent)
    return ownership


async def _drop_empty_stage_schema(session: Any, ownership: ReferenceFamilyStageOwnership) -> None:
    remaining_relations = int(
        await session.scalar(
            text("SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace=:schema_oid"),
            {"schema_oid": ownership.schema_oid},
        )
        or 0
    )
    if remaining_relations:
        raise ReferenceFamilyArchiveError("reference family stage schema is not empty after activation")
    await session.execute(text(f"DROP SCHEMA {_quoted(ownership.schema_name)}"))


async def _verify_activated_manifest(
    session: Any,
    spec: ReferenceFamilySpec,
    schema_name: str,
    manifest: ReferenceFamilyManifest,
    tables: tuple[ReferenceTableReceipt, ...],
) -> None:
    if spec.importer_id == "mrf":
        table_receipt_fn = archive_override("_table_receipt", _table_receipt)
        observed_tables = tuple(
            [
                await table_receipt_fn(
                    session,
                    importer_id=spec.importer_id,
                    schema_name=schema_name,
                    model_type=model,
                )
                for model in spec.model_types
            ]
        )
        if observed_tables != manifest.tables:
            raise ReferenceFamilyArchiveError("reference family activated receipt differs")
        return
    local_manifest = await archive_override("_family_manifest", _family_manifest)(
        session,
        spec=spec,
        schema_name=schema_name,
        source_metadata=manifest.source_metadata,
        dependencies=manifest.dependencies,
        source_serving_generation=manifest.source_serving_generation,
    )
    local_manifest = replace(local_manifest, source_capture_contract=manifest.source_capture_contract)
    if archive_override("_is_legacy_cms_manifest", _is_legacy_cms_manifest)(manifest):
        if local_manifest.tables != tables or not archive_override(
            "_has_matching_manifest_stage_tables", _has_matching_manifest_stage_tables
        )(manifest, tables):
            raise ReferenceFamilyArchiveError("reference family activated receipt differs")
    elif not archive_override("_has_matching_family_manifest", _has_matching_family_manifest)(manifest, local_manifest):
        raise ReferenceFamilyArchiveError("reference family activated receipt differs")


async def _activation_receipt(
    session: Any,
    spec: ReferenceFamilySpec,
    ownership: ReferenceFamilyStageOwnership,
    expected_incumbent: ReferenceFamilyIncumbent,
    manifest: ReferenceFamilyManifest,
    tables: tuple[ReferenceTableReceipt, ...],
    predecessor_schema_name: str | None,
    canonical_publication: Mapping[str, Any] | None = None,
) -> ReferenceFamilyActivationReceipt:
    """Verify activated live relations and assemble the cutover receipt."""
    live_pairs = await archive_override("_incumbent_pairs", _incumbent_pairs)(
        session, spec, expected_incumbent.schema_name
    )
    activated_oids: list[tuple[str, int]] = []
    for name, oid in live_pairs:
        if type(oid) is not int or oid <= 0:
            raise ReferenceFamilyArchiveError("reference family activated relation is unavailable")
        activated_oids.append((name, oid))
    if tuple(sorted(name for name, _oid in activated_oids)) != ownership.relation_names:
        raise ReferenceFamilyArchiveError("reference family activated relation declaration differs")
    await _verify_activated_manifest(session, spec, expected_incumbent.schema_name, manifest, tables)
    return ReferenceFamilyActivationReceipt(
        spec.importer_id,
        manifest.source_metadata_sha256,
        tuple(activated_oids),
        expected_incumbent.relation_oids,
        predecessor_schema_name,
        tables,
        canonical_publication,
    )


async def _return_manual_mrf_ownership(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
    schema_name: str,
) -> None:
    """Return the verified locked heaps and their attached sequences to the ordinary publisher."""
    for table_name, _relation_oid in ownership.relation_oids:
        await session.execute(text(f"ALTER TABLE {_quoted(schema_name)}.{_quoted(table_name)} OWNER TO CURRENT_USER"))


async def activate_reference_family_stage(
    session: Any,
    *,
    ownership: ReferenceFamilyStageOwnership,
    manifest: Mapping[str, Any] | ReferenceFamilyManifest,
    expected_incumbent: ReferenceFamilyIncumbent,
    authority: str,
) -> ReferenceFamilyActivationReceipt:
    """Manually rotate one complete family inside the caller-owned transaction."""
    ownership_spec_fn = archive_override("_ownership_spec", _ownership_spec)
    nucc_handoff_required_fn = archive_override("is_nucc_native_handoff_required", is_nucc_native_handoff_required)
    lock_and_verify_fn = archive_override("_lock_and_verify_activation", _lock_and_verify_activation)
    validate_stage_fn = archive_override("_validate_stage_manifest", _validate_stage_manifest)
    activate_manual_fn = archive_override("_activate_manual_reference_stage", _activate_manual_reference_stage)

    _require_transaction(session)
    if isinstance(ownership, ReferenceFamilyStageOwnership) and ownership.importer_id in {
        "facility-anchors",
        *TERMINAL_CAPTURE_IMPORTERS,
    }:
        raise ReferenceFamilyArchiveError("family activation requires protected contribution preparation")
    if authority != "manual":
        raise ReferenceFamilyArchiveError("reference family automatic activation is unsupported")
    if not isinstance(ownership, ReferenceFamilyStageOwnership) or not isinstance(
        expected_incumbent,
        ReferenceFamilyIncumbent,
    ):
        raise ReferenceFamilyArchiveError("reference family activation ownership is invalid")
    validated_manifest = archive_override("validate_reference_family_manifest", validate_reference_family_manifest)(
        manifest
    )
    if (
        validated_manifest.importer_id != ownership.importer_id
        or expected_incumbent.importer_id != ownership.importer_id
    ):
        raise ReferenceFamilyArchiveError("reference family activation scope differs")
    spec = ownership_spec_fn(ownership)
    if spec.importer_id == "nucc" and await nucc_handoff_required_fn(
        session, schema_name=expected_incumbent.schema_name
    ):
        raise ReferenceFamilyArchiveError("NUCC protected custody requires validated publisher activation")
    ownership = await lock_and_verify_fn(session, spec, ownership, expected_incumbent)
    tables = await validate_stage_fn(session, ownership=ownership, manifest=validated_manifest)
    return await activate_manual_fn(session, spec, ownership, expected_incumbent, validated_manifest, tables)


async def _complete_validated_stage_activation(
    session: Any,
    spec: ReferenceFamilySpec,
    ownership: ReferenceFamilyStageOwnership,
    expected_incumbent: ReferenceFamilyIncumbent,
    manifest: ReferenceFamilyManifest,
    *,
    roles: Any = None,
) -> tuple[str | None, tuple[tuple[str, int | None], ...], Mapping[str, Any] | None]:
    """Rotate, merge MRF canonical rows, and verify the activated relation OIDs."""
    rotate_fn = archive_override("_rotate_family_relations", _rotate_family_relations)
    publish_canonical_fn = archive_override("_publish_canonical_contribution", _publish_canonical_contribution)
    drop_stage_fn = archive_override("_drop_empty_stage_schema", _drop_empty_stage_schema)
    incumbent_pairs_fn = archive_override("_incumbent_pairs", _incumbent_pairs)

    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
        raise ReferenceFamilyArchiveError("terminal archives require prepared dictionary publication")
    predecessor_schema_name = await rotate_fn(
        session, spec, ownership, expected_incumbent, **({"roles": roles} if spec.importer_id == "nucc" else {})
    )
    canonical_publication = await publish_canonical_fn(session, spec, ownership, expected_incumbent, manifest)
    await drop_stage_fn(session, ownership)
    live_pairs = await incumbent_pairs_fn(session, spec, expected_incumbent.schema_name)
    if tuple(sorted(name for name, oid in live_pairs if oid is not None)) != ownership.relation_names:
        raise ReferenceFamilyArchiveError("reference family activated relation declaration differs")
    return predecessor_schema_name, live_pairs, canonical_publication


async def _publish_canonical_contribution(
    session: Any,
    spec: ReferenceFamilySpec,
    ownership: ReferenceFamilyStageOwnership,
    incumbent: ReferenceFamilyIncumbent,
    manifest: ReferenceFamilyManifest,
) -> Mapping[str, Any] | None:
    """Retain typed heaps while preserving historical JSON merge interpretation."""
    merge_mrf_fn = archive_override("_merge_mrf_canonical_address", _merge_mrf_canonical_address)
    merge_contrib_fn = archive_override("merge_canonical_contribution", merge_canonical_contribution)
    archive_name_fn = archive_override("archive_table_name", archive_table_name)

    if spec.importer_id != "mrf":
        return None
    if STAGE_TABLE not in spec.table_names:
        await merge_mrf_fn(session, ownership, incumbent.schema_name, manifest.auxiliary)
        return None
    return await merge_contrib_fn(
        session,
        "mrf",
        f"{_quoted(incumbent.schema_name)}.{_quoted(STAGE_TABLE)}",
        f"{_quoted(incumbent.schema_name)}.{_quoted(archive_name_fn())}",
    )


def _require_cutover_authority(
    ownership: Any,
    expected_incumbent: Any,
    cutover: Any,
) -> None:
    """Reject malformed activation scope before inspecting or locking a stage."""
    if not isinstance(cutover, ReferenceFamilyCutoverAuthority):
        raise ReferenceFamilyArchiveError("reference family cutover authority is invalid")
    if type(cutover.stage_read_only) is not bool:
        raise ReferenceFamilyArchiveError("reference family read-only stage declaration is invalid")
    if cutover.authority not in {"manual", "automatic"}:
        raise ReferenceFamilyArchiveError("reference family activation authority is unsupported")
    if not isinstance(ownership, ReferenceFamilyStageOwnership) or not isinstance(
        expected_incumbent, ReferenceFamilyIncumbent
    ):
        raise ReferenceFamilyArchiveError("reference family activation ownership is invalid")


def _validated_activation_inputs(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
    manifest: Mapping[str, Any] | ReferenceFamilyManifest,
    expected_incumbent: ReferenceFamilyIncumbent,
    validation_receipt: Mapping[str, Any] | ReferenceFamilyValidationReceipt,
    cutover: ReferenceFamilyCutoverAuthority,
) -> tuple[ReferenceFamilyManifest, ReferenceFamilyValidationReceipt, ReferenceFamilySpec]:
    """Validate the complete activation authority before acquiring any cutover lock."""
    require_authority_fn = archive_override("_require_cutover_authority", _require_cutover_authority)
    require_binding_fn = archive_override("_require_validated_cutover_binding", _require_validated_cutover_binding)
    ownership_spec_fn = archive_override("_ownership_spec", _ownership_spec)
    require_terminal_fn = archive_override("_require_terminal_manual_cutover", _require_terminal_manual_cutover)

    _require_transaction(session)
    require_authority_fn(ownership, expected_incumbent, cutover)
    validated_manifest = archive_override("validate_reference_family_manifest", validate_reference_family_manifest)(
        manifest
    )
    validation = archive_override(
        "validate_reference_family_validation_receipt", validate_reference_family_validation_receipt
    )(validation_receipt)
    require_binding_fn(ownership, expected_incumbent, validated_manifest, validation, cutover)
    spec = ownership_spec_fn(ownership)
    require_terminal_fn(spec, validated_manifest, cutover)
    return validated_manifest, validation, spec


async def activate_validated_reference_family_stage(
    session: Any,
    *,
    ownership: ReferenceFamilyStageOwnership,
    manifest: Mapping[str, Any] | ReferenceFamilyManifest,
    expected_incumbent: ReferenceFamilyIncumbent,
    validation_receipt: Mapping[str, Any] | ReferenceFamilyValidationReceipt,
    cutover: ReferenceFamilyCutoverAuthority,
    contribution_effect_receipt: Mapping[str, Any] | None = None,
) -> ReferenceFamilyActivationReceipt:
    """CAS-rotate one publisher-validated immutable stage without recounting."""
    validate_inputs_fn = archive_override("_validated_activation_inputs", _validated_activation_inputs)
    apply_contrib_fn = archive_override("_apply_validated_contribution", _apply_validated_contribution)
    lock_wait_fn = archive_override("_frozen_activation_lock_wait", _frozen_activation_lock_wait)
    lock_and_verify_fn = archive_override("_lock_and_verify_activation", _lock_and_verify_activation)
    validated_pub_fn = archive_override("_validated_reference_publication", _validated_reference_publication)
    activate_verified_fn = archive_override("_activate_verified_reference_family", _activate_verified_reference_family)

    validated_manifest, validation, spec = validate_inputs_fn(
        session, ownership, manifest, expected_incumbent, validation_receipt, cutover
    )
    if spec.importer_id in TERMINAL_CAPTURE_IMPORTERS:
        from process.reference_family_dictionary import activate_terminal_archive

        await apply_contrib_fn(session, ownership, expected_incumbent, contribution_effect_receipt)
        return await activate_terminal_archive(
            session, spec, ownership, expected_incumbent, validated_manifest, validation, cutover
        )
    async with lock_wait_fn(session, cutover.stage_read_only):
        ownership = await lock_and_verify_fn(
            session,
            spec,
            ownership,
            expected_incumbent,
            wait_for_readers=spec.importer_id not in {"mrf", "facility-anchors"},
            stage_read_only=cutover.stage_read_only,
        )
        async with validated_pub_fn(session, spec, expected_incumbent, cutover):
            return await activate_verified_fn(
                session,
                spec,
                ownership,
                expected_incumbent,
                validated_manifest,
                validation,
                cutover,
                contribution_effect_receipt,
            )


@asynccontextmanager
async def _frozen_activation_lock_wait(session: Any, stage_read_only: bool) -> AsyncGenerator[None]:
    """Let native DDL take swap locks without granting DML or changing the scan timeout."""
    timeout_val_fn = archive_override("_timeout_value", _timeout_value)
    set_timeout_fn = archive_override("_set_local_timeout", _set_local_timeout)
    lock_timeout = archive_override("_LOCK_TIMEOUT", _LOCK_TIMEOUT)
    frozen_var = archive_override("_FROZEN_CUTOVER", _FROZEN_CUTOVER)

    if not stage_read_only:
        yield
        return
    previous_lock = await timeout_val_fn(session, "lock_timeout")
    await set_timeout_fn(session, "lock_timeout", lock_timeout)
    token = frozen_var.set(True)
    try:
        yield
    except BaseException:
        # A failed transaction rolls back SET LOCAL; preserve the original exception.
        raise
    else:
        await set_timeout_fn(session, "lock_timeout", previous_lock)
    finally:
        frozen_var.reset(token)


def cutover_wait_deadline() -> float | None:
    """Start one shared exclusive-lock budget for the live tables of a frozen cutover."""
    wait_seconds = archive_override("_CUTOVER_WAIT_SECONDS", _CUTOVER_WAIT_SECONDS)
    frozen_var = archive_override("_FROZEN_CUTOVER", _FROZEN_CUTOVER)
    return archive_override("asyncio", asyncio).get_running_loop().time() + wait_seconds if frozen_var.get() else None


async def bound_cutover_wait(session: Any, deadline: float | None) -> None:
    """Each later live-table lock waits only for what remains of the shared budget, never less than 1 ms."""
    set_timeout_fn = archive_override("_set_local_timeout", _set_local_timeout)
    if deadline is not None:
        remaining_ms = max(1, int((deadline - archive_override("asyncio", asyncio).get_running_loop().time()) * 1000))
        await set_timeout_fn(session, "lock_timeout", f"{remaining_ms}ms")


@asynccontextmanager
async def _validated_reference_publication(
    session: Any,
    spec: ReferenceFamilySpec,
    incumbent: ReferenceFamilyIncumbent,
    cutover: ReferenceFamilyCutoverAuthority,
) -> AsyncGenerator[None]:
    from process.provider_directory_generic_source_policy import _PUBLISHER

    protected_pub_fn = archive_override(
        "protected_reference_family_publication", protected_reference_family_publication
    )
    if spec.importer_id not in {"geo", "cms-doctors"} or _PUBLISHER.get() is not None:
        yield
        return
    async with protected_pub_fn(
        session,
        importer_id=spec.importer_id,
        schema_name=incumbent.schema_name,
        roles=getattr(cutover, "roles", None),
    ):
        yield


async def _apply_validated_contribution(
    session: Any,
    ownership: ReferenceFamilyStageOwnership,
    expected_incumbent: ReferenceFamilyIncumbent,
    receipt: Mapping[str, Any] | None,
) -> None:
    """Apply only the contribution owned by this protected family cutover."""
    if ownership.importer_id == "facility-anchors":
        from process.facility_address_contribution_effects import (
            apply_facility_address_effects,
            validate_effect_receipt,
        )

        if receipt is None:
            raise ReferenceFamilyArchiveError("facility activation requires contribution evidence")
        receipt = validate_effect_receipt(receipt)
        if (
            receipt["schema"] != expected_incumbent.schema_name
            or receipt["stage_schema"] != ownership.schema_name
            or "facility_address_contribution" not in ownership.relation_names
            or receipt.get("contribution_relation_name", "facility_address_contribution")
            != "facility_address_contribution"
        ):
            raise ReferenceFamilyArchiveError("facility contribution stage or destination differs")
        await apply_facility_address_effects(session, receipt)
    elif receipt is not None:
        raise ReferenceFamilyArchiveError("reference family contribution scope differs")


def _require_validated_cutover_binding(
    ownership: ReferenceFamilyStageOwnership,
    expected_incumbent: ReferenceFamilyIncumbent,
    manifest: ReferenceFamilyManifest,
    validation: ReferenceFamilyValidationReceipt,
    cutover: ReferenceFamilyCutoverAuthority,
) -> None:
    """Bind the protected receipt to the exact stage, package, and incumbent."""
    spec_fn = archive_override("reference_family_spec", reference_family_spec)

    if archive_override("_is_legacy_cms_manifest", _is_legacy_cms_manifest)(manifest) and cutover.authority != "manual":
        raise ReferenceFamilyArchiveError("legacy CMS archive requires manual activation")
    if (
        cutover.authority == "automatic"
        and manifest.importer_id != "label"
        and manifest.source_capture_contract != GUARDED_SOURCE_CAPTURE_CONTRACT
        and not (
            manifest.importer_id in {"nucc", "cms-doctors", "geo"}
            and manifest.source_capture_contract == IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT
        )
    ):
        raise ReferenceFamilyArchiveError("reference family automatic activation requires guarded source capture")
    manifest_sha256 = hashlib.sha256(_canonical_json(manifest.as_dict())).hexdigest()
    if (
        manifest.importer_id != ownership.importer_id
        or expected_incumbent.importer_id != ownership.importer_id
        or validation.importer_id != ownership.importer_id
        or validation.package_id != cutover.package_id
        or validation.profile_contract != cutover.profile_contract
        or validation.stage_schema != ownership.schema_name
        or validation.relations != tuple((ownership.schema_name, name) for name in ownership.relation_names)
        or validation.manifest_sha256 != manifest_sha256
        or not archive_override("_has_matching_manifest_stage_tables", _has_matching_manifest_stage_tables)(
            manifest,
            tuple(table for table in validation.tables if table.table_name in spec_fn(manifest.importer_id).table_names)
            if manifest.importer_id == "drug-claims"
            else validation.tables,
        )
    ):
        raise ReferenceFamilyArchiveError("reference family validation authority differs")


def _activation_source_generation(
    manifest: ReferenceFamilyManifest,
    cutover: ReferenceFamilyCutoverAuthority,
) -> Any:
    """Keep a legacy two-relation generation as provenance, never current-family authority."""
    cutover_gen_fn = archive_override("_cutover_source_generation", _cutover_source_generation)
    incoming_generation = cutover_gen_fn(cutover)
    if incoming_generation != manifest.source_serving_generation:
        raise ReferenceFamilyArchiveError("reference family source generation differs from captured manifest")
    return (
        None if archive_override("_is_legacy_cms_manifest", _is_legacy_cms_manifest)(manifest) else incoming_generation
    )


def _cutover_source_generation(cutover: ReferenceFamilyCutoverAuthority) -> Any:
    """Validate the optional portable source generation on trusted cutover authority."""
    validate_gen_fn = archive_override(
        "validate_reference_family_serving_generation", validate_reference_family_serving_generation
    )
    if cutover.source_serving_generation is not None:
        try:
            return validate_gen_fn(cutover.source_serving_generation)
        except ValueError as error:
            raise ReferenceFamilyArchiveError("reference family source generation is invalid") from error
    return None


def _generation_relation_oids(
    spec: ReferenceFamilySpec,
    relation_pairs: Sequence[tuple[str, int | None]],
) -> tuple[int | None, ...]:
    """Project serving ownership onto the ordinary generation contract."""
    relation_oids_by_name = dict(relation_pairs)
    try:
        return tuple(relation_oids_by_name[name] for name in RELATION_NAMES_BY_IMPORTER[spec.importer_id])
    except KeyError as error:
        raise ReferenceFamilyArchiveError("reference family generation inventory differs") from error


async def _require_empty_bootstrap_incumbent(
    session: Any,
    spec: ReferenceFamilySpec,
    expected_incumbent: ReferenceFamilyIncumbent,
) -> None:
    incumbent_presence_flags = tuple(oid is not None for _, oid in expected_incumbent.relation_oids)
    if not any(incumbent_presence_flags):
        return
    if not all(incumbent_presence_flags):
        raise ReferenceFamilyArchiveError("reference family incumbent is incomplete")
    for table_name in spec.table_names:
        populated = await session.scalar(
            text(
                f"SELECT EXISTS (SELECT 1 FROM {_quoted(expected_incumbent.schema_name)}.{_quoted(table_name)} LIMIT 1)"
            )
        )
        if populated:
            raise ReferenceFamilyArchiveError("reference family legacy incumbent requires manual adoption")


async def _require_automatic_cutover_generation(
    session: Any,
    spec: ReferenceFamilySpec,
    expected_incumbent: ReferenceFamilyIncumbent,
    incoming_generation: Any,
    *,
    source_capture_contract: str | None = None,
) -> None:
    """Require empty bootstrap or a strictly newer same-lineage generation."""
    if incoming_generation is None:
        raise ReferenceFamilyArchiveError("reference family automatic source generation is unavailable")
    current_authority = await archive_override(
        "read_reference_family_result_generation_authority", read_reference_family_result_generation_authority
    )(session, importer_id=spec.importer_id, schema_name=expected_incumbent.schema_name, lock=True)
    archive_override("_generation_relation_oids", _generation_relation_oids)(spec, expected_incumbent.relation_oids)
    if current_authority.serving_generation is None:
        await _require_empty_bootstrap_incumbent(session, spec, expected_incumbent)
        return
    if current_authority.relations != tuple(
        (expected_incumbent.schema_name, name) for name in RELATION_NAMES_BY_IMPORTER[spec.importer_id]
    ):
        raise ReferenceFamilyArchiveError("reference family incumbent generation drifted")
    if spec.importer_id == "nucc" and source_capture_contract == IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT:
        from process.reference_family_result_generation import require_nucc_native_predecessor_storage

        await require_nucc_native_predecessor_storage(
            session,
            schema_name=expected_incumbent.schema_name,
            expected_relation_oid=dict(expected_incumbent.relation_oids)["nucc_taxonomy"],
        )
    elif spec.importer_id == "geo":
        from process.geo_source_storage import capture_geo_generation

        await capture_geo_generation(session, expected_incumbent.schema_name)
    elif spec.importer_id == "cms-doctors":
        await archive_override("require_doctors_storage", require_doctors_storage)(
            session, schema_name=expected_incumbent.schema_name, legacy=True
        )
    elif spec.importer_id != "label":
        from process.reference_family_result_generation import require_reference_family_source_consistency

        await require_reference_family_source_consistency(
            session, importer_id=spec.importer_id, schema_name=expected_incumbent.schema_name
        )
    try:
        archive_override(
            "require_reference_family_automatic_generation_order", require_reference_family_automatic_generation_order
        )(incoming_generation, current_authority.serving_generation)
    except ValueError as error:
        raise ReferenceFamilyArchiveError("reference family automatic generation is stale or unrelated") from error


def _require_published_generation_binding(
    spec: ReferenceFamilySpec,
    live_pairs: Sequence[tuple[str, int | None]],
    incoming_generation: Any,
    published_authority: Any,
    *,
    schema_name: str | None = None,
) -> None:
    """Bind adopted authority to the complete declared serving location."""
    if incoming_generation is not None:
        relations = published_authority.relations
        if (
            relations is None
            or tuple(name for _schema, name in relations) != RELATION_NAMES_BY_IMPORTER[spec.importer_id]
            or len({schema for schema, _name in relations}) != 1
            or (
                schema_name is not None
                and relations != tuple((schema_name, name) for name in RELATION_NAMES_BY_IMPORTER[spec.importer_id])
            )
        ):
            raise ReferenceFamilyArchiveError("reference family adopted generation names differ")
    elif published_authority.serving_generation is not None or published_authority.relations is not None:
        raise ReferenceFamilyArchiveError("reference family generation-less adoption differs")
