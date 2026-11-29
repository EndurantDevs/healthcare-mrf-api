# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare an external address origin without cloning its address rows."""

from dataclasses import dataclass, replace

from process.network_address_projection import PinnedAddressSource
from process.network_compact_address_origin import resolve_compact_address_origin
from process.network_compact_layout import INDEPENDENT_STORAGE, INDEPENDENT_STORAGE_KEY
from process.registry_initial_source_composition import prepare_source_offices

COMPACT_FORMAT_KEY = "network_serving_format"
COMPACT_FORMAT = "compact_office_slices_v1"


@dataclass(frozen=True)
class CompactCompositionAddressSource:
    address_source: PinnedAddressSource
    runtime_roles: tuple[str, ...]
    address_artifact_sha256: str
    origin_manifest_sha256: str | None = None
    address_artifact: dict | None = None

    @property
    def generation_sha256(self):
        """Membership preparation retains the original native address generation."""
        return self.address_source.generation_id


async def prepare_compact_composition_source(
    connection,
    address_sources,
    approved,
    writer_roles,
    recipes,
    request,
    *,
    verified_stage=None,
    independent_storage=False,
):
    """Resolve the named address edition and its optional retained publication origin."""
    roles = tuple(sorted(set(writer_roles["loader_roles"] + writer_roles["reader_roles"])))
    source_manifest = request.source_manifest
    generations_by_source = {"unified_address": address_sources.base_source.generation_id}
    if independent_storage:
        generations_by_source[INDEPENDENT_STORAGE_KEY] = INDEPENDENT_STORAGE
    if source_manifest is not None:
        generations_by_source["retained_network_source"] = source_manifest.manifest_sha256
    from process.network_phase_transactions import phase_address_descriptor

    # Reuse the edition the build pinned before mapping; a fresh capture refuses it once unify rotated it.
    pinned = phase_address_descriptor(connection, address_sources.base_source) if independent_storage else None
    descriptor, physical = await resolve_compact_address_origin(
        connection,
        {
            "source_generations": generations_by_source,
            "validation_json": {} if pinned is None else {"serving_readiness": {"address_artifact": pinned}},
        },
        address_sources.base_source,
        runtime_roles=roles,
        control_schema=request.control_schema,
    )
    summary = None
    origin = (
        source_manifest.manifest_sha256
        if source_manifest is not None
        and source_manifest.compact_layout is not None
        and source_manifest.compact_layout.base == physical
        and source_manifest.source_generations.get("unified_address") == address_sources.base_source.generation_id
        else None
    )
    if verified_stage is not None:
        await _verify_witness_stage(connection, address_sources.base_source, roles, approved, request, verified_stage)
        origin = None
    elif recipes:
        summary = await prepare_source_offices(
            connection,
            recipes,
            approved,
            address_sources.base_source,
            replace(request, runtime_roles=roles, origin_manifest_sha256=origin),
        )
    return CompactCompositionAddressSource(
        address_sources.base_source,
        roles,
        descriptor["descriptor_sha256"],
        origin,
        descriptor if independent_storage else None,
    ), summary


async def _verify_witness_stage(connection, address_source, roles, approved, request, stage):
    """The direct EAU matcher never claims a retained logical-office origin."""
    from process.network_initial_cms_office_bindings import verified_retained_offices
    from process.registry_typed_source_stage import is_typed_source_stage, verify_typed_stage_offices
    from process.registry_verified_witness_offices import _policy_context

    if is_typed_source_stage(stage):
        if request.revision != 6 or not stage.inventory:
            raise ValueError("registry_verified_office_context_changed")
        await verify_typed_stage_offices(connection, stage, address_source, roles, approved, request.control_schema)
        return
    if request.revision != 5 or not stage.inventory or stage.office_policy_context is None:
        raise ValueError("registry_verified_office_context_changed")
    context = await _policy_context(connection, address_source, roles, approved, request.control_schema)
    if context != stage.office_policy_context or context["origin_manifest_sha256"] is not None:
        raise ValueError("registry_verified_office_context_changed")
    await verified_retained_offices(connection, stage.office_matches, address_source, roles, request.control_schema)
