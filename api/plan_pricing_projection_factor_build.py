# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build compact source factors, exact prices, and frozen provider coverage."""

import time
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass, replace
from hashlib import sha256
from itertools import batched, compress
from tempfile import TemporaryFile

import numpy as np
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from api.plan_pricing_projection_contract import table
from api.plan_pricing_projection_factor_generation import (
    FactorLimits,
    FactorOutput,
    charge,
    close_source_cursors,
    create_storage,
    identifier,
    index_storage,
    publish,
    registered_receipt,
)
from api.plan_pricing_projection_factor_prices import read_code_prices
from api.plan_pricing_projection_factor_publisher import limit_factor_transaction
from api.plan_pricing_projection_factor_rows import PricingFactorVectors, copy_factor_rows, copy_provider_factors
from api.plan_pricing_projection_factor_storage import code_packets, factor_schema
from api.plan_pricing_projection_factors import PricingFactorSource
from api.plan_pricing_projection_v3_provider import _binding_ordinal
from api.plan_pricing_projection_v3_types import _BuildState
from api.ptg2_v4_graph import v4_npi_values_for_keys
from process.plan_pricing_control import pricing_generation_lock_key
from process.plan_pricing_control_transaction import pricing_driver


@dataclass
class BindingFactors:
    ordinal: int
    providers: PricingFactorVectors
    sets: PricingFactorVectors
    npis: np.ndarray
    admitted: np.ndarray

    @property
    def byte_count(self):
        """Count every retained graph, provider and admission array for the next binding."""
        return self.providers.byte_count + self.sets.byte_count + self.npis.nbytes + self.admitted.nbytes


class CodeGeometry:
    """Keep selections on a private spool until frozen provider geography is available."""

    def __init__(self, spool):
        self.spool = spool
        self.codes = {}
        self.sets = {}

    def append(self, code, ordinal, facts):
        """Spool the positive sets for one sparse price input."""
        self.add_sets(code, ordinal, facts.source_priced_sets, np.asarray(sorted(facts.rates_by_set), dtype="<u4"))

    def add_sets(self, code, ordinal, retained, selected):
        """Track the retained union and the nonempty set keys per code."""
        self.sets.setdefault(ordinal, set()).update(map(int, retained))
        position = self.spool.tell()
        self.spool.write(selected.tobytes())
        self.codes.setdefault(code, []).append((ordinal, position, selected.size))

    def selections(self, code):
        """Stream each binding selection in the order written."""
        for ordinal, position, size in self.codes[code]:
            self.spool.seek(position)
            yield ordinal, np.frombuffer(self.spool.read(size * 4), dtype="<u4")


def _bindings_with_price_cache(bindings, state, limits):
    """Retain alias checks only for bindings that can refer to the same source blocks."""
    from api import ptg2_serving as serving
    from api.ptg2_db_sidecars import PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK, _PriceMembershipAliasCache

    scopes = [
        (serving._payload_schema(binding.serving_tables), serving._required_shared_snapshot_key(binding.serving_tables))
        for binding in bindings
    ]
    remaining = Counter(scopes)
    caches_by_scope = {}
    try:
        for binding, scope in zip(bindings, scopes, strict=True):
            state.price_membership_alias_cache = caches_by_scope.pop(scope, None) or _PriceMembershipAliasCache()
            yield binding
            remaining[scope] -= 1
            if remaining[scope]:
                caches_by_scope[scope] = state.price_membership_alias_cache
                retained_blocks = sum(len(cache.identity_by_block) for cache in caches_by_scope.values())
                charge(retained_blocks * PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK, limits.candidate_bytes)
    finally:
        state.price_membership_alias_cache = _PriceMembershipAliasCache()


async def _store_codes(session, driver, schema, bindings, geometry, state, counts, limits):
    output = FactorOutput(driver, schema, state, counts, limits)
    source_codes = set()
    priced_codes = set()
    from api import ptg2_serving as serving
    from api.plan_pricing_projection_dense import DENSE_BINDING_THRESHOLD, store_dense_binding

    for binding in _bindings_with_price_cache(bindings, state, limits):
        ordinal = _binding_ordinal(binding)
        if (
            sum(
                serving._declared_geo_rate_count(code_variants)
                for code_variants in binding.code_rows_by_identity.values()
            )
            > DENSE_BINDING_THRESHOLD
        ):
            dense_seen, dense_priced = await store_dense_binding(session, output, binding, geometry)
            source_codes.update(dense_seen)
            priced_codes.update(dense_priced)
            continue
        for identity in sorted(binding.code_rows_by_identity):
            facts = await read_code_prices(session, state, binding, identity)
            await close_source_cursors(session)
            counts["source_occurrence_count"] += facts.source_occurrences
            charge(counts["source_occurrence_count"], limits.source_occurrences)
            source_codes.add(identity)
            if facts.rates_by_set:
                priced_codes.add(identity)
            geometry.append(identity, ordinal, facts)
            counts["rate_profile_count"] += len(facts.rates_by_set)
            counts["rate_occurrence_count"] += len(facts.occurrences)
            await output.packets(code_packets(ordinal, identity, facts), geometry)
    counts["source_code_count"] = len(source_codes)
    counts["priced_code_count"] = len(priced_codes)


async def _set_counts(session, binding, keys):
    from api import ptg2_serving as serving

    ids = await serving._provider_set_ids_for_keys(session, binding.serving_tables, keys)
    metadata = await serving._provider_set_metadata_for_ids(session, binding.serving_tables, ids.values())
    if ids.keys() != set(keys) or metadata.keys() != set(ids.values()):
        raise ValueError("pricing graph provider set coverage differs")
    membership_by_key = {}
    for key, ref in ids.items():
        row = metadata[ref]
        if row.provider_set_key != key or type(row.provider_count) is not int or row.provider_count < 0:
            raise ValueError("pricing graph provider set count differs")
        membership_by_key[key] = (ref, row.provider_count)
    return membership_by_key


async def _graph_vectors(session, source, stack, counts, limits, used_bytes):
    vectors = []
    for is_provider, manifest in ((True, source.providers), (False, source.sets)):
        charge(manifest.logical_member_count + counts["source_factor_edges"], limits.factor_edges)
        counts["source_factor_edges"] += manifest.logical_member_count
        vector = stack.enter_context(
            PricingFactorVectors.allocate(
                manifest,
                factor_base=source.factor_base,
                factor_count=source.factor_count,
                remaining_bytes=limits.candidate_bytes - used_bytes,
            )
        )
        used_bytes += vector.byte_count
        await vector.fill(
            source.rows(
                session,
                providers=is_provider,
                max_factor_edges=manifest.logical_member_count,
                close_batch=close_source_cursors,
            )
        )
        vectors.append(vector)
    return vectors


async def _store_providers(session, output, ordinal, factor_source, providers, active):
    admitted = providers.matching_domain(active)
    npis = np.zeros(factor_source.providers.owner_count, dtype=np.int64)
    owner_keys = range(providers.owner_base, providers.owner_base + admitted.size)
    for keys in batched(compress(owner_keys, memoryview(admitted)), 2048):
        npi_by_key = await v4_npi_values_for_keys(
            session, snapshot_key=factor_source.providers.snapshot_key, npi_keys=keys, schema_name=factor_source.schema
        )
        await close_source_cursors(session)
        if npi_by_key.keys() != set(keys) or any(type(npi) is not int or npi <= 0 for npi in npi_by_key.values()):
            raise ValueError("pricing graph NPI coverage differs")
        for key in keys:
            npis[key - providers.owner_base] = npi_by_key[key]
        provider_rows = ((ordinal, npi_by_key[key], providers.factors_for(key)) for key in keys)
        output.counts["factor_edge_count"] += await copy_provider_factors(
            output.driver, output.schema, provider_rows, output.counts, output.limits
        )
        output.counts["provider_factor_count"] += len(keys)
    return npis, admitted


async def _store_graph(session, output, binding, active_sets, graphs, stack):
    factor_source = await PricingFactorSource.load(session, binding.serving_tables)
    ordinal = _binding_ordinal(binding)
    used_bytes = sum(graph.byte_count for graph in graphs)
    # Reserve the owner-to-NPI array and admission mask alongside the two vectors.
    used_bytes += factor_source.providers.owner_count * (np.dtype(np.int64).itemsize + np.dtype(np.bool_).itemsize)
    providers, sets = await _graph_vectors(session, factor_source, stack, output.counts, output.limits, used_bytes)
    for keys in batched(sorted(active_sets), 1024):
        metadata_by_key = await _set_counts(session, binding, keys)
        await close_source_cursors(session)
        set_rows = ((ordinal, key, *metadata_by_key[key], sets.factors_for(key)) for key in keys)
        output.counts["factor_edge_count"] += await copy_factor_rows(
            output.driver,
            output.schema,
            "plan_pricing_factor_set",
            ("binding_ordinal", "provider_set_key", "provider_set_ref", "membership_count", "factors"),
            set_rows,
        )
        output.counts["provider_set_count"] += len(keys)
    remaining = output.limits.candidate_bytes - used_bytes - providers.byte_count - sets.byte_count
    active = sets.selected_factors(active_sets, max_edges=factor_source.sets.logical_member_count, max_bytes=remaining)
    npis, admitted = await _store_providers(session, output, ordinal, factor_source, providers, active)
    graphs.append(BindingFactors(ordinal, providers, sets, npis, admitted))


async def _store_binding_graphs(source_session, output, binding_projections, geometry, stack):
    graphs = []
    for binding in binding_projections:
        active_sets = geometry.sets.get(_binding_ordinal(binding), set())
        if binding.serving_tables.uses_v4_graph:
            await _store_graph(
                source_session,
                output,
                binding,
                active_sets,
                graphs,
                stack,
            )
        else:
            from api.plan_pricing_projection_legacy_factors import store_legacy_factors

            remaining = output.limits.candidate_bytes - sum(graph.byte_count for graph in graphs)
            graphs.append(
                await store_legacy_factors(
                    source_session,
                    output.driver,
                    output.schema,
                    binding,
                    active_sets,
                    output.state,
                    output.counts,
                    replace(output.limits, candidate_bytes=remaining),
                )
            )
    for graph in graphs:
        for vector in (graph.providers, graph.sets):
            output.state.content_digest.update(memoryview(vector.offsets).cast("B"))
            output.state.content_digest.update(memoryview(vector.factors).cast("B"))
        output.state.content_digest.update(memoryview(graph.npis).cast("B"))
    return graphs


async def materialize_factor_generation(
    source_session, target_session, candidate_id, binding_projections, limits, *, candidate_inputs=None
):
    """Validate complete input, build an isolated candidate, then reconcile every stored count."""
    from api import ptg2_serving as serving
    from api.plan_pricing_projection_factor_generation import validate_storage
    from api.plan_pricing_projection_factor_geography import GeographyOutput, freeze_geography, store_prewarm

    declared = sum(
        serving._declared_geo_rate_count(code_variants)
        for binding in binding_projections
        for code_variants in binding.code_rows_by_identity.values()
    )
    charge(declared, limits.source_occurrences)
    schema = await create_storage(target_session, candidate_id)
    driver = await pricing_driver(target_session)
    state = _BuildState(sha256())
    counts = Counter()
    with ExitStack() as stack:
        geometry = CodeGeometry(stack.enter_context(TemporaryFile()))
        await _store_codes(source_session, driver, schema, binding_projections, geometry, state, counts, limits)
        if counts["source_occurrence_count"] != declared:
            raise ValueError("pricing factor source occurrence count differs")
        destination = FactorOutput(driver, schema, state, counts, limits)
        graphs = await _store_binding_graphs(source_session, destination, binding_projections, geometry, stack)
        output = GeographyOutput(driver, schema, candidate_id)
        frozen = await freeze_geography(
            source_session, output, graphs, geometry, state, counts, limits, candidate_inputs=candidate_inputs
        )
        await store_prewarm(output, graphs, geometry, frozen, state, counts, limits)
    await index_storage(target_session, schema)
    await validate_storage(target_session, schema, counts, limits)
    return state.content_digest.hexdigest(), counts


class FactorRetentionContentionError(ValueError):
    """Raised before commit when pricing retention holds an overlapping coordination lock."""


async def build_factor_generation(session, bindings, binding_digest, provider_sig, *, candidate_inputs=None):
    """Build the named candidate or return its existing exact receipt."""
    from api.plan_pricing_projection_build import _binding_sources, _load_binding_projections

    started = time.monotonic()
    limits = FactorLimits.load()
    await limit_factor_transaction(session)
    candidate_id = identifier(binding_digest, provider_sig)
    binding_sources = await _binding_sources(session, bindings, candidate_inputs=candidate_inputs)
    is_locked = await session.scalar(
        text("SELECT pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended(:lock_key, 0))"),
        {"lock_key": pricing_generation_lock_key(candidate_id)},
    )
    if is_locked is not True:
        raise FactorRetentionContentionError("pricing factor generation is currently retiring")
    previous = (
        (
            await session.execute(
                text(f"SELECT * FROM {table('plan_pricing_factor_generation')} WHERE projection_id=:id"),
                {"id": candidate_id},
            )
        )
        .mappings()
        .one_or_none()
    )
    if previous is not None:
        if (
            previous["binding_manifest"] != bindings
            or previous["provider_signature"] != provider_sig
            or previous["binding_manifest_digest"] != binding_digest
        ):
            raise ValueError("pricing factor generation identity differs")
        reused_schema = factor_schema(candidate_id)
        try:
            await session.execute(
                text(f'LOCK TABLE "{reused_schema}".plan_pricing_factor_code_pack IN ACCESS SHARE MODE NOWAIT')
            )
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == "55P03":
                raise FactorRetentionContentionError("pricing factor generation is currently retiring") from None
            raise
        session_info = getattr(session, "info", None)
        if isinstance(session_info, dict):
            session_info["pricing_factor_rebuilt"] = False
        return registered_receipt(previous)
    projections = await _load_binding_projections(session, binding_sources, candidate_inputs=candidate_inputs)
    digest, counts = await materialize_factor_generation(
        session, session, candidate_id, projections, limits, candidate_inputs=candidate_inputs
    )
    published_receipt = await publish(
        session, candidate_id, binding_digest, bindings, provider_sig, digest, counts, time.monotonic() - started
    )
    session_info = getattr(session, "info", None)
    if isinstance(session_info, dict):
        session_info["pricing_factor_rebuilt"] = True
    return published_receipt
