# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare and checkpoint imported Source graphs through the installed Source factories."""

import asyncio
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import replace
from uuid import UUID

from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_fhir_source_witness_contract import canonical_timestamp
from process.network_fhir_typed_capture import (
    TypedGraphAnchor,
    TypedGraphCaptureOptions,
    capture_typed_source_graph,
    require_typed_graph_capture,
)
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.registry_fhir_catalog_sources import is_delta_positive_catalog_descriptor
from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
from process.registry_imported_effective_date import can_reuse_imported_capture_date
from process.registry_imported_membership_refresh import require_imported_catalog_inputs
from process.registry_imported_source_inventory import (
    current_imported_checkpoint_date,
    current_imported_effective_date,
    is_practitioner_enrichment,
)
from process.registry_imported_source_reuse import (
    ImportedSourcePreparation,
    _declared_graph_policy,
    compatible_source_edition,
    completed_capture,
    imported_source_capture_id,
    is_compatible_typed_recipe,
    predecessor_recipes,
)
from process.registry_network_import_progress import NETWORK_PROGRESS, network_import_stage, network_publication_step
from process.registry_source_recipe_composition import SourceWitnessRuntime
from process.registry_source_recipe_store import RegistrySourceMembershipRecipe
from process.uhc_flex_practitioner_async_safety import drain_operation


def _source_profile(runtime, descriptor):
    native = descriptor["native_read_profile"]
    matches = [
        profile
        for profile in runtime.source_profiles
        if (profile.schema_name, profile.catalog_schema)
        == (native["schema_name"], native.get("catalog_schema_name") or native["schema_name"])
    ]
    if len(matches) != 1:
        raise ValueError("registry_imported_preparation_profile_unavailable")
    return matches[0]


async def _reviewed_origin(runtime, profile, descriptor):
    coordinates = descriptor["coordinates"]
    async with runtime.source_export(
        source_profile=profile,
        source_id=coordinates["source_id"],
        endpoint_id=descriptor["endpoint_id"],
        dataset_id=coordinates["dataset_id"],
    ) as export:
        if type(export) is not dict or "origin" not in export:
            raise ValueError("registry_imported_preparation_origin_unavailable")
        origin = export["origin"]
        expected_by_field = {
            "schema_name": coordinates["dataset_schema"],
            "source_id": coordinates["source_id"],
            "dataset_id": coordinates["dataset_id"],
            "endpoint_id": descriptor["endpoint_id"],
            "dataset_sha256": descriptor["dataset_sha256"],
            "source_uri": descriptor["source_uri"],
            "source_aliases": tuple(descriptor["source_aliases"]),
        }
        if any(getattr(origin, name, None) != value for name, value in expected_by_field.items()):
            raise ValueError("registry_imported_preparation_source_changed")
    return origin


async def _recover_dated_capture(connection, descriptor, effective_date, checkpoint_date):
    recovered = await completed_capture(connection, descriptor, effective_date)
    if recovered is None and checkpoint_date and checkpoint_date < effective_date:
        recovered = await completed_capture(connection, descriptor, checkpoint_date)
        if recovered is not None and not await can_reuse_imported_capture_date(
            connection, recovered.source_pin.capture, effective_date
        ):
            return None
    return recovered


async def _prepare_recipe(connection, runtime, descriptor, observed_at):
    profile = _source_profile(runtime, descriptor)
    effective_date = current_imported_effective_date(observed_at[:10])
    checkpoint_date = current_imported_checkpoint_date()
    admission = descriptor["admission"]
    publication = admission.get("publication", {})
    # Transport publications have no semantic projection date. Their capture name is known before export.
    uses_run_date = admission["kind"] == "catalog_observation" and publication.get("resource_hash_contract", "") in (
        None,
        "transport_bound_v1",
        "transport_neutral_v2",
    )
    if uses_run_date:
        recovered = await _recover_dated_capture(connection, descriptor, effective_date, checkpoint_date)
        if (
            recovered is not None
            and recovered.source_pin.capture["graph"]["origin"]["semantic_projection_as_of"] is None
        ):
            return recovered, False

    # Release the one-slot Source export before the capture reopens its resource stream.
    origin = await _reviewed_origin(runtime, profile, descriptor)
    membership_as_of = origin.semantic_projection_as_of or effective_date
    if not uses_run_date or origin.semantic_projection_as_of is not None:
        recovered = await _recover_dated_capture(
            connection, descriptor, membership_as_of, None if origin.semantic_projection_as_of else checkpoint_date
        )
        if recovered is not None:
            return recovered, False
    identity = imported_source_capture_id(descriptor, membership_as_of)
    anchor = TypedGraphAnchor(str(identity), observed_at)
    captured = await capture_typed_source_graph(
        runtime.source_export,
        connection,
        source_profile=profile,
        reviewed_origin=origin,
        membership_as_of=membership_as_of,
        capture_options=TypedGraphCaptureOptions(anchor, runtime.capture_owner_role, runtime.runtime_roles),
        catalog_descriptor=descriptor,
    )
    pin = PinnedTypedFHIRMembershipSource(captured, anchor, descriptor)
    recipe = RegistrySourceMembershipRecipe(pin, RegistryNetworkSourceCoordinates(**descriptor["coordinates"]))
    if not is_compatible_typed_recipe(recipe, descriptor, effective_date):
        raise ValueError("registry_imported_preparation_graph_policy_changed")
    return recipe, True


_DEFAULT_PREPARE_RECIPE = _prepare_recipe
_DEFAULT_CAPTURE_TYPED_SOURCE_GRAPH = capture_typed_source_graph


async def _try_reuse_before_stream(
    capture_transaction, runtime, descriptor, effective_date, previous, recipe, cached_date_ok
):
    """Run short read-only reuse checks and return either a reused recipe or (profile, origin, membership_as_of)."""
    if recipe is not None and cached_date_ok is not False:
        async with capture_transaction() as connection:
            if cached_date_ok is True or await can_reuse_imported_capture_date(
                connection, recipe.source_pin.capture, effective_date
            ):
                await _require_cumulative_delta_pairs(connection, recipe, previous)
                return recipe, None
    profile = _source_profile(runtime, descriptor)
    checkpoint_date = current_imported_checkpoint_date()
    admission = descriptor["admission"]
    publication = admission.get("publication", {})
    uses_run_date = admission["kind"] == "catalog_observation" and publication.get("resource_hash_contract", "") in (
        None,
        "transport_bound_v1",
        "transport_neutral_v2",
    )
    if uses_run_date:
        async with capture_transaction() as connection:
            recovered = await _recover_dated_capture(connection, descriptor, effective_date, checkpoint_date)
            if (
                recovered is not None
                and recovered.source_pin.capture["graph"]["origin"]["semantic_projection_as_of"] is None
            ):
                await _require_cumulative_delta_pairs(connection, recovered, previous)
                return recovered, None
    origin = await _reviewed_origin(runtime, profile, descriptor)
    membership_as_of = origin.semantic_projection_as_of or effective_date
    if not uses_run_date or origin.semantic_projection_as_of is not None:
        async with capture_transaction() as connection:
            recovered = await _recover_dated_capture(
                connection, descriptor, membership_as_of, None if origin.semantic_projection_as_of else checkpoint_date
            )
            if recovered is not None:
                await _require_cumulative_delta_pairs(connection, recovered, previous)
                return recovered, None
    return None, (profile, origin, membership_as_of)


async def _prepare_recipe_without_idle_transaction(
    capture_transaction, runtime, descriptor, observed_at, previous, recipe, cached_date_ok
):
    """Stream FHIR captures outside a DB transaction so writer pools never sit idle in transaction."""
    from process.network_fhir_typed_streaming_capture import stream_typed_source_hyperedges

    effective_date = current_imported_effective_date(observed_at[:10])
    reused, pending_inputs = await _try_reuse_before_stream(
        capture_transaction, runtime, descriptor, effective_date, previous, recipe, cached_date_ok
    )
    if reused is not None:
        return reused, False
    profile, origin, membership_as_of = pending_inputs
    streamed = await stream_typed_source_hyperedges(
        runtime.source_export,
        source_profile=profile,
        reviewed_origin=origin,
        membership_as_of=membership_as_of,
    )
    identity = imported_source_capture_id(descriptor, membership_as_of)
    anchor = TypedGraphAnchor(str(identity), observed_at)
    async with capture_transaction() as connection:
        captured = await capture_typed_source_graph(
            runtime.source_export,
            connection,
            source_profile=profile,
            reviewed_origin=origin,
            membership_as_of=membership_as_of,
            capture_options=TypedGraphCaptureOptions(anchor, runtime.capture_owner_role, runtime.runtime_roles),
            catalog_descriptor=descriptor,
            streamed=streamed,
        )
        streamed = None
        pin = PinnedTypedFHIRMembershipSource(captured, anchor, descriptor)
        fresh_recipe = RegistrySourceMembershipRecipe(
            pin, RegistryNetworkSourceCoordinates(**descriptor["coordinates"])
        )
        if not is_compatible_typed_recipe(fresh_recipe, descriptor, effective_date):
            raise ValueError("registry_imported_preparation_graph_policy_changed")
        await _require_cumulative_delta_pairs(connection, fresh_recipe, previous)
    return fresh_recipe, True


_CAPTURE_MEMORY_BUDGET = 100
_ACA_BATCH_MEMORY_WEIGHT = 40
_GIANT_CAPTURE_ROWS = 5_000_000
_LARGE_CAPTURE_ROWS = 1_000_000
_MEDIUM_CAPTURE_ROWS = 200_000


def _capture_memory_weight(descriptor) -> int:
    """Estimate relative capture peak-memory units so giant graphs and ACA batches never stack."""
    size = _capture_size(descriptor)
    if size >= _GIANT_CAPTURE_ROWS:
        return 85
    if size >= _LARGE_CAPTURE_ROWS:
        return 45
    if size >= _MEDIUM_CAPTURE_ROWS:
        return 25
    return 15


class _BudgetAbortedError(Exception):
    """Internal sentinel raised when the shared memory budget aborts pending reservations."""


_CAPTURE_MEMORY_BUDGET_VAR: ContextVar[_WeightedMemoryBudget | None] = ContextVar(
    "_capture_memory_budget", default=None
)


class _WeightedMemoryBudget:
    """Atomic memory-weighted admission gate preventing multi-giant OOM without starving large jobs."""

    def __init__(self, limit: int = _CAPTURE_MEMORY_BUDGET):
        self.limit = max(1, int(limit))
        self._in_use = 0
        self._aborted = False
        self._external_waiters: deque[object] = deque()
        self._condition = asyncio.Condition()

    def _effective_weight(self, weight: int) -> int:
        return max(0, min(int(weight), self.limit))

    @asynccontextmanager
    async def reserve(self, weight: int):
        """Atomically reserve weight units in FIFO order (oversize jobs run solo when idle)."""
        effective = self._effective_weight(weight)
        token = object()
        is_acquired = False
        async with self._condition:
            self._external_waiters.append(token)
            try:
                while True:
                    if self._aborted:
                        raise _BudgetAbortedError()
                    is_head = bool(self._external_waiters) and self._external_waiters[0] is token
                    can_fit = (self._in_use + effective <= self.limit) or (self._in_use == 0)
                    if is_head and can_fit:
                        self._external_waiters.popleft()
                        self._in_use += effective
                        is_acquired = True
                        self._condition.notify_all()
                        break
                    await self._condition.wait()
            except BaseException:
                if token in self._external_waiters:
                    self._external_waiters.remove(token)
                    self._condition.notify_all()
                raise
        try:
            yield
        finally:
            if is_acquired:
                await self.release(effective)

    def _try_pop_admissible_locked(self, pending: deque, weight_fn):
        if self._external_waiters:
            return None, 0
        if self._in_use == 0:
            entry = pending.popleft()
            reserved = self._effective_weight(weight_fn(entry[1]))
            self._in_use += reserved
            return entry, reserved
        available = self.limit - self._in_use
        for pos, entry in enumerate(pending):
            reserved = self._effective_weight(weight_fn(entry[1]))
            if reserved <= available:
                del pending[pos]
                self._in_use += reserved
                return entry, reserved
        return None, 0

    async def pop_admissible(self, pending: deque, weight_fn):
        """Pop the largest eligible pending entry that fits the budget and atomically reserve its weight."""
        async with self._condition:
            while pending and not self._aborted:
                entry, reserved = self._try_pop_admissible_locked(pending, weight_fn)
                if entry is not None:
                    return entry, reserved
                await self._condition.wait()
            return None, 0

    async def release(self, reserved: int) -> None:
        """Return reserved memory units and wake any blocked FHIR or native capture waiters."""
        async with self._condition:
            self._in_use = max(0, self._in_use - reserved)
            self._condition.notify_all()

    async def abort(self, pending: deque | None = None) -> None:
        """Stop further admission and wake all waiters immediately on failure or cancellation."""
        async with self._condition:
            self._aborted = True
            if pending is not None:
                pending.clear()
            self._condition.notify_all()


async def _prepare_aca_groups(
    capture_transaction, aca_groups_by_edition, runtime, max_writers, memory_budget, prepared_by_index
):
    """Capture multi-descriptor ACA edition groups under the shared memory budget; return singleton leftovers."""
    from process.registry_native_provider_source import prepare_aca_native_provider_batch

    singleton_descriptors = []
    for group_descriptors in aca_groups_by_edition.values():
        if len(group_descriptors) == 1:
            singleton_descriptors.append(group_descriptors[0])
            continue
        batch_options_by_name = {
            "owner_role": runtime.capture_owner_role,
            "runtime_roles": runtime.runtime_roles,
            "max_writers": max_writers,
        }
        if memory_budget is not None:
            async with memory_budget.reserve(_ACA_BATCH_MEMORY_WEIGHT):
                batch_prepared = await prepare_aca_native_provider_batch(
                    capture_transaction, group_descriptors, **batch_options_by_name
                )
        else:
            batch_prepared = await prepare_aca_native_provider_batch(
                capture_transaction, group_descriptors, **batch_options_by_name
            )
        prepared_by_index.update(batch_prepared)
    return singleton_descriptors


_MAX_SERIAL_NATIVE_WORKERS = 4


async def _prepare_standalone_native_descriptors(
    capture_transaction, runtime, pending_descriptors, max_writers: int, prepared_by_index: dict
) -> None:
    """Prepare non-batched native descriptors concurrently when multiple writer slots are available."""
    if not pending_descriptors:
        return
    from process import registry_native_provider_source as providers

    worker_count = min(max_writers, _MAX_SERIAL_NATIVE_WORKERS, len(pending_descriptors))
    prepared = await providers.prepare_standalone_native_provider_batch(
        capture_transaction,
        pending_descriptors,
        owner_role=runtime.capture_owner_role,
        runtime_roles=runtime.runtime_roles,
        max_writers=worker_count,
    )
    prepared_by_index.update(prepared)


async def _prepare_native_recipes(capture_transaction, runtime, generation, previous, *, memory_budget=None):
    """Reuse unchanged native captures and checkpoint changed ACA/PTG provider-fact editions."""
    from process.network_fhir_source_witness_contract import digest
    from process.registry_imported_source_inventory import current_imported_source_inventory
    from process.registry_native_network_catalog import native_catalog_descriptor
    from process.registry_native_provider_source import PinnedNativeProviderMembershipSource

    if runtime.catalog_bindings.prepared_inventory_token is None:
        return ()
    inventory = await current_imported_source_inventory()
    if inventory.token != generation:
        raise ValueError("registry_imported_preparation_catalog_changed")
    native_by_generation = defaultdict(list)
    for recipe in previous:
        if type(recipe.source_pin) is PinnedNativeProviderMembershipSource:
            native_by_generation[recipe.source_pin.catalog_generation].append(recipe)
    prepared_by_index = {}
    aca_groups_by_edition = defaultdict(list)
    serial_descriptors = []
    for index, source_document in enumerate(inventory.native_sources):
        descriptor = native_catalog_descriptor(source_document)
        matching_recipes = native_by_generation.get(digest(descriptor), ())
        if len(matching_recipes) > 1:
            raise ValueError("registry_imported_preparation_predecessor_ambiguous")
        if matching_recipes:
            prepared_by_index[index] = (matching_recipes[0], False)
            continue
        source_input = descriptor["input"]
        if source_input["source_system"] == "aca":
            aca_groups_by_edition[(source_input["schema_name"], source_input["edition_id"])].append((index, descriptor))
        else:
            serial_descriptors.append((index, descriptor))
    exports = getattr(runtime, "capture_source_exports", ())
    max_writers = len(exports) if exports else 1
    budget = memory_budget or _CAPTURE_MEMORY_BUDGET_VAR.get()
    serial_descriptors.extend(
        await _prepare_aca_groups(
            capture_transaction, aca_groups_by_edition, runtime, max_writers, budget, prepared_by_index
        )
    )
    await _prepare_standalone_native_descriptors(
        capture_transaction, runtime, serial_descriptors, max_writers, prepared_by_index
    )
    return tuple(prepared_by_index[index] for index in range(len(inventory.native_sources)))


async def _require_cumulative_delta_pairs(connection, recipe, previous):
    """Reject dropped or reassigned positive offices on the verified graph replacement."""
    successor = recipe.source_pin
    descriptor = successor.catalog_descriptor
    if not is_delta_positive_catalog_descriptor(descriptor):
        return
    prior_pins = [
        old.source_pin
        for old in previous
        if type(old.source_pin) is PinnedTypedFHIRMembershipSource
        and is_delta_positive_catalog_descriptor(old.source_pin.catalog_descriptor)
    ]
    if not prior_pins:
        return
    if len(prior_pins) != 1:
        raise ValueError("registry_delta_predecessor_ambiguous")
    predecessor = prior_pins[0]
    if (
        predecessor.generation_id == successor.generation_id
        or predecessor.catalog_descriptor["coordinates"]["dataset_id"] == descriptor["previous_dataset_id"]
    ):
        return
    from process.network_fhir_typed_hyperedge import has_lost_cumulative_delta_positives

    old_stage = await require_typed_graph_capture(connection, predecessor.capture, expected_anchor=predecessor.anchor)
    new_stage = await require_typed_graph_capture(connection, successor.capture, expected_anchor=successor.anchor)
    lost = await has_lost_cumulative_delta_positives(connection, old_stage, new_stage)
    if lost:
        raise ValueError("registry_delta_predecessor_positives_lost")


_REUSE_CONTEXT_VAR: ContextVar[tuple | None] = ContextVar("fhir_reuse_context", default=None)


def _recipe_compat_key(descriptor, policy):
    from process.network_fhir_source_witness_contract import digest

    return digest(compatible_source_edition(descriptor)), digest(policy)


def _build_typed_recipe_index(previous):
    from process.registry_imported_source_reuse import graph_policy

    index_by_key = defaultdict(list)
    for recipe in previous:
        if type(recipe.source_pin) is not PinnedTypedFHIRMembershipSource:
            continue
        pin = recipe.source_pin
        key = _recipe_compat_key(pin.catalog_descriptor, _declared_graph_policy(pin.capture["graph"]))
        index_by_key[key].append(recipe)
    return index_by_key, graph_policy


def _matching_typed_recipes(previous, descriptor, recipe_index=None):
    if recipe_index is None:
        return [recipe for recipe in previous if is_compatible_typed_recipe(recipe, descriptor, None)]
    index_by_key, policy_fn = recipe_index
    if not index_by_key:
        return ()
    key = _recipe_compat_key(descriptor, policy_fn(descriptor["coordinates"]["source_id"]))
    return index_by_key.get(key, ())


async def _capture_or_reuse_fhir(capture_transaction, runtime, descriptor, observed_at, previous):
    """Reuse an unchanged edition or commit its validated replacement."""
    reuse_ctx = _REUSE_CONTEXT_VAR.get()
    recipe_index, date_reuse_cache = reuse_ctx if reuse_ctx is not None else (None, None)
    matching_recipes = _matching_typed_recipes(previous, descriptor, recipe_index)
    if len(matching_recipes) > 1:
        raise ValueError("registry_imported_preparation_predecessor_ambiguous")
    recipe = matching_recipes[0] if matching_recipes else None
    effective_date = current_imported_effective_date(observed_at[:10])
    if recipe is not None:
        graph = recipe.source_pin.capture["graph"]
        is_current_date = (
            graph["origin"]["semantic_projection_as_of"] is not None or graph["membership_as_of"] == effective_date
        )
        if is_current_date and not is_delta_positive_catalog_descriptor(descriptor):
            return recipe, False
    cache_key = id(recipe) if recipe is not None else None
    cached_date_ok = date_reuse_cache.get(cache_key) if date_reuse_cache is not None and cache_key is not None else None
    if cached_date_ok is True and not is_delta_positive_catalog_descriptor(descriptor):
        return recipe, False
    if _prepare_recipe is _DEFAULT_PREPARE_RECIPE and capture_typed_source_graph is _DEFAULT_CAPTURE_TYPED_SOURCE_GRAPH:
        return await _prepare_recipe_without_idle_transaction(
            capture_transaction, runtime, descriptor, observed_at, previous, recipe, cached_date_ok
        )
    async with capture_transaction() as connection:
        if (
            recipe is not None
            and cached_date_ok is not False
            and (
                cached_date_ok is True
                or await can_reuse_imported_capture_date(connection, recipe.source_pin.capture, effective_date)
            )
        ):
            is_new = False
        else:
            recipe, is_new = await _prepare_recipe(connection, runtime, descriptor, observed_at)
        await _require_cumulative_delta_pairs(connection, recipe, previous)
    return recipe, is_new


def _capture_size(descriptor):
    """Start larger published editions first to reduce the serial tail."""
    admission = descriptor["admission"]
    return admission.get("publication", {}).get("claimed_resource_count") or sum(
        family["rows"] for family in admission.get("families", {}).values()
    )


async def _cancel_capture_workers(workers):
    """Let active capture transactions and Source exports unwind before their pools close."""
    for capture_worker in workers:
        if not capture_worker.done() and not capture_worker.cancelling():
            capture_worker.cancel()
    await asyncio.gather(*workers, return_exceptions=True)


def _is_instant_reusable_fhir(descriptor, observed_at, previous, *, recipe_index=None, date_reuse_cache=None) -> bool:
    """Return True when a descriptor can be reused without opening a capture transaction or Rust buffer."""
    if is_delta_positive_catalog_descriptor(descriptor):
        return False
    matching_recipes = _matching_typed_recipes(previous, descriptor, recipe_index)
    if len(matching_recipes) != 1:
        return False
    recipe = matching_recipes[0]
    effective_date = current_imported_effective_date(observed_at[:10])
    graph = recipe.source_pin.capture["graph"]
    if graph["origin"]["semantic_projection_as_of"] is not None or graph["membership_as_of"] == effective_date:
        return True
    return date_reuse_cache is not None and date_reuse_cache.get(id(recipe)) is True


async def _precheck_undated_reuse(capture_transaction, eligible_descriptors, observed_at, previous, recipe_index):
    """Run lightweight date-boundary checks for undated predecessors before reserving heavy memory."""
    effective_date = current_imported_effective_date(observed_at[:10])
    pending_entries = []
    for index, descriptor in enumerate(eligible_descriptors):
        if is_delta_positive_catalog_descriptor(descriptor):
            continue
        matching_recipes = _matching_typed_recipes(previous, descriptor, recipe_index)
        if len(matching_recipes) != 1:
            continue
        recipe = matching_recipes[0]
        graph = recipe.source_pin.capture["graph"]
        if graph["origin"]["semantic_projection_as_of"] is not None or graph["membership_as_of"] == effective_date:
            continue
        pending_entries.append((index, descriptor, recipe))
    if not pending_entries:
        return {}
    progress = NETWORK_PROGRESS.get()
    date_reuse_by_recipe_id = {}
    async with capture_transaction() as connection:
        for index, descriptor, recipe in pending_entries:
            try:
                date_reuse_by_recipe_id[id(recipe)] = await can_reuse_imported_capture_date(
                    connection, recipe.source_pin.capture, effective_date
                )
            except Exception as error:
                if progress is not None:
                    progress.source_failed(index, descriptor, error)
                raise
    return date_reuse_by_recipe_id


async def _prepare_fhir_reuse_state(capture_transaction, eligible_descriptors, observed_at, previous):
    """Build predecessor lookup state and weight predicate for one FHIR capture pass."""
    recipe_index = _build_typed_recipe_index(previous)
    date_reuse_by_recipe_id = await _precheck_undated_reuse(
        capture_transaction, eligible_descriptors, observed_at, previous, recipe_index
    )

    def _descriptor_weight(desc):
        return (
            0
            if _is_instant_reusable_fhir(
                desc, observed_at, previous, recipe_index=recipe_index, date_reuse_cache=date_reuse_by_recipe_id
            )
            else _capture_memory_weight(desc)
        )

    return recipe_index, date_reuse_by_recipe_id, _descriptor_weight


async def _next_fhir_descriptor(pending_descriptors, budget, weight_fn):
    """Pop the next eligible FHIR descriptor and its reserved memory weight, or (None, 0)."""
    if budget is not None:
        return await budget.pop_admissible(pending_descriptors, weight_fn)
    if not pending_descriptors:
        return None, 0
    return pending_descriptors.popleft(), 0


async def _abort_fhir_queue(pending_descriptors, budget):
    if budget is not None:
        await budget.abort(pending_descriptors)
    else:
        pending_descriptors.clear()


async def _run_fhir_capture_workers(exports, descriptor_count, capture_worker, pending_descriptors, budget):
    """Run one or more FHIR capture workers and cancel/drain cleanly on failure."""
    if len(exports) == 1:
        await capture_worker(exports[0])
        return
    workers = [asyncio.create_task(capture_worker(source_export)) for source_export in exports[:descriptor_count]]
    try:
        await asyncio.gather(*(asyncio.shield(worker) for worker in workers))
    except BaseException:
        await _abort_fhir_queue(pending_descriptors, budget)
        await drain_operation(_cancel_capture_workers(workers), preserve_cancellation=True)
        raise


def _choose_family_error(error: BaseException, workers) -> BaseException:
    """Prefer the root worker exception over an internal memory-budget abort sentinel."""
    if not isinstance(error, _BudgetAbortedError):
        return error
    for worker in workers:
        if worker.cancelled():
            continue
        worker_error = worker.exception()
        if worker_error is not None and not isinstance(worker_error, _BudgetAbortedError):
            return worker_error
    return error


async def _prepare_fhir_recipes(
    capture_transaction, runtime, descriptors, observed_at, previous, *, memory_budget=None
):
    """Use one genuine export per worker and return recipes in the pinned inventory order."""
    eligible_descriptors = [descriptor for descriptor in descriptors if not is_practitioner_enrichment(descriptor)]
    progress = NETWORK_PROGRESS.get()
    if progress is not None:
        progress.total = len(eligible_descriptors)
        await network_import_stage("FHIR graph capture")
    indexed_descriptors = list(enumerate(eligible_descriptors))
    recipe_index, date_reuse_cache, weight_fn = await _prepare_fhir_reuse_state(
        capture_transaction, eligible_descriptors, observed_at, previous
    )
    exports = runtime.capture_source_exports or (runtime.source_export,)
    if len(exports) > 1:
        indexed_descriptors.sort(key=lambda entry: _capture_size(entry[1]), reverse=True)
    pending_descriptors = deque(indexed_descriptors)
    recipes_by_index = {}
    budget = (
        (memory_budget or _CAPTURE_MEMORY_BUDGET_VAR.get() or _WeightedMemoryBudget()) if len(exports) > 1 else None
    )

    async def capture_worker(source_export):
        """Take the next memory-admissible edition and release its reservation after capture completes."""
        capture_runtime = replace(runtime, source_export=source_export)
        while True:
            entry, reserved = await _next_fhir_descriptor(pending_descriptors, budget, weight_fn)
            if entry is None:
                return
            index, descriptor = entry
            try:
                ctx_token = _REUSE_CONTEXT_VAR.set((recipe_index, date_reuse_cache))
                try:
                    recipes_by_index[index] = await _capture_or_reuse_fhir(
                        capture_transaction, capture_runtime, descriptor, observed_at, previous
                    )
                finally:
                    _REUSE_CONTEXT_VAR.reset(ctx_token)
            except BaseException as error:
                await _abort_fhir_queue(pending_descriptors, budget)
                if progress is not None and isinstance(error, Exception):
                    progress.source_failed(index, descriptor, error)
                raise
            finally:
                if budget is not None and reserved:
                    await budget.release(reserved)
            if progress is not None:
                if recipes_by_index[index][1]:
                    progress.committed += 1
                else:
                    progress.reused += 1
                await progress.emit()

    await _run_fhir_capture_workers(exports, len(indexed_descriptors), capture_worker, pending_descriptors, budget)
    return tuple(recipes_by_index[index] for index in range(len(indexed_descriptors)))


async def _prepare_source_families(capture_transaction, runtime, generation, descriptors, observed_at, previous):
    memory_budget = _WeightedMemoryBudget()

    async def prepare_fhir(transaction):
        """Advance progress after every FHIR capture has finished."""
        result = await _prepare_fhir_recipes(transaction, runtime, descriptors, observed_at, previous)
        await network_import_stage("Native source preparation")
        return result

    if not runtime.capture_source_exports or runtime.catalog_bindings.prepared_inventory_token is None:
        return await prepare_fhir(capture_transaction), await _prepare_native_recipes(
            capture_transaction, runtime, generation, previous
        )

    # Native batch writers and FHIR captures share the configured pool. Queue here without a checkout timeout.
    slots = asyncio.Semaphore(len(runtime.capture_source_exports))

    @asynccontextmanager
    async def bounded_transaction():
        """Acquire a worker slot before opening its database transaction."""
        async with slots, capture_transaction() as connection:
            yield connection

    budget_token = _CAPTURE_MEMORY_BUDGET_VAR.set(memory_budget)
    try:
        workers = (
            asyncio.create_task(prepare_fhir(bounded_transaction)),
            asyncio.create_task(_prepare_native_recipes(bounded_transaction, runtime, generation, previous)),
        )
    finally:
        _CAPTURE_MEMORY_BUDGET_VAR.reset(budget_token)
    try:
        return await asyncio.gather(*(asyncio.shield(worker) for worker in workers))
    except BaseException as error:
        await memory_budget.abort()
        await drain_operation(_cancel_capture_workers(workers), preserve_cancellation=True)
        chosen = _choose_family_error(error, workers)
        if not workers[1].cancelled() and workers[1].exception() is chosen:
            await network_import_stage("Native source preparation")
        if chosen is error:
            raise
        raise chosen from chosen.__cause__


async def prepare_imported_source_recipes(capture_transaction, *, request_id, envelope, source_runtime, control_schema):
    """Checkpoint each changed source and retain compatible recipes for the selected inventory."""
    if (
        not isinstance(request_id, UUID)
        or not request_id.int
        or type(source_runtime) is not SourceWitnessRuntime
        or type(source_runtime.catalog_bindings) is not PublishedFHIRCatalogBindingScope
        or source_runtime.semantic_policy is not None
        or source_runtime.semantic_validation is not None
    ):
        raise ValueError("registry_imported_preparation_scope_invalid")
    source_runtime.__post_init__()
    async with capture_transaction() as connection:
        generation, descriptors = await require_imported_catalog_inputs(connection, envelope["command"], control_schema)
        expected_token = (
            source_runtime.catalog_bindings.prepared_inventory_token
            or source_runtime.catalog_bindings.metadata_generation
        )
        if generation != expected_token:
            raise ValueError("registry_imported_preparation_catalog_changed")
        previous = await predecessor_recipes(connection, envelope["command"], control_schema)
        observed_at = canonical_timestamp(await connection.fetchval("SELECT transaction_timestamp()"))

    fhir_recipes, native_recipes = await _prepare_source_families(
        capture_transaction, source_runtime, generation, descriptors, observed_at, previous
    )
    recipes, created, reused = [], [], []
    for recipe, is_new in (*fhir_recipes, *native_recipes):
        recipes.append(recipe)
        (created if is_new else reused).append(recipe.source_pin.capture["schema_name"])
    await network_import_stage("Membership publication")
    await network_publication_step("Mapping sources", unit="source", total=len(recipes))
    return ImportedSourcePreparation(tuple(recipes), tuple(created), tuple(reused))
