# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct single-pass Rust streaming capture and replay verification for `descriptor_version = 7`."""

import asyncio
import contextlib
import inspect
import json
import re
from collections import OrderedDict

from process.network_fhir_plan_tier_graph import (
    _CONTRACT as _PLAN_TIER_CONTRACT_ID,
)
from process.network_fhir_plan_tier_graph import (
    _SELECTOR_FIELDS as _PLAN_TIER_SELECTOR_FIELDS,
)
from process.network_fhir_plan_tier_graph import (
    _native_selector_cache,
    _payload,
    _references,
)
from process.network_fhir_source_witness_contract import (
    COMPLETION_CONTRACT,
    CONTRACT,
    SourceWitnessCompletionOrigin,
    is_completion_v3_origin,
    is_profile_header_schema,
    source_origin,
)
from process.network_fhir_typed_contract import (
    AFFILIATION_SUBJECT_POLICY,
    HYPEREDGE_KINDS,
    ROLE_NPI_POLICY,
    V7_KINDS,
    capture_address_ruleset,
    graph_document,
    policy_date,
    require,
    uses_primary_organization_affiliation,
    uses_role_npi_policy,
)
from process.network_fhir_typed_hyperedge import (
    HYPEREDGE_COLUMNS,
    HYPEREDGE_KEYS,
    V7_EXTRA_COLUMNS,
    check_hyperedges_in_replay,
)
from process.network_fhir_typed_sql import PLAN_TIER_SET_PROVIDER_ONLY_SQL, SET_PROVIDER_ONLY_SQL
from process.registry_fhir_plan_tier import role_plan_tier, validate_plan_scope
from process.uhc_flex_practitioner_async_safety import drain_operation

_COPY_BATCH_ROWS = 250_000
_MAX_PAGE_BYTES = 8 * 1024**2
_V7_COLUMNS = {**HYPEREDGE_COLUMNS, **V7_EXTRA_COLUMNS}
_CONTRACT_ERROR_CODES = frozenset(
    {
        "page_bounds",
        "resource_shape",
        "resource_scope",
        "resource_identity",
        "resource_order",
        "resource_hash",
        "resource_counts",
        "source_counts",
        "raw_address_collision",
        "canonical_collision",
        "as_of",
    }
)


def _native_streaming_capture_cls():
    try:
        import ptg2_address_canon as native
    except ImportError:
        return None
    return getattr(native, "StreamingTypedHyperedgeCapture", None)


class _InMemoryPlanTierProjection:
    """In-memory `InsurancePlan` evidence and bounded selector cache for `v7` plan-tier captures."""

    def __init__(self):
        self.plans_by_id = {}
        self.cache_by_selector = OrderedDict()
        self.native_cache = _native_selector_cache()

    def record_plans(self, page):
        """Record `InsurancePlan` evidence from a validated witness page."""
        for resource_row in page:
            if resource_row["resource_type"] != "InsurancePlan":
                continue
            payload = _payload(resource_row["payload_json"])
            plan = payload.get("plan_json")
            plan = {} if plan is None else plan
            require(type(plan) is dict, "plan_tier_plan")
            self.plans_by_id[resource_row["resource_id"]] = (
                resource_row["payload_hash"],
                payload.get("resource_id"),
                plan.get("canonical_contract_id"),
                plan.get("plan_key"),
                _references(payload.get("network_refs")),
            )

    def _evict_overflow(self):
        while len(self.cache_by_selector) > 262_144:
            evicted_key, _ = self.cache_by_selector.popitem(last=False)
            if self.native_cache is not None:
                self.native_cache.remove(evicted_key)

    def resolve_missing_selectors(self, page):
        """Validate unseen role plan selectors against recorded `InsurancePlan` evidence."""
        for resource_row in page:
            if resource_row["resource_type"] not in {"PractitionerRole", "OrganizationAffiliation"}:
                continue
            role_payload = _payload(resource_row["payload_json"])
            _references(role_payload.get("network_refs"))
            selector_by_field = {field: role_payload.get(field) for field in _PLAN_TIER_SELECTOR_FIELDS}
            if not any(selector_value is not None for selector_value in selector_by_field.values()):
                continue
            encoded = json.dumps(selector_by_field, sort_keys=True, separators=(",", ":"))
            if encoded in self.cache_by_selector:
                self.cache_by_selector.move_to_end(encoded)
                continue
            plan_scope = validate_plan_scope(selector_by_field["plan_scope"])
            role_plan_tier(role_payload)
            expected_id = "uhcplan-" + plan_scope.plan_key_id[:48]
            require(
                selector_by_field["insurance_plan_refs"] == ["InsurancePlan/" + expected_id], "plan_tier_plan_reference"
            )
            canonical_plan = self.plans_by_id.get(expected_id)
            require(
                canonical_plan is not None
                and canonical_plan[1] == expected_id
                and canonical_plan[2] == _PLAN_TIER_CONTRACT_ID
                and re.fullmatch(r"[0-9a-f]{64}", canonical_plan[0])
                and canonical_plan[3] == selector_by_field["plan_scope"],
                "plan_tier_plan_changed",
            )
            plan_refs = canonical_plan[4]
            self.cache_by_selector[encoded] = plan_refs
            if self.native_cache is not None:
                self.native_cache.insert(encoded, list(plan_refs))
        self._evict_overflow()


def _translate_native_error(error):
    if isinstance(error, UnicodeError):
        require(False, "page_bounds")
    if isinstance(error, ValueError):
        code = str(error)
        if code in _CONTRACT_ERROR_CODES:
            require(False, code)
        if code == "invalid_site_id":
            from process.network_fhir_retained_capture_contract import RetainedFHIRCaptureError

            raise RetainedFHIRCaptureError("retained_fhir_capture_unavailable") from None
    raise error


async def _is_streaming_page_accepted(capture, page, plan_projection):
    require(type(page) is tuple and 0 < len(page) <= 1000, "page_bounds")
    plan_cache = plan_projection.native_cache if plan_projection is not None else None
    try:
        status, has_insurance_plan = await drain_operation(
            asyncio.to_thread(capture.feed_witness_page, page, plan_cache),
            preserve_cancellation=True,
        )
    except (UnicodeError, ValueError) as error:
        _translate_native_error(error)
    if status == "plan_cache_miss" and plan_projection is not None:
        plan_projection.record_plans(page)
        plan_projection.resolve_missing_selectors(page)
        try:
            status, has_insurance_plan = await drain_operation(
                asyncio.to_thread(capture.feed_witness_page, page, plan_projection.native_cache),
                preserve_cancellation=True,
            )
        except (UnicodeError, ValueError) as error:
            _translate_native_error(error)
        has_insurance_plan = False
    if status != "accepted":
        return False
    if has_insurance_plan and plan_projection is not None:
        plan_projection.record_plans(page)
    return True


class _StreamingCaptureFallback(Exception):
    """Unwind an active Source export cleanly before falling back to v6."""


class _CompactV2Fallback(Exception):
    """Unwind an active compact-v2 export cleanly before retrying standard witness pages."""


_COMPACT_V2_STREAM_KEYS = frozenset(
    {"network_sets", "network_tokens", "non_projected_counts", "entity_chunks", "role_chunks"}
)
_COMPACT_V2_COPY_DICT_STREAM_KEYS = frozenset(
    {"network_set_chunks", "network_token_chunks", "non_projected_counts", "entity_chunks", "role_chunks"}
)


def _supports_compact_v2_stream(source_export):
    try:
        param = inspect.signature(source_export).parameters.get("compact_v2_stream")
    except TypeError, ValueError:
        return False
    return param is not None and param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )


async def _next_compact_v2_chunk(iterator, sentinel_marker):
    """Fetch the next binary chunk from a compact_v2 stream iterator or return sentinel at EOF."""
    try:
        return await anext(iterator)
    except StopAsyncIteration:
        return sentinel_marker


async def _is_compact_v2_chunks_accepted(chunks_factory, feed_fn):
    """Overlap next compact_v2 chunk network read with native Rust ingestion."""
    from process.network_fhir_typed_source import _STREAM_END, _drain_prefetch_task

    iterator = chunks_factory()
    prefetch_task = None
    try:
        try:
            chunk = await _next_compact_v2_chunk(iterator, _STREAM_END)
            while chunk is not _STREAM_END:
                prefetch_task = asyncio.create_task(_next_compact_v2_chunk(iterator, _STREAM_END))
                try:
                    status = await drain_operation(
                        asyncio.to_thread(feed_fn, chunk),
                        preserve_cancellation=True,
                    )
                except (UnicodeError, ValueError) as error:
                    _translate_native_error(error)
                if status != "accepted":
                    return False
                chunk = await prefetch_task
                prefetch_task = None
            return True
        finally:
            await _drain_prefetch_task(prefetch_task)
    finally:
        await drain_operation(iterator.aclose(), preserve_cancellation=True)


async def _has_streamed_compact_v2(capture, compact_stream):
    require(
        type(compact_stream) is dict
        and set(compact_stream) in (_COMPACT_V2_STREAM_KEYS, _COMPACT_V2_COPY_DICT_STREAM_KEYS),
        "source_export",
    )
    require(
        callable(compact_stream["entity_chunks"]) and callable(compact_stream["role_chunks"]),
        "source_export",
    )
    if "network_set_chunks" in compact_stream:
        require(
            callable(compact_stream["network_set_chunks"]) and callable(compact_stream["network_token_chunks"]),
            "source_export",
        )
        if not hasattr(capture, "feed_compact_v2_network_tokens_copy_chunk"):
            return False
        if not await _is_compact_v2_chunks_accepted(
            compact_stream["network_token_chunks"], capture.feed_compact_v2_network_tokens_copy_chunk
        ):
            return False
        if not await _is_compact_v2_chunks_accepted(
            compact_stream["network_set_chunks"], capture.feed_compact_v2_network_sets_copy_chunk
        ):
            return False
        try:
            await drain_operation(asyncio.to_thread(capture.finish_compact_v2_network_refs), preserve_cancellation=True)
            capture.record_compact_v2_non_projected_counts(compact_stream["non_projected_counts"])
        except (UnicodeError, ValueError) as error:
            _translate_native_error(error)
    else:
        try:
            await drain_operation(
                asyncio.to_thread(
                    capture.load_compact_v2_network_refs,
                    compact_stream["network_sets"],
                    compact_stream["network_tokens"],
                ),
                preserve_cancellation=True,
            )
            capture.record_compact_v2_non_projected_counts(compact_stream["non_projected_counts"])
        except (UnicodeError, ValueError) as error:
            _translate_native_error(error)
    if not await _is_compact_v2_chunks_accepted(
        compact_stream["entity_chunks"], capture.feed_compact_v2_entity_copy_chunk
    ):
        return False
    try:
        await drain_operation(asyncio.to_thread(capture.finish_compact_v2_entities), preserve_cancellation=True)
    except (UnicodeError, ValueError) as error:
        _translate_native_error(error)
    if not await _is_compact_v2_chunks_accepted(compact_stream["role_chunks"], capture.feed_compact_v2_role_copy_chunk):
        return False
    try:
        await drain_operation(asyncio.to_thread(capture.finish_compact_v2_roles), preserve_cancellation=True)
    except (UnicodeError, ValueError) as error:
        _translate_native_error(error)
    return True


async def _run_export_session(
    source_export,
    *,
    source_profile,
    selection_by_field,
    origin,
    capture,
    plan_projection,
    allow_compact_v2,
):
    extra_kwargs = {"compact_v2_stream": True} if allow_compact_v2 else {}
    expected_contract = COMPLETION_CONTRACT if type(origin) is SourceWitnessCompletionOrigin else CONTRACT
    valid_key_sets = (
        ({"contract", "origin", "resources"}, {"contract", "origin", "resources", "compact_v2_stream"})
        if allow_compact_v2
        else ({"contract", "origin", "resources"},)
    )
    async with source_export(source_profile=source_profile, **selection_by_field, **extra_kwargs) as export:
        require(type(export) is dict and set(export) in valid_key_sets, "source_export")
        require(
            export["contract"] == expected_contract and source_origin(export["origin"]) == origin,
            "source_origin",
        )
        require(callable(export["resources"]), "source_export")
        compact_opener = export.get("compact_v2_stream") if allow_compact_v2 else None
        if compact_opener is not None:
            require(callable(compact_opener), "source_export")
            compact_stream = await drain_operation(compact_opener(), preserve_cancellation=True)
            if compact_stream is not None:
                if not await _has_streamed_compact_v2(capture, compact_stream):
                    raise _CompactV2Fallback()
                return
        iterator = export["resources"]()
        try:
            is_complete = await _has_streamed_witness_pages(iterator, capture, plan_projection)
        finally:
            await drain_operation(iterator.aclose(), preserve_cancellation=True)
        if not is_complete:
            raise _StreamingCaptureFallback()


async def _has_streamed_witness_pages(iterator, capture, plan_projection):
    from process.network_fhir_typed_source import _STREAM_END, _drain_prefetch_task, _next_witness_page

    prefetch_task = None
    try:
        page = await _next_witness_page(iterator)
        while page is not _STREAM_END:
            prefetch_task = asyncio.create_task(_next_witness_page(iterator))
            is_accepted = await _is_streaming_page_accepted(capture, page, plan_projection)
            if not is_accepted:
                return False
            page = await prefetch_task
            prefetch_task = None
        return True
    finally:
        await _drain_prefetch_task(prefetch_task)


async def _stream_with_compact_fallback(
    source_export,
    *,
    source_profile,
    selection_by_field,
    origin,
    new_capture,
    plan_projection,
    allow_compact_v2,
):
    capture = new_capture()
    should_fallback_non_compact = False
    try:
        try:
            await _run_export_session(
                source_export,
                source_profile=source_profile,
                selection_by_field=selection_by_field,
                origin=origin,
                capture=capture,
                plan_projection=plan_projection,
                allow_compact_v2=allow_compact_v2,
            )
        except _CompactV2Fallback:
            should_fallback_non_compact = True
        if should_fallback_non_compact:
            # Drop the failed capture outside the exception handler so tracebacks cannot pin its memory.
            capture = None
            capture = new_capture()
            await _run_export_session(
                source_export,
                source_profile=source_profile,
                selection_by_field=selection_by_field,
                origin=origin,
                capture=capture,
                plan_projection=plan_projection,
                allow_compact_v2=False,
            )
    except _StreamingCaptureFallback:
        return None
    return capture


def _create_streaming_capture(capture_cls, origin, membership_as_of, flags):
    return capture_cls(
        origin.dataset_id,
        origin.source_id,
        origin.source_uri.rstrip("/"),
        membership_as_of,
        dict(origin.resource_counts),
        flags,
        _MAX_PAGE_BYTES,
    )


async def stream_typed_source_hyperedges(source_export, *, source_profile, reviewed_origin, membership_as_of):
    """Stream witness pages directly into Rust factored hyperedges without an open database transaction."""
    from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

    capture_cls = _native_streaming_capture_cls()
    if capture_cls is None:
        return None
    origin = source_origin(reviewed_origin)
    policy_date(membership_as_of)
    require(is_profile_header_schema(source_profile, origin), "source_profile")
    has_plan_tiers = origin.source_id == UHC_PROVIDER_FILE_SOURCE_ID
    plan_projection = _InMemoryPlanTierProjection() if has_plan_tiers else None
    if has_plan_tiers and plan_projection.native_cache is None:
        return None
    has_primary_org_fallback = uses_primary_organization_affiliation(origin.source_id)
    has_role_npi_policy = uses_role_npi_policy(origin.source_id)
    flags = (is_completion_v3_origin(origin), has_plan_tiers, has_primary_org_fallback, has_role_npi_policy)
    selection_by_field = {key: getattr(reviewed_origin, key) for key in ("source_id", "endpoint_id", "dataset_id")}
    allow_compact_v2 = (
        (not has_plan_tiers)
        and hasattr(capture_cls, "feed_compact_v2_role_copy_chunk")
        and _supports_compact_v2_stream(source_export)
    )
    capture = await _stream_with_compact_fallback(
        source_export,
        source_profile=source_profile,
        selection_by_field=selection_by_field,
        origin=origin,
        new_capture=lambda: _create_streaming_capture(capture_cls, origin, membership_as_of, flags),
        plan_projection=plan_projection,
        allow_compact_v2=allow_compact_v2,
    )
    if capture is None:
        return None
    try:
        counts = await drain_operation(asyncio.to_thread(capture.finalize), preserve_cancellation=True)
    except (UnicodeError, ValueError) as error:
        _translate_native_error(error)
    document = graph_document(
        reviewed_origin,
        membership_as_of,
        counts,
        plan_tiers=has_plan_tiers,
        role_npi_policy=ROLE_NPI_POLICY if has_role_npi_policy else None,
        affiliation_subject_policy=AFFILIATION_SUBJECT_POLICY if has_primary_org_fallback else None,
        address_ruleset=capture_address_ruleset(origin.source_id),
    )
    return capture, document


_COPY_CHUNK_BYTES = 4 * 1024 * 1024


async def _copy_bytes_chunks(copy_bytes):
    """Stream an in-memory binary COPY payload in bounded 4 MiB memoryview slices."""
    view = memoryview(copy_bytes)
    for offset in range(0, len(view), _COPY_CHUNK_BYTES):
        yield view[offset : offset + _COPY_CHUNK_BYTES]


async def _await_prefetch_task(task: asyncio.Task):
    """Await a background thread-pool prefetch task inside drain_operation."""
    return await task


async def _copy_streaming_table(connection, stage, capture, kind, *, should_freeze: bool = False):
    """Overlap next native binary-COPY batch encoding with PostgreSQL copy_to_table writes."""
    import asyncpg

    columns = _V7_COLUMNS[kind]
    copy_kwargs = (
        {"freeze": True}
        if should_freeze and isinstance(connection, asyncpg.Connection) and connection.is_in_transaction()
        else {}
    )
    prefetch_task = None
    try:
        copy_bytes, row_count = await drain_operation(
            asyncio.to_thread(capture.next_table_batch_copy_bytes, kind, _COPY_BATCH_ROWS),
            preserve_cancellation=True,
        )
        while row_count:
            prefetch_task = asyncio.create_task(
                asyncio.to_thread(capture.next_table_batch_copy_bytes, kind, _COPY_BATCH_ROWS)
            )
            copied = await drain_operation(
                connection.copy_to_table(
                    stage.names[kind],
                    schema_name=stage.schema_name,
                    columns=columns,
                    source=_copy_bytes_chunks(copy_bytes),
                    format="binary",
                    **copy_kwargs,
                ),
                preserve_cancellation=True,
            )
            copy_bytes = None
            require(copied == "COPY " + str(row_count), "hyperedge_copy_count")
            copy_bytes, row_count = await drain_operation(
                _await_prefetch_task(prefetch_task), preserve_cancellation=True
            )
            prefetch_task = None
    finally:
        if prefetch_task is not None:
            if not prefetch_task.done():
                with contextlib.suppress(Exception):
                    await drain_operation(_await_prefetch_task(prefetch_task), preserve_cancellation=True)
            elif not prefetch_task.cancelled():
                prefetch_task.exception()


async def materialize_streaming_typed_source_graph(
    connection, stage, capture, document, *, should_freeze: bool = False
):
    """Copy finalized `v7` factored hyperedge and summary tables into an empty stage and index them."""
    from process.network_fhir_typed_source import _empty_tables, _finalize_stage_table

    stage.require_ready(complete=False)
    await _empty_tables(connection, stage)
    can_freeze = should_freeze and stage.schema_name != "pg_temp"
    for kind in V7_KINDS:
        await _copy_streaming_table(connection, stage, capture, kind, should_freeze=can_freeze)
        await _finalize_stage_table(connection, stage, kind)
    stage.document = document
    return document


async def _verify_v7_summary_tables(connection, stage, replay, *, origin, as_of, has_plan_tiers):
    provider_sql = (PLAN_TIER_SET_PROVIDER_ONLY_SQL if has_plan_tiers else SET_PROVIDER_ONLY_SQL).replace(
        "{cells}", replay.relation("cells")
    )
    is_provider_only_equal = await connection.fetchval(
        f"""WITH expected AS (
          SELECT network_source_key,provider_id,(resource_type='OrganizationAffiliation') AS is_affiliation,resource_id
          FROM ({provider_sql}) src
        )
        SELECT NOT EXISTS (
          SELECT network_source_key,provider_id,is_affiliation,resource_id FROM {stage.relation("provider_only_roles")}
          EXCEPT SELECT network_source_key,provider_id,is_affiliation,resource_id FROM expected
        ) AND NOT EXISTS (
          SELECT network_source_key,provider_id,is_affiliation,resource_id FROM expected
          EXCEPT SELECT network_source_key,provider_id,is_affiliation,resource_id
            FROM {stage.relation("provider_only_roles")}
        )""",
        origin.source_uri.rstrip("/"),
        as_of,
    )
    require(is_provider_only_equal, "raw_graph_differs")

    is_bounds_equal = await connection.fetchval(
        f"""WITH expected AS (
          SELECT (row_number() OVER (ORDER BY period_start_date COLLATE "C" NULLS FIRST,
                                              period_end_date COLLATE "C" NULLS FIRST) - 1)::integer AS bound_seq,
                 period_start_date,period_end_date
          FROM (
            SELECT DISTINCT left(period_start,10) AS period_start_date,left(period_end,10) AS period_end_date
            FROM {replay.relation("cells")}
            WHERE resource_type IN ('PractitionerRole','OrganizationAffiliation')
              AND (period_start IS NOT NULL OR period_end IS NOT NULL)
          ) distinct_bounds
        )
        SELECT NOT EXISTS (
          SELECT bound_seq,period_start_date,period_end_date FROM {stage.relation("period_bounds")}
          EXCEPT SELECT bound_seq,period_start_date,period_end_date FROM expected
        ) AND NOT EXISTS (
          SELECT bound_seq,period_start_date,period_end_date FROM expected
          EXCEPT SELECT bound_seq,period_start_date,period_end_date FROM {stage.relation("period_bounds")}
        )"""
    )
    require(is_bounds_equal, "raw_graph_differs")

    is_orgs_equal = await connection.fetchval(
        f"""WITH expected AS (
          SELECT resource_id,payload_sha256 FROM {replay.relation("cells")} WHERE resource_type='Organization'
        )
        SELECT NOT EXISTS (
          SELECT resource_id,payload_sha256 FROM {stage.relation("organizations")}
          EXCEPT SELECT resource_id,payload_sha256 FROM expected
        ) AND NOT EXISTS (
          SELECT resource_id,payload_sha256 FROM expected
          EXCEPT SELECT resource_id,payload_sha256 FROM {stage.relation("organizations")}
        )"""
    )
    require(is_orgs_equal, "raw_graph_differs")


async def verify_v7_in_replay(connection, stage, replay, *, origin, as_of, has_plan_tiers):
    """Compare all eight `v7` tables against an independently re-derived replay workspace."""
    from process.network_fhir_typed_source import _pairs, _same_rows

    if "roles" not in replay.names:
        await check_hyperedges_in_replay(connection, replay, plan_tiers=has_plan_tiers, compare_to=stage)
    else:
        await _pairs(
            connection,
            replay,
            origin,
            as_of,
            checker=True,
            **({"plan_tiers": True} if has_plan_tiers else {}),
        )
        for kind in HYPEREDGE_KINDS:
            await _same_rows(
                connection, stage.relation(kind), replay.relation(kind), HYPEREDGE_COLUMNS[kind], HYPEREDGE_KEYS[kind]
            )
    await _verify_v7_summary_tables(
        connection, stage, replay, origin=origin, as_of=as_of, has_plan_tiers=has_plan_tiers
    )
