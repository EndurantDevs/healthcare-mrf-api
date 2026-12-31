# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared V3 reverse candidate selection and single-plan page projection."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sized,
)
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from api.ptg2_db_serving_v3_pages import (
    PTG2_SERVING_BINARY_V3_PAGE_ROWS,
    PTG2V3PageRecord,
    PTG2V3ProviderPage,
)
from api.ptg2_db_sidecars import (
    PTG2ServingBinaryRow,
    has_shared_provider_pages_in_db,
    lookup_binary_code_batch_from_db,
    lookup_price_ids_from_db,
    lookup_shared_provider_code_keys_from_db,
    lookup_shared_provider_pages_from_db,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.prices import (
    _prices_for_price_sets,
    _ptg2_manifest_filter_prices,
)
from api.ptg_serving.manifests.forward_pages import (
    _version_three_forward_lookup_hints,
    _version_three_page_price_lookup_hints,
    _version_three_provider_counts_for_keys,
    _VersionThreeReverseQuery,
)
from api.ptg_serving.manifests.forward_rows import _manifest_reverse_code_rows
from api.ptg_serving.manifests.scope import (
    _PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT,
    _deduplicate_ptg2_manifest_ids,
    _normalized_plan_market_type,
    _payload_schema,
    _provider_set_keys_for_ids,
    _ptg2_manifest_serving_content_hash,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
    _required_source_count,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _version_three_candidate_rows(
    code_metadata_rows: Iterable[Mapping[str, Any]],
    forward_entries_by_code: Mapping[int, Iterable[Any]],
    provider_set_id_by_key: Mapping[int, str],
    source_trace_set_hash: str | None,
    network_names: list[str],
) -> list[list[dict[str, Any]]]:
    """Build exactly ordered reverse candidates without collapsing duplicates."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    candidate_row_groups: list[list[dict[str, Any]]] = []
    for code_metadata in code_metadata_rows:
        if code_metadata.get("code_key") is None:
            continue
        code_key = int(code_metadata["code_key"])
        code_candidates: list[dict[str, Any]] = [
            {
                "serving_content_hash_128": _ptg2_manifest_serving_content_hash(
                    code_key,
                    forward_entry.provider_set_key,
                    forward_entry.price_set_global_id_128,
                ),
                "plan_id": code_metadata.get("plan_id"),
                "plan_market_type": code_metadata.get("plan_market_type"),
                "reported_code_system": code_metadata.get("reported_code_system"),
                "reported_code": code_metadata.get("reported_code"),
                "negotiation_arrangement": code_metadata.get("negotiation_arrangement"),
                "billing_code_type_version": code_metadata.get("billing_code_type_version"),
                "source_procedure_name": code_metadata.get("source_name"),
                "source_procedure_description": code_metadata.get("source_description"),
                "procedure_global_id_128": None,
                "provider_set_global_id_128": provider_set_id_by_key.get(forward_entry.provider_set_key),
                "provider_count": forward_entry.provider_count,
                "price_set_global_id_128": forward_entry.price_set_global_id_128,
                "price_key": forward_entry.price_key,
                "source_key": int(forward_entry.source_key),
                "network_names": network_names,
            }
            for forward_entry in forward_entries_by_code.get(code_key, ())
            if provider_set_id_by_key.get(forward_entry.provider_set_key)
        ]
        code_candidates.sort(
            key=lambda candidate: (
                -(int(candidate.get("provider_count") or 0)),
                manifest_id_fn(candidate.get("provider_set_global_id_128")),
                manifest_id_fn(candidate.get("price_set_global_id_128")),
                int(candidate.get("source_key") or 0),
            )
        )
        candidate_row_groups.append(code_candidates)
    return candidate_row_groups


_PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE = 128


_PTG2_VERSION_THREE_REVERSE_INITIAL_BATCH_SIZE = 1


@dataclass(frozen=True)
class _VersionThreeReverseScope:
    provider_set_id_by_key: Mapping[int, str]
    candidate_code_keys: tuple[int, ...]
    exact_code_metadata_rows: tuple[Mapping[str, Any], ...] | None = None


async def _version_three_exact_code_metadata(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> tuple[Mapping[str, Any], ...]:
    """Resolve exact code metadata without expanding provider reverse sets."""

    code_metadata_rows = await serving_override("_manifest_reverse_code_rows", _manifest_reverse_code_rows)(
        session,
        serving_tables,
        requested_plan=reverse_query.requested_plan,
        code_value=reverse_query.code_value,
        code_system=reverse_query.code_system,
        q_text=reverse_query.q_text,
        code_context=reverse_query.code_context,
        plan_market_type=reverse_query.plan_market_type,
    )
    if code_metadata_rows is None:
        raise PTG2ManifestArtifactError("PTG2 v3 code dictionary is unavailable")
    return tuple(code_metadata_rows)


@dataclass
class _VersionThreeRowWindow:
    limit: int | None
    remaining_offset: int
    candidates: list[dict[str, Any]] = field(default_factory=list)
    rows_seen: int = 0

    @property
    def is_full(self) -> bool:
        """Return whether the requested candidate count has been collected."""

        return self.limit is not None and len(self.candidates) >= self.limit

    def add_code_candidates(self, code_candidates: list[dict[str, Any]]) -> None:
        """Consume one ordered code group while preserving duplicate rows."""

        if self.is_full:
            return
        self.rows_seen += len(code_candidates)
        if self.remaining_offset >= len(code_candidates):
            self.remaining_offset -= len(code_candidates)
            return
        local_start = self.remaining_offset
        self.remaining_offset = 0
        if self.limit is None:
            self.candidates.extend(code_candidates[local_start:])
            return
        remaining_capacity = self.limit - len(self.candidates)
        self.candidates.extend(code_candidates[local_start : local_start + remaining_capacity])


def _version_three_row_window(reverse_query: _VersionThreeReverseQuery) -> _VersionThreeRowWindow:
    row_limit = None if reverse_query.limit is None else max(int(reverse_query.limit), 0)
    row_offset = max(int(reverse_query.offset or 0), 0) if reverse_query.apply_window else 0
    return _VersionThreeRowWindow(limit=row_limit, remaining_offset=row_offset)


@dataclass(frozen=True)
class _VersionThreeReverseSelection:
    """An exact ordered reverse prefix with honest cardinality metadata."""

    rows: tuple[dict[str, Any], ...]
    exhausted: bool
    total_row_count: int | None = None

    @property
    def is_total_exact(self) -> bool:
        """Return whether the reverse selection has an exact total row count."""
        return self.total_row_count is not None


async def _version_three_scope_code_keys(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
    provider_set_id_by_key: Mapping[int, str],
) -> tuple[tuple[int, ...], tuple[Mapping[str, Any], ...] | None]:
    """Resolve candidate codes through the cheapest correct direction."""

    if str(reverse_query.code_value or "").strip():
        exact_code_metadata_rows = await _version_three_exact_code_metadata(
            session,
            serving_tables,
            reverse_query,
        )
        return (
            tuple(
                dict.fromkeys(
                    int(code_metadata["code_key"])
                    for code_metadata in exact_code_metadata_rows
                    if code_metadata.get("code_key") is not None
                )
            ),
            exact_code_metadata_rows,
        )
    provider_set_code_keys = await serving_override(
        "lookup_shared_provider_code_keys_from_db",
        lookup_shared_provider_code_keys_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        provider_set_id_by_key,
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    missing_provider_code_keys = set(provider_set_id_by_key).difference(provider_set_code_keys)
    empty_provider_code_keys = {
        provider_set_key for provider_set_key, code_keys in provider_set_code_keys.items() if not code_keys
    }
    if missing_provider_code_keys or empty_provider_code_keys:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-code artifact is missing a referenced provider set")
    return (
        tuple(sorted({code_key for code_keys in provider_set_code_keys.values() for code_key in code_keys})),
        None,
    )


async def _version_three_reverse_scope(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> _VersionThreeReverseScope | None:
    """Resolve provider keys and their candidate codes without forward reads."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    provider_set_key_by_id = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
        session,
        serving_tables,
        reverse_query.provider_set_ids,
    )
    if not provider_set_key_by_id:
        return None
    missing_provider_set_ids = set(_deduplicate_ptg2_manifest_ids(tuple(reverse_query.provider_set_ids))).difference(
        provider_set_key_by_id
    )
    if missing_provider_set_ids:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-set dictionary is missing a referenced provider set")
    provider_set_id_by_key = {
        provider_set_key: provider_set_id for provider_set_id, provider_set_key in provider_set_key_by_id.items()
    }
    candidate_code_keys, exact_code_metadata_rows = await serving_override(
        "_version_three_scope_code_keys",
        _version_three_scope_code_keys,
    )(
        session,
        serving_tables,
        reverse_query,
        provider_set_id_by_key,
    )
    if not candidate_code_keys:
        return None
    return _VersionThreeReverseScope(
        provider_set_id_by_key=provider_set_id_by_key,
        candidate_code_keys=candidate_code_keys,
        exact_code_metadata_rows=exact_code_metadata_rows,
    )


def _version_three_code_batch_size(reverse_query: _VersionThreeReverseQuery) -> int | None:
    """Start broad scans narrowly while keeping exact-code queries unbounded."""

    if str(reverse_query.code_value or "").strip():
        return None
    return serving_override(
        "_PTG2_VERSION_THREE_REVERSE_INITIAL_BATCH_SIZE",
        _PTG2_VERSION_THREE_REVERSE_INITIAL_BATCH_SIZE,
    )


def _next_version_three_code_batch_size(metadata_batch_size: int | None) -> int | None:
    if metadata_batch_size is None:
        return None
    return min(
        metadata_batch_size * 2,
        serving_override(
            "_PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE",
            _PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE,
        ),
    )


async def _version_three_forward_entries_for_batch(
    session,
    serving_tables: PTG2ServingTables,
    code_metadata_by_key: Mapping[int, Mapping[str, Any]],
    provider_set_id_by_key: Mapping[int, str],
) -> dict[int, tuple[PTG2ServingBinaryRow, ...]]:
    """Read one sparse v3 forward batch using provider-page count projections."""

    provider_counts_by_key = await serving_override(
        "_version_three_provider_counts_for_keys",
        _version_three_provider_counts_for_keys,
    )(
        session,
        serving_tables,
        provider_set_id_by_key,
    )
    return await serving_override("lookup_binary_code_batch_from_db", lookup_binary_code_batch_from_db)(
        session,
        code_metadata_by_key,
        provider_set_keys=provider_set_id_by_key,
        provider_counts_by_key=provider_counts_by_key,
        **serving_override("_version_three_forward_lookup_hints", _version_three_forward_lookup_hints)(serving_tables),
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )


async def _version_three_candidate_batch(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
    reverse_scope: _VersionThreeReverseScope,
    metadata_offset: int,
    metadata_batch_size: int | None,
) -> tuple[list[list[dict[str, Any]]], int] | None:
    """Read and materialize one ordered metadata/forward block batch."""

    if reverse_scope.exact_code_metadata_rows is not None:
        code_metadata_rows = list(reverse_scope.exact_code_metadata_rows) if metadata_offset == 0 else []
    else:
        code_metadata_rows = await serving_override("_manifest_reverse_code_rows", _manifest_reverse_code_rows)(
            session,
            serving_tables,
            requested_plan=reverse_query.requested_plan,
            code_value=reverse_query.code_value,
            code_system=reverse_query.code_system,
            q_text=reverse_query.q_text,
            code_context=reverse_query.code_context,
            code_keys=reverse_scope.candidate_code_keys,
            limit_rows=metadata_batch_size,
            offset_rows=metadata_offset,
            plan_market_type=reverse_query.plan_market_type,
        )
    if code_metadata_rows is None:
        return None
    if not code_metadata_rows:
        return [], 0
    code_metadata_by_key: dict[int, Mapping[str, Any]] = {
        int(code_metadata["code_key"]): code_metadata
        for code_metadata in code_metadata_rows
        if code_metadata.get("code_key") is not None
    }
    forward_entries_by_code = await _version_three_forward_entries_for_batch(
        session,
        serving_tables,
        code_metadata_by_key,
        reverse_scope.provider_set_id_by_key,
    )
    candidate_row_groups = _version_three_candidate_rows(
        code_metadata_rows,
        forward_entries_by_code,
        reverse_scope.provider_set_id_by_key,
        reverse_query.source_trace_set_hash,
        reverse_query.network_names,
    )
    return candidate_row_groups, len(code_metadata_rows)


def _is_version_three_reverse_page_eligible(reverse_query: _VersionThreeReverseQuery) -> bool:
    requested_end = max(int(reverse_query.offset or 0), 0) + max(int(reverse_query.limit or 0), 0)
    return bool(
        reverse_query.apply_window
        and reverse_query.limit is not None
        and requested_end <= PTG2_SERVING_BINARY_V3_PAGE_ROWS
        and not str(reverse_query.code_value or "").strip()
        and not reverse_query.code_system
        and not reverse_query.q_text
        and not reverse_query.code_context
    )


async def _has_single_plan_page_order(
    session,
    serving_tables: PTG2ServingTables,
    requested_plan: str,
    plan_market_type: str = "",
) -> bool:
    """Allow projected pages only for one logical mapping and one physical scope."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    normalized_plan = str(requested_plan or "").strip()
    normalized_market_type = _normalized_plan_market_type(plan_market_type)
    if normalized_plan and normalized_plan != str(serving_tables.plan_id or "").strip():
        return False
    if normalized_market_type and normalized_market_type != _normalized_plan_market_type(
        serving_tables.plan_market_type or ""
    ):
        return False
    return bool(serving_tables.coverage_scope_id)


@dataclass(frozen=True)
class _VersionThreePageProjectionScope:
    provider_set_id_by_key: Mapping[int, str]
    provider_pages_by_key: Mapping[int, PTG2V3ProviderPage]
    page_entries: tuple[PTG2V3PageRecord, ...]


async def _load_version_three_page_projection(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> _VersionThreePageProjectionScope | None:
    """Load and validate provider-keyed page blocks for one reverse query."""

    provider_set_key_by_id = await serving_override("_provider_set_keys_for_ids", _provider_set_keys_for_ids)(
        session,
        serving_tables,
        reverse_query.provider_set_ids,
    )
    normalized_provider_ids = set(_deduplicate_ptg2_manifest_ids(tuple(reverse_query.provider_set_ids)))
    if set(provider_set_key_by_id) != normalized_provider_ids:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-set dictionary is missing a referenced provider set")
    provider_set_id_by_key = {
        provider_set_key: provider_set_id for provider_set_id, provider_set_key in provider_set_key_by_id.items()
    }
    provider_pages_by_key = await serving_override(
        "lookup_shared_provider_pages_from_db",
        lookup_shared_provider_pages_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        provider_set_id_by_key,
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if provider_pages_by_key is None:
        return None
    if set(provider_pages_by_key) != set(provider_set_id_by_key):
        raise PTG2ManifestArtifactError("PTG2 v3 reverse page is missing a referenced provider set")
    page_entries = tuple(
        page_entry
        for provider_set_key in provider_set_id_by_key
        for page_entry in provider_pages_by_key[provider_set_key].entries
    )
    return _VersionThreePageProjectionScope(
        provider_set_id_by_key=provider_set_id_by_key,
        provider_pages_by_key=provider_pages_by_key,
        page_entries=page_entries,
    )


async def _version_three_page_projection_scope(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> _VersionThreePageProjectionScope | None:
    """Validate page eligibility and load the requested provider projections."""

    if not _is_version_three_reverse_page_eligible(reverse_query):
        return None
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if not await serving_override("has_shared_provider_pages_in_db", has_shared_provider_pages_in_db)(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    ):
        return None
    if not isinstance(reverse_query.provider_set_ids, Sized):
        return None
    try:
        provider_set_count = len(reverse_query.provider_set_ids)
    except TypeError:
        return None
    page_set_limit = serving_override(
        "_PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT",
        _PTG2_VERSION_THREE_PAGE_PROVIDER_SET_LIMIT,
    )
    if provider_set_count > page_set_limit:
        return None
    if not await serving_override("_has_single_plan_page_order", _has_single_plan_page_order)(
        session,
        serving_tables,
        reverse_query.requested_plan,
        reverse_query.plan_market_type,
    ):
        return None
    return await _load_version_three_page_projection(
        session,
        serving_tables,
        reverse_query,
    )


def _version_three_ordered_page_entries(
    code_metadata_rows: Iterable[Mapping[str, Any]],
    page_entries: Iterable[PTG2V3PageRecord],
) -> tuple[PTG2V3PageRecord, ...]:
    """Order dense page entries exactly like the authoritative reverse path."""

    entries_by_code: dict[int, list[PTG2V3PageRecord]] = {}
    for page_entry in page_entries:
        entries_by_code.setdefault(page_entry.code_key, []).append(page_entry)
    ordered_entries = []
    for code_metadata in code_metadata_rows:
        code_key = int(code_metadata["code_key"])
        code_entries = entries_by_code.get(code_key, [])
        code_entries.sort(
            key=lambda page_entry: (
                -page_entry.provider_count,
                page_entry.provider_set_key,
                page_entry.price_key,
                page_entry.source_key,
            )
        )
        ordered_entries.extend(code_entries)
    return tuple(ordered_entries)


def _version_three_reverse_page_candidates(
    code_metadata_by_key: Mapping[int, Mapping[str, Any]],
    page_entries: Iterable[PTG2V3PageRecord],
    provider_set_id_by_key: Mapping[int, str],
    price_ids_by_key: Mapping[int, str],
    reverse_query: _VersionThreeReverseQuery,
) -> list[dict[str, Any]]:
    return [
        {
            "serving_content_hash_128": _ptg2_manifest_serving_content_hash(
                page_entry.code_key,
                page_entry.provider_set_key,
                price_ids_by_key[page_entry.price_key],
            ),
            "plan_id": code_metadata_by_key[page_entry.code_key].get("plan_id"),
            "plan_market_type": code_metadata_by_key[page_entry.code_key].get("plan_market_type"),
            "reported_code_system": code_metadata_by_key[page_entry.code_key].get("reported_code_system"),
            "reported_code": code_metadata_by_key[page_entry.code_key].get("reported_code"),
            "negotiation_arrangement": code_metadata_by_key[page_entry.code_key].get("negotiation_arrangement"),
            "billing_code_type_version": code_metadata_by_key[page_entry.code_key].get("billing_code_type_version"),
            "source_procedure_name": code_metadata_by_key[page_entry.code_key].get("source_name"),
            "source_procedure_description": code_metadata_by_key[page_entry.code_key].get("source_description"),
            "procedure_global_id_128": None,
            "provider_set_global_id_128": provider_set_id_by_key[page_entry.provider_set_key],
            "provider_count": page_entry.provider_count,
            "price_set_global_id_128": price_ids_by_key[page_entry.price_key],
            "price_key": page_entry.price_key,
            "source_key": page_entry.source_key,
            "network_names": reverse_query.network_names,
        }
        for page_entry in page_entries
    ]


async def _version_three_page_window(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
    page_scope: _VersionThreePageProjectionScope,
) -> tuple[dict[int, Mapping[str, Any]], tuple[PTG2V3PageRecord, ...]] | None:
    """Validate projected code metadata and select the requested dense window."""

    code_metadata_rows = await serving_override("_manifest_reverse_code_rows", _manifest_reverse_code_rows)(
        session,
        serving_tables,
        requested_plan=reverse_query.requested_plan,
        code_value="",
        code_system=None,
        q_text="",
        code_context=None,
        code_keys=(page_entry.code_key for page_entry in page_scope.page_entries),
        plan_market_type=reverse_query.plan_market_type,
    )
    if code_metadata_rows is None:
        return None
    code_metadata_by_key: dict[int, Mapping[str, Any]] = {
        int(code_metadata["code_key"]): code_metadata
        for code_metadata in code_metadata_rows
        if code_metadata.get("code_key") is not None
    }
    projected_code_keys = {page_entry.code_key for page_entry in page_scope.page_entries}
    if set(code_metadata_by_key) != projected_code_keys:
        raise PTG2ManifestArtifactError("PTG2 v3 reverse page references an unknown code")
    ordered_entries = _version_three_ordered_page_entries(
        code_metadata_rows,
        page_scope.page_entries,
    )
    requested_end = max(int(reverse_query.offset or 0), 0) + max(int(reverse_query.limit or 0), 0)
    has_truncated_page = any(
        provider_page.total_row_count > len(provider_page.entries)
        for provider_page in page_scope.provider_pages_by_key.values()
    )
    if len(ordered_entries) < requested_end and has_truncated_page:
        return None
    start = max(int(reverse_query.offset or 0), 0)
    return code_metadata_by_key, ordered_entries[start:requested_end]


async def _version_three_reverse_page_selection(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> _VersionThreeReverseSelection | None:
    """Serve a shallow provider page with an exact projected row count."""

    page_scope = await serving_override(
        "_version_three_page_projection_scope",
        _version_three_page_projection_scope,
    )(
        session,
        serving_tables,
        reverse_query,
    )
    if page_scope is None:
        return None
    page_window = await serving_override("_version_three_page_window", _version_three_page_window)(
        session,
        serving_tables,
        reverse_query,
        page_scope,
    )
    if page_window is None:
        return None
    code_metadata_by_key, selected_entries = page_window
    price_ids_by_key = await serving_override("lookup_price_ids_from_db", lookup_price_ids_from_db)(
        session,
        (page_entry.price_key for page_entry in selected_entries),
        **_version_three_page_price_lookup_hints(serving_tables),
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if set(price_ids_by_key) != {page_entry.price_key for page_entry in selected_entries}:
        raise PTG2ManifestArtifactError("PTG2 v3 reverse page references an unknown price set")
    candidate_rows = tuple(
        _version_three_reverse_page_candidates(
            code_metadata_by_key,
            selected_entries,
            page_scope.provider_set_id_by_key,
            price_ids_by_key,
            reverse_query,
        )
    )
    total_row_count = sum(provider_page.total_row_count for provider_page in page_scope.provider_pages_by_key.values())
    return _VersionThreeReverseSelection(
        rows=candidate_rows,
        exhausted=(max(int(reverse_query.offset or 0), 0) + len(candidate_rows) >= total_row_count),
        total_row_count=total_row_count,
    )


async def _version_three_reverse_page_rows(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> list[dict[str, Any]] | None:
    """Compatibility helper returning only projected reverse rows."""

    selection = await serving_override(
        "_version_three_reverse_page_selection",
        _version_three_reverse_page_selection,
    )(
        session,
        serving_tables,
        reverse_query,
    )
    return None if selection is None else list(selection.rows)


async def _required_reverse_candidate_batch(
    candidate_batch_fn: Any,
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
    reverse_scope: _VersionThreeReverseScope,
    metadata_offset: int,
    metadata_batch_size: int | None,
) -> tuple[list[list[dict[str, Any]]], int]:
    candidate_batch = await candidate_batch_fn(
        session,
        serving_tables,
        reverse_query,
        reverse_scope,
        metadata_offset,
        metadata_batch_size,
    )
    if candidate_batch is None:
        raise PTG2ManifestArtifactError("PTG2 v3 reverse metadata is unavailable")
    return candidate_batch


async def _version_three_reverse_selection(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> _VersionThreeReverseSelection:
    """Serve an ordered reverse window without overstating its total count."""

    row_window = _version_three_row_window(reverse_query)
    if row_window.is_full:
        return _VersionThreeReverseSelection(rows=(), exhausted=False)
    page_selection = await serving_override(
        "_version_three_reverse_page_selection", _version_three_reverse_page_selection
    )(session, serving_tables, reverse_query)
    if page_selection is not None:
        return page_selection
    reverse_scope = await serving_override("_version_three_reverse_scope", _version_three_reverse_scope)(
        session, serving_tables, reverse_query
    )
    if reverse_scope is None:
        return _VersionThreeReverseSelection(rows=(), exhausted=True, total_row_count=0)
    candidate_batch_fn = serving_override("_version_three_candidate_batch", _version_three_candidate_batch)
    metadata_batch_size = _version_three_code_batch_size(reverse_query)
    metadata_offset = 0
    while not row_window.is_full:
        candidate_row_groups, code_metadata_count = await _required_reverse_candidate_batch(
            candidate_batch_fn,
            session,
            serving_tables,
            reverse_query,
            reverse_scope,
            metadata_offset,
            metadata_batch_size,
        )
        if code_metadata_count == 0:
            return _VersionThreeReverseSelection(
                rows=tuple(row_window.candidates), exhausted=True, total_row_count=row_window.rows_seen
            )
        for code_candidates in candidate_row_groups:
            row_window.add_code_candidates(code_candidates)
            if row_window.is_full:
                return _VersionThreeReverseSelection(rows=tuple(row_window.candidates), exhausted=False)
        if metadata_batch_size is None or code_metadata_count < metadata_batch_size:
            return _VersionThreeReverseSelection(
                rows=tuple(row_window.candidates), exhausted=True, total_row_count=row_window.rows_seen
            )
        metadata_offset += code_metadata_count
        metadata_batch_size = _next_version_three_code_batch_size(metadata_batch_size)
    return _VersionThreeReverseSelection(rows=tuple(row_window.candidates), exhausted=False)


async def _version_three_reverse_rows(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
) -> list[dict[str, Any]]:
    """Compatibility helper returning only reverse rows."""

    selection = await _version_three_reverse_selection(
        session,
        serving_tables,
        reverse_query,
    )
    return list(selection.rows)


@dataclass(frozen=True)
class _VersionThreeFilteredReverseSelection:
    """A filtered reverse prefix with prices retained for response shaping."""

    rows: tuple[dict[str, Any], ...]
    prices_by_price_set: Mapping[str, list[dict[str, Any]]]
    exhausted: bool
    matched_rows_seen: int
    total_row_count: int | None = None


@dataclass
class _FilteredReversePageState:
    """Mutable page window for one sequential filtered reverse traversal."""

    requested_offset: int
    requested_limit: int
    selected_rows: list[dict[str, Any]] = field(default_factory=list)
    selected_prices_by_set: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    matched_rows_seen: int = 0

    def is_full_after_consuming(
        self,
        filtered_candidates: Iterable[tuple[dict[str, Any], str, list[dict[str, Any]]]],
    ) -> bool:
        """Consume filtered candidates and report when the sentinel is full."""

        for candidate_row, price_set_id, prices in filtered_candidates:
            self.matched_rows_seen += 1
            if self.matched_rows_seen <= self.requested_offset:
                continue
            if len(self.selected_rows) < self.requested_limit:
                self.selected_rows.append(candidate_row)
                self.selected_prices_by_set[price_set_id] = prices
            if len(self.selected_rows) >= self.requested_limit:
                return True
        return False

    def selection(
        self,
        *,
        exhausted: bool,
        has_exact_total: bool = False,
    ) -> _VersionThreeFilteredReverseSelection:
        """Freeze the current page with honest traversal cardinality."""

        return _VersionThreeFilteredReverseSelection(
            rows=tuple(self.selected_rows),
            prices_by_price_set=self.selected_prices_by_set,
            exhausted=exhausted,
            matched_rows_seen=self.matched_rows_seen,
            total_row_count=(self.matched_rows_seen if has_exact_total else None),
        )


async def _filtered_reverse_candidates(
    session,
    serving_tables: PTG2ServingTables,
    candidate_row_groups: Iterable[Iterable[dict[str, Any]]],
    filter_args_by_name: Mapping[str, Any],
) -> list[tuple[dict[str, Any], str, list[dict[str, Any]]]]:
    """Hydrate and retain price-matching candidates from one metadata batch."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    candidate_rows = [candidate_row for row_group in candidate_row_groups for candidate_row in row_group]
    price_key_by_set_id = {
        price_set_id: int(candidate_row["price_key"])
        for candidate_row in candidate_rows
        if candidate_row.get("price_key") is not None
        and (price_set_id := manifest_id_fn(candidate_row.get("price_set_global_id_128")))
    }
    prices_by_price_set = await serving_override("_prices_for_price_sets", _prices_for_price_sets)(
        session,
        serving_tables,
        tuple(price_key_by_set_id),
        price_key_by_set_id=price_key_by_set_id,
    )
    filter_prices_fn = serving_override("_ptg2_manifest_filter_prices", _ptg2_manifest_filter_prices)
    filtered_candidates = []
    for candidate_row in candidate_rows:
        price_set_id = manifest_id_fn(candidate_row.get("price_set_global_id_128"))
        prices = filter_prices_fn(
            prices_by_price_set.get(price_set_id, []),
            dict(filter_args_by_name),
        )
        if prices:
            filtered_candidates.append((candidate_row, price_set_id, prices))
    return filtered_candidates


async def _version_three_filtered_reverse_selection(
    session,
    serving_tables: PTG2ServingTables,
    reverse_query: _VersionThreeReverseQuery,
    args: Mapping[str, Any],
    *,
    offset: int,
    limit: int,
) -> _VersionThreeFilteredReverseSelection:
    """Read ordered batches until a filtered page sentinel or exhaustion."""
    reverse_scope = await serving_override("_version_three_reverse_scope", _version_three_reverse_scope)(
        session, serving_tables, reverse_query
    )
    if reverse_scope is None:
        return _VersionThreeFilteredReverseSelection(
            rows=(), prices_by_price_set={}, exhausted=True, matched_rows_seen=0, total_row_count=0
        )
    page_state = _FilteredReversePageState(
        requested_offset=max(int(offset), 0),
        requested_limit=max(int(limit), 0),
    )
    candidate_batch_fn = serving_override("_version_three_candidate_batch", _version_three_candidate_batch)
    metadata_offset = 0
    metadata_batch_size = (
        None
        if reverse_scope.exact_code_metadata_rows is not None
        else serving_override(
            "_PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE", _PTG2_VERSION_THREE_REVERSE_CODE_BATCH_SIZE
        )
    )
    while True:
        candidate_row_groups, code_metadata_count = await _required_reverse_candidate_batch(
            candidate_batch_fn,
            session,
            serving_tables,
            reverse_query,
            reverse_scope,
            metadata_offset,
            metadata_batch_size,
        )
        if code_metadata_count == 0:
            return page_state.selection(exhausted=True, has_exact_total=True)
        filtered_candidates = await _filtered_reverse_candidates(session, serving_tables, candidate_row_groups, args)
        if page_state.is_full_after_consuming(filtered_candidates):
            return page_state.selection(exhausted=False)
        if metadata_batch_size is None or code_metadata_count < metadata_batch_size:
            return page_state.selection(exhausted=True, has_exact_total=True)
        metadata_offset += code_metadata_count
