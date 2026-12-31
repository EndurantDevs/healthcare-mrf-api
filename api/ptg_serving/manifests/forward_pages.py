# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared V3 forward page lookup hints, capacity checks, and row ordering."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from api.ptg2_code_filters import _normalize_code_system
from api.ptg2_db_serving_v3_pages import (
    PTG2_SERVING_BINARY_V3_PAGE_ROWS,
    PTG2V3PageRecord,
    PTG2V3ProviderPage,
)
from api.ptg2_db_sidecars import (
    ForwardReadBudget,
    ForwardReadBudgetExceeded,
    lookup_price_ids_from_db,
    lookup_shared_provider_pages_from_db,
    serving_binary_code_block_exists,
)
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.contact import _coerce_str_list_payload
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import (
    _canonical_code_metadata_row,
    _payload_schema,
    _provider_set_ids_for_keys,
    _ptg2_manifest_serving_content_hash,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
    _required_source_count,
    _shared_v3_code_table,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _version_three_provider_counts_for_keys(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_keys: Iterable[int] | None,
) -> dict[int, int] | None:
    """Read sparse provider counts from existing v3 provider-page blocks."""

    provider_pages = await serving_override(
        "_version_three_provider_pages_for_keys",
        _version_three_provider_pages_for_keys,
    )(
        session,
        serving_tables,
        provider_set_keys,
    )
    if provider_pages is None:
        return None
    return {
        provider_set_key: provider_page.provider_count for provider_set_key, provider_page in provider_pages.items()
    }


async def _version_three_provider_pages_for_keys(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_keys: Iterable[int] | None,
) -> Mapping[int, PTG2V3ProviderPage] | None:
    """Read and validate requested provider-page projections once per query."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if provider_set_keys is None:
        return None
    normalized_keys = tuple(sorted({int(provider_set_key) for provider_set_key in provider_set_keys}))
    if not normalized_keys:
        return {}
    provider_pages = await serving_override(
        "lookup_shared_provider_pages_from_db",
        lookup_shared_provider_pages_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        normalized_keys,
        source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if provider_pages is None:
        return None
    if set(provider_pages) != set(normalized_keys):
        raise PTG2ManifestArtifactError("PTG2 v3 provider-page projection is missing a referenced provider set")
    return provider_pages


def _shared_forward_row_window(
    forward_rows: Iterable[Any],
    provider_set_ids_by_key: Mapping[int, str],
    *,
    limit: int | None,
    offset: int,
    descending: bool,
) -> list[Any]:
    """Return the requested ordered serving-row window before response materialization."""
    eligible_rows = [
        forward_row for forward_row in forward_rows if provider_set_ids_by_key.get(forward_row.provider_set_key)
    ]
    if any(forward_row.price_key is None for forward_row in eligible_rows):
        raise PTG2ManifestArtifactError("PTG2 strict V3 forward row is missing its dense price key")
    ordered_rows = sorted(
        eligible_rows,
        key=lambda forward_row: (
            -int(forward_row.price_key) if descending else int(forward_row.price_key),
            int(forward_row.provider_set_key),
            int(forward_row.source_key),
            int(forward_row.provider_count or 0),
        ),
    )
    if limit is None:
        return ordered_rows
    start = max(int(offset), 0)
    return ordered_rows[start : start + max(int(limit), 0)]


def _version_three_page_price_lookup_hints(
    serving_tables: PTG2ServingTables,
) -> dict[str, Any]:
    item_count = serving_tables.price_dictionary_item_count
    block_bytes = serving_tables.price_dictionary_block_bytes
    if item_count is None or block_bytes is None:
        raise PTG2ManifestArtifactError("PTG2 strict V3 price metadata is missing; reimport the snapshot")
    return {
        "price_dictionary_item_count": int(item_count),
        "price_dictionary_block_bytes": int(block_bytes),
    }


def _version_three_forward_lookup_hints(
    serving_tables: PTG2ServingTables,
) -> dict[str, Any]:
    lookup_hints_by_key = _version_three_page_price_lookup_hints(serving_tables)
    provider_shard_span = serving_tables.provider_shard_span
    if provider_shard_span is not None:
        lookup_hints_by_key["provider_shard_span"] = int(provider_shard_span)
    return lookup_hints_by_key


def _version_three_forward_page_payloads(
    page_entries: tuple[PTG2V3PageRecord, ...],
    code_metadata: Mapping[str, Any],
    provider_ids_by_key: Mapping[int, str],
    price_ids_by_key: Mapping[int, str],
    network_names: list[str],
    limit: int,
    offset: int,
) -> list[dict[str, Any]]:
    """Shape a validated forward projection window as serving rows."""

    start = max(int(offset), 0)
    return [
        {
            "serving_content_hash_128": _ptg2_manifest_serving_content_hash(
                page_entry.code_key,
                page_entry.provider_set_key,
                price_ids_by_key[page_entry.price_key],
            ),
            "code_key": page_entry.code_key,
            "plan_id": code_metadata.get("plan_id"),
            "plan_market_type": code_metadata.get("plan_market_type"),
            "reported_code_system": code_metadata.get("reported_code_system"),
            "reported_code": code_metadata.get("reported_code"),
            "negotiation_arrangement": code_metadata.get("negotiation_arrangement"),
            "billing_code_type_version": code_metadata.get("billing_code_type_version"),
            "source_procedure_name": code_metadata.get("source_name"),
            "source_procedure_description": code_metadata.get("source_description"),
            "procedure_global_id_128": None,
            "provider_set_global_id_128": provider_ids_by_key[page_entry.provider_set_key],
            "_ptg_provider_set_key": page_entry.provider_set_key,
            "provider_count": page_entry.provider_count,
            "price_set_global_id_128": price_ids_by_key[page_entry.price_key],
            "price_key": page_entry.price_key,
            "source_key": page_entry.source_key,
            "network_names": network_names,
        }
        for page_entry in page_entries[start : start + max(int(limit), 0)]
    ]


async def _version_three_forward_page_ids(
    session,
    serving_tables: PTG2ServingTables,
    selected_entries: Sequence[Any],
) -> tuple[dict[int, str], dict[int, str]]:
    provider_keys = {page_entry.provider_set_key for page_entry in selected_entries}
    provider_ids_by_key = await serving_override("_provider_set_ids_for_keys", _provider_set_ids_for_keys)(
        session,
        serving_tables,
        provider_keys,
    )
    if set(provider_ids_by_key) != provider_keys:
        raise PTG2ManifestArtifactError("PTG2 v3 forward page references an unknown provider set")
    price_keys = {page_entry.price_key for page_entry in selected_entries}
    price_ids_by_key = await serving_override("lookup_price_ids_from_db", lookup_price_ids_from_db)(
        session,
        price_keys,
        **_version_three_page_price_lookup_hints(serving_tables),
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    )
    if set(price_ids_by_key) != price_keys:
        raise PTG2ManifestArtifactError("PTG2 v3 forward page references an unknown price set")
    return provider_ids_by_key, price_ids_by_key


def _version_three_provider_code_entries(
    provider_pages_by_key: Mapping[int, PTG2V3ProviderPage],
    code_key: int,
) -> tuple[PTG2V3PageRecord, ...] | None:
    """Return complete projected rows for a code, or None at a truncated boundary."""

    selected_entries: list[PTG2V3PageRecord] = []
    for provider_set_key in sorted(provider_pages_by_key):
        provider_page = provider_pages_by_key[provider_set_key]
        page_entries = provider_page.entries
        if not page_entries:
            raise PTG2ManifestArtifactError("PTG2 v3 provider-page projection has no rows")
        selected_entries.extend(page_entry for page_entry in page_entries if page_entry.code_key == code_key)
        if provider_page.total_row_count > len(page_entries) and page_entries[-1].code_key <= code_key:
            return None
    selected_entries.sort(
        key=lambda page_entry: (
            page_entry.price_key,
            page_entry.provider_set_key,
            page_entry.source_key,
            page_entry.provider_count,
        )
    )
    return tuple(selected_entries)


@dataclass(frozen=True)
class _SharedCodeRowsRequest:
    """Immutable selectors for one shared forward-code read."""

    code_data: Mapping[str, Any]
    provider_set_keys: Iterable[int] | None
    source_trace_set_hash: str | None
    network_names: list[str]
    provider_pages_by_key: Mapping[int, PTG2V3ProviderPage] | None = None
    limit: int | None = None
    offset: int = 0
    descending: bool = False
    scan_budget: ForwardReadBudget | None = None


def _manifest_response_row_order(row: Mapping[str, Any]) -> tuple[Any, ...]:
    raw_price_key = row.get("price_key")
    raw_provider_set_key = row.get("_ptg_provider_set_key")
    return (
        int(raw_price_key) if raw_price_key is not None else 2**32,
        int(raw_provider_set_key) if raw_provider_set_key is not None else 2**31,
        int(row.get("source_key") or 0),
        int(row.get("provider_count") or 0),
        int(row.get("code_key") or 0),
        str(row.get("reported_code") or ""),
        str(row.get("serving_content_hash_128") or ""),
        str(row.get("plan_id") or ""),
        str(row.get("plan_market_type") or ""),
    )


def _manifest_response_row_order_for_direction(
    row: Mapping[str, Any],
    *,
    descending: bool,
) -> tuple[Any, ...]:
    order = _manifest_response_row_order(row)
    if not descending:
        return order
    return (-int(order[0]), *order[1:])


@dataclass(frozen=True)
class _ManifestCodeReadScope:
    provider_set_keys: tuple[int, ...] | None
    provider_pages_by_key: Mapping[int, PTG2V3ProviderPage] | None
    source_trace_set_hash: str | None
    network_names: list[str]
    descending: bool
    scan_budget: ForwardReadBudget | None


_PTG2_PAGE_SCAN_MAX_RAW_BYTES = PTG2_SERVING_BINARY_V3_PAGE_ROWS * 32


def _claim_forward_page_capacity(
    scan_budget: ForwardReadBudget | None,
    page_count: int,
) -> None:
    """Translate sealed page-probe admission into the public budget type."""

    if scan_budget is None or page_count <= 0:
        return
    try:
        scan_budget.claim_page_capacity(
            page_count=page_count,
            raw_payload_bytes=page_count * _PTG2_PAGE_SCAN_MAX_RAW_BYTES,
        )
    except ForwardReadBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc


def _manifest_code_rows_by_key(
    code_rows: Iterable[Mapping[str, Any]],
) -> dict[int, list[Mapping[str, Any]]]:
    """Group logical code identities by their one physical forward key."""

    logical_rows_by_code_key: dict[int, list[Mapping[str, Any]]] = {}
    for code_row in code_rows:
        if code_row.get("code_key") is not None:
            logical_rows_by_code_key.setdefault(
                int(code_row["code_key"]),
                [],
            ).append(code_row)
    return logical_rows_by_code_key


def _manifest_code_group_rate_count(
    logical_code_rows: Sequence[Mapping[str, Any]],
) -> int:
    """Require logical aliases of one physical code to agree on row count."""

    declared_counts: set[int] = set()
    for logical_code_row in logical_code_rows:
        raw_count = logical_code_row.get("rate_count")
        if isinstance(raw_count, bool) or raw_count is None:
            raise PTG2ManifestArtifactError("PTG2 code variant is missing its declared rate count")
        try:
            declared_count = int(raw_count)
        except (TypeError, ValueError, OverflowError) as exc:
            raise PTG2ManifestArtifactError("PTG2 code variant has an invalid declared rate count") from exc
        if declared_count < 0:
            raise PTG2ManifestArtifactError("PTG2 code variant has an invalid declared rate count")
        declared_counts.add(declared_count)
    if len(declared_counts) != 1:
        raise PTG2ManifestArtifactError("PTG2 logical code variants disagree on physical rate count")
    return declared_counts.pop()


def _reserve_manifest_code_merge_capacity(
    scan_budget: ForwardReadBudget | None,
    logical_rows_by_code_key: Mapping[int, Sequence[Mapping[str, Any]]],
    per_code_limit: int | None,
    retained_row_count: int,
) -> tuple[int, int] | None:
    """Admit physical and logical code multiplicity before any code read."""

    if scan_budget is not None and per_code_limit is None:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan")
    retained_rows = max(int(retained_row_count), 0)
    read_rows = retained_rows
    result_rows = retained_rows
    for logical_code_rows in logical_rows_by_code_key.values():
        declared_rate_count = _manifest_code_group_rate_count(logical_code_rows)
        physical_row_capacity = (
            min(per_code_limit, declared_rate_count) if per_code_limit is not None else declared_rate_count
        )
        read_rows += physical_row_capacity
        result_rows += physical_row_capacity * len(logical_code_rows)
    if scan_budget is None:
        return None
    try:
        scan_budget.reserve_row_capacity(
            read_rows=read_rows,
            result_rows=result_rows,
        )
    except ForwardReadBudgetExceeded as exc:
        raise PTG2OnlineWorkBudgetExceeded("forward_scan") from exc
    return read_rows, result_rows


@dataclass(frozen=True)
class _ManifestCodeMergeScope:
    """Pre-admitted inputs shared by every physical code in one merge."""

    logical_rows_by_code_key: Mapping[
        int,
        Sequence[Mapping[str, Any]],
    ]
    provider_set_keys: Iterable[int] | None
    source_trace_set_hash: str | None
    network_names: list[str]
    per_code_limit: int | None
    descending: bool
    scan_budget: ForwardReadBudget | None


@dataclass(frozen=True)
class _ManifestCodeVariantRequest:
    """Immutable selectors for one ordered multi-code merge."""

    code_rows: list[Mapping[str, Any]]
    provider_set_keys: Iterable[int] | None
    source_trace_set_hash: str | None
    network_names: list[str]
    limit: int | None
    offset: int
    descending: bool = False
    scan_budget: ForwardReadBudget | None = None
    retained_row_count: int = 0


@dataclass(frozen=True)
class _SharedForwardSelection:
    """One full or bounded forward read after page projection misses."""

    provider_set_keys: Iterable[int] | None
    provider_counts_by_key: Mapping[int, int] | None
    limit: int | None
    offset: int
    descending: bool
    scan_budget: ForwardReadBudget | None


def _materialize_full_shared_rows(
    forward_rows: Iterable[Any],
    provider_set_ids_by_key: Mapping[int, str],
    code_data: Mapping[str, Any],
    source_trace_set_hash: str | None,
    network_names: list[str],
    limit: int | None,
    offset: int,
    descending: bool,
) -> list[dict[str, Any]]:
    """Order complete forward rows and shape their response payloads."""

    ordered_rows = serving_override("_shared_forward_row_window", _shared_forward_row_window)(
        forward_rows,
        provider_set_ids_by_key,
        limit=limit,
        offset=offset,
        descending=descending,
    )
    response_row_fn = serving_override("_shared_forward_response_row", _shared_forward_response_row)
    response_rows: list[dict[str, Any]] = []
    for forward_row in ordered_rows:
        provider_set_id = provider_set_ids_by_key.get(forward_row.provider_set_key)
        if not provider_set_id:
            continue
        response_rows.append(
            response_row_fn(
                forward_row,
                provider_set_id,
                code_data,
                source_trace_set_hash,
                network_names,
            )
        )
    return response_rows


def _shared_forward_response_row(
    forward_row: Any,
    provider_set_id: str,
    code_data: Mapping[str, Any],
    source_trace_set_hash: str | None,
    network_names: list[str],
) -> dict[str, Any]:
    """Shape one decoded shared forward row for the serving response."""

    return {
        "serving_content_hash_128": _ptg2_manifest_serving_content_hash(
            forward_row.code_key,
            forward_row.provider_set_key,
            forward_row.price_set_global_id_128,
        ),
        "code_key": int(forward_row.code_key),
        "plan_id": code_data.get("plan_id"),
        "plan_market_type": code_data.get("plan_market_type"),
        "reported_code_system": code_data.get("reported_code_system"),
        "reported_code": code_data.get("reported_code"),
        "negotiation_arrangement": code_data.get("negotiation_arrangement"),
        "billing_code_type_version": code_data.get("billing_code_type_version"),
        "source_procedure_name": code_data.get("source_name"),
        "source_procedure_description": code_data.get("source_description"),
        "procedure_global_id_128": None,
        "provider_set_global_id_128": provider_set_id,
        "_ptg_provider_set_key": int(forward_row.provider_set_key),
        "provider_count": forward_row.provider_count,
        "price_set_global_id_128": forward_row.price_set_global_id_128,
        "price_key": getattr(forward_row, "price_key", None),
        "source_key": int(forward_row.source_key),
        "network_names": network_names,
    }


def _exact_source_rate_fields(
    *,
    reported_code_system: Any,
    reported_code: Any,
    negotiation_arrangement: Any,
    billing_code_type_version: Any,
    source_name: Any,
    source_description: Any,
    network_names: Any,
    price_response_fields: Mapping[str, Any],
) -> dict[str, Any]:
    """Project source-exact fields shared by public serving and audit."""

    projected_network_names = list(network_names) if isinstance(network_names, tuple) else network_names
    return {
        "reported_code_system": reported_code_system,
        "reported_code": reported_code,
        "negotiation_arrangement": negotiation_arrangement,
        "billing_code_type_version": billing_code_type_version,
        "procedure_name": source_name,
        "procedure_description": source_description,
        "source_procedure_name": source_name,
        "source_procedure_description": source_description,
        "network_names": _coerce_str_list_payload(projected_network_names),
        "prices": price_response_fields.get("prices", []),
        "tic_prices": price_response_fields.get("tic_prices", []),
        "price_summary": price_response_fields.get("price_summary", []),
    }


async def _raise_missing_v3_block(
    session: Any,
    serving_tables: PTG2ServingTables,
    code_key: int,
) -> None:
    """Raise when a v3 code reference has no persisted forward artifact block."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    if not await serving_override("serving_binary_code_block_exists", serving_binary_code_block_exists)(
        session,
        code_key,
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        schema_name=serving_override("_payload_schema", _payload_schema)(serving_tables),
    ):
        raise PTG2ManifestArtifactError("PTG2 v3 forward artifact is missing a referenced code block")


_PTG2_PROVIDER_REVERSE_TEXT_FILTER_SQL = """
            (
                LOWER(COALESCE(reported_code, '')) LIKE :q_like
             OR LOWER(COALESCE(reported_code_system, '')) LIKE :q_like
            )
            """


def _append_provider_reverse_text_filter(
    filters: list[str],
    params: dict[str, Any],
    q_text: str,
) -> None:
    if not q_text:
        return
    filters.append(_PTG2_PROVIDER_REVERSE_TEXT_FILTER_SQL)
    params["q_like"] = f"%{q_text}%"


@dataclass(frozen=True)
class _VersionThreeReverseQuery:
    provider_set_ids: Iterable[str]
    requested_plan: str
    code_value: str
    code_system: Any
    q_text: str
    code_context: dict[str, Any] | None
    source_trace_set_hash: str | None
    network_names: list[str]
    limit: int | None
    offset: int
    apply_window: bool
    plan_market_type: str = ""


@dataclass(frozen=True)
class _ManifestReverseCodeRequest:
    """Normalized metadata filters and window for one reverse-code read."""

    requested_plan: str
    code_value: str
    code_system: Any
    q_text: str
    code_context: dict[str, Any] | None
    code_keys: Iterable[int] | None = None
    limit_rows: int | None = None
    offset_rows: int = 0
    plan_market_type: str = ""

    @classmethod
    def from_options(cls, options: Mapping[str, Any]) -> _ManifestReverseCodeRequest:
        """Build one immutable request from the compatibility keyword API."""

        return cls(
            requested_plan=str(options["requested_plan"]),
            code_value=str(options["code_value"]),
            code_system=options.get("code_system"),
            q_text=str(options["q_text"]),
            code_context=options.get("code_context"),
            code_keys=options.get("code_keys"),
            limit_rows=options.get("limit_rows"),
            offset_rows=int(options.get("offset_rows", 0)),
            plan_market_type=str(options.get("plan_market_type", "")),
        )


async def _execute_manifest_reverse_code_rows(
    session,
    serving_tables: PTG2ServingTables,
    *,
    scope_join_sql: str,
    where_sql: str,
    window_sql: str,
    plan_order: str,
    params: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Execute the fixed reverse-code metadata projection."""

    code_row_result = await session.execute(
        text(
            f"""
            SELECT code_metadata.code_key,
                   logical_scope.plan_id,
                   logical_scope.plan_market_type,
                   code_metadata.reported_code_system,
                   code_metadata.reported_code,
                   code_metadata.negotiation_arrangement,
                   code_metadata.billing_code_type_version,
                   code_metadata.source_name,
                   code_metadata.source_description,
                   code_metadata.rate_count
            FROM {serving_override("_shared_v3_code_table", _shared_v3_code_table)(serving_tables)} code_metadata
            {scope_join_sql}
            {where_sql}
            ORDER BY {plan_order},
                     code_metadata.reported_code_system,
                     code_metadata.reported_code,
                     code_metadata.negotiation_arrangement,
                     code_metadata.code_key
            {window_sql}
            """
        ),
        params,
    )
    normalize_code_system_fn = serving_override("_normalize_code_system", _normalize_code_system)
    return [
        _canonical_code_metadata_row(code_row, normalize_code_system_fn=normalize_code_system_fn)
        for code_row in code_row_result
    ]
