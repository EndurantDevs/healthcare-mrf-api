# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider expansion selection cache, ranking prefixes, and materialization."""

from __future__ import annotations

import json
from collections import OrderedDict
from collections.abc import (
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType
from typing import Any

from api.ptg2_response import _coerce_json_payload
from api.ptg2_serving_utils import request_local_provider_payload as _request_local_provider_payload
from api.ptg2_serving_utils import sanitize_address_contact_payload as _sanitize_address_contact_payload
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.address.models import (
    _PTG2_FILTERED_PROVIDER_PREFIX_CACHE,
    _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.enrichment import _filter_npis_by_taxonomy
from api.ptg_serving.v4_graph.lookups import _provider_npis_for_sets
from api.ptg_serving.v4_graph.primitives import _provider_cache_snapshot_key
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_ProviderExpansionKey = tuple[str, str, str, str, str, str]


@dataclass(frozen=True)
class _ProviderExpansionSelection:
    row_data: Sequence[Mapping[str, Any]]
    providers_by_set: Mapping[str, Sequence[Mapping[str, Any]]]
    rank_by_key: Mapping[_ProviderExpansionKey, int]
    exhausted: bool

    @property
    def total_lower_bound(self) -> int:
        """Return the number of distinct ranked provider expansion keys."""
        return len(self.rank_by_key)


_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_ENTRIES = 1024


_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES = 32 * 1024 * 1024


@dataclass(frozen=True)
class _CachedProviderExpansionSelection:
    selection: _ProviderExpansionSelection
    retained_weight: int


_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE: OrderedDict[
    tuple[int, str, int, bool, str],
    _CachedProviderExpansionSelection,
] = OrderedDict()


def _provider_expansion_cache_value_weight(
    cache_payload: Any,
    seen_value_ids: set[int],
) -> int:
    """Conservatively estimate retained cache bytes with stable coefficients."""

    value_id = id(cache_payload)
    if value_id in seen_value_ids:
        return 0
    seen_value_ids.add(value_id)
    if isinstance(cache_payload, Mapping):
        return (
            64
            + 32 * len(cache_payload)
            + sum(
                _provider_expansion_cache_value_weight(key, seen_value_ids)
                + _provider_expansion_cache_value_weight(
                    nested_payload,
                    seen_value_ids,
                )
                for key, nested_payload in cache_payload.items()
            )
        )
    if isinstance(cache_payload, (list, tuple)):
        return (
            56
            + 8 * len(cache_payload)
            + sum(
                _provider_expansion_cache_value_weight(
                    nested_payload,
                    seen_value_ids,
                )
                for nested_payload in cache_payload
            )
        )
    if isinstance(cache_payload, (set, frozenset)):
        return (
            216
            + 32 * len(cache_payload)
            + sum(
                _provider_expansion_cache_value_weight(
                    nested_payload,
                    seen_value_ids,
                )
                for nested_payload in cache_payload
            )
        )
    if isinstance(cache_payload, str):
        return 49 + len(cache_payload.encode("utf-8"))
    if isinstance(cache_payload, bytes):
        return 33 + len(cache_payload)
    if cache_payload is None or isinstance(
        cache_payload,
        (bool, int, float, Decimal),
    ):
        return 32
    return 64 + len(str(cache_payload).encode("utf-8"))


def _provider_expansion_selection_retained_weight(
    selection: _ProviderExpansionSelection,
) -> int:
    """Measure one selection only while admitting it to the cache."""

    return _provider_expansion_cache_value_weight(
        (
            selection.row_data,
            selection.providers_by_set,
            selection.rank_by_key,
            selection.exhausted,
        ),
        set(),
    )


def _freeze_provider_expansion_cache_value(
    cache_payload: Any,
    frozen_value_by_identity: dict[int, Any],
) -> Any:
    """Recursively freeze one JSON-like expansion proof for shared reuse."""

    cached_value = frozen_value_by_identity.get(id(cache_payload))
    if cached_value is not None:
        return cached_value
    freeze_fn = serving_override("_freeze_provider_expansion_cache_value", _freeze_provider_expansion_cache_value)
    if freeze_fn is _freeze_provider_expansion_cache_value:
        return _freeze_cache_value_direct(cache_payload, frozen_value_by_identity)
    if isinstance(cache_payload, Mapping):
        frozen_mapping: dict[Any, Any] = {}
        frozen_proxy = MappingProxyType(frozen_mapping)
        frozen_value_by_identity[id(cache_payload)] = frozen_proxy
        frozen_mapping.update(
            {key: freeze_fn(nested_payload, frozen_value_by_identity) for key, nested_payload in cache_payload.items()}
        )
        return frozen_proxy
    if isinstance(cache_payload, (list, tuple)):
        frozen_values = tuple(freeze_fn(nested_payload, frozen_value_by_identity) for nested_payload in cache_payload)
        frozen_value_by_identity[id(cache_payload)] = frozen_values
        return frozen_values
    if isinstance(cache_payload, (set, frozenset)):
        frozen_set = frozenset(freeze_fn(nested_payload, frozen_value_by_identity) for nested_payload in cache_payload)
        frozen_value_by_identity[id(cache_payload)] = frozen_set
        return frozen_set
    return cache_payload


def _freeze_cache_value_direct(
    cache_payload: Any,
    frozen_value_by_identity: dict[int, Any],
) -> Any:
    cached_value = frozen_value_by_identity.get(id(cache_payload))
    if cached_value is not None:
        return cached_value
    if isinstance(cache_payload, Mapping):
        frozen_mapping: dict[Any, Any] = {}
        frozen_proxy = MappingProxyType(frozen_mapping)
        frozen_value_by_identity[id(cache_payload)] = frozen_proxy
        frozen_mapping.update(
            {
                key: _freeze_cache_value_direct(nested_payload, frozen_value_by_identity)
                for key, nested_payload in cache_payload.items()
            }
        )
        return frozen_proxy
    if isinstance(cache_payload, (list, tuple)):
        frozen_values = tuple(
            _freeze_cache_value_direct(nested_payload, frozen_value_by_identity) for nested_payload in cache_payload
        )
        frozen_value_by_identity[id(cache_payload)] = frozen_values
        return frozen_values
    if isinstance(cache_payload, (set, frozenset)):
        frozen_set = frozenset(
            _freeze_cache_value_direct(nested_payload, frozen_value_by_identity) for nested_payload in cache_payload
        )
        frozen_value_by_identity[id(cache_payload)] = frozen_set
        return frozen_set
    return cache_payload


def _request_local_provider_expansion_selection(
    selection: _ProviderExpansionSelection,
) -> _ProviderExpansionSelection:
    """Copy only rate rows that receive request-local network hydration."""

    return _ProviderExpansionSelection(
        row_data=[dict(serving_row) for serving_row in selection.row_data],
        providers_by_set=selection.providers_by_set,
        rank_by_key=selection.rank_by_key,
        exhausted=selection.exhausted,
    )


def _provider_expansion_selection_from_cache(
    cache_key: tuple[int, str, int, bool, str],
) -> _ProviderExpansionSelection | None:
    """Return request-local mutable rate rows over shared read-only proofs."""

    cached_entry = serving_override(
        "_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE", _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE
    ).get(cache_key)
    if cached_entry is None:
        return None
    serving_override("_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE", _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE).move_to_end(
        cache_key
    )
    return _request_local_provider_expansion_selection(cached_entry.selection)


def _provider_expansion_selection_cache_key(
    serving_tables: PTG2ServingTables,
    *,
    code_rows: list[Mapping[str, Any]],
    args: Mapping[str, Any],
    snapshot_id: str,
    source_trace_set_hash: str | None,
    network_names: list[str],
    target_count: int,
    descending: bool,
) -> tuple[int, str, int, bool, str] | None:
    """Build an immutable sealed-snapshot key for exact provider expansion."""

    shared_snapshot_key = getattr(serving_tables, "shared_snapshot_key", None)
    if shared_snapshot_key is None:
        return None
    selection_signature = json.dumps(
        {
            "args": dict(args),
            "code_rows": code_rows,
            "network_names": network_names,
            "source_key": getattr(serving_tables, "source_key", None),
            "source_trace_set_hash": source_trace_set_hash,
        },
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return (
        int(shared_snapshot_key),
        snapshot_id,
        max(int(target_count), 1),
        bool(descending),
        selection_signature,
    )


def _cache_provider_expansion_selection(
    cache_key: tuple[int, str, int, bool, str] | None,
    selection: _ProviderExpansionSelection,
) -> _ProviderExpansionSelection:
    """Retain one sealed-snapshot expansion proof under the bounded LRU."""

    if cache_key is None:
        return _request_local_provider_expansion_selection(selection)
    selection_cache = serving_override(
        "_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE", _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE
    )
    max_cache_bytes = serving_override(
        "_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES", _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_BYTES
    )
    weight_fn = serving_override(
        "_provider_expansion_selection_retained_weight", _provider_expansion_selection_retained_weight
    )
    if weight_fn(selection) > max_cache_bytes:
        selection_cache.pop(cache_key, None)
        return _request_local_provider_expansion_selection(selection)
    freeze_fn = serving_override("_freeze_provider_expansion_cache_value", _freeze_provider_expansion_cache_value)
    frozen_value_by_identity: dict[int, Any] = {}
    cached_selection = _ProviderExpansionSelection(
        row_data=tuple(freeze_fn(serving_row, frozen_value_by_identity) for serving_row in selection.row_data),
        providers_by_set=freeze_fn(selection.providers_by_set, frozen_value_by_identity),
        rank_by_key=freeze_fn(selection.rank_by_key, frozen_value_by_identity),
        exhausted=selection.exhausted,
    )
    retained_weight = weight_fn(cached_selection)
    if retained_weight > max_cache_bytes:
        selection_cache.pop(cache_key, None)
        return _request_local_provider_expansion_selection(selection)
    selection_cache[cache_key] = _CachedProviderExpansionSelection(cached_selection, retained_weight)
    selection_cache.move_to_end(cache_key)
    max_cache_entries = serving_override(
        "_PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_ENTRIES", _PTG2_PROVIDER_EXPANSION_SELECTION_CACHE_MAX_ENTRIES
    )
    while (
        len(selection_cache) > max_cache_entries
        or sum(entry.retained_weight for entry in selection_cache.values()) > max_cache_bytes
    ):
        selection_cache.popitem(last=False)
    return _provider_expansion_selection_from_cache(cache_key) or _request_local_provider_expansion_selection(selection)


@dataclass(frozen=True)
class _RankedProviderExpansionMaterialization:
    """Exact rate rows and providers that can satisfy one ranked prefix."""

    row_data: list[dict[str, Any]]
    providers_by_row_identity: Mapping[int, Sequence[Mapping[str, Any]]]

    def providers_for(
        self,
        serving_row: Mapping[str, Any],
    ) -> Sequence[Mapping[str, Any]]:
        """Return only ranked providers for one retained rate occurrence."""

        return self.providers_by_row_identity.get(id(serving_row), ())


def _provider_expansion_row_npi(provider: Mapping[str, Any]) -> int | None:
    raw_npi = provider.get("npi")
    if raw_npi in (None, ""):
        return None
    try:
        return int(raw_npi)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion contains an invalid NPI") from exc


def _ranked_provider_rows_for_rate(
    serving_row: Mapping[str, Any],
    provider_rows: Sequence[Mapping[str, Any]],
    rank_by_key: Mapping[_ProviderExpansionKey, int],
    witnessed_keys: set[_ProviderExpansionKey],
) -> tuple[Mapping[str, Any], ...]:
    ranked_providers: list[Mapping[str, Any]] = []
    for provider in provider_rows:
        expansion_key = _provider_expansion_key(
            serving_row,
            npi=_provider_expansion_row_npi(provider),
        )
        if expansion_key not in rank_by_key:
            continue
        witnessed_keys.add(expansion_key)
        ranked_providers.append(provider)
    return tuple(ranked_providers)


def _ranked_provider_expansion_materialization(
    selection: _ProviderExpansionSelection,
) -> _RankedProviderExpansionMaterialization:
    """Discard unranked provider-rate pairs before public response shaping."""

    retained_rows: list[dict[str, Any]] = []
    providers_by_row_identity: dict[int, Sequence[Mapping[str, Any]]] = {}
    witnessed_keys: set[_ProviderExpansionKey] = set()
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    for serving_row in selection.row_data:
        normalized_row = serving_row if isinstance(serving_row, dict) else dict(serving_row)
        provider_set_id = manifest_id_fn(normalized_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
        provider_rows = selection.providers_by_set.get(provider_set_id, ())
        ranked_providers = _ranked_provider_rows_for_rate(
            normalized_row,
            provider_rows,
            selection.rank_by_key,
            witnessed_keys,
        )
        if provider_rows and not ranked_providers:
            continue
        if not provider_rows:
            expansion_key = _provider_expansion_key(normalized_row, npi=None)
            if expansion_key not in selection.rank_by_key:
                continue
            witnessed_keys.add(expansion_key)
        retained_rows.append(normalized_row)
        providers_by_row_identity[id(normalized_row)] = ranked_providers
    if witnessed_keys != set(selection.rank_by_key):
        raise PTG2ManifestArtifactError("PTG2 strict V3 provider expansion failed to materialize its selected page")
    return _RankedProviderExpansionMaterialization(
        retained_rows,
        providers_by_row_identity,
    )


def _request_local_provider_fields(
    provider: Mapping[str, Any],
) -> dict[str, Any]:
    """Copy the nested provider fields exposed by one public result item."""

    fields_by_name = {
        response_field: _request_local_provider_payload(_coerce_json_payload(provider.get(source_field), default_value))
        for response_field, source_field, default_value in (
            ("address", "address_payload", {}),
            ("taxonomy_codes", "taxonomy_codes", []),
            ("specialties", "specialties", []),
            ("classifications", "classifications", []),
            ("specializations", "specializations", []),
        )
    }
    if not isinstance(fields_by_name["address"], dict):
        fields_by_name["address"] = {}
    else:
        _sanitize_address_contact_payload(fields_by_name["address"])
    return fields_by_name


def _provider_expansion_key(
    serving_row: Mapping[str, Any],
    *,
    npi: int | None,
) -> _ProviderExpansionKey:
    source_key = serving_row.get("source_artifact_key")
    if source_key is None:
        source_key = serving_row.get("source_key")
    reported_system = str(
        serving_row.get("reported_code_system")
        or serving_row.get("service_code_system")
        or serving_row.get("billing_code_type")
        or ""
    )
    reported_code = str(
        serving_row.get("reported_code") or serving_row.get("service_code") or serving_row.get("billing_code") or ""
    )
    arrangement = str(serving_row.get("negotiation_arrangement") or "")
    if npi is not None:
        return (
            "npi",
            str(int(npi)),
            reported_system,
            reported_code,
            arrangement,
            str(source_key if source_key is not None else ""),
        )
    occurrence_id = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)(
        serving_row.get("serving_content_hash_128") or serving_row.get("rate_pack_hash")
    )
    if not occurrence_id:
        raise PTG2ManifestArtifactError("PTG2 strict V3 NPI-free rate is missing its occurrence identity")
    return (
        "rate",
        occurrence_id,
        reported_system,
        reported_code,
        arrangement,
        str(source_key if source_key is not None else ""),
    )


def _rank_provider_expansion_prefix(
    row_data: list[dict[str, Any]],
    npis_by_set: Mapping[str, tuple[int, ...]],
    *,
    target_count: int,
) -> tuple[
    dict[_ProviderExpansionKey, int],
    tuple[int, ...],
    tuple[str, ...],
]:
    rank_by_key: dict[_ProviderExpansionKey, int] = {}
    selected_npi_order_by_value: dict[int, None] = {}
    selected_provider_set_order_by_id: dict[str, None] = {}
    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    for serving_row in row_data:
        provider_set_id = manifest_id_fn(serving_row.get("provider_set_global_id_128"))
        if not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 strict V3 rate is missing its provider-set identity")
        provider_npis = npis_by_set.get(provider_set_id, ())
        candidates: tuple[int | None, ...] = provider_npis or (None,)
        for npi in candidates:
            key = _provider_expansion_key(serving_row, npi=npi)
            if key in rank_by_key:
                continue
            rank_by_key[key] = len(rank_by_key)
            selected_provider_set_order_by_id[provider_set_id] = None
            if npi is not None:
                selected_npi_order_by_value[int(npi)] = None
            if len(rank_by_key) >= target_count:
                return (
                    rank_by_key,
                    tuple(selected_npi_order_by_value),
                    tuple(selected_provider_set_order_by_id),
                )
    return (
        rank_by_key,
        tuple(selected_npi_order_by_value),
        tuple(selected_provider_set_order_by_id),
    )


def _filtered_provider_prefix_cache_key(
    serving_tables: PTG2ServingTables,
    provider_set_id: str,
    args: Mapping[str, Any],
    target_count: int,
) -> tuple[int | str, str, int, str] | None:
    shared_snapshot_key = getattr(serving_tables, "shared_snapshot_key", None)
    if shared_snapshot_key is None:
        return None
    filter_signature = json.dumps(
        dict(args),
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    )
    return (
        _provider_cache_snapshot_key(serving_tables),
        provider_set_id,
        max(int(target_count), 1),
        filter_signature,
    )


async def _filtered_provider_npis_for_expansion_set(
    session,
    serving_tables: PTG2ServingTables,
    provider_set_id: str,
    args: Mapping[str, Any],
    *,
    target_count: int,
) -> tuple[int, ...]:
    """Read enough ordered set members to prove a filtered provider prefix."""

    cache_key = serving_override("_filtered_provider_prefix_cache_key", _filtered_provider_prefix_cache_key)(
        serving_tables,
        provider_set_id,
        args,
        target_count,
    )
    prefix_cache = serving_override("_PTG2_FILTERED_PROVIDER_PREFIX_CACHE", _PTG2_FILTERED_PROVIDER_PREFIX_CACHE)
    if cache_key is not None:
        cached_npis = prefix_cache.get(cache_key)
        if cached_npis is not None:
            prefix_cache.move_to_end(cache_key)
            return cached_npis
    npis_for_sets_fn = serving_override("_provider_npis_for_sets", _provider_npis_for_sets)
    filter_taxonomy_fn = serving_override("_filter_npis_by_taxonomy", _filter_npis_by_taxonomy)
    max_entries = serving_override(
        "_PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES", _PTG2_PROVIDER_NPI_PREFIX_CACHE_MAX_ENTRIES
    )
    raw_limit = max(max(int(target_count), 1) * 4, 32)
    while True:
        npis_by_set = await npis_for_sets_fn(session, serving_tables, [provider_set_id], limit_per_set=raw_limit)
        provider_npis = npis_by_set.get(provider_set_id, ())
        filtered_npis = await filter_taxonomy_fn(session, dict(args), provider_npis, limit=max(int(target_count), 1))
        if len(filtered_npis) >= target_count or len(provider_npis) < raw_limit:
            if cache_key is not None:
                prefix_cache[cache_key] = filtered_npis
                prefix_cache.move_to_end(cache_key)
                while len(prefix_cache) > max_entries:
                    prefix_cache.popitem(last=False)
            return filtered_npis
        raw_limit *= 2
