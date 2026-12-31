# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded V3 price-membership, price-atom, and price-set hydration readers."""

from __future__ import annotations

import hashlib
import json
from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from api.ptg2_candidate_audit_capacity import (
    CandidateAuditDecodedRetentionBudget,
    retain_unique_integer_keys,
)
from api.ptg2_db_sidecars import (
    lookup_shared_price_atom_memberships_from_db,
    lookup_shared_price_atoms_from_db,
)
from api.ptg2_price_hydration_cache import (
    PRICE_HYDRATION_CACHE,
    PriceHydrationLayout,
)
from api.ptg2_serving_utils import _row_mapping
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import (
    _deduplicate_ptg2_manifest_ids,
    _payload_schema,
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
    _shared_v3_price_attr_table,
)
from api.ptg_serving.v4_graph.primitives import (
    _HYDRATION_DICTIONARY_MAP_BYTES,
    _HYDRATION_KEY_SET_BYTES,
    _is_price_filter_match,
    _provider_cache_snapshot_key,
    _ptg2_price_atom_attr_specs,
)
from process.ptg_parts.ptg2_manifest_artifacts import (
    ManifestReadLimitError,
    PTG2ManifestArtifactError,
)


def _ptg2_manifest_filter_prices(prices: list[dict[str, Any]], args: dict[str, Any]) -> list[dict[str, Any]]:
    if not (
        args.get("pos")
        or args.get("place_of_service")
        or args.get("service_code")
        or args.get("modifier")
        or args.get("modifiers")
        or args.get("billing_code_modifier")
        or args.get("rate")
        or args.get("negotiated_rate")
    ):
        return prices
    return [price for price in prices if _is_price_filter_match(price, args)]


_HYDRATION_DICTIONARY_ENTRY_BYTES = 2048


_HYDRATION_PAYLOAD_MAP_BYTES = 224


_HYDRATION_PAYLOAD_ENTRY_BYTES = 4096


_HYDRATION_PRICE_MAP_BYTES = 224


_HYDRATION_PRICE_BUCKET_BYTES = 160


_HYDRATION_PRICE_MEMBERSHIP_BYTES = 16


def _budgeted_hydration_integer_keys(
    integer_keys: Iterable[int],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    *,
    category: str,
) -> tuple[tuple[int, ...], int]:
    """Delegate dense-key accounting to the shared candidate helper."""

    return retain_unique_integer_keys(
        integer_keys,
        retention_budget,
        category=category,
    )


def _version_three_atom_key_bits(serving_tables: PTG2ServingTables) -> int:
    """Return the manifest-declared dense atom width for a v3 snapshot."""

    raw_atom_key_bits = serving_tables.atom_key_bits
    if raw_atom_key_bits is None:
        raise PTG2ManifestArtifactError("PTG2 postgres_binary_v3 snapshot is missing atom_key_bits")
    try:
        atom_key_bits = int(raw_atom_key_bits)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 postgres_binary_v3 snapshot is missing atom_key_bits") from exc
    if atom_key_bits not in {24, 32}:
        raise PTG2ManifestArtifactError("PTG2 postgres_binary_v3 atom_key_bits must be 24 or 32")
    return atom_key_bits


def _version_three_dictionary_entry(
    dictionary_record: Any,
) -> tuple[tuple[str, int], Any] | None:
    dictionary_entry = _row_mapping(dictionary_record)
    attr_kind = dictionary_entry.get("attribute_kind")
    attr_key = dictionary_entry.get("attribute_key")
    if attr_kind is None or attr_key is None:
        return None
    dictionary_value = dictionary_entry.get("value")
    if str(attr_kind) in {"service_code", "billing_code_modifier"}:
        try:
            dictionary_value = json.loads(str(dictionary_value or "[]"))
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            raise PTG2ManifestArtifactError("PTG2 v3 price atom array dictionary value is malformed") from exc
        if not isinstance(dictionary_value, list):
            raise PTG2ManifestArtifactError("PTG2 v3 price atom array dictionary value is malformed")
    return (str(attr_kind), int(attr_key)), dictionary_value


def _required_version_three_dictionary_keys(
    price_atoms_by_key: Mapping[int, Any],
    attribute_specs: Sequence[tuple[str, str, str, str]],
    constant_values: Mapping[str, Any],
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> tuple[set[tuple[str, int]], int]:
    retained_required_bytes = 0
    if retention_budget is not None:
        retention_budget.claim(
            _HYDRATION_KEY_SET_BYTES,
            category="the required price dictionary key set",
        )
        retained_required_bytes = _HYDRATION_KEY_SET_BYTES
    required_keys: set[tuple[str, int]] = set()
    try:
        for price_atom in price_atoms_by_key.values():
            if len(price_atom.attribute_keys) != len(attribute_specs):
                raise PTG2ManifestArtifactError("PTG2 v3 price atom has an invalid attribute-key count")
            for (
                attr_kind,
                _key_column,
                _value_kind,
                _select_sql,
            ), attr_key in zip(attribute_specs, price_atom.attribute_keys):
                if attr_kind in constant_values or attr_key is None:
                    continue
                dictionary_key = (attr_kind, int(attr_key))
                if dictionary_key in required_keys:
                    continue
                if retention_budget is not None:
                    retention_budget.claim(
                        _HYDRATION_DICTIONARY_ENTRY_BYTES,
                        category="a required price dictionary key",
                    )
                    retained_required_bytes += _HYDRATION_DICTIONARY_ENTRY_BYTES
                required_keys.add(dictionary_key)
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(retained_required_bytes)
        raise
    return required_keys, retained_required_bytes


async def _version_three_dictionary_query(
    session,
    serving_tables: PTG2ServingTables,
    required_keys: set[tuple[str, int]],
):
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    dictionary_table = _shared_v3_price_attr_table(serving_tables)
    return await session.execute(
        text(
            f"""
            SELECT attribute_kind, attribute_key, value
            FROM {dictionary_table}
            WHERE snapshot_key = :shared_snapshot_key
              AND attribute_kind = ANY(CAST(:attr_kinds AS varchar[]))
              AND attribute_key = ANY(CAST(:attr_keys AS integer[]))
            """
        ),
        {
            "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
                serving_tables
            ),
            "attr_kinds": sorted({attr_kind for attr_kind, _attr_key in required_keys}),
            "attr_keys": sorted({attr_key for _attr_kind, attr_key in required_keys}),
        },
    )


def _decoded_version_three_dictionary_values(
    dictionary_result: Iterable[Any],
    required_keys: set[tuple[str, int]],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> dict[tuple[str, int], Any]:
    retained_result_bytes = 0
    if retention_budget is not None:
        retention_budget.claim(
            _HYDRATION_DICTIONARY_MAP_BYTES,
            category="the decoded price dictionary map",
        )
        retained_result_bytes = _HYDRATION_DICTIONARY_MAP_BYTES
    values_by_key: dict[tuple[str, int], Any] = {}
    try:
        for dictionary_record in dictionary_result:
            dictionary_entry = _version_three_dictionary_entry(dictionary_record)
            if dictionary_entry is None:
                continue
            dictionary_key, dictionary_value = dictionary_entry
            if dictionary_key not in values_by_key:
                if retention_budget is not None:
                    retention_budget.claim(
                        _HYDRATION_DICTIONARY_ENTRY_BYTES,
                        category="a decoded price dictionary entry",
                    )
                    retained_result_bytes += _HYDRATION_DICTIONARY_ENTRY_BYTES
            values_by_key[dictionary_key] = dictionary_value
        if any(dictionary_key not in values_by_key for dictionary_key in required_keys):
            raise PTG2ManifestArtifactError("PTG2 v3 price atom dictionary key is missing")
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(retained_result_bytes)
        raise
    return values_by_key


async def _version_three_dictionary_values(
    session,
    serving_tables: PTG2ServingTables,
    price_atoms_by_key: Mapping[int, Any],
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[tuple[str, int], Any]:
    """Read only dictionary values referenced by the requested dense atoms."""

    required_keys, retained_required_bytes = serving_override(
        "_required_version_three_dictionary_keys",
        _required_version_three_dictionary_keys,
    )(
        price_atoms_by_key,
        serving_override("_ptg2_price_atom_attr_specs", _ptg2_price_atom_attr_specs)(),
        _version_three_price_atom_constants(serving_tables),
        retention_budget,
    )
    if not required_keys:
        if retention_budget is not None:
            retention_budget.release(retained_required_bytes)
        return {}
    try:
        dictionary_result = await serving_override(
            "_version_three_dictionary_query",
            _version_three_dictionary_query,
        )(
            session,
            serving_tables,
            required_keys,
        )
        values_by_key = serving_override(
            "_decoded_version_three_dictionary_values",
            _decoded_version_three_dictionary_values,
        )(
            dictionary_result,
            required_keys,
            retention_budget,
        )
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(retained_required_bytes)
        raise
    if retention_budget is not None:
        retention_budget.release(retained_required_bytes)
    return values_by_key


def _version_three_price_payload(
    price_atom: Any,
    dictionary_values: Mapping[tuple[str, int], Any],
    constant_values: Mapping[str, Any],
    *,
    attribute_specs: tuple[tuple[str, str, str, str], ...] | None = None,
) -> dict[str, Any]:
    resolved_attribute_specs = (
        attribute_specs
        if attribute_specs is not None
        else serving_override("_ptg2_price_atom_attr_specs", _ptg2_price_atom_attr_specs)()
    )
    if len(price_atom.attribute_keys) != len(resolved_attribute_specs):
        raise PTG2ManifestArtifactError("PTG2 v3 price atom has an invalid attribute-key count")
    payload: dict[str, Any] = {"negotiated_rate": price_atom.negotiated_rate}
    for (attr_kind, _key_column, value_kind, _select_sql), attr_key in zip(
        resolved_attribute_specs,
        price_atom.attribute_keys,
    ):
        if attr_kind in constant_values:
            value = constant_values[attr_kind]
        elif attr_key is None:
            value = [] if value_kind == "array" else None
        else:
            value = dictionary_values[(attr_kind, int(attr_key))]
        payload[attr_kind] = value or [] if value_kind == "array" else value
    return payload


@dataclass(frozen=True)
class _VersionThreePriceHydration:
    """Memberships and projected rows produced by one shared-block hydration."""

    atom_keys_by_price_key: dict[int, tuple[int, ...]]
    prices_by_key: dict[int, list[dict[str, Any]]]


async def _version_three_price_memberships(
    session,
    serving_tables: PTG2ServingTables,
    normalized_price_keys: tuple[int, ...],
    atom_key_bits: int,
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    *,
    maximum_selected_atom_count: int | None = None,
) -> dict[int, tuple[int, ...]]:
    membership_argument_map: dict[str, Any] = {
        "atom_key_bits": atom_key_bits,
        "block_span": serving_tables.price_key_block_span,
        "schema_name": serving_override("_payload_schema", _payload_schema)(serving_tables),
    }
    if retention_budget is not None:
        membership_argument_map["retention_budget"] = retention_budget
    if maximum_selected_atom_count is not None:
        membership_argument_map["maximum_selected_atom_count"] = maximum_selected_atom_count
    memberships_by_price_key = await serving_override(
        "lookup_shared_price_atom_memberships_from_db",
        lookup_shared_price_atom_memberships_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        normalized_price_keys,
        **membership_argument_map,
    )
    _validate_version_three_price_memberships(
        normalized_price_keys,
        memberships_by_price_key,
    )
    return memberships_by_price_key


async def _version_three_price_atoms(
    session,
    serving_tables: PTG2ServingTables,
    requested_atom_keys: tuple[int, ...],
    atom_key_bits: int,
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> dict[int, Any]:
    atom_argument_map: dict[str, Any] = {
        "atom_key_bits": atom_key_bits,
        "block_span": serving_tables.atom_key_block_span,
        "schema_name": serving_override("_payload_schema", _payload_schema)(serving_tables),
    }
    if retention_budget is not None:
        atom_argument_map["retention_budget"] = retention_budget
    price_atoms_by_key = await serving_override(
        "lookup_shared_price_atoms_from_db",
        lookup_shared_price_atoms_from_db,
    )(
        session,
        serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(serving_tables),
        requested_atom_keys,
        **atom_argument_map,
    )
    if any(atom_key not in price_atoms_by_key for atom_key in requested_atom_keys):
        raise PTG2ManifestArtifactError("PTG2 v3 price-atom artifact is missing a referenced atom key")
    return price_atoms_by_key


async def _version_three_price_hydration_for_keys(
    session,
    serving_tables: PTG2ServingTables,
    normalized_price_keys: tuple[int, ...],
    copy_payloads: bool,
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> _VersionThreePriceHydration:
    atom_key_bits = serving_override("_version_three_atom_key_bits", _version_three_atom_key_bits)(serving_tables)
    atom_keys_by_price_key = await _version_three_price_memberships(
        session,
        serving_tables,
        normalized_price_keys,
        atom_key_bits,
        retention_budget,
    )
    requested_atom_keys, retained_atom_key_bytes = _budgeted_hydration_integer_keys(
        (atom_key for price_key in normalized_price_keys for atom_key in atom_keys_by_price_key.get(price_key, ())),
        retention_budget,
        category="candidate hydration atom",
    )
    try:
        price_atoms_by_key = await serving_override("_version_three_price_atoms", _version_three_price_atoms)(
            session,
            serving_tables,
            requested_atom_keys,
            atom_key_bits,
            retention_budget,
        )
        dictionary_values = await serving_override(
            "_version_three_dictionary_values",
            _version_three_dictionary_values,
        )(
            session,
            serving_tables,
            price_atoms_by_key,
            retention_budget,
        )
        prices_by_key = _version_three_price_rows(
            normalized_price_keys,
            atom_keys_by_price_key,
            price_atoms_by_key,
            dictionary_values,
            _version_three_price_atom_constants(serving_tables),
            copy_payloads=copy_payloads,
            retention_budget=retention_budget,
        )
        return _VersionThreePriceHydration(
            atom_keys_by_price_key,
            prices_by_key,
        )
    finally:
        if retention_budget is not None:
            retention_budget.release(retained_atom_key_bytes)


async def _version_three_price_hydration(
    session,
    serving_tables: PTG2ServingTables,
    price_keys: Iterable[int],
    *,
    copy_payloads: bool = True,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> _VersionThreePriceHydration:
    """Hydrate memberships and prices through one union of shared blocks."""

    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    normalized_price_keys, retained_price_key_bytes = _budgeted_hydration_integer_keys(
        price_keys,
        retention_budget,
        category="candidate hydration price",
    )
    if not normalized_price_keys:
        if retention_budget is not None:
            retention_budget.release(retained_price_key_bytes)
        return _VersionThreePriceHydration({}, {})
    try:
        return await _version_three_price_hydration_for_keys(
            session,
            serving_tables,
            normalized_price_keys,
            copy_payloads,
            retention_budget,
        )
    finally:
        if retention_budget is not None:
            retention_budget.release(retained_price_key_bytes)


async def _version_three_prices_by_key(
    session,
    serving_tables: PTG2ServingTables,
    price_keys: Iterable[int],
    *,
    copy_payloads: bool = True,
) -> dict[int, list[dict[str, Any]]]:
    """Hydrate v3 price keys from compact memberships and dense atoms only."""

    price_hydration_fn = serving_override("_version_three_price_hydration", _version_three_price_hydration)
    if not copy_payloads:
        hydration = await price_hydration_fn(
            session,
            serving_tables,
            price_keys,
            copy_payloads=False,
        )
        return hydration.prices_by_key
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    normalized_price_keys, _retained_bytes = _budgeted_hydration_integer_keys(
        price_keys,
        None,
        category="online hydration price",
    )
    if not normalized_price_keys:
        return {}
    cache_layout = _version_three_price_cache_layout(serving_tables)
    hydration_cache = serving_override("PRICE_HYDRATION_CACHE", PRICE_HYDRATION_CACHE)
    cached_rows, missing_keys = hydration_cache.get_many(
        cache_layout,
        normalized_price_keys,
    )
    if not missing_keys:
        return cached_rows
    hydration = await price_hydration_fn(
        session,
        serving_tables,
        missing_keys,
    )
    if any(price_key not in hydration.prices_by_key for price_key in missing_keys):
        raise PTG2ManifestArtifactError("PTG2 v3 price hydration omitted a requested price key")
    hydration_cache.admit_many(
        cache_layout,
        hydration.prices_by_key,
    )
    return {
        price_key: (cached_rows[price_key] if price_key in cached_rows else hydration.prices_by_key[price_key])
        for price_key in normalized_price_keys
    }


async def _bounded_v3_price_hydration(
    session,
    serving_tables: PTG2ServingTables,
    normalized_price_keys: tuple[int, ...],
    *,
    maximum_atom_count: int,
) -> _VersionThreePriceHydration:
    """Hydrate one billing key set after bounding all atom memberships."""

    atom_key_bits = serving_override("_version_three_atom_key_bits", _version_three_atom_key_bits)(serving_tables)
    atom_keys_by_price_key = await _version_three_price_memberships(
        session,
        serving_tables,
        normalized_price_keys,
        atom_key_bits,
        None,
        maximum_selected_atom_count=maximum_atom_count,
    )
    if sum(len(atom_keys) for atom_keys in atom_keys_by_price_key.values()) > (maximum_atom_count):
        raise ManifestReadLimitError("PTG2 v3 price hydration exceeds its atom limit")
    requested_atom_keys, _retained_atom_key_bytes = _budgeted_hydration_integer_keys(
        (atom_key for price_key in normalized_price_keys for atom_key in atom_keys_by_price_key.get(price_key, ())),
        None,
        category="billing hydration atom",
    )
    price_atoms_by_key = await serving_override("_version_three_price_atoms", _version_three_price_atoms)(
        session,
        serving_tables,
        requested_atom_keys,
        atom_key_bits,
        None,
    )
    dictionary_values = await serving_override(
        "_version_three_dictionary_values",
        _version_three_dictionary_values,
    )(
        session,
        serving_tables,
        price_atoms_by_key,
        None,
    )
    return _VersionThreePriceHydration(
        atom_keys_by_price_key,
        _version_three_price_rows(
            normalized_price_keys,
            atom_keys_by_price_key,
            price_atoms_by_key,
            dictionary_values,
            _version_three_price_atom_constants(serving_tables),
        ),
    )


async def _version_three_bounded_prices_by_key(
    session,
    serving_tables: PTG2ServingTables,
    price_keys: Iterable[int],
    *,
    maximum_atom_count: int,
) -> dict[int, list[dict[str, Any]]]:
    """Hydrate billing prices under one cache-aware aggregate atom cap."""

    if type(maximum_atom_count) is not int or maximum_atom_count < 0:
        raise PTG2ManifestArtifactError("PTG2 v3 price hydration has an invalid atom limit")
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    normalized_price_keys, _retained_bytes = _budgeted_hydration_integer_keys(
        price_keys,
        None,
        category="billing hydration price",
    )
    if not normalized_price_keys:
        return {}
    cache_layout = _version_three_price_cache_layout(serving_tables)
    hydration_cache = serving_override("PRICE_HYDRATION_CACHE", PRICE_HYDRATION_CACHE)
    cached_rows, missing_keys = hydration_cache.get_many(
        cache_layout,
        normalized_price_keys,
    )
    cached_atom_count = sum(len(prices) for prices in cached_rows.values())
    if cached_atom_count > maximum_atom_count:
        raise ManifestReadLimitError("PTG2 v3 price hydration exceeds its atom limit")
    if not missing_keys:
        return cached_rows
    hydration = await serving_override("_bounded_v3_price_hydration", _bounded_v3_price_hydration)(
        session,
        serving_tables,
        missing_keys,
        maximum_atom_count=maximum_atom_count - cached_atom_count,
    )
    if any(price_key not in hydration.prices_by_key for price_key in missing_keys):
        raise PTG2ManifestArtifactError("PTG2 v3 price hydration omitted a requested price key")
    hydration_cache.admit_many(cache_layout, hydration.prices_by_key)
    return {
        price_key: (cached_rows[price_key] if price_key in cached_rows else hydration.prices_by_key[price_key])
        for price_key in normalized_price_keys
    }


def _version_three_price_cache_layout(
    serving_tables: PTG2ServingTables,
) -> PriceHydrationLayout:
    """Bind cached prices to the immutable snapshot and decoding geometry."""

    constant_payload = json.dumps(
        _version_three_price_atom_constants(serving_tables),
        default=str,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    if getattr(serving_tables, "physical_binding", None) is not None:
        constant_payload += b"\0" + str(_provider_cache_snapshot_key(serving_tables)).encode("utf-8")
    return PriceHydrationLayout(
        shared_snapshot_key=serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        storage_generation=str(serving_tables.storage_generation or "").strip().lower(),
        atom_key_bits=serving_override("_version_three_atom_key_bits", _version_three_atom_key_bits)(serving_tables),
        price_key_block_span=_required_price_cache_span(
            serving_tables.price_key_block_span,
            "price_key_block_span",
        ),
        atom_key_block_span=_required_price_cache_span(
            serving_tables.atom_key_block_span,
            "atom_key_block_span",
        ),
        constant_values_fingerprint=hashlib.sha256(constant_payload).hexdigest(),
    )


def _required_price_cache_span(value: Any, field_name: str) -> int:
    """Reject invalid decoding geometry before a cache lookup can bypass I/O."""

    if isinstance(value, bool):
        raise PTG2ManifestArtifactError(f"PTG2 postgres_binary_v3 snapshot has invalid {field_name}")
    try:
        parsed_value = int(value)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError(f"PTG2 postgres_binary_v3 snapshot has invalid {field_name}") from exc
    if parsed_value <= 0:
        raise PTG2ManifestArtifactError(f"PTG2 postgres_binary_v3 snapshot has invalid {field_name}")
    return parsed_value


def _version_three_price_atom_constants(
    serving_tables: PTG2ServingTables,
) -> Mapping[str, Any]:
    constant_values = serving_tables.price_atom_constant_values
    return constant_values if isinstance(constant_values, dict) else {}


def _validate_version_three_price_memberships(
    price_keys: tuple[int, ...],
    atom_keys_by_price_key: Mapping[int, tuple[int, ...]],
) -> None:
    """Reject missing or empty v3 price memberships."""

    if any(price_key not in atom_keys_by_price_key for price_key in price_keys) or any(
        not atom_keys for atom_keys in atom_keys_by_price_key.values()
    ):
        raise PTG2ManifestArtifactError("PTG2 v3 price-membership artifact is missing a referenced price key")


def _version_three_payloads_by_atom_key(
    price_atoms_by_key: Mapping[int, Any],
    dictionary_values: Mapping[tuple[str, int], str],
    constant_values: Mapping[str, Any],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> dict[int, dict[str, Any]]:
    retained_payload_bytes = _HYDRATION_PAYLOAD_MAP_BYTES
    if retention_budget is not None:
        retention_budget.claim(
            retained_payload_bytes,
            category="the hydrated atom payload map",
        )
    payload_by_atom_key: dict[int, dict[str, Any]] = {}
    try:
        price_payload_fn = serving_override("_version_three_price_payload", _version_three_price_payload)
        attribute_specs = (
            serving_override("_ptg2_price_atom_attr_specs", _ptg2_price_atom_attr_specs)()
            if price_payload_fn is _version_three_price_payload
            else None
        )
        for atom_key, price_atom in price_atoms_by_key.items():
            if retention_budget is not None:
                retention_budget.claim(
                    _HYDRATION_PAYLOAD_ENTRY_BYTES,
                    category="a hydrated atom payload",
                )
                retained_payload_bytes += _HYDRATION_PAYLOAD_ENTRY_BYTES
            payload_by_atom_key[atom_key] = (
                price_payload_fn(
                    price_atom,
                    dictionary_values,
                    constant_values,
                    attribute_specs=attribute_specs,
                )
                if attribute_specs is not None
                else price_payload_fn(
                    price_atom,
                    dictionary_values,
                    constant_values,
                )
            )
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(retained_payload_bytes)
        raise
    return payload_by_atom_key


def _version_three_price_rows(
    price_keys: tuple[int, ...],
    atom_keys_by_price_key: Mapping[int, tuple[int, ...]],
    price_atoms_by_key: Mapping[int, Any],
    dictionary_values: Mapping[tuple[str, int], str],
    constant_values: Mapping[str, Any],
    *,
    copy_payloads: bool = True,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[int, list[dict[str, Any]]]:
    """Project each unique atom once, then assemble requested price rows."""

    payload_by_atom_key = _version_three_payloads_by_atom_key(
        price_atoms_by_key,
        dictionary_values,
        constant_values,
        retention_budget,
    )
    if retention_budget is not None:
        retention_budget.claim(
            _HYDRATION_PRICE_MAP_BYTES,
            category="the hydrated price result map",
        )
    prices_by_key: dict[int, list[dict[str, Any]]] = {}
    for price_key in price_keys:
        if retention_budget is not None:
            retention_budget.claim(
                _HYDRATION_PRICE_BUCKET_BYTES,
                category="a hydrated price bucket",
            )
        price_payloads: list[dict[str, Any]] = []
        prices_by_key[price_key] = price_payloads
        for atom_key in atom_keys_by_price_key.get(price_key, ()):
            if atom_key not in payload_by_atom_key:
                continue
            if retention_budget is not None:
                retention_budget.claim(
                    _HYDRATION_PRICE_MEMBERSHIP_BYTES + (_HYDRATION_PAYLOAD_ENTRY_BYTES if copy_payloads else 0),
                    category="a hydrated price payload membership",
                )
            price_payloads.append(
                dict(payload_by_atom_key[atom_key]) if copy_payloads else payload_by_atom_key[atom_key]
            )
    return prices_by_key


async def _prices_for_price_sets(
    session,
    serving_tables: PTG2ServingTables,
    price_set_global_ids: list[str] | tuple[str, ...],
    *,
    price_key_by_set_id: Mapping[str, int] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return hydrated prices for each requested price set, preserving atom order."""

    price_set_ids = _deduplicate_ptg2_manifest_ids(tuple(price_set_global_ids))
    if not price_set_ids:
        return {}
    serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
    price_key_by_set_id = price_key_by_set_id or {}
    missing_price_key_ids = set(price_set_ids).difference(price_key_by_set_id)
    if missing_price_key_ids:
        raise PTG2ManifestArtifactError("PTG2 v3 forward row is missing a referenced price key")
    prices_by_price_key = await serving_override("_version_three_prices_by_key", _version_three_prices_by_key)(
        session,
        serving_tables,
        [price_key_by_set_id[price_set_id] for price_set_id in price_set_ids],
    )
    return {
        price_set_id: prices_by_price_key.get(price_key_by_set_id[price_set_id], []) for price_set_id in price_set_ids
    }
