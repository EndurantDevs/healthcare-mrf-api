# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Read observed payer/plan pairs without scanning hospital price facts."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Mapping

from api.hospital_price_request import (
    HospitalPayerPlanQuery,
    HospitalPriceInvalidRequestError,
    decode_hospital_price_cursor,
    encode_hospital_price_cursor,
)
from api.hospital_price_serving import (
    _READ_TRANSACTION_SQL,
    _mappings,
    _native_call,
    _resolve_hospital_group_ids,
    _validated_version,
)
from api.hospital_price_serving_sql import PAYER_PLAN_CATALOG_SQL, PAYER_PLAN_LEGACY_CATALOG_SQL, VERSION_SQL
from api.hospital_price_serving_support import (
    HOSPITAL_PRICE_PUBLIC_DATA_BYTES,
    HospitalPriceServingUnavailableError,
    consume_public_bytes,
)
from process.hospital_hpt_registry import hospital_hpt_group_ids

MAX_PAYER_PLAN_BLOCKS_PER_PAGE = 16
MAX_PAYER_PLAN_LEGACY_KEYS_PER_PAGE = 32
MAX_PAYER_PLAN_EXAMINED_KEYS = 2048
MAX_PAYER_PLAN_COMPRESSED_BYTES = 8 << 20
PAYER_PLAN_SOFT_DEADLINE_SECONDS = 0.5


@dataclass(slots=True)
class _ScanBudget:
    started_at: float
    public_byte_budgets: list[int]
    max_blocks: int
    blocks_read: int = 0
    examined_keys: int = 0
    compressed_bytes: int = 0

    def is_exhausted(self) -> bool:
        """Return True once at least one block was scanned and any budget limit is met."""

        if self.blocks_read < 1:
            return False
        return (
            self.blocks_read >= self.max_blocks
            or self.examined_keys >= MAX_PAYER_PLAN_EXAMINED_KEYS
            or self.compressed_bytes >= MAX_PAYER_PLAN_COMPRESSED_BYTES
            or (time.monotonic() - self.started_at) >= PAYER_PLAN_SOFT_DEADLINE_SECONDS
        )


def _selector_key_bounds(version: Mapping[str, Any]) -> tuple[int, int]:
    """Bound key ordinals, accounting for legacy interleaved code/payer keys."""

    code_count = version.get("code_selector_key_count")
    payer_count = version.get("payer_plan_selector_key_count")
    if (
        version.get("format_version") not in {1, 2}
        or type(code_count) is not int
        or code_count < 1
        or type(payer_count) is not int
        or payer_count < 0
        or code_count + payer_count >= 1 << 32
        or (payer_count == 0) != (version["fact_count"] == 0)
    ):
        raise HospitalPriceServingUnavailableError("hospital payer-plan root is invalid")
    return 0 if version["format_version"] == 1 else code_count, code_count + payer_count


def _validated_dictionary_keys(
    record_by_field: Mapping[str, Any],
    decoded_by_field: Any,
    format_version: int,
) -> list[Mapping[str, Any]]:
    """Bind decoded exact keys to the authenticated selector block metadata."""

    if not isinstance(decoded_by_field, dict) or not isinstance(decoded_by_field.get("items"), list):
        raise HospitalPriceServingUnavailableError("hospital payer-plan dictionary is invalid")
    keys = decoded_by_field["items"]
    digests = [key.get("key_sha256") for key in keys if isinstance(key, dict)]
    if (
        not keys
        or len(keys) != record_by_field.get("logical_count")
        or len(keys) != len(digests)
        or any(type(digest) is not bytes or len(digest) != 32 for digest in digests)
        or digests != sorted(set(digests))
        or record_by_field.get("page_index") != 0
        or decoded_by_field.get("page_index") != 0
        or decoded_by_field.get("page_count") != record_by_field.get("page_count")
        or type(record_by_field.get("page_count")) is not int
        or record_by_field["page_count"] < 1
        or record_by_field.get("key_sha256") != digests[0]
        or (format_version == 2 and record_by_field.get("parent_sha256") != digests[-1])
        or (format_version == 1 and len(keys) != 1)
        or (record_by_field["page_count"] > 1 and len(keys) != 1)
    ):
        raise HospitalPriceServingUnavailableError("hospital payer-plan dictionary is invalid")
    for key in keys:
        for name in ("payer_name", "plan_name"):
            field_text = key.get(name)
            if name == "plan_name" and name in key and field_text is None:
                continue
            if (
                type(field_text) is not str
                or not field_text
                or field_text != field_text.strip()
                or len(field_text.encode("utf-8")) > 4096
            ):
                raise HospitalPriceServingUnavailableError("hospital payer-plan key is invalid")
    return keys


def _is_matching_filter_key(
    key: Mapping[str, Any],
    payer_needle: str | None,
    plan_needle: str | None,
) -> bool:
    """Match literal case-insensitive substrings; missing plans never match plan_name."""

    if payer_needle is not None and payer_needle not in key["payer_name"].casefold():
        return False
    if plan_needle is not None:
        plan_name = key["plan_name"]
        if plan_name is None or plan_needle not in plan_name.casefold():
            return False
    return True


def _has_appended_public_item(
    public_items: list[dict[str, Any]],
    public_byte_budgets: list[int],
    key: Mapping[str, Any],
) -> bool:
    """Strip internal digests and enforce the shared page output byte budget."""

    public_item_by_field = {
        "payer_name": key["payer_name"],
        "plan_name": key["plan_name"],
        "plan_missing": key["plan_name"] is None,
    }
    previous_budget = public_byte_budgets[0]
    try:
        consume_public_bytes(public_byte_budgets, public_item_by_field)
    except HospitalPriceServingUnavailableError:
        if public_items:
            public_byte_budgets[0] = previous_budget
            return False
        raise
    public_items.append(public_item_by_field)
    return True


def _consume_block_keys(
    keys: list[Mapping[str, Any]],
    first_key: int,
    next_key: int,
    limit: int,
    payer_needle: str | None,
    plan_needle: str | None,
    public_items: list[dict[str, Any]],
    budget: _ScanBudget,
) -> tuple[int, bool]:
    """Scan one decoded selector block in order, stopping at limit or budget."""

    last_key = next_key - 1
    for index in range(next_key - first_key, len(keys)):
        if budget.examined_keys >= MAX_PAYER_PLAN_EXAMINED_KEYS:
            return last_key, True
        key = keys[index]
        ordinal = first_key + index
        if _is_matching_filter_key(key, payer_needle, plan_needle):
            if not _has_appended_public_item(public_items, budget.public_byte_budgets, key):
                return last_key, True
            last_key = ordinal
            budget.examined_keys += 1
            if len(public_items) == limit:
                return last_key, True
        else:
            last_key = ordinal
            budget.examined_keys += 1
    return last_key, False


async def _load_dictionary_block(
    session: Any,
    version_by_field: Mapping[str, Any],
    next_key: int,
    key_end: int,
    budget: _ScanBudget,
) -> tuple[int, list[Mapping[str, Any]]] | None:
    """Fetch, verify, and decode the v2 selector block covering next_key, or None if over byte budget."""

    selector_records = _mappings(
        await session.execute(
            PAYER_PLAN_CATALOG_SQL,
            {"version_id": version_by_field["version_id"], "after_key": next_key - 1},
        )
    )
    if len(selector_records) != 1:
        raise HospitalPriceServingUnavailableError("hospital payer-plan coverage is incomplete")
    record_by_field = selector_records[0]
    first_key, key_count = record_by_field.get("logical_first"), record_by_field.get("logical_count")
    if (
        type(first_key) is not int
        or type(key_count) is not int
        or first_key < version_by_field["code_selector_key_count"]
        or not first_key <= next_key < first_key + key_count <= key_end
    ):
        raise HospitalPriceServingUnavailableError("hospital payer-plan coverage is incomplete")
    block_payload = bytes(record_by_field.get("payload") or b"")
    if budget.blocks_read >= 1 and budget.compressed_bytes + len(block_payload) > MAX_PAYER_PLAN_COMPRESSED_BYTES:
        return None
    budget.blocks_read += 1
    budget.compressed_bytes += len(block_payload)
    decoded_by_field = await _native_call("hospital_price_decode_payer_plan_keys", block_payload)
    keys = _validated_dictionary_keys(record_by_field, decoded_by_field, version_by_field["format_version"])
    return first_key, keys


async def _read_dictionary_slice(
    session: Any,
    version_by_field: Mapping[str, Any],
    next_key: int,
    key_end: int,
    limit: int,
    *,
    payer_needle: str | None = None,
    plan_needle: str | None = None,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Scan bounded v2 selector blocks until limit, exhaustion, or resource budget."""

    if next_key == key_end:
        return [], next_key - 1, False
    public_items: list[dict[str, Any]] = []
    last_key = next_key - 1
    budget = _ScanBudget(
        started_at=time.monotonic(),
        public_byte_budgets=[HOSPITAL_PRICE_PUBLIC_DATA_BYTES],
        max_blocks=MAX_PAYER_PLAN_BLOCKS_PER_PAGE,
    )
    while next_key < key_end:
        loaded_block = await _load_dictionary_block(session, version_by_field, next_key, key_end, budget)
        if loaded_block is None:
            break
        first_key, keys = loaded_block
        last_key, stopped_early = _consume_block_keys(
            keys, first_key, next_key, limit, payer_needle, plan_needle, public_items, budget
        )
        next_key = last_key + 1
        if stopped_early or next_key == key_end or budget.is_exhausted():
            break
    return public_items, last_key, last_key + 1 < key_end


async def _load_legacy_dictionary_key(
    session: Any,
    version_by_field: Mapping[str, Any],
    next_key: int,
    key_end: int,
    budget: _ScanBudget,
) -> tuple[Mapping[str, Any], int, bool] | None:
    """Fetch, verify, and decode the next legacy interleaved payer-plan key, or None if over byte budget."""

    selector_records = _mappings(
        await session.execute(
            PAYER_PLAN_LEGACY_CATALOG_SQL,
            {"version_id": version_by_field["version_id"], "after_key": next_key - 1},
        )
    )
    if len(selector_records) != 1:
        raise HospitalPriceServingUnavailableError("hospital payer-plan coverage is incomplete")
    record_by_field = selector_records[0]
    ordinal = record_by_field.get("logical_first")
    has_more = record_by_field.get("has_more")
    if (
        type(ordinal) is not int
        or not next_key <= ordinal < key_end
        or record_by_field.get("logical_count") != 1
        or type(has_more) is not bool
        or (has_more and ordinal + 1 == key_end)
    ):
        raise HospitalPriceServingUnavailableError("hospital payer-plan coverage is incomplete")
    block_payload = bytes(record_by_field.get("payload") or b"")
    if budget.blocks_read >= 1 and budget.compressed_bytes + len(block_payload) > MAX_PAYER_PLAN_COMPRESSED_BYTES:
        return None
    budget.blocks_read += 1
    budget.compressed_bytes += len(block_payload)
    decoded_by_field = await _native_call("hospital_price_decode_payer_plan_keys", block_payload)
    keys = _validated_dictionary_keys(record_by_field, decoded_by_field, 1)
    return keys[0], ordinal, has_more


async def _read_legacy_dictionary_key(
    session: Any,
    version_by_field: Mapping[str, Any],
    next_key: int,
    key_end: int,
    limit: int = 1,
    *,
    payer_needle: str | None = None,
    plan_needle: str | None = None,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Use bounded indexed successor seeks for interleaved legacy selector ordinals."""

    if version_by_field["payer_plan_selector_key_count"] == 0:
        return [], next_key - 1, False
    public_items: list[dict[str, Any]] = []
    last_key = next_key - 1
    has_more = False
    budget = _ScanBudget(
        started_at=time.monotonic(),
        public_byte_budgets=[HOSPITAL_PRICE_PUBLIC_DATA_BYTES],
        max_blocks=MAX_PAYER_PLAN_LEGACY_KEYS_PER_PAGE,
    )
    while len(public_items) < limit:
        loaded_key = await _load_legacy_dictionary_key(session, version_by_field, next_key, key_end, budget)
        if loaded_key is None:
            has_more = True
            break
        key, ordinal, key_has_more = loaded_key
        if _is_matching_filter_key(key, payer_needle, plan_needle):
            if not _has_appended_public_item(public_items, budget.public_byte_budgets, key):
                has_more = True
                break
        last_key = ordinal
        next_key = ordinal + 1
        has_more = key_has_more
        budget.examined_keys += 1
        if not has_more or len(public_items) == limit or budget.is_exhausted():
            break
    return public_items, last_key, has_more


async def read_hospital_payer_plan_page(
    session: Any,
    query: HospitalPayerPlanQuery,
) -> dict[str, Any]:
    """Return version-bound observed pairs; missing plans remain explicit nulls."""

    payer_needle = query.payer_name.casefold() if query.payer_name is not None else None
    plan_needle = query.plan_name.casefold() if query.plan_name is not None else None
    hospital_ids = await _resolve_hospital_group_ids(hospital_hpt_group_ids, query.hospital_id)
    async with session.begin():
        await session.execute(_READ_TRANSACTION_SQL)
        version_by_field = _validated_version(
            _mappings(
                await session.execute(VERSION_SQL, {"hospital_ids": hospital_ids, "version_id": query.version_id})
            )
        )
        first_key, key_end = _selector_key_bounds(version_by_field)
        after_key = decode_hospital_price_cursor(query, version_by_field["version_id"])
        next_key = first_key if after_key == -1 else after_key + 1
        if not first_key <= next_key <= key_end or (query.cursor and next_key == key_end):
            raise HospitalPriceInvalidRequestError("hospital payer-plan cursor is invalid")
        if version_by_field["format_version"] == 1:
            public_items, last_key, has_more = await _read_legacy_dictionary_key(
                session,
                version_by_field,
                next_key,
                key_end,
                query.limit,
                payer_needle=payer_needle,
                plan_needle=plan_needle,
            )
        else:
            public_items, last_key, has_more = await _read_dictionary_slice(
                session,
                version_by_field,
                next_key,
                key_end,
                query.limit,
                payer_needle=payer_needle,
                plan_needle=plan_needle,
            )
    return {
        "hospital_id": query.hospital_id,
        "version": {
            "version_id": version_by_field["version_id"],
            "source_format": version_by_field["source_format"],
            "schema_version": version_by_field["template_version"],
        },
        "pagination": {
            "unit": "payer_plans",
            "limit": query.limit,
            "scanned": len(public_items),
            "next_cursor": encode_hospital_price_cursor(query, version_by_field["version_id"], last_key)
            if has_more
            else None,
        },
        "items": public_items,
    }
