# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Marketplace benefit normalization and MRF provider address row builders."""

from __future__ import annotations

import datetime
import json
import uuid
from collections.abc import Iterable, Iterator
from itertools import batched, repeat
from typing import Any

from process.ext.address_canon import address_key_v1
from process.ext.address_fast import canonicalize_batch as canonicalize_address_batch
from process.ext.contact_canon import canonicalize_batch as canonicalize_contact_batch
from process.ext.utils import return_checksum
from process.importers.mrf_initial.compat import initial_override
from process.importers.mrf_initial.constants import _coerce_text, _normalize_upper


def _benefit_label_from_key(key: Any) -> str:
    cleaned = _coerce_text(key) or "unknown"
    return cleaned.replace("_", " ").replace("-", " ").strip().title()


def _serialize_jsonable(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value))
    except TypeError, ValueError:
        return {"value": str(value)}


def _normalize_benefit_value(value: Any) -> tuple[str | None, bool | None, float | None, Any]:
    if isinstance(value, bool):
        return ("true" if value else "false", value, None, None)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return (str(value), None, float(value), None)
    if isinstance(value, str):
        cleaned = value.strip()
        return (cleaned or None, None, None, None)
    if value is None:
        return (None, None, None, None)
    return (json.dumps(value, sort_keys=True), None, None, _serialize_jsonable(value))


def _iter_marketplace_benefit_entries(benefit_item: Any, position: int) -> Iterator[dict[str, Any]]:
    if isinstance(benefit_item, dict):
        named_key = _coerce_text(
            benefit_item.get("benefit_name") or benefit_item.get("name") or benefit_item.get("key")
        )
        has_value_field = "value" in benefit_item
        extra_keys = {
            key for key in benefit_item if key not in {"benefit_name", "name", "key", "label", "display_name", "value"}
        }
        if named_key and has_value_field and not extra_keys:
            yield {
                "benefit_name": named_key,
                "benefit_label": _coerce_text(benefit_item.get("label") or benefit_item.get("display_name"))
                or _benefit_label_from_key(named_key),
                "benefit_value": benefit_item.get("value"),
                "benefit_position": position,
                "benefit_item_json": _serialize_jsonable(benefit_item),
            }
            return
        for key, benefit_value in benefit_item.items():
            yield {
                "benefit_name": str(key).strip(),
                "benefit_label": _benefit_label_from_key(key),
                "benefit_value": benefit_value,
                "benefit_position": position,
                "benefit_item_json": _serialize_jsonable(benefit_item),
            }
        return

    yield {
        "benefit_name": f"benefit_{position}",
        "benefit_label": f"Benefit {position + 1}",
        "benefit_value": benefit_item,
        "benefit_position": position,
        "benefit_item_json": _serialize_jsonable(benefit_item),
    }


def _normalize_marketplace_benefits(
    plan_id: str,
    year: Any,
    issuer_id: int,
    benefits: Any,
    last_updated_on: Any,
) -> list[dict[str, Any]]:
    if isinstance(benefits, dict):
        benefits = [benefits]
    if not isinstance(benefits, list):
        return []

    checksum_fn = initial_override("return_checksum", return_checksum)
    benefit_rows: list[dict[str, Any]] = []
    for position, benefit_item in enumerate(benefits):
        for entry in _iter_marketplace_benefit_entries(benefit_item, position):
            benefit_value_text, benefit_value_bool, benefit_value_number, benefit_value_json = _normalize_benefit_value(
                entry["benefit_value"]
            )
            checksum = checksum_fn(
                [
                    plan_id,
                    year,
                    entry["benefit_position"],
                    entry["benefit_name"],
                    json.dumps(entry["benefit_item_json"], sort_keys=True),
                ]
            )
            benefit_rows.append(
                {
                    "plan_id": plan_id,
                    "year": int(year),
                    "issuer_id": issuer_id,
                    "benefit_position": entry["benefit_position"],
                    "benefit_name": entry["benefit_name"],
                    "benefit_label": entry["benefit_label"],
                    "benefit_value_text": benefit_value_text,
                    "benefit_value_bool": benefit_value_bool,
                    "benefit_value_number": benefit_value_number,
                    "benefit_value_json": benefit_value_json,
                    "benefit_item_json": entry["benefit_item_json"],
                    "last_updated_on": last_updated_on,
                    "checksum": checksum,
                }
            )
    return benefit_rows


def _marketplace_contact_row(address: dict[str, Any]) -> tuple[Any, Any, Any]:
    return (
        address.get("telephone_number"),
        address.get("fax_number"),
        address.get("country_code") or "US",
    )


def _apply_marketplace_contact_fields(
    address: dict[str, Any],
    canonical_contact: dict[str, Any],
) -> dict[str, Any]:
    address["phone_number"] = canonical_contact.get("phone_number")
    address["phone_extension"] = canonical_contact.get("phone_extension")
    address["fax_number_digits"] = canonical_contact.get("fax_number_digits") or canonical_contact.get("fax_number")
    address["fax_extension"] = canonical_contact.get("fax_extension")
    return address


def _normalize_marketplace_address_entry_base(address: Any) -> dict[str, Any] | None:
    if not isinstance(address, dict):
        return None

    first_line = _coerce_text(address.get("address") or address.get("address1") or address.get("line1"))
    city_name = _normalize_upper(address.get("city"))
    state_name = _normalize_upper(address.get("state"))
    postal_code = _coerce_text(address.get("zip") or address.get("postal_code"))
    if not first_line or not city_name or not state_name or not postal_code:
        return None

    second_line = _coerce_text(address.get("address_2") or address.get("address2") or address.get("line2"))
    country_code = _normalize_upper(address.get("country") or address.get("country_code"))
    telephone_number = _coerce_text(address.get("phone") or address.get("telephone"))
    fax_number = _coerce_text(address.get("fax") or address.get("fax_number"))
    checksum_fn = initial_override("return_checksum", return_checksum)
    checksum = checksum_fn(
        [
            first_line or "",
            second_line or "",
            city_name or "",
            state_name or "",
            postal_code or "",
            country_code or "",
        ]
    )
    return {
        "checksum": checksum,
        "first_line": first_line,
        "second_line": second_line,
        "city_name": city_name,
        "state_name": state_name,
        "postal_code": postal_code,
        "country_code": country_code,
        "telephone_number": telephone_number,
        "fax_number": fax_number,
        "formatted_address": ", ".join(
            [
                part
                for part in (
                    " ".join(part for part in (first_line, second_line) if part).strip(),
                    " ".join(part for part in (city_name, state_name, postal_code) if part).strip(),
                )
                if part
            ]
        ),
    }


def _normalize_marketplace_address_entry(address: Any) -> dict[str, Any] | None:
    normalize_base_fn = initial_override(
        "_normalize_marketplace_address_entry_base", _normalize_marketplace_address_entry_base
    )
    normalized = normalize_base_fn(address)
    if not normalized:
        return None
    contact_batch_fn = initial_override("canonicalize_contact_batch", canonicalize_contact_batch)
    canonical_contact = contact_batch_fn([_marketplace_contact_row(normalized)])[0]
    return _apply_marketplace_contact_fields(normalized, canonical_contact)


def _mrf_address_evidence_row(
    evidence_value_by_field: dict[str, Any],
    normalized_address: dict[str, Any],
    network_tier_row: dict[str, Any],
) -> tuple[Any, dict[str, Any]]:
    """Build one address-evidence row and its checksum."""
    npi = evidence_value_by_field["npi"]
    address_type = evidence_value_by_field["address_type"]
    issuer_id = network_tier_row["issuer_id"]
    source_record_id = f"{npi}:{address_type}:{normalized_address['checksum']}:{network_tier_row['checksum_network']}"
    checksum_fn = initial_override("return_checksum", return_checksum)
    evidence_checksum = checksum_fn(
        [
            npi,
            address_type,
            normalized_address["checksum"],
            issuer_id,
            network_tier_row["year"],
            network_tier_row["checksum_network"],
            evidence_value_by_field["import_id"],
            evidence_value_by_field["source_url"],
            source_record_id,
        ]
    )
    return evidence_checksum, {
        "evidence_checksum": evidence_checksum,
        "npi": npi,
        "type": address_type,
        "checksum": normalized_address["checksum"],
        "issuer_id": issuer_id,
        "issuer_name": evidence_value_by_field["issuer_lookup"].get(issuer_id) or str(issuer_id),
        "year": network_tier_row["year"],
        "checksum_network": network_tier_row["checksum_network"],
        "network_tier": network_tier_row["network_tier"],
        "import_id": str(evidence_value_by_field["import_id"]),
        "import_date": evidence_value_by_field["import_date"],
        "address_source": "marketplace_provider",
        "source_table": "plan_npi_raw",
        "source_url": evidence_value_by_field["source_url"],
        "source_record_id": source_record_id,
        "first_line": normalized_address["first_line"],
        "second_line": normalized_address["second_line"],
        "city_name": normalized_address["city_name"],
        "state_name": normalized_address["state_name"],
        "postal_code": normalized_address["postal_code"],
        "country_code": normalized_address["country_code"],
        "telephone_number": normalized_address["telephone_number"],
        "phone_number": normalized_address["phone_number"],
        "phone_extension": normalized_address["phone_extension"],
        "fax_number_digits": normalized_address["fax_number_digits"],
        "fax_extension": normalized_address["fax_extension"],
        "observed_at": evidence_value_by_field["last_updated_on"],
        "address_key": evidence_value_by_field["address_key"],
    }


def _mrf_aggregate_address_row(
    npi: int,
    address_type: str,
    normalized_address: dict[str, Any],
    last_updated_on: Any,
    computed_address_key: Any,
) -> tuple[tuple[int, str, Any], dict[str, Any]]:
    """Build one compatibility aggregate address row."""
    return (npi, address_type, normalized_address["checksum"]), {
        "npi": npi,
        "type": address_type,
        "checksum": normalized_address["checksum"],
        "first_line": normalized_address["first_line"],
        "second_line": normalized_address["second_line"],
        "city_name": normalized_address["city_name"],
        "state_name": normalized_address["state_name"],
        "postal_code": normalized_address["postal_code"],
        "country_code": normalized_address["country_code"],
        "telephone_number": normalized_address["telephone_number"],
        "fax_number": normalized_address["fax_number"],
        "phone_number": normalized_address["phone_number"],
        "phone_extension": normalized_address["phone_extension"],
        "fax_number_digits": normalized_address["fax_number_digits"],
        "fax_extension": normalized_address["fax_extension"],
        "formatted_address": normalized_address["formatted_address"],
        "date_added": last_updated_on.date() if last_updated_on else None,
        "address_key": computed_address_key,
    }


def _mrf_rows_for_normalized_address(
    normalized_address: dict[str, Any],
    canonical_contact: dict[str, Any],
    network_tiers: dict[Any, dict[str, Any]],
    shared_evidence_value_by_field: dict[str, Any],
    include_address_rows: bool,
    *,
    computed_address_key: Any = None,
    has_computed_address_key: bool = False,
) -> tuple[tuple[tuple[int, str, Any], dict[str, Any]] | None, dict[Any, dict[str, Any]]]:
    """Build aggregate and evidence rows for one normalized address."""
    normalized_address = _apply_marketplace_contact_fields(normalized_address, canonical_contact)
    if not has_computed_address_key:
        key_fn = initial_override("address_key_v1", address_key_v1)
        computed_address_key = key_fn(
            normalized_address["first_line"],
            normalized_address["second_line"],
            normalized_address["city_name"],
            normalized_address["state_name"],
            normalized_address["postal_code"],
            normalized_address["country_code"] or "US",
        )
    evidence_value_by_field = {
        **shared_evidence_value_by_field,
        "address_key": computed_address_key,
    }
    evidence_rows_by_checksum: dict[Any, dict[str, Any]] = {}
    for network_tier_row in network_tiers.values():
        evidence_checksum, evidence_row = _mrf_address_evidence_row(
            evidence_value_by_field,
            normalized_address,
            network_tier_row,
        )
        evidence_rows_by_checksum[evidence_checksum] = evidence_row
    address_row_entry = None
    if include_address_rows:
        address_row_entry = _mrf_aggregate_address_row(
            shared_evidence_value_by_field["npi"],
            shared_evidence_value_by_field["address_type"],
            normalized_address,
            shared_evidence_value_by_field["last_updated_on"],
            computed_address_key,
        )
    return address_row_entry, evidence_rows_by_checksum


def _mrf_address_input(row: dict[str, Any]) -> tuple[Any, ...]:
    """Return the exact address fields used for canonicalization, independent of provider and contact."""
    return (
        row["first_line"],
        row["second_line"],
        row["city_name"],
        row["state_name"],
        row["postal_code"],
        row["country_code"] or "US",
    )


def _canonicalize_mrf_address_keys(normalized_addresses: list[dict[str, Any]]) -> list[uuid.UUID | None]:
    """Compute canonical address UUID keys in one Rust batch for normalized MRF addresses."""
    if not normalized_addresses:
        return []
    address_batch_fn = initial_override("canonicalize_address_batch", canonicalize_address_batch)
    canonical_entries = address_batch_fn(_mrf_address_input(entry) for entry in normalized_addresses)
    return [uuid.UUID(entry["address_key"]) if entry["address_key"] else None for entry in canonical_entries]


def _fill_mrf_address_keys(pending_rows: Iterable[dict[str, Any]]) -> None:
    """Share a key only across identical inputs, without collapsing evidence or changing write order."""
    canonicalize_keys_fn = initial_override("_canonicalize_mrf_address_keys", _canonicalize_mrf_address_keys)
    for batch in batched(pending_rows, 512):
        rows_by_input: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
        for entry in batch:
            rows_by_input.setdefault(_mrf_address_input(entry), []).append(entry)
        keys = canonicalize_keys_fn([grouped[0] for grouped in rows_by_input.values()])
        for grouped, key in zip(rows_by_input.values(), keys, strict=True):
            for entry in grouped:
                entry["address_key"] = key


def _prepare_mrf_addresses(
    addresses: list[Any],
    *,
    defer_address_keys: bool,
) -> Iterator[tuple[dict[str, Any], dict[str, Any], uuid.UUID | None]]:
    """Keep contacts aligned with valid addresses, even when the file importer defers key generation."""
    normalize_base_fn = initial_override(
        "_normalize_marketplace_address_entry_base", _normalize_marketplace_address_entry_base
    )
    normalized_addresses = [normalized for address in addresses if (normalized := normalize_base_fn(address))]
    contact_batch_fn = initial_override("canonicalize_contact_batch", canonicalize_contact_batch)
    canonical_contacts = contact_batch_fn(_marketplace_contact_row(normalized) for normalized in normalized_addresses)
    canonicalize_keys_fn = initial_override("_canonicalize_mrf_address_keys", _canonicalize_mrf_address_keys)
    # Neither checksum uses the UUID. File imports can resolve just the rows that survive deduplication.
    computed_keys: Iterable[uuid.UUID | None] = (
        repeat(None, len(normalized_addresses)) if defer_address_keys else canonicalize_keys_fn(normalized_addresses)
    )
    return zip(normalized_addresses, canonical_contacts, computed_keys, strict=True)


def _build_mrf_address_rows(
    provider_record: dict[str, Any],
    network_tiers: dict[Any, dict[str, Any]],
    import_id: Any,
    source_url: str,
    last_updated_on: Any,
    issuer_lookup: dict[int, str] | None = None,
    *,
    include_address_rows: bool = True,
    defer_address_keys: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build canonical address and evidence rows from one MRF provider record."""
    addresses = provider_record.get("addresses", []) or []
    if not isinstance(addresses, list):
        return [], []

    issuer_lookup = issuer_lookup or {}
    addresses_by_key: dict[tuple[int, str, Any], dict[str, Any]] = {}
    evidence_by_checksum: dict[Any, dict[str, Any]] = {}
    try:
        import_date_value: datetime.date | None = datetime.datetime.strptime(str(import_id)[:8], "%Y%m%d").date()
    except TypeError, ValueError:
        import_date_value = None

    prepared_addresses = _prepare_mrf_addresses(addresses, defer_address_keys=defer_address_keys)
    shared_evidence_value_by_field = {
        "npi": int(provider_record["npi"]),
        "address_type": "practice",
        "import_id": import_id,
        "import_date": import_date_value,
        "source_url": source_url,
        "last_updated_on": last_updated_on,
        "issuer_lookup": issuer_lookup,
    }
    for normalized_address, canonical_contact, computed_key in prepared_addresses:
        address_row_entry, address_evidence_rows_by_checksum = _mrf_rows_for_normalized_address(
            normalized_address,
            canonical_contact,
            network_tiers,
            shared_evidence_value_by_field,
            include_address_rows,
            computed_address_key=computed_key,
            has_computed_address_key=True,
        )
        evidence_by_checksum.update(address_evidence_rows_by_checksum)
        if address_row_entry:
            address_key, address_row = address_row_entry
            addresses_by_key[address_key] = address_row

    return list(addresses_by_key.values()), list(evidence_by_checksum.values())
