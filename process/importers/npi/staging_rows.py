# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Row normalization, chunk parsing, and staging-table persistence for NPI imports."""

from __future__ import annotations

import datetime
import uuid
from collections.abc import Iterable
from typing import Any

import pytz

from db.maintenance import has_matching_primary_key
from db.models import (
    NPIAddress,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
)
from process.importers.npi.compat import npi_facade
from process.importers.npi.constants import (
    _NPI_PRIVATE_SOURCE_FIELDS,
    _npi_input_relation,
    _npi_staging_model,
)

_PRIMARY_ADDRESS_PREFIX = "Business Practice Location Address"
_MAILING_ADDRESS_PREFIX = "Business Mailing Address"


def _npi_address_canon_row(address: dict[str, Any]) -> tuple[object, object, object, object, object, object]:
    return (
        address.get("first_line"),
        address.get("second_line"),
        address.get("city_name"),
        address.get("state_name"),
        address.get("postal_code"),
        address.get("country_code") or "US",
    )


def _npi_contact_canon_row(address: dict[str, Any]) -> tuple[object, object, object]:
    return (
        address.get("telephone_number"),
        address.get("fax_number"),
        address.get("country_code") or "US",
    )


def _attach_npi_contact_fields(addresses: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    address_list = list(addresses)
    if not address_list:
        return address_list
    canonical_rows = npi_facade().canonicalize_contact_batch(
        _npi_contact_canon_row(address) for address in address_list
    )
    for address, canonical in zip(address_list, canonical_rows):
        address["phone_number"] = canonical.get("phone_number")
        address["phone_extension"] = canonical.get("phone_extension")
        address["fax_number_digits"] = canonical.get("fax_number_digits") or canonical.get("fax_number")
        address["fax_extension"] = canonical.get("fax_extension")
    return address_list


def _attach_all_npi_address_keys(
    addresses: Iterable[dict[str, Any]],
    *,
    canonical_enabled: bool,
) -> list[dict[str, Any]]:
    address_list = list(addresses)
    if not canonical_enabled:
        return address_list
    canonical_rows = npi_facade().canonicalize_address_batch(
        _npi_address_canon_row(address) for address in address_list
    )
    for address, canonical in zip(address_list, canonical_rows):
        address_key = canonical.get("address_key")
        address["address_key"] = uuid.UUID(address_key) if isinstance(address_key, str) else address_key
    return address_list


def _attach_npi_address_key(address: dict[str, Any], *, canonical_enabled: bool) -> dict[str, Any]:
    return _attach_all_npi_address_keys([address], canonical_enabled=canonical_enabled)[0]


def _prepare_npi_address_rows(
    addresses: Iterable[dict[str, Any]],
    *,
    canonical_enabled: bool,
) -> list[dict[str, Any]]:
    return _attach_all_npi_address_keys(
        _attach_npi_contact_fields(addresses),
        canonical_enabled=canonical_enabled,
    )


def _is_address_key_mismatch_error(exc: BaseException) -> bool:
    return npi_facade().ADDRESS_KEY_MISMATCH_MESSAGE in str(exc)


async def _load_nucc_taxonomy_int_code_map(schema: str) -> dict[str, int]:
    facade = npi_facade()
    if not await facade._npi_has_input_table("nucc_taxonomy", schema):
        return {}
    relation = _npi_input_relation("nucc_taxonomy", schema)
    taxonomy_rows = await facade.db.all(
        f"""
        SELECT code, int_code
          FROM {relation}
         WHERE code IS NOT NULL
           AND int_code IS NOT NULL;
        """
    )
    return {
        str(entry[0]): int(entry[1])
        for entry in taxonomy_rows
        if entry and entry[0] is not None and entry[1] is not None
    }


def _taxonomy_array_from_npi_row(
    row: dict[str, Any],
    taxonomy_int_code_map: dict[str, int] | None,
) -> list[int]:
    if not taxonomy_int_code_map:
        return [0]
    int_codes: set[int] = set()
    for i in range(1, 16):
        taxonomy_code = row.get(f"Healthcare Provider Taxonomy Code_{i}")
        if not taxonomy_code:
            break
        int_code = taxonomy_int_code_map.get(taxonomy_code)
        if int_code is not None:
            int_codes.add(int(int_code))
    return sorted(int_codes) if int_codes else [0]


def _npi_record_from_source_row(
    npi_source_row: dict[str, Any],
    npi_csv_map: dict[str, str],
) -> dict[str, Any]:
    """Normalize one public NPPES row while discarding private tax fields."""
    parse_date_fn = npi_facade().parse_date
    npi_record_by_field: dict[str, Any] = {}
    for source_field_name, normalized_field_name in npi_csv_map.items():
        normalized_field_value: Any = npi_source_row[source_field_name]
        if normalized_field_name in _NPI_PRIVATE_SOURCE_FIELDS:
            npi_record_by_field[normalized_field_name] = None
            continue
        if not normalized_field_value or str(normalized_field_value).upper() == "<UNAVAIL>":
            npi_record_by_field[normalized_field_name] = None
            continue
        if normalized_field_name in ("replacement_npi", "entity_type_code", "npi"):
            normalized_field_value = int(normalized_field_value)
        elif normalized_field_name.endswith("_date"):
            normalized_field_value = pytz.utc.localize(parse_date_fn(normalized_field_value, fuzzy=True))
        npi_record_by_field[normalized_field_name] = normalized_field_value
    return npi_record_by_field


def _build_npi_address_entry(
    npi_source_row: dict[str, Any],
    taxonomy_array: list[int],
    *,
    address_type: str,
    prefix: str,
) -> tuple[str, dict[str, Any]] | None:
    first_line = npi_source_row[f"Provider First Line {prefix}"]
    if not first_line:
        return None
    address_record_by_field: dict[str, Any] = {
        "first_line": first_line,
        "second_line": npi_source_row[f"Provider Second Line {prefix}"],
        "city_name": npi_source_row.get(f"Provider {prefix} City Name", "").upper(),
        "state_name": npi_source_row.get(f"Provider {prefix} State Name", "").upper(),
        "postal_code": npi_source_row[f"Provider {prefix} Postal Code"],
        "country_code": npi_source_row[f"Provider {prefix} Country Code (If outside U.S.)"],
    }
    facade = npi_facade()
    checksum = facade.return_checksum(list(address_record_by_field.values()))
    last_update_raw = npi_source_row["Last Update Date"]
    date_added = pytz.utc.localize(facade.parse_date(last_update_raw, fuzzy=True)) if last_update_raw else None
    address_record_by_field.update(
        {
            "checksum": checksum,
            "npi": int(npi_source_row["NPI"]),
            "type": address_type,
            "telephone_number": npi_source_row[f"Provider {prefix} Telephone Number"],
            "fax_number": npi_source_row[f"Provider {prefix} Fax Number"],
            "taxonomy_array": taxonomy_array,
            "date_added": date_added,
        }
    )
    address_key = f"{address_record_by_field['npi']}_{checksum}_{address_type}"
    return address_key, address_record_by_field


def _build_secondary_address_entry(source_csv_row: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    secondary_address_by_field: dict[str, Any] = {
        "first_line": source_csv_row["Provider Secondary Practice Location Address- Address Line 1"],
        "second_line": source_csv_row["Provider Secondary Practice Location Address-  Address Line 2"],
        "city_name": source_csv_row.get("Provider Secondary Practice Location Address - City Name", "").upper(),
        "state_name": source_csv_row.get("Provider Secondary Practice Location Address - State Name", "").upper(),
        "postal_code": source_csv_row["Provider Secondary Practice Location Address - Postal Code"],
        "country_code": source_csv_row["Provider Secondary Practice Location Address - Country Code (If outside U.S.)"],
    }
    checksum = npi_facade().return_checksum(list(secondary_address_by_field.values()))
    secondary_address_by_field.update(
        {
            "checksum": checksum,
            "npi": int(source_csv_row["NPI"]),
            "type": "secondary",
            "telephone_number": source_csv_row["Provider Secondary Practice Location Address - Telephone Number"],
            "fax_number": source_csv_row["Provider Practice Location Address - Fax Number"],
            "date_added": pytz.utc.localize(datetime.datetime.now()),
        }
    )
    address_key = f"{secondary_address_by_field['npi']}_{checksum}_secondary"
    return address_key, secondary_address_by_field


def _collect_row_addresses(
    npi_source_row: dict[str, Any],
    taxonomy_array: list[int],
    npi_address_list_dict: dict[str, dict[str, Any]],
) -> None:
    for address_type, prefix in (
        ("primary", _PRIMARY_ADDRESS_PREFIX),
        ("mail", _MAILING_ADDRESS_PREFIX),
    ):
        built = _build_npi_address_entry(
            npi_source_row,
            taxonomy_array,
            address_type=address_type,
            prefix=prefix,
        )
        if built is not None:
            address_key, address_entry = built
            npi_address_list_dict[address_key] = address_entry


def _collect_row_taxonomies(
    npi_source_row: dict[str, Any],
    npi_csv_map_reverse: dict[str, str],
    npi_taxonomy_list_dict: dict[Any, dict[str, Any]],
) -> None:
    checksum_fn = npi_facade().return_checksum
    for i in range(1, 16):
        taxonomy_code = npi_source_row[f"Healthcare Provider Taxonomy Code_{i}"]
        if not taxonomy_code:
            break
        taxonomy_record_by_field: dict[str, Any] = {
            "npi": int(npi_source_row[npi_csv_map_reverse["npi"]]),
            "healthcare_provider_taxonomy_code": taxonomy_code,
            "provider_license_number": npi_source_row[f"Provider License Number_{i}"],
            "provider_license_number_state_code": npi_source_row[f"Provider License Number State Code_{i}"],
            "healthcare_provider_primary_taxonomy_switch": npi_source_row[
                f"Healthcare Provider Primary Taxonomy Switch_{i}"
            ],
        }
        checksum = checksum_fn(list(taxonomy_record_by_field.values()))
        taxonomy_record_by_field["checksum"] = checksum
        npi_taxonomy_list_dict[checksum] = taxonomy_record_by_field


def _collect_row_other_ids(
    npi_source_row: dict[str, Any],
    npi_csv_map_reverse: dict[str, str],
    npi_other_id_list_dict: dict[Any, dict[str, Any]],
) -> None:
    checksum_fn = npi_facade().return_checksum
    for i in range(1, 51):
        other_identifier = npi_source_row[f"Other Provider Identifier_{i}"]
        if not other_identifier:
            break
        identifier_record_by_field: dict[str, Any] = {
            "npi": int(npi_source_row[npi_csv_map_reverse["npi"]]),
            "other_provider_identifier": other_identifier,
            "other_provider_identifier_type_code": npi_source_row[f"Other Provider Identifier Type Code_{i}"],
            "other_provider_identifier_state": npi_source_row[f"Other Provider Identifier State_{i}"],
            "other_provider_identifier_issuer": npi_source_row[f"Other Provider Identifier Issuer_{i}"],
        }
        checksum = checksum_fn(list(identifier_record_by_field.values()))
        identifier_record_by_field["checksum"] = checksum
        npi_other_id_list_dict[checksum] = identifier_record_by_field


def _collect_row_taxonomy_groups(
    npi_source_row: dict[str, Any],
    npi_csv_map_reverse: dict[str, str],
    npi_taxonomy_group_list_dict: dict[Any, dict[str, Any]],
) -> None:
    checksum_fn = npi_facade().return_checksum
    for i in range(1, 16):
        taxonomy_group = npi_source_row[f"Healthcare Provider Taxonomy Group_{i}"]
        if not taxonomy_group:
            break
        group_record_by_field: dict[str, Any] = {
            "npi": int(npi_source_row[npi_csv_map_reverse["npi"]]),
            "healthcare_provider_taxonomy_group": taxonomy_group,
        }
        checksum = checksum_fn(list(group_record_by_field.values()))
        group_record_by_field["checksum"] = checksum
        npi_taxonomy_group_list_dict[checksum] = group_record_by_field


async def process_npi_chunk(ctx: dict[str, Any], task: dict[str, Any]) -> None:
    """Parse one NPPES CSV chunk and enqueue or persist normalized rows."""
    facade = npi_facade()
    redis = ctx["redis"]
    use_canonical_addresses = bool(facade.source_enabled("nppes"))
    taxonomy_int_code_map = task.get("taxonomy_int_code_map") or {}
    npi_csv_map = task["npi_csv_map"]
    npi_csv_map_reverse = task["npi_csv_map_reverse"]

    npi_obj_list: list[dict[str, Any]] = []
    npi_taxonomy_list_dict: dict[Any, dict[str, Any]] = {}
    npi_other_id_list_dict: dict[Any, dict[str, Any]] = {}
    npi_taxonomy_group_list_dict: dict[Any, dict[str, Any]] = {}
    npi_address_list_dict: dict[str, dict[str, Any]] = {}

    for npi_source_row in task["row_list"]:
        npi_obj_list.append(_npi_record_from_source_row(npi_source_row, npi_csv_map))
        taxonomy_array = _taxonomy_array_from_npi_row(npi_source_row, taxonomy_int_code_map)
        _collect_row_addresses(npi_source_row, taxonomy_array, npi_address_list_dict)
        _collect_row_taxonomies(npi_source_row, npi_csv_map_reverse, npi_taxonomy_list_dict)
        _collect_row_other_ids(npi_source_row, npi_csv_map_reverse, npi_other_id_list_dict)
        _collect_row_taxonomy_groups(npi_source_row, npi_csv_map_reverse, npi_taxonomy_group_list_dict)

    normalized_rows_by_kind = {
        "npi_obj_list": npi_obj_list,
        "npi_taxonomy_list": list(npi_taxonomy_list_dict.values()),
        "npi_other_id_list": list(npi_other_id_list_dict.values()),
        "npi_taxonomy_group_list": list(npi_taxonomy_group_list_dict.values()),
        "npi_address_list": _prepare_npi_address_rows(
            npi_address_list_dict.values(),
            canonical_enabled=use_canonical_addresses,
        ),
    }
    if task.get("direct"):
        await facade.save_npi_data(ctx, normalized_rows_by_kind)
        print(f"Processing.. {len(npi_obj_list)} rows directly")
    else:
        await redis.enqueue_job("save_npi_data", normalized_rows_by_kind, _queue_name=facade.NPI_QUEUE_NAME)


async def _prepare_npi_staging(import_date: str, db_schema: str) -> None:
    """Recreate every canonical NPI staging table for one import attempt."""
    facade = npi_facade()
    for model_class in facade._NPI_STAGING_CLASSES:
        staged_model = _npi_staging_model(model_class, import_date)
        await facade.db.status(f"DROP TABLE IF EXISTS {db_schema}.{staged_model.__main_table__}_{import_date};")
        await facade.db.create_table(staged_model.__table__, checkfirst=True)
        if (
            hasattr(staged_model, "__my_index_elements__")
            and staged_model.__my_index_elements__
            and not has_matching_primary_key(staged_model)
        ):
            await facade.db.status(
                f"CREATE UNIQUE INDEX {staged_model.__tablename__}_idx_primary ON "
                f"{db_schema}.{staged_model.__tablename__} "
                f"({', '.join(staged_model.__my_index_elements__)});"
            )
        for index in getattr(model_class, "__my_initial_indexes__", ()) or ():
            index_name = index.get("name", "_".join(index.get("index_elements")))
            using = f"USING {index['using']} " if index.get("using") else ""
            unique = " UNIQUE " if index.get("unique") else " "
            where = f" WHERE {index['where']} " if index.get("where") else ""
            await facade.db.status(
                f"CREATE{unique}INDEX IF NOT EXISTS "
                f"{staged_model.__tablename__}_idx_{index_name} ON "
                f"{db_schema}.{staged_model.__tablename__} {using}"
                f"({', '.join(index.get('index_elements'))}){where};"
            )


async def save_npi_data(ctx: dict[str, Any], task: dict[str, Any]) -> None:
    """Persist one normalized NPI payload into its staging models."""
    facade = npi_facade()
    import_date = ctx["import_date"]
    is_test_run = bool(ctx.get("context", {}).get("test_mode"))
    await facade.ensure_database(is_test_run)
    write_tasks = []
    for family_key in task:
        match family_key:
            case "npi_obj_list":
                staged = _npi_staging_model(NPIData, import_date)
                write_tasks.append(facade.push_objects(task["npi_obj_list"], staged, rewrite=True))
            case "npi_taxonomy_list":
                staged = _npi_staging_model(NPIDataTaxonomy, import_date)
                write_tasks.append(facade.push_objects(task["npi_taxonomy_list"], staged, rewrite=True))
            case "npi_other_id_list":
                staged = _npi_staging_model(NPIDataOtherIdentifier, import_date)
                unique_rows = list(
                    {
                        identifier_row["checksum"]: identifier_row for identifier_row in task["npi_other_id_list"]
                    }.values()
                )
                write_tasks.append(facade.push_objects(unique_rows, staged))
            case "npi_taxonomy_group_list":
                staged = _npi_staging_model(NPIDataTaxonomyGroup, import_date)
                write_tasks.append(facade.push_objects(task["npi_taxonomy_group_list"], staged, rewrite=True))
            case "npi_address_list":
                staged = _npi_staging_model(NPIAddress, import_date)
                write_tasks.append(facade.push_objects(task["npi_address_list"], staged, rewrite=True))
            case _:
                print("Some wrong key passed")
    for write_coro in write_tasks:
        await write_coro
