# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CMS PUF attribute and rate-review archive readers for MRF initial bootstrapping."""

from __future__ import annotations

import datetime
import glob
import re
import tempfile
import zipfile
from pathlib import PurePath
from typing import Any

from aiocsv import AsyncDictReader
from aiofiles import open as async_text_open
from dateutil.parser import parse as parse_date

from process.cms_puf_catalog import cms_puf_entries
from process.ext.archive import unzip_plan_csv
from process.ext.utils import download_it_and_save, return_checksum
from process.importers.mrf_initial.compat import initial_override
from process.importers.mrf_initial.constants import TEST_UNKNOWN_STATE_ROWS, _coerce_plan_year

_STATE_ATTRIBUTE_FIELD_LABELS = (
    "STANDARD COMPONENT ID",
    "PLAN ID",
    "BUSINESS YEAR",
    "ISSUER ID",
    "STATE CODE",
    "PLAN MARKETING NAME",
    "URL FOR SUMMARY OF BENEFITS COVERAGE",
    "PLAN BROCHURE",
    "FORMULARY URL",
    "IMPORT DATE",
    "NETWORK ID",
    "ISSUER NAME",
)


def _transparency_zip_path(tmpdirname: str, file_idx: int, file: dict[str, Any]) -> str:
    year = re.sub(r"[^0-9A-Za-z_]+", "_", str(file.get("year") or file_idx)).strip("_")
    if not year:
        year = str(file_idx)
    return str(PurePath(str(tmpdirname), f"transparency_{file_idx}_{year}.zip"))


def _unknown_federal_plan_row(attribute_row: dict[str, Any]) -> dict[str, Any]:
    """Build one federal marketplace plan identity."""
    business_year = int(attribute_row["BusinessYear"])
    plan_id = attribute_row["StandardComponentId"]
    checksum_fn = initial_override("return_checksum", return_checksum)
    return {
        "plan_id": plan_id,
        "plan_id_type": "CMS-HIOS-PLAN-ID",
        "year": business_year,
        "issuer_id": int(attribute_row["IssuerId"]),
        "state": str(attribute_row["StateCode"]).upper(),
        "marketing_name": attribute_row["PlanMarketingName"],
        "summary_url": attribute_row["URLForSummaryofBenefitsCoverage"],
        "marketing_url": attribute_row["PlanBrochure"],
        "formulary_url": attribute_row["FormularyURL"],
        "plan_contact": "",
        "network": [attribute_row["NetworkId"]],
        "benefits": [],
        "last_updated_on": datetime.datetime.combine(
            parse_date(attribute_row["ImportDate"], fuzzy=True),
            datetime.datetime.min.time(),
        ),
        "checksum": checksum_fn([plan_id.lower(), business_year], crc=32),
    }


def _unknown_federal_issuer_row(attribute_row: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    """Build one federal marketplace issuer identity."""
    issuer_id = int(attribute_row["IssuerId"])
    issuer_name = attribute_row["IssuerMarketPlaceMarketingName"].strip()
    return issuer_id, {
        "state": str(attribute_row["StateCode"]).upper(),
        "issuer_id": issuer_id,
        "mrf_url": "",
        "data_contact_email": "",
        "issuer_marketing_name": "",
        "issuer_name": issuer_name or attribute_row["IssuerId"],
    }


async def _read_unknown_federal_attribute_file(
    source_url: str,
    plans_by_key: dict[str, dict[str, Any]],
    issuers_by_id: dict[int, dict[str, Any]],
    *,
    plan_year: int | None = None,
) -> None:
    """Merge one federal plan-attributes archive into identity maps."""
    download_fn = initial_override("download_it_and_save", download_it_and_save)
    unzip_csv_fn = initial_override("unzip_plan_csv", unzip_plan_csv)
    glob_mod = initial_override("glob", glob)
    with tempfile.TemporaryDirectory() as tmpdirname:
        archive_path = str(PurePath(str(tmpdirname), "attr.csv.zip"))
        await download_fn(source_url, archive_path)
        await unzip_csv_fn(archive_path, tmpdirname)
        csv_path = glob_mod.glob(f"{tmpdirname}/*.csv")[0]
        async with async_text_open(csv_path, encoding="utf-8-sig", newline="") as stream:
            async for attribute_row in AsyncDictReader(stream, delimiter=","):
                if plan_year is not None and _coerce_plan_year(attribute_row["BusinessYear"]) != plan_year:
                    continue
                if not attribute_row["StandardComponentId"] or not attribute_row["PlanId"]:
                    continue
                plan_key = f"{attribute_row['StandardComponentId']}_{attribute_row['BusinessYear']}"
                if plan_key in plans_by_key:
                    continue
                plans_by_key[plan_key] = _unknown_federal_plan_row(attribute_row)
                issuer_id, issuer_row = _unknown_federal_issuer_row(attribute_row)
                issuers_by_id[issuer_id] = issuer_row


async def _state_attribute_field_name_map(csv_path: str) -> dict[str, str]:
    """Resolve upper-case or camel-case state attributes headers."""
    field_name_map = {label: label for label in _STATE_ATTRIBUTE_FIELD_LABELS}
    async with async_text_open(csv_path, encoding="utf-8-sig", newline="") as stream:
        async for attribute_row in AsyncDictReader(stream, delimiter=","):
            if attribute_row.get("STANDARD COMPONENT ID") and attribute_row.get("PLAN ID"):
                continue
            return {label: "".join(word.capitalize() for word in label.split()) for label in field_name_map}
    return field_name_map


def _unknown_state_plan_row(
    attribute_row: dict[str, Any],
    field_name_map: dict[str, str],
    plan_id: str,
    business_year: Any,
) -> dict[str, Any]:
    """Build one state marketplace plan identity."""
    parsed_year = int(business_year)
    issuer_id = attribute_row.get(field_name_map["ISSUER ID"])
    if issuer_id is None:
        raise TypeError("Issuer ID is required")
    checksum_fn = initial_override("return_checksum", return_checksum)
    return {
        "plan_id": plan_id,
        "plan_id_type": "STATE-HIOS-PLAN-ID",
        "year": parsed_year,
        "issuer_id": int(issuer_id),
        "state": str(attribute_row.get(field_name_map["STATE CODE"])).upper(),
        "marketing_name": attribute_row.get(field_name_map["PLAN MARKETING NAME"]),
        "summary_url": attribute_row.get(field_name_map["URL FOR SUMMARY OF BENEFITS COVERAGE"]),
        "marketing_url": attribute_row.get(field_name_map["PLAN BROCHURE"]),
        "formulary_url": attribute_row.get(field_name_map["FORMULARY URL"]),
        "plan_contact": "",
        "network": [attribute_row.get(field_name_map["NETWORK ID"])],
        "benefits": [],
        "last_updated_on": datetime.datetime.combine(
            parse_date(attribute_row.get(field_name_map["IMPORT DATE"]), fuzzy=True),
            datetime.datetime.min.time(),
        ),
        "checksum": checksum_fn([plan_id.lower(), parsed_year], crc=32),
    }


def _unknown_state_issuer_row(
    attribute_row: dict[str, Any],
    field_name_map: dict[str, str],
) -> tuple[int, dict[str, Any]]:
    """Build one state marketplace issuer identity."""
    issuer_id = attribute_row.get(field_name_map["ISSUER ID"])
    if issuer_id is None:
        raise TypeError("Issuer ID is required")
    issuer_name = (attribute_row.get(field_name_map["ISSUER NAME"]) or "").strip()
    return int(issuer_id), {
        "state": str(attribute_row.get(field_name_map["STATE CODE"])).upper(),
        "issuer_id": int(issuer_id),
        "mrf_url": "",
        "data_contact_email": "",
        "issuer_marketing_name": "",
        "issuer_name": issuer_name or issuer_id,
    }


async def _read_unknown_state_attribute_file(
    source_url: str,
    plans_by_key: dict[str, dict[str, Any]],
    issuers_by_id: dict[int, dict[str, Any]],
    processed_rows: int,
    row_limit: int | None,
    *,
    plan_year: int | None = None,
) -> int:
    """Merge one state plan-attributes archive and return its bounded row count."""
    download_fn = initial_override("download_it_and_save", download_it_and_save)
    unzip_csv_fn = initial_override("unzip_plan_csv", unzip_plan_csv)
    glob_mod = initial_override("glob", glob)
    with tempfile.TemporaryDirectory() as tmpdirname:
        archive_path = str(PurePath(str(tmpdirname), "attr.csv.zip"))
        await download_fn(source_url, archive_path)
        await unzip_csv_fn(archive_path, tmpdirname, state=True)
        # Some state archives keep their CSVs in a folder; top-level matches still come first.
        csv_files = glob_mod.glob(f"{tmpdirname}/**/*Plans*.csv", recursive=True)
        csv_path = csv_files[0] if csv_files else glob_mod.glob(f"{tmpdirname}/**/*.csv", recursive=True)[0]
        field_name_map = await _state_attribute_field_name_map(csv_path)
        async with async_text_open(csv_path, encoding="utf-8-sig", newline="") as stream:
            async for attribute_row in AsyncDictReader(stream, delimiter=","):
                plan_id = attribute_row.get(field_name_map["STANDARD COMPONENT ID"])
                plan_identifier = attribute_row.get(field_name_map["PLAN ID"])
                business_year = attribute_row.get(field_name_map["BUSINESS YEAR"])
                if plan_year is not None and _coerce_plan_year(business_year) != plan_year:
                    continue
                if plan_id and plan_identifier:
                    continue
                if not plan_id or business_year is None:
                    continue
                plan_key = f"{plan_id.upper()}_{business_year}"
                if plan_key in plans_by_key:
                    continue
                plans_by_key[plan_key] = _unknown_state_plan_row(attribute_row, field_name_map, plan_id, business_year)
                issuer_id, issuer_row = _unknown_state_issuer_row(attribute_row, field_name_map)
                issuers_by_id[issuer_id] = issuer_row
                processed_rows += 1
                if row_limit and processed_rows >= row_limit:
                    break
    return processed_rows


async def import_unknown_state_issuers_data(
    test_mode: bool = False,
    *,
    plan_year: int | None = None,
) -> tuple[dict[int, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Import issuer and plan identities missing explicit state attribution."""
    plans_by_key: dict[str, dict[str, Any]] = {}
    issuers_by_id: dict[int, dict[str, Any]] = {}
    entries_fn = initial_override("cms_puf_entries", cms_puf_entries)
    read_federal_fn = initial_override("_read_unknown_federal_attribute_file", _read_unknown_federal_attribute_file)
    read_state_fn = initial_override("_read_unknown_state_attribute_file", _read_unknown_state_attribute_file)
    for catalog_entry in entries_fn("plan_attributes"):
        if plan_year is not None and _coerce_plan_year(catalog_entry["year"]) != plan_year:
            continue
        await read_federal_fn(catalog_entry["url"], plans_by_key, issuers_by_id, plan_year=plan_year)

    processed_rows = 0
    row_limit = initial_override("TEST_UNKNOWN_STATE_ROWS", TEST_UNKNOWN_STATE_ROWS) if test_mode else None
    for catalog_entry in entries_fn("state_plan_attributes"):
        if plan_year is not None and _coerce_plan_year(catalog_entry["year"]) != plan_year:
            continue
        processed_rows = await read_state_fn(
            catalog_entry["url"],
            plans_by_key,
            issuers_by_id,
            processed_rows,
            row_limit,
            plan_year=plan_year,
        )
        if row_limit and processed_rows >= row_limit:
            break
    return issuers_by_id, plans_by_key


async def _read_rate_review_issuer_names(
    csv_files: list[str],
    row_limit: int | None,
    *,
    plan_year: int | None = None,
) -> tuple[dict[int, dict[str, Any]], int]:
    issuers_by_id: dict[int, dict[str, Any]] = {}
    processed_rows = 0
    for csv_path in csv_files:
        async with async_text_open(csv_path, encoding="utf-8-sig", newline="") as afp:
            async for rate_row in AsyncDictReader(afp, delimiter=","):
                if (
                    plan_year is not None
                    and datetime.datetime.strptime(rate_row["EFF_DT"], "%m/%d/%Y").year != plan_year
                ):
                    continue
                issuers_by_id[int(rate_row["ISSUER_ID"])] = {
                    "state": str(rate_row["STATE"]).upper(),
                    "issuer_id": int(rate_row["ISSUER_ID"]),
                    "mrf_url": "",
                    "data_contact_email": "",
                    "issuer_marketing_name": "",
                    "issuer_name": (
                        rate_row["COMPANY"].strip() if rate_row["COMPANY"].strip() else rate_row["ISSUER_ID"]
                    ),
                }
                processed_rows += 1
                if row_limit and processed_rows >= row_limit:
                    return issuers_by_id, processed_rows
    return issuers_by_id, processed_rows


async def update_issuer_names_data(
    test_mode: bool = False,
    *,
    plan_year: int | None = None,
) -> dict[int, dict[str, Any]]:
    """Refresh issuer names from bounded federal rate-review sources."""
    issuers_by_id: dict[int, dict[str, Any]] = {}
    entries_fn = initial_override("cms_puf_entries", cms_puf_entries)
    download_fn = initial_override("download_it_and_save", download_it_and_save)
    glob_mod = initial_override("glob", glob)
    read_review_fn = initial_override("_read_rate_review_issuer_names", _read_rate_review_issuer_names)
    processed_rows = 0
    row_limit = initial_override("TEST_UNKNOWN_STATE_ROWS", TEST_UNKNOWN_STATE_ROWS) if test_mode else None
    for catalog_entry in entries_fn("rate_review"):
        if plan_year is not None and _coerce_plan_year(catalog_entry["year"]) != plan_year:
            continue
        with tempfile.TemporaryDirectory() as tmpdirname:
            tmp_filename = str(PurePath(str(tmpdirname), "some_file.zip"))
            await download_fn(catalog_entry["url"], tmp_filename)
            print(f"Trying to unpack1: {tmp_filename}")
            with zipfile.ZipFile(tmp_filename, "r") as zip_ref:
                zip_ref.extractall(tmpdirname)
            print(glob_mod.glob(f"{tmpdirname}/*PUF*.csv"))
            # Worksheet 1 has the issuer identifiers and filing effective dates; the other
            # worksheets repeat them and are not always UTF-8.
            csv_files = glob_mod.glob(f"{tmpdirname}/PUF_WKSH1_*.csv")
            if not csv_files:
                raise ValueError("Rate review archive is missing Worksheet 1")
            remaining_rows = row_limit - processed_rows if row_limit else None
            file_issuers, file_row_count = await read_review_fn(csv_files, remaining_rows, plan_year=plan_year)
            issuers_by_id.update(file_issuers)
            processed_rows += file_row_count
        if row_limit and processed_rows >= row_limit:
            break
    return issuers_by_id
