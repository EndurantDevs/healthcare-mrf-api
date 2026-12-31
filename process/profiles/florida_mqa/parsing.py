# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Row parsing, date/address normalization, and alignment repair for Florida MQA files."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import zipfile
from collections import deque
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path
from typing import Any

from .compat import florida_override
from .constants import _NON_WORD, _PROFILE_RAW_ONLY_FIELDS
from .source_catalog import FloridaSource
from .source_schemas import _LICENSE_STATUS_FIELDS


def _utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _header_sha256(header: Iterable[str]) -> str:
    """Hash the normalized ordered header used to validate a source."""
    return hashlib.sha256(
        json.dumps(
            list(header),
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()


def _snake(value: Any) -> str:
    return _NON_WORD.sub("_", str(value or "").strip().lower()).strip("_")


def _clean_row(row: Mapping[str, Any]) -> dict[str, str]:
    return {_snake(key): str(value or "").strip() for key, value in row.items() if key is not None and _snake(key)}


def _first(row: Mapping[str, str], *names: str) -> str:
    for name in names:
        value = row.get(name, "").strip()
        if value:
            return value
    return ""


def _human_display(source: FloridaSource, row: Mapping[str, str]) -> str:
    values: list[str] = []
    for field in source.label_fields:
        value = row.get(field, "").strip()
        if value and value not in values:
            values.append(value)
    if not values:
        values = [value for key, value in row.items() if value and key not in _PROFILE_RAW_ONLY_FIELDS][:3]
    suffix = " — ".join(values)
    return f"{source.title}: {suffix}" if suffix else source.title


def _without_empty(value: Mapping[str, Any]) -> dict[str, Any]:
    return {key: item for key, item in value.items() if item not in (None, "", [], {})}


def _normalize_source_date(value: str) -> tuple[str, str]:
    raw = value.strip()
    if not raw:
        return "", "unknown"
    if re.fullmatch(r"\d{4}", raw):
        return raw, "year"
    for date_format in (
        "%m/%d/%Y",
        "%m/%d/%Y %H:%M:%S",
        "%Y-%m-%d",
        "%Y%m%d",
        "%d-%b-%y",
        "%d-%b-%Y",
    ):
        try:
            return datetime.strptime(raw, date_format).date().isoformat(), "day"
        except ValueError:
            continue
    return raw, "source"


def _address_value(
    row: Mapping[str, str],
    *,
    prefix: str,
    location_type: str,
) -> dict[str, Any] | None:
    value = _without_empty(
        {
            "location_type": location_type,
            "address_line_1": row.get(f"{prefix}addr_line1", ""),
            "address_line_2": row.get(f"{prefix}addr_line2", ""),
            "address_line_3": row.get(f"{prefix}addr_line3", ""),
            "city": row.get(f"{prefix}addr_city", ""),
            "state": row.get(f"{prefix}addr_state", ""),
            "postal_code": row.get(f"{prefix}addr_zip", ""),
            "county": row.get(f"{prefix}cnty", ""),
        }
    )
    address_fields = (
        "address_line_1",
        "address_line_2",
        "address_line_3",
        "city",
        "state",
        "postal_code",
    )
    return value if any(value.get(field) for field in address_fields) else None


def _address_display(value: Mapping[str, Any]) -> str:
    labels_by_key = {
        "mailing": "Mailing address",
        "practice_primary": "Primary practice location",
        "practice_secondary_2": "Additional practice location",
        "practice_secondary_3": "Additional practice location",
    }
    address = ", ".join(
        str(value[field])
        for field in (
            "address_line_1",
            "address_line_2",
            "address_line_3",
            "city",
            "state",
            "postal_code",
        )
        if value.get(field)
    )
    location_types = value.get("location_types") or [value.get("location_type")]
    location_labels = [
        labels_by_key.get(str(location_type), "Provider location") for location_type in location_types if location_type
    ]
    label = " and ".join(dict.fromkeys(location_labels)) or "Provider location"
    return f"{label}: {address}" if address else label


def _data_stream(path: Path) -> Iterator[tuple[str, io.TextIOBase]]:
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as archive:
            for name in sorted(archive.namelist()):
                if name.endswith("/") or name.lower().endswith(".pdf"):
                    continue
                with archive.open(name) as raw:
                    yield name, io.TextIOWrapper(raw, encoding="latin-1", errors="replace", newline="")
        return
    with path.open("r", encoding="latin-1", errors="replace", newline="") as stream:
        yield path.name, stream


def _normalized_source_header(
    source: FloridaSource,
    raw_header: Iterable[str],
    *,
    artifact_name: str,
) -> list[str]:
    normalized_items = [_snake(field) for field in raw_header if field and _snake(field)]
    if not normalized_items:
        raise RuntimeError(f"florida_mqa_header_missing:{artifact_name}")
    if source.expected_fields and tuple(normalized_items) != source.expected_fields:
        raise RuntimeError(f"florida_mqa_schema_changed:{source.key}:expected_header")
    return normalized_items


def _artifact_header(path: Path, profile_source: FloridaSource) -> list[str]:
    data_stream = florida_override("_data_stream", _data_stream)
    normalized_source_header = florida_override("_normalized_source_header", _normalized_source_header)
    headers: list[list[str]] = []
    for _name, stream in data_stream(path):
        raw_header = stream.readline().rstrip("\r\n").split("|")
        if raw_header == [""]:
            raise RuntimeError(f"florida_mqa_header_missing:{path.name}")
        if not profile_source.has_header:
            if not profile_source.expected_fields:
                raise RuntimeError(f"florida_mqa_headerless_schema_missing:{profile_source.key}")
            if len(raw_header) != len(profile_source.expected_fields):
                raise RuntimeError(f"florida_mqa_row_changed:{profile_source.key}:1:{len(raw_header)}")
            headers.append(list(profile_source.expected_fields))
            continue
        if profile_source.key == "medical_cannabis_authorization" and len(raw_header) != len(
            profile_source.expected_fields
        ):
            raise RuntimeError(f"florida_mqa_cannabis_header_changed:{len(raw_header)}")
        normalized = normalized_source_header(
            profile_source,
            raw_header,
            artifact_name=path.name,
        )
        headers.append(normalized)
    if not headers:
        raise RuntimeError(f"florida_mqa_header_missing:{path.name}")
    if any(header != headers[0] for header in headers[1:]):
        raise RuntimeError(f"florida_mqa_archive_headers_inconsistent:{path.name}")
    return headers[0]


def _increment_parser_metric(
    parser_metrics: dict[str, Any] | None,
    name: str,
    count: int = 1,
) -> None:
    if parser_metrics is not None:
        parser_metrics[name] = int(parser_metrics.get(name) or 0) + count


def _physical_row_sha256(values: Iterable[str]) -> str:
    """Hash the exact decoded physical row, excluding its line terminator."""
    return hashlib.sha256("|".join(values).encode("latin-1")).hexdigest()


def _is_plausible_email(value: str) -> bool:
    return bool(
        re.fullmatch(
            r"[^@\s|]+@[^@\s|]+",
            value.strip(),
        )
    )


def _is_licensure_email_alignment_plausible(
    header: list[str],
    field_values: list[str],
    email_index: int,
) -> bool:
    """Validate location and suffix alignment around a split email."""
    expected_location_fields = (
        "mailing_address_state",
        "mailing_address_zipcode",
        "practice_location_address_state",
        "practice_location_address_zipcode",
    )
    if any(field not in header for field in expected_location_fields):
        return False
    location_values_by_key = {field: field_values[header.index(field)].strip() for field in expected_location_fields}
    suffix_values = field_values[email_index + 2 :]
    if len(suffix_values) != 5:
        return False
    _mod_codes, prescribe_items, dispensing_items, birth_year_range_items, other_license_items = (
        field_value.strip() for field_value in suffix_values
    )
    indicator_values = {"", "Y", "N"}
    return (
        all(
            not location_values_by_key[field] or bool(re.fullmatch(r"[A-Za-z]{2}", location_values_by_key[field]))
            for field in (
                "mailing_address_state",
                "practice_location_address_state",
            )
        )
        and all(
            not location_values_by_key[field]
            or bool(
                re.fullmatch(
                    r"\d{5}(?:-?\d{4})?",
                    location_values_by_key[field],
                )
            )
            for field in (
                "mailing_address_zipcode",
                "practice_location_address_zipcode",
            )
        )
        and prescribe_items.upper() in indicator_values
        and dispensing_items.upper() in indicator_values
        and other_license_items.upper() in indicator_values
        and bool(
            re.fullmatch(
                r"(?:|N/A|\d{2,3}\s*-\s*\d{2,3})",
                birth_year_range_items.upper(),
            )
        )
    )


def _license_status_continuation_values(
    header: list[str],
    physical_rows: list[tuple[int, list[str]]],
    *,
    artifact_member: str,
    parser_metrics: dict[str, Any] | None,
) -> tuple[list[str], dict[str, Any]] | None:
    """Recover the documented fixed-width license-name continuation record."""
    expected_fields = florida_override("_LICENSE_STATUS_FIELDS", _LICENSE_STATUS_FIELDS)
    if (
        header != list(expected_fields)
        or len(physical_rows) != 3
        or [len(field_values) for _, field_values in physical_rows] != [11, 5, 1]
    ):
        return None
    physical_lines = ["|".join(field_values) for _, field_values in physical_rows]
    if (
        any(len(line) != 125 for line in physical_lines)
        or not physical_rows[0][1][-1].strip()
        or physical_rows[2][1][0].strip()
    ):
        return None

    field_values = "".join(physical_lines).split("|")
    if len(field_values) != len(header):
        return None
    cleaned_items = [field_value.strip() for field_value in field_values]
    if (
        not re.fullmatch(r"\d{4}", cleaned_items[0])
        or not re.fullmatch(r"[A-Za-z0-9]{1,3}", cleaned_items[1])
        or not re.fullmatch(r"\d{1,12}", cleaned_items[2])
        or not cleaned_items[3]
        or not cleaned_items[4]
        or not cleaned_items[8]
        or not cleaned_items[10]
        or any(field_value.upper() not in {"", "Y", "N"} for field_value in cleaned_items[11:15])
    ):
        return None
    try:
        for field_value in cleaned_items[5:8]:
            datetime.strptime(field_value, "%m/%d/%Y")
    except ValueError:
        return None

    _increment_parser_metric(parser_metrics, "recovered_rows")
    _increment_parser_metric(parser_metrics, "continuation_physical_rows", 3)
    return field_values, {
        "kind": "wrapped_license_name_recovered",
        "artifact_member": artifact_member,
        "physical_row_numbers": [row_number for row_number, _ in physical_rows],
        "physical_field_counts": [len(row_values) for _, row_values in physical_rows],
        "physical_row_sha256": [_physical_row_sha256(row_values) for _, row_values in physical_rows],
        "logical_field_count": len(field_values),
    }


def _repair_pipe_value_alignment(
    profile_source: FloridaSource,
    header: list[str],
    field_values: list[str],
    *,
    physical_field_count: int,
    parser_metrics: dict[str, Any] | None,
) -> tuple[list[str], dict[str, Any] | None]:
    """Repair the two reviewed source-specific field alignment quirks."""
    repair_metadata_by_key: dict[str, Any] | None = None
    if (
        len(field_values) == len(header) + 1
        and profile_source.key == "profile_indicators"
        and header[-1:] == ["e_mail_addr"]
        and field_values[-2] == ""
    ):
        field_values = [*field_values[:-2], field_values[-1]]
        repair_metadata_by_key = {
            "kind": "shifted_raw_email_recovered",
            "field": "e_mail_addr",
            "physical_field_count": physical_field_count,
        }
        _increment_parser_metric(parser_metrics, "recovered_rows")
    if (
        len(field_values) == len(header) + 1
        and profile_source.key in {"licensure_current", "licensure_all_statuses"}
        and "email" in header
    ):
        email_index = header.index("email")
        email_values = field_values[email_index : email_index + 2]
        if all(
            _is_plausible_email(field_value) for field_value in email_values
        ) and _is_licensure_email_alignment_plausible(
            header,
            field_values,
            email_index,
        ):
            suffix_values = field_values[email_index + 2 :]
            field_values = [
                *field_values[:email_index],
                "|".join(email_values),
                *suffix_values,
            ]
            repair_metadata_by_key = {
                "kind": "embedded_delimiter_recovered",
                "field": "email",
                "physical_field_count": physical_field_count,
            }
            _increment_parser_metric(parser_metrics, "recovered_rows")
    return field_values, repair_metadata_by_key


def _normalized_pipe_values(
    profile_source: FloridaSource,
    header: list[str],
    field_values: list[str],
    *,
    row_number: int,
    artifact_member: str,
    parser_metrics: dict[str, Any] | None,
) -> tuple[list[str] | None, dict[str, Any] | None]:
    """Normalize only explicit source quirks; otherwise quarantine the row."""
    physical_field_count = len(field_values)
    physical_row_sha256 = _physical_row_sha256(field_values)
    trailing_empty_count = 0
    if len(field_values) > len(header) and field_values[-1] == "":
        field_values = field_values[:-1]
        trailing_empty_count = 1
    if trailing_empty_count:
        _increment_parser_metric(parser_metrics, "trailing_empty_rows")
        _increment_parser_metric(parser_metrics, "trailing_empty_fields", trailing_empty_count)

    field_values, repair_metadata_by_key = florida_override(
        "_repair_pipe_value_alignment", _repair_pipe_value_alignment
    )(
        profile_source,
        header,
        field_values,
        physical_field_count=physical_field_count,
        parser_metrics=parser_metrics,
    )

    if len(field_values) == len(header):
        return field_values, repair_metadata_by_key
    _increment_parser_metric(parser_metrics, "quarantined_rows")
    return None, {
        "kind": "field_count_mismatch",
        "source_key": profile_source.key,
        "artifact_member": artifact_member,
        "row_number": row_number,
        "physical_field_count": physical_field_count,
        "expected_field_count": len(header),
        "trailing_empty_fields": trailing_empty_count,
        "physical_row_sha256": physical_row_sha256,
    }


def _build_parsed_row(
    raw_field_names: list[str],
    physical_values: list[str],
    field_values: list[str] | None,
    parse_metadata: dict[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, str]]:
    if field_values is None:
        raw_row_by_key: dict[str, Any] = {
            "_physical_fields": physical_values,
            "_source_parse_metadata": parse_metadata,
        }
        cleaned_by_key = {
            "_source_parse_quarantine": "field_count_mismatch",
            "_physical_field_count": str(len(physical_values)),
        }
        return raw_row_by_key, cleaned_by_key
    raw_row_by_key = dict(zip(raw_field_names, field_values, strict=True))
    result_row_by_key: dict[str, Any] = dict(raw_row_by_key)
    if parse_metadata:
        result_row_by_key["_source_parse_metadata"] = parse_metadata
    cleaned_by_key = florida_override("_clean_row", _clean_row)(result_row_by_key)
    if parse_metadata:
        cleaned_by_key["_source_parse_repair"] = str(parse_metadata["kind"])
    return result_row_by_key, cleaned_by_key


def _iter_headerless_rows(
    stream: io.TextIOBase,
    profile_source: FloridaSource,
    artifact_member: str,
    parser_metrics: dict[str, Any] | None,
) -> Iterator[tuple[int, dict[str, Any], dict[str, str], list[str]]]:
    if not profile_source.expected_fields:
        raise RuntimeError(f"florida_mqa_headerless_schema_missing:{profile_source.key}")
    header_items = list(profile_source.expected_fields)
    reader = csv.reader(stream, delimiter="|", quoting=csv.QUOTE_NONE)
    pending_rows: deque[tuple[int, list[str]]] = deque()
    numbered_rows = iter(enumerate(reader, start=1))
    continuation_fn = florida_override("_license_status_continuation_values", _license_status_continuation_values)
    while True:
        try:
            row_number, physical_values = pending_rows.popleft() if pending_rows else next(numbered_rows)
        except StopIteration:
            return
        continuation: tuple[list[str], dict[str, Any]] | None = None
        if (
            profile_source.key == "license_status"
            and len(physical_values) == 11
            and len("|".join(physical_values)) == 125
        ):
            lookahead_items = list(islice(numbered_rows, 2))
            continuation = continuation_fn(
                header_items,
                [(row_number, physical_values), *lookahead_items],
                artifact_member=artifact_member,
                parser_metrics=parser_metrics,
            )
            if continuation is None:
                pending_rows.extend(lookahead_items)
        if continuation is not None:
            field_values: list[str] | None = continuation[0]
            parse_metadata: dict[str, Any] | None = continuation[1]
        else:
            field_values, parse_metadata = florida_override("_normalized_pipe_values", _normalized_pipe_values)(
                profile_source,
                header_items,
                list(physical_values),
                row_number=row_number,
                artifact_member=artifact_member,
                parser_metrics=parser_metrics,
            )
        raw_row_by_key, cleaned_by_key = _build_parsed_row(header_items, physical_values, field_values, parse_metadata)
        if any(cleaned_by_key.values()):
            yield row_number, raw_row_by_key, cleaned_by_key, header_items


def _iter_cannabis_rows(
    stream: io.TextIOBase,
    profile_source: FloridaSource,
    artifact_name: str,
) -> Iterator[tuple[int, dict[str, Any], dict[str, str], list[str]]]:
    normalized_source_header = florida_override("_normalized_source_header", _normalized_source_header)
    raw_header = stream.readline().rstrip("\r\n").split("|")
    header_items = normalized_source_header(profile_source, raw_header, artifact_name=artifact_name)
    if len(raw_header) != len(profile_source.expected_fields):
        raise RuntimeError(f"florida_mqa_cannabis_header_changed:{len(raw_header)}")
    for row_number, line in enumerate(stream, start=2):
        field_values = line.rstrip("\r\n").split("|", 14)
        if len(field_values) != 15:
            raise RuntimeError(f"florida_mqa_cannabis_row_changed:{row_number}:{len(field_values)}")
        raw_row_by_key: dict[str, Any] = dict(zip(raw_header, field_values, strict=True))
        cleaned_by_key = florida_override("_clean_row", _clean_row)(raw_row_by_key)
        if any(cleaned_by_key.values()):
            yield row_number, raw_row_by_key, cleaned_by_key, header_items


def _resolve_delimited_header(
    raw_header: list[str],
    profile_source: FloridaSource | None,
    artifact_name: str,
) -> tuple[FloridaSource, list[str], list[str]]:
    normalized_source_header = florida_override("_normalized_source_header", _normalized_source_header)
    header_items = (
        normalized_source_header(profile_source, raw_header, artifact_name=artifact_name)
        if profile_source is not None
        else [_snake(field) for field in raw_header if field and _snake(field)]
    )
    if not header_items:
        raise RuntimeError(f"florida_mqa_header_missing:{artifact_name}")
    active_source = profile_source or FloridaSource(
        key="untyped",
        path="",
        filename=artifact_name,
        category="",
        fact_type="",
        title="",
        label_fields=(),
        expected_fields=tuple(header_items),
    )
    raw_field_names = [field for field in raw_header if field and _snake(field)]
    return active_source, header_items, raw_field_names


def _iter_delimited_rows(
    stream: io.TextIOBase,
    profile_source: FloridaSource | None,
    artifact_name: str,
    artifact_member: str,
    parser_metrics: dict[str, Any] | None,
) -> tuple[FloridaSource, Iterator[tuple[int, dict[str, Any], dict[str, str], list[str]]]]:
    reader = csv.reader(stream, delimiter="|", quoting=csv.QUOTE_NONE)
    try:
        raw_header = next(reader)
    except StopIteration as exc:
        raise RuntimeError(f"florida_mqa_header_missing:{artifact_name}") from exc
    active_source, header_items, raw_field_names = _resolve_delimited_header(
        raw_header,
        profile_source,
        artifact_name,
    )

    def _row_generator() -> Iterator[tuple[int, dict[str, Any], dict[str, str], list[str]]]:
        for row_number, physical_values in enumerate(reader, start=2):
            field_values, parse_metadata = florida_override("_normalized_pipe_values", _normalized_pipe_values)(
                active_source,
                header_items,
                list(physical_values),
                row_number=row_number,
                artifact_member=artifact_member,
                parser_metrics=parser_metrics,
            )
            raw_row_by_key, cleaned_by_key = _build_parsed_row(
                raw_field_names,
                physical_values,
                field_values,
                parse_metadata,
            )
            if any(cleaned_by_key.values()):
                yield row_number, raw_row_by_key, cleaned_by_key, header_items

    return active_source, _row_generator()


def _iter_rows(
    path: Path,
    profile_source: FloridaSource | None = None,
    *,
    parser_metrics: dict[str, Any] | None = None,
) -> Iterator[tuple[int, dict[str, Any], dict[str, str], list[str]]]:
    """Yield normalized source rows together with retained parsing evidence."""
    data_stream = florida_override("_data_stream", _data_stream)
    active_source = profile_source
    for artifact_member, stream in data_stream(path):
        if active_source and not active_source.has_header:
            yield from _iter_headerless_rows(stream, active_source, artifact_member, parser_metrics)
            continue
        if active_source and active_source.key == "medical_cannabis_authorization":
            yield from _iter_cannabis_rows(stream, active_source, path.name)
            continue
        active_source, member_rows = _iter_delimited_rows(
            stream,
            active_source,
            path.name,
            artifact_member,
            parser_metrics,
        )
        yield from member_rows
