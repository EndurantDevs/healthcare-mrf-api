# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scalar, text, geographic, JSON, and URL primitive normalization helpers."""

from __future__ import annotations

import datetime
import json
import math
import os
import re
import urllib.parse
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_override

__all__ = (
    "_append_unique",
    "_bool_from_seed",
    "_canonical_base",
    "_clean_text",
    "_format_coordinate",
    "_is_plausible_us_coordinate_pair",
    "_is_usable_coordinate_pair",
    "_json_object",
    "_mapping",
    "_normalize_country_code",
    "_normalize_fhir_position",
    "_normalize_import_id",
    "_normalize_state_code",
    "_normalize_state_name",
    "_now",
    "_parse_coordinate_number",
    "_profile_text",
    "_source_metadata",
    "_string_list",
    "_url_with_query_params",
)


def _now() -> datetime.datetime:
    return monolith_override("datetime", datetime).datetime.utcnow()


def _normalize_import_id(raw: str | None) -> str:
    raw = raw or os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return monolith_override("_now", _now)().strftime("%Y%m%d%H%M%S")


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _normalize_state_code(value: Any) -> str | None:
    text = monolith_override("_clean_text", _clean_text)(value)
    if not text:
        return None
    upper = text.upper()
    if re.fullmatch(r"[A-Z]{2}", upper):
        return upper
    if re.fullmatch(r"\d{1,2}", upper):
        return monolith_attr("US_STATE_FIPS_TO_ABBR").get(upper.zfill(2))
    return None


def _normalize_state_name(value: Any) -> str | None:
    text = monolith_override("_clean_text", _clean_text)(value)
    if not text:
        return None
    if re.fullmatch(r"\d{1,2}", text):
        return monolith_override("_normalize_state_code", _normalize_state_code)(text)
    return text


def _normalize_country_code(value: Any) -> str | None:
    text = monolith_override("_clean_text", _clean_text)(value)
    if not text:
        return None
    token = re.sub(r"[^A-Za-z0-9]+", "", text).upper()
    if token in {"US", "USA", "UNITEDSTATES", "UNITEDSTATESOFAMERICA", "840", "001"}:
        return "US"
    if re.fullmatch(r"[A-Z]{2}", token):
        return token
    return text.upper()


def _format_coordinate(value: float) -> str:
    return f"{value:.8f}".rstrip("0").rstrip(".")


def _is_plausible_us_coordinate_pair(latitude: float, longitude: float) -> bool:
    return (
        (24 <= latitude <= 50 and -125 <= longitude <= -66)
        or (51 <= latitude <= 72 and -180 <= longitude <= -129)
        or (18 <= latitude <= 23 and -161 <= longitude <= -154)
        or (17 <= latitude <= 19 and -68 <= longitude <= -64)
        or (13 <= latitude <= 16 and 144 <= longitude <= 146)
        or (-15 <= latitude <= -10 and -171 <= longitude <= -168)
    )


def _is_usable_coordinate_pair(latitude: float, longitude: float, country_code: str | None) -> bool:
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return False
    if abs(latitude) < 0.0000001 and abs(longitude) < 0.0000001:
        return False
    if not country_code or country_code == "US":
        return monolith_override("_is_plausible_us_coordinate_pair", _is_plausible_us_coordinate_pair)(
            latitude, longitude
        )
    return True


def _parse_coordinate_number(value: Any) -> float | None:
    text = monolith_override("_clean_text", _clean_text)(value)
    if not text:
        return None
    try:
        parsed = float(text)
    except TypeError, ValueError:
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _normalize_fhir_position(
    position: dict[str, Any],
    *,
    country_code: str | None,
) -> tuple[str | None, str | None]:
    parse_number = monolith_override("_parse_coordinate_number", _parse_coordinate_number)
    latitude = parse_number(position.get("latitude"))
    longitude = parse_number(position.get("longitude"))
    if latitude is None or longitude is None:
        return None, None

    candidates = [(latitude, longitude)]
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        candidates.extend((latitude / divisor, longitude / divisor) for divisor in (1_000_000, 10_000_000))

    is_usable = monolith_override("_is_usable_coordinate_pair", _is_usable_coordinate_pair)
    format_coord = monolith_override("_format_coordinate", _format_coordinate)
    for candidate_latitude, candidate_longitude in candidates:
        if is_usable(candidate_latitude, candidate_longitude, country_code):
            return format_coord(candidate_latitude), format_coord(candidate_longitude)
    return None, None


def _bool_from_seed(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y"}:
        return True
    if text in {"0", "false", "no", "n"}:
        return False
    return None


def _canonical_base(api_base: str | None) -> str | None:
    text = monolith_override("_clean_text", _clean_text)(api_base)
    if not text or text.upper() == "N/A":
        return None
    parsed = urllib.parse.urlsplit(text)
    if not parsed.scheme or not parsed.netloc:
        return text.rstrip("/")
    path = parsed.path.rstrip("/")
    return urllib.parse.urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), path, "", ""))


def _append_unique(values: list[str], value: str | None) -> None:
    if value and value not in values:
        values.append(value)


def _mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _source_metadata(source: dict[str, Any]) -> dict[str, Any]:
    return monolith_override("_json_object", _json_object)(source.get("metadata_json"))


def _url_with_query_params(url: str, query_params_by_name: dict[str, str] | None) -> str:
    if not query_params_by_name:
        return url
    parsed = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    query.extend((key, value) for key, value in query_params_by_name.items())
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(query), parsed.fragment)
    )


def _string_list(raw_values: Any) -> list[str]:
    clean_text = monolith_override("_clean_text", _clean_text)
    if raw_values is None:
        return []
    if isinstance(raw_values, str):
        raw_values = [raw_values]
    if not isinstance(raw_values, list):
        return []
    return [text for item in raw_values if (text := clean_text(item))]


def _profile_text(value: Any, *, max_length: int = 2048) -> str | None:
    text = monolith_override("_clean_text", _clean_text)(value)
    return text[:max_length] if text else None
