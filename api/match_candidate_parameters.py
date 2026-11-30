"""Validate provider match-candidate parameters shared by NPI routes."""

import math
import unicodedata
from typing import Any, Optional

import sanic.exceptions

from process.clinician_name_matching import parse_clinician_search_name

_MATCH_CANDIDATES_DEFAULT_LIMIT = 5
_MATCH_CANDIDATES_MAX_LIMIT = 50


def clinician_name_filter(args, entity_type):
    """Prepare a person name and reject incompatible organization queries."""
    getlist = getattr(args, "getlist", None)
    if getlist is not None and len(getlist("clinician_name")) > 1:
        raise sanic.exceptions.InvalidUsage("supply clinician_name once")
    raw = args.get("clinician_name")
    if raw is None:
        return None
    raw = raw.strip()
    if not raw or len(raw) > 160:
        raise sanic.exceptions.InvalidUsage("clinician_name must contain 1 to 160 characters")
    if any(unicodedata.category(char) == "Cc" for char in raw):
        raise sanic.exceptions.InvalidUsage("clinician_name cannot contain control characters")
    if entity_type == 2:
        raise sanic.exceptions.InvalidUsage("clinician_name requires an individual provider")
    name = parse_clinician_search_name(raw)
    if name is None:
        raise sanic.exceptions.InvalidUsage("clinician_name must contain a first and last name")
    return name


def _normalize_match_candidate_float(
    raw_value: Any,
    *,
    param_name: str,
    minimum: float,
    maximum: float,
) -> Optional[float]:
    if raw_value in (None, "", "null"):
        return None
    try:
        parsed = float(str(raw_value).strip())
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be a number") from exc
    if not math.isfinite(parsed) or parsed < minimum or parsed > maximum:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be between {minimum:g} and {maximum:g}")
    return parsed


def _normalize_match_candidate_limit(raw_value: Any) -> int:
    if raw_value in (None, "", "null"):
        return _MATCH_CANDIDATES_DEFAULT_LIMIT
    try:
        parsed = int(str(raw_value).strip())
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage("limit must be an integer") from exc
    if parsed < 1 or parsed > _MATCH_CANDIDATES_MAX_LIMIT:
        raise sanic.exceptions.InvalidUsage(f"limit must be between 1 and {_MATCH_CANDIDATES_MAX_LIMIT}")
    return parsed


def _normalize_match_candidate_entity_kind(raw_value: Any) -> Optional[int]:
    if raw_value in (None, "", "null"):
        return None
    entity_kind = str(raw_value).strip().lower()
    if entity_kind == "individual":
        return 1
    if entity_kind == "organization":
        return 2
    raise sanic.exceptions.InvalidUsage("entity_kind must be either individual or organization")


def _entity_kind_from_code(entity_type_code: Any) -> Optional[str]:
    if entity_type_code == 1:
        return "individual"
    if entity_type_code == 2:
        return "organization"
    return None


def _normalize_match_candidate_entity_type(raw_code: Any, raw_kind: Any) -> Optional[int]:
    entity_type_code: Optional[int] = None
    if raw_code not in (None, "", "null"):
        try:
            entity_type_code = int(str(raw_code).strip())
        except (TypeError, ValueError) as exc:
            raise sanic.exceptions.InvalidUsage(
                "entity_type_code must be either 1 (individual) or 2 (organization)"
            ) from exc
        if entity_type_code not in (1, 2):
            raise sanic.exceptions.InvalidUsage("entity_type_code must be either 1 (individual) or 2 (organization)")
    kind_code = _normalize_match_candidate_entity_kind(raw_kind)
    if entity_type_code is not None and kind_code is not None and entity_type_code != kind_code:
        raise sanic.exceptions.InvalidUsage("entity_kind and entity_type_code disagree")
    return entity_type_code if entity_type_code is not None else kind_code
