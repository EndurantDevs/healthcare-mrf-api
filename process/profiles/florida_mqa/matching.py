# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Florida MQA practitioner license indexing, conservative NPI matching, and record keys."""

from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from db.models import ProviderProfileProjection, db

from .compat import florida_override, florida_patched
from .constants import (
    _NON_ALNUM,
    _NON_WORD,
    _PROFESSION_DETAILS_BY_NAME,
    _PROFESSION_LICENSE_PREFIXES,
    _PROFESSION_TAXONOMY_PREFIXES,
)
from .parsing import _first
from .source_catalog import FloridaSource


@dataclass(frozen=True)
class RetainedSourceRecordInput:
    """Typed payload specification for one retained Florida MQA source row."""

    record_id: str
    run_id: str
    artifact_id: str
    source_key: str
    source_record_key: str
    profession_code: str | None
    license_id: str | None
    license_number: str | None
    raw_payload: Mapping[str, Any]
    normalized_payload: Mapping[str, Any]
    matched_npi: int | None
    match_status: str
    match_evidence: Mapping[str, Any]
    row_number: int


def _license_candidates(
    license_number: str,
    profession_code: str,
    rank_code: str = "",
) -> tuple[str, ...]:
    normalized = _NON_ALNUM.sub("", license_number.upper())
    if not normalized:
        return ()
    values = {normalized}
    if normalized.isdigit():
        normalized_rank = _NON_ALNUM.sub("", rank_code.upper())
        if normalized_rank and not normalized_rank.isdigit():
            values.add(f"{normalized_rank}{normalized}")
        for prefix in _PROFESSION_LICENSE_PREFIXES.get(profession_code, ()):
            values.add(f"{prefix}{normalized}")
    return tuple(sorted(values))


def _name_token(value: str) -> str:
    return _NON_WORD.sub("", value.lower())


def _person_name_parts(value: str) -> tuple[str, str]:
    """Return first/last names only when the source has an explicit comma form."""
    family, separator, given = value.partition(",")
    if not separator:
        return "", ""
    first_name = given.strip().split(" ", 1)[0]
    return first_name, family.strip()


def _profession_details(
    profession_name: str,
    discovered: Mapping[str, set[tuple[str, str]]] | None,
) -> tuple[str, str]:
    key = _name_token(profession_name)
    if discovered:
        candidates = discovered.get(key, set())
        if len(candidates) == 1:
            return next(iter(candidates))
    return _PROFESSION_DETAILS_BY_NAME.get(key, ("", ""))


def _canonical_match_row(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    profession_details: Mapping[str, set[tuple[str, str]]] | None = None,
) -> dict[str, str]:
    """Map source-specific identity fields into the conservative NPI matcher."""
    canonical_by_key = dict(source_row)
    profession_name = ""
    source_name = ""
    if profile_source.key == "administrative_complaints":
        profession_name = source_row.get("profession", "")
        source_name = source_row.get("respondent_name", "")
    elif profile_source.key == "pain_management_report":
        profession_name = source_row.get("reporting_phy_prof", "")
        source_name = source_row.get("reporting_phy_name", "")
        canonical_by_key["lic_nbr"] = source_row.get("reporting_phy_lic_nbr", "")
        canonical_by_key["license_number"] = canonical_by_key["lic_nbr"]
    elif profile_source.key == "pharmacy_pharmacist":
        profession_name = source_row.get("rltn_prof_nme", "")
        source_name = source_row.get("rltn_key_nme", "")
        canonical_by_key["lic_nbr"] = source_row.get("rltn_lic_nbr", "")
        canonical_by_key["license_number"] = canonical_by_key["lic_nbr"]
    elif profile_source.key in {"licensure_current", "licensure_all_statuses"}:
        profession_name = source_row.get("profession_name", "")
        canonical_by_key["rank_cde"] = source_row.get("rank_code", "")

    if profession_name:
        canonical_by_key["profession_name"] = profession_name
        profession_code, rank_code = florida_override("_profession_details", _profession_details)(
            profession_name,
            profession_details,
        )
        if profession_code:
            canonical_by_key["pro_cde"] = profession_code
        if rank_code:
            canonical_by_key["rank_cde"] = rank_code
    if source_name:
        first_name, last_name = florida_override("_person_name_parts", _person_name_parts)(source_name)
        if first_name and last_name:
            canonical_by_key["first_name"] = first_name
            canonical_by_key["last_name"] = last_name
    return canonical_by_key


def _is_name_compatible(source: Mapping[str, str], candidate: Mapping[str, Any]) -> bool:
    source_last = _name_token(_first(source, "last_name", "lname", "last_nm", "last_nme", "l_name"))
    source_first = _name_token(_first(source, "first_name", "fname", "first_nm", "frst_nme", "f_name"))
    if source_last and source_last != _name_token(str(candidate.get("last_name") or "")):
        return False
    if source_first:
        candidate_first = _name_token(str(candidate.get("first_name") or ""))
        if candidate_first and source_first[0] != candidate_first[0]:
            return False
    return True


def _is_taxonomy_compatible(profession_code: str, taxonomy_code: str) -> bool:
    prefixes = _PROFESSION_TAXONOMY_PREFIXES.get(profession_code)
    return not prefixes or taxonomy_code.startswith(prefixes)


async def _load_florida_license_index() -> dict[str, list[dict[str, Any]]]:
    database = florida_override("db", db)
    projection_model = florida_override("ProviderProfileProjection", ProviderProfileProjection)
    schema = projection_model.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    source_rows = await database.all(
        text(
            f"""
            SELECT t.npi, t.provider_license_number, t.healthcare_provider_taxonomy_code,
                   n.provider_first_name, n.provider_last_name
              FROM {schema}.npi_taxonomy AS t
              JOIN {schema}.npi AS n ON n.npi = t.npi
             WHERE UPPER(COALESCE(t.provider_license_number_state_code, '')) = 'FL'
               AND NULLIF(t.provider_license_number, '') IS NOT NULL
               AND n.entity_type_code = 1
            """
        )
    )
    operation_result: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for source_row in source_rows:
        mapping = source_row._mapping
        license_key = _NON_ALNUM.sub("", str(mapping["provider_license_number"]).upper())
        if license_key:
            operation_result[license_key].append(
                {
                    "npi": int(mapping["npi"]),
                    "taxonomy": str(mapping["healthcare_provider_taxonomy_code"] or ""),
                    "first_name": mapping["provider_first_name"],
                    "last_name": mapping["provider_last_name"],
                    "license_number": mapping["provider_license_number"],
                }
            )
    return operation_result


def _match_master(
    source_row: Mapping[str, str],
    license_index: Mapping[str, list[dict[str, Any]]],
) -> tuple[int | None, str, dict[str, Any]]:
    profession_code = _first(source_row, "pro_cde", "profession_code")
    rank_code = _first(source_row, "rank_cde", "rank_code", "profession_rank_code")
    license_number = _first(source_row, "lic_nbr", "license_number", "license_nbr")
    candidates_by_npi: dict[int, dict[str, Any]] = {}
    tested = florida_override("_license_candidates", _license_candidates)(license_number, profession_code, rank_code)
    taxonomy_compatible_fn = florida_override("_is_taxonomy_compatible", _is_taxonomy_compatible)
    name_compatible_fn = florida_override("_is_name_compatible", _is_name_compatible)
    for candidate_key in tested:
        for candidate in license_index.get(candidate_key, ()):
            if taxonomy_compatible_fn(profession_code, candidate["taxonomy"]):
                candidates_by_npi[candidate["npi"]] = candidate
    compatible_items = [
        candidate for candidate in candidates_by_npi.values() if name_compatible_fn(source_row, candidate)
    ]
    evidence_by_key = {
        "method": "exact_state_license_profession_name",
        "jurisdiction": "FL",
        "profession_code": profession_code or None,
        "rank_code": rank_code or None,
        "license_candidates": list(tested),
        "candidate_count": len(candidates_by_npi),
        "name_compatible_count": len(compatible_items),
    }
    if len(compatible_items) == 1:
        evidence_by_key["matched_license_number"] = compatible_items[0]["license_number"]
        evidence_by_key["taxonomy_code"] = compatible_items[0]["taxonomy"]
        return compatible_items[0]["npi"], "deterministic", evidence_by_key
    if candidates_by_npi and not compatible_items:
        return None, "identity_conflict", evidence_by_key
    if len(compatible_items) > 1:
        return None, "ambiguous", evidence_by_key
    return None, "unmatched", evidence_by_key


def _record_key(source: FloridaSource, row: Mapping[str, Any], row_number: int) -> str:
    parts = [
        source.key,
        _first(row, "pro_cde", "profession_code"),
        _first(row, "lic_id", "license_id"),
        _first(row, "rec_id", "record_id"),
    ]
    if not parts[-1]:
        source_fields_by_key = {
            field_name: field_value for field_name, field_value in row.items() if not field_name.startswith("_source_")
        }
        row_hash = hashlib.sha256(
            json.dumps(
                source_fields_by_key,
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        if row.get("_source_parse_quarantine"):
            return f"{source.key}:quarantine:{row_hash}:{row_number}"
        return f"{source.key}:row-sha256:{row_hash}"
    return ":".join(parts)


def _projectable_fact_npi(
    npi: int | None,
    match_status: str,
) -> int | None:
    """Facts without a deterministic NPI cannot appear in a provider profile."""
    if match_status != "deterministic" or npi is None:
        return None
    return int(npi)


def _profile_supplement_match(
    identity: tuple[int | None, str, str] | None,
    *,
    profession_code: str,
    license_id: str,
    only_matched: bool,
) -> tuple[int | None, str, dict[str, Any]] | None:
    """Retain supplemental rows even when the profile master has no join row."""
    if identity is None:
        if only_matched:
            return None
        return (
            None,
            "unmatched_master_identity",
            {
                "method": "profile_master_profession_license_id",
                "profession_code": profession_code,
                "license_id": license_id,
                "master_identity_found": False,
            },
        )
    npi, match_status, _license_number = identity
    return (
        npi,
        match_status,
        {
            "method": "profile_master_profession_license_id",
            "profession_code": profession_code,
            "license_id": license_id,
            "master_identity_found": True,
        },
    )


def build_retained_source_record(spec: RetainedSourceRecordInput) -> dict[str, Any]:
    """Retain rematch inputs even when no provider fact can be projected."""
    patched = florida_patched("_retained_source_record")
    if patched is not None:
        return patched(
            record_id=spec.record_id,
            run_id=spec.run_id,
            artifact_id=spec.artifact_id,
            source_key=spec.source_key,
            source_record_key=spec.source_record_key,
            profession_code=spec.profession_code,
            license_id=spec.license_id,
            license_number=spec.license_number,
            raw_payload=spec.raw_payload,
            normalized_payload=spec.normalized_payload,
            matched_npi=spec.matched_npi,
            match_status=spec.match_status,
            match_evidence=spec.match_evidence,
            row_number=spec.row_number,
        )
    return {
        "record_id": spec.record_id,
        "run_id": spec.run_id,
        "artifact_id": spec.artifact_id,
        "source_key": spec.source_key,
        "source_record_key": spec.source_record_key,
        "profession_code": spec.profession_code,
        "license_id": spec.license_id,
        "license_number": spec.license_number,
        "raw_payload": dict(spec.raw_payload),
        "normalized_payload": dict(spec.normalized_payload),
        "matched_npi": spec.matched_npi,
        "match_status": spec.match_status,
        "match_evidence": dict(spec.match_evidence),
        "row_number": spec.row_number,
    }
