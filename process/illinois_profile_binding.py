# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Deterministic offline NPI binding and multi-tab fact assembly for Illinois IDFPR physicians."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from typing import Any

from process.illinois_profile_registry import REGISTRY_COLUMNS
from process.illinois_profile_roster import match_profile_indexed
from process.illinois_profile_rows import SCHEMA_VERSION, SOURCE_KEY
from process.illinois_profile_rows import parse_profile as parse_education_tab
from process.illinois_profile_tabs import (
    build_roster_license_fact,
    parse_certification_tab,
    parse_practice_tab,
)
from process.massachusetts_profile_rows import _hash
from process.provider_directory_profile import is_valid_npi

_LICENSE_RE = re.compile(r"036[0-9]{6}")


def _norm_name(value: str) -> str:
    return " ".join(value.split()).casefold()


def _is_matching_candidate(roster_identity: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    if (
        set(candidate) != REGISTRY_COLUMNS
        or type(candidate.get("npi")) is not int
        or not is_valid_npi(candidate["npi"])
        or type(candidate.get("joined_npi")) is not int
        or candidate["joined_npi"] != candidate["npi"]
        or type(candidate.get("taxonomy_occurrence_checksum")) is not int
        or type(candidate.get("entity_type_code")) is not int
        or candidate["entity_type_code"] != 1
        or not isinstance(candidate.get("taxonomy"), str)
        or not candidate["taxonomy"].strip()
        or candidate.get("joined_taxonomy_code") != candidate["taxonomy"]
        or candidate.get("taxonomy_grouping") != "Allopathic & Osteopathic Physicians"
    ):
        return False
    if _norm_name(candidate.get("suffix") or "") not in {"", "md", "do"}:
        return False
    for roster_field, registry_field in (
        ("first_name", "first_name"),
        ("middle", "middle_name"),
        ("last_name", "last_name"),
    ):
        reg_value = candidate.get(registry_field)
        if reg_value is None and registry_field == "middle_name":
            reg_value = ""
        if not isinstance(reg_value, str):
            return False
        if _norm_name(str(roster_identity.get(roster_field) or "")) != _norm_name(reg_value):
            return False
    return True


def decide_registry_binding(
    roster_identity: Mapping[str, Any],
    license_number: str,
    candidates: list[dict[str, Any]],
    *,
    snapshot_sha256: str,
) -> dict[str, Any]:
    """Bind one exact Illinois 036 license and legal name against IL registry occurrences."""
    if not _LICENSE_RE.fullmatch(license_number):
        raise ValueError("illinois_binding_license_invalid")
    exact_indexes = [
        idx
        for idx, cand in enumerate(candidates)
        if cand.get("license_state") == "IL" and (cand.get("license_number") or "").strip() == license_number
    ]
    exact_candidates = [candidates[idx] for idx in exact_indexes]
    decision_by_field = {
        "method": "exact_il_036_license_name_components",
        "status": "unmatched",
        "npi": None,
        "snapshot_sha256": snapshot_sha256,
        "exact_candidate_indexes": exact_indexes,
        "reason": "no_exact_il_license_candidates",
    }
    if not exact_candidates:
        return decision_by_field
    if any(
        not any(len(part) > 1 for part in re.findall(r"[^\W\d_]+", str(roster_identity.get(field) or "")))
        for field in ("first_name", "last_name")
    ):
        return {**decision_by_field, "status": "identity_conflict", "reason": "source_name_incomplete"}
    if not all(_is_matching_candidate(roster_identity, cand) for cand in exact_candidates):
        return {**decision_by_field, "status": "identity_conflict", "reason": "registry_identity_conflict"}
    npis = {cand["npi"] for cand in exact_candidates}
    if len(npis) != 1:
        return {**decision_by_field, "status": "ambiguous", "reason": "multiple_matching_npis"}
    return {
        **decision_by_field,
        "status": "deterministic",
        "npi": next(iter(npis)),
        "reason": "unique_exact_license_name",
    }


def _rebind_education_facts(
    source_record_by_field: Mapping[str, Any],
    edu_facts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    rebound_facts: list[dict[str, Any]] = []
    for fact in edu_facts:
        copied = copy.deepcopy(fact)
        logical_key = _hash(
            [
                source_record_by_field["source_record_key"],
                copied["category"],
                copied["source_json"]["source_path"],
                copied["value_json"],
            ]
        )
        copied["fact_id"] = _hash([source_record_by_field["record_id"], logical_key])
        copied["logical_fact_key"] = logical_key
        copied["source_record_id"] = source_record_by_field["record_id"]
        copied["npi"] = source_record_by_field["matched_npi"]
        copied["source_json"]["source_record_id"] = source_record_by_field["record_id"]
        rebound_facts.append(copied)
    return rebound_facts


def _attach_tab_captures(
    source_record_by_field: dict[str, Any],
    facts: list[dict[str, Any]],
    *,
    license_number: str,
    roster_index: Mapping[str, Any],
    tab_captures: Mapping[str, tuple[str, Mapping[str, Any]]],
) -> None:
    if "tab3" in tab_captures:
        edu_html, edu_evidence = tab_captures["tab3"]
        edu_rec, edu_facts = parse_education_tab(edu_html, evidence=edu_evidence)
        bridge3 = match_profile_indexed(edu_rec["normalized_payload"]["profile_identity"], roster_index)
        source_record_by_field["match_evidence"]["tab_bridges"]["tab3"] = {
            "status": bridge3["status"],
            "license_number": bridge3["license_number"],
        }
        if bridge3["status"] == "matched" and bridge3["license_number"] == license_number:
            source_record_by_field["raw_payload"]["tabs"]["tab3"] = edu_rec["raw_payload"]["profile"]
            facts.extend(_rebind_education_facts(source_record_by_field, edu_facts))
    for tab_key, parser_fn in (("tab1", parse_practice_tab), ("tab4", parse_certification_tab)):
        if tab_key not in tab_captures:
            continue
        tab_html, tab_evidence = tab_captures[tab_key]
        parsed_tab, tab_facts = parser_fn(tab_html, source_record=source_record_by_field, evidence=tab_evidence)
        bridge = match_profile_indexed(parsed_tab["identity"], roster_index)
        source_record_by_field["match_evidence"]["tab_bridges"][tab_key] = {
            "status": bridge["status"],
            "license_number": bridge["license_number"],
        }
        if bridge["status"] == "matched" and bridge["license_number"] == license_number:
            source_record_by_field["raw_payload"]["tabs"][tab_key] = parsed_tab
            facts.extend(tab_facts)


def bind_illinois_provider(
    roster_record: Mapping[str, Any],
    *,
    roster_index: Mapping[str, Any],
    candidates: list[dict[str, Any]],
    snapshot_sha256: str,
    roster_evidence: Mapping[str, Any],
    row_number: int,
    tab_captures: Mapping[str, tuple[str, Mapping[str, Any]]] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Assemble one bound Illinois source record and all verified public facts."""
    identity = roster_record["identity"]
    license_number = identity["license_number"]
    decision = decide_registry_binding(identity, license_number, candidates, snapshot_sha256=snapshot_sha256)
    record_key = f"{SOURCE_KEY}:{license_number}"
    source_record_by_field: dict[str, Any] = {
        "record_id": _hash([roster_evidence["run_id"], record_key]),
        "run_id": roster_evidence["run_id"],
        "artifact_id": roster_evidence["artifact_id"],
        "source_key": SOURCE_KEY,
        "source_record_key": record_key,
        "profession_code": "036",
        "license_id": license_number,
        "license_number": license_number,
        "raw_payload": {"roster_occurrences": copy.deepcopy(roster_record["originals"]), "tabs": {}},
        "normalized_payload": {
            "schema_version": SCHEMA_VERSION,
            "visibility": "public",
            "roster_identity": copy.deepcopy(identity),
            "quality_flags": [],
        },
        "matched_npi": decision["npi"],
        "match_status": decision["status"],
        "match_evidence": {"jurisdiction": "IL", "registry_binding": decision, "tab_bridges": {}},
        "row_number": row_number,
    }
    facts: list[dict[str, Any]] = [
        build_roster_license_fact(
            roster_record["originals"][0]["raw_payload"],
            source_record=source_record_by_field,
            evidence=roster_evidence,
        )
    ]
    if tab_captures:
        _attach_tab_captures(
            source_record_by_field,
            facts,
            license_number=license_number,
            roster_index=roster_index,
            tab_captures=tab_captures,
        )
    source_record_by_field["normalized_payload"]["quality_flags"] = sorted(
        {flag for fact in facts for flag in fact["source_json"].get("quality_flags", ())}
    )
    return source_record_by_field, facts
