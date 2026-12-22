# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Compose independently published state assertions without replacing Florida."""

from __future__ import annotations

import copy
import json
import re
from collections import defaultdict
from collections.abc import Mapping

from sqlalchemy import text

from api.provider_education import _source_assertions
from api.provider_language_merge import _apply_provenance, _provenance_sets
from api.provider_profile_composer_parts import _empty_profile, _source_generation_ids
from db.models import (
    ProviderProfileFact,
    ProviderProfileImportRun,
    ProviderProfileSourcePublication,
    db,
)
from process.florida_mqa_profile import PROFILE_SCHEMA_VERSION, _profile_categories, _profile_item

MASSACHUSETTS_SOURCE_KEY = "massachusetts-borim"
KENTUCKY_SOURCE_KEY = "kentucky-kbml"
TN_SOURCE_KEY = "tennessee-tdh"
RI_SOURCE_KEY = "rhode-island-doh"
NYPP_SOURCE_KEY = "new-york-nypp"
NYSED_SOURCE_KEY = "new-york-nysed"
ILLINOIS_SOURCE_KEY = "illinois-idfpr"
TEXAS_SOURCE_KEY = "texas-tmb"
WASHINGTON_SOURCE_KEY = "washington-doh"
CONNECTICUT_SOURCE_KEY = "connecticut-dcp"
COLORADO_SOURCE_KEY = "colorado-dora"
VIRGINIA_SOURCE_KEY = "virginia-bom"
NEW_JERSEY_SOURCE_KEY = "new-jersey-njhcp"
MARYLAND_SOURCE_KEY = "maryland-mbp"
ALABAMA_SOURCE_KEY = "alabama-albme"
DELAWARE_SOURCE_KEY = "delaware-dpr"
OREGON_SOURCE_KEY = "oregon-omb"
KANSAS_SOURCE_KEY = "kansas-ksbha"
STATE_SOURCE_KEYS = (
    MASSACHUSETTS_SOURCE_KEY,
    KENTUCKY_SOURCE_KEY,
    TN_SOURCE_KEY,
    RI_SOURCE_KEY,
    NYPP_SOURCE_KEY,
    NYSED_SOURCE_KEY,
    ILLINOIS_SOURCE_KEY,
    TEXAS_SOURCE_KEY,
    WASHINGTON_SOURCE_KEY,
    CONNECTICUT_SOURCE_KEY,
    COLORADO_SOURCE_KEY,
    VIRGINIA_SOURCE_KEY,
    NEW_JERSEY_SOURCE_KEY,
    MARYLAND_SOURCE_KEY,
    ALABAMA_SOURCE_KEY,
    DELAWARE_SOURCE_KEY,
    OREGON_SOURCE_KEY,
    KANSAS_SOURCE_KEY,
)
SOURCE_FIELDS = (
    "source_key",
    "source_kind",
    "agency",
    "jurisdiction",
    "coverage_scope",
    "registry_generation",
)
KENTUCKY_SCHEMA_VERSION = "ky-kbml-profile/v1"
TN_SCHEMA_VERSION = "tn-tdh-profile/v1"
RI_SCHEMA_VERSION = "ri-doh-profile/v1"
ILLINOIS_SCHEMA_VERSION = "il-idfpr-profile/v1"
TEXAS_SCHEMA_VERSION = "tx-tmb-profile/v1"
WASHINGTON_SCHEMA_VERSION = "wa-doh-profile/v1"
CONNECTICUT_SCHEMA_VERSION = "ct-dcp-profile/v1"
COLORADO_SCHEMA_VERSION = "co-dora-profile/v1"
VIRGINIA_SCHEMA_VERSION = "va-bom-profile/v1"
NEW_JERSEY_SCHEMA_VERSION = "nj-njhcp-profile/v1"
MARYLAND_SCHEMA_VERSION = "md-mbp-profile/v1"
ALABAMA_SCHEMA_VERSION = "al-albme-profile/v1"
DELAWARE_SCHEMA_VERSION = "de-dpr-profile/v1"
OREGON_SCHEMA_VERSION = "oregon-omb/v1"
KANSAS_SCHEMA_VERSION = "kansas-ksbha/v1"
NEW_YORK_SOURCES = {
    NYPP_SOURCE_KEY: {
        "schema_version": "ny-nypp-education/v1",
        "agency": "New York State Department of Health",
        "fact_types": {
            "education": "education_history",
            "training": "postgraduate_training",
            "certifications": "board_certification",
        },
    },
    NYSED_SOURCE_KEY: {
        "schema_version": "ny-nysed-physician/v1",
        "agency": "New York State Education Department",
        "fact_types": {"education": "education_history", "licenses": "state_licensure_record"},
    },
}
STATE_FACT_TYPES = {
    KENTUCKY_SOURCE_KEY: frozenset(
        {
            ("education", "education_history"),
            ("specialties", "specialty"),
            ("services", "practice_type"),
        }
    ),
    TN_SOURCE_KEY: frozenset(
        {
            ("education", "education_history"),
            ("training", "other_training"),
            ("specialties", "specialty"),
        }
    ),
    RI_SOURCE_KEY: frozenset(
        {
            ("education", "education_history"),
            ("specialties", "specialty"),
            ("privileges", "staff_privilege"),
        }
    ),
    ILLINOIS_SOURCE_KEY: frozenset(
        {
            ("education", "education_history"),
            ("training", "postgraduate_training"),
            ("certifications", "board_certification"),
            ("privileges", "staff_privilege"),
            ("languages", "language"),
            ("licenses", "state_licensure_record"),
        }
    ),
    TEXAS_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("locations", "provider_address"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    WASHINGTON_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    CONNECTICUT_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("locations", "provider_address"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    COLORADO_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("specialties", "specialty"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    VIRGINIA_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("education", "education_history"),
            ("training", "postgraduate_training"),
            ("certifications", "board_certification"),
            ("privileges", "staff_privilege"),
            ("specialties", "specialty"),
            ("professional_experience", "years_of_practice"),
            ("academic_appointments", "faculty_appointment"),
            ("publications", "publication"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    NEW_JERSEY_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("education", "education_history"),
            ("training", "postgraduate_training"),
            ("certifications", "board_certification"),
            ("specialties", "specialty"),
            ("languages", "language"),
            ("privileges", "staff_privilege"),
            ("academic_appointments", "faculty_appointment"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    MARYLAND_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("licenses", "other_state_license"),
            ("locations", "provider_address"),
            ("education", "education_history"),
            ("training", "postgraduate_training"),
            ("certifications", "board_certification"),
            ("specialties", "specialty"),
            ("privileges", "staff_privilege"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    ALABAMA_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("education", "education_history"),
            ("specialties", "specialty"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    DELAWARE_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("locations", "provider_address"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    OREGON_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("demographics", "administrative_gender"),
            ("locations", "provider_address"),
            ("education", "education_history"),
            ("training", "postgraduate_training"),
            ("specialties", "specialty"),
            ("languages", "language"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    KANSAS_SOURCE_KEY: frozenset(
        {
            ("licenses", "state_licensure_record"),
            ("licenses", "secondary_state_license"),
            ("locations", "provider_address"),
            ("education", "education_history"),
            ("specialties", "specialty"),
            ("regulatory_actions", "disciplinary_action"),
        }
    ),
    **{source_key: frozenset(source["fact_types"].items()) for source_key, source in NEW_YORK_SOURCES.items()},
}
SOURCE_CONTEXT = {
    MASSACHUSETTS_SOURCE_KEY: (
        "Massachusetts education and training are source-reported. Missing training dates do not establish "
        "current enrollment or completion; no clinical experience is inferred."
    ),
    KENTUCKY_SOURCE_KEY: (
        "Kentucky medical school and graduation year are source-reported. "
        "No postgraduate training, current enrollment or clinical experience is inferred."
    ),
    TN_SOURCE_KEY: (
        "Tennessee education, training and specialties are source-reported. Missing training dates do not establish "
        "current enrollment or completion; clinical experience and board certification are not inferred."
    ),
    RI_SOURCE_KEY: (
        "Rhode Island medical education, specialties and hospital staff privileges are source-reported. "
        "Training, clinical experience, board certification and current hospital employment are not inferred."
    ),
    NYPP_SOURCE_KEY: (
        "New York physician profile education, training and certifications are source-reported. "
        "Missing dates do not establish current enrollment, completion or certification validity; "
        "degrees and clinical experience are not inferred. Coverage follows supported NPPES-derived license roots."
    ),
    NYSED_SOURCE_KEY: (
        "New York education and license registration details are source-reported. Registration dates do not "
        "establish clinical experience, current practice or license expiration; degrees are not inferred. "
        "Coverage follows supported NPPES-derived license roots."
    ),
    ILLINOIS_SOURCE_KEY: (
        "Illinois physician licensing, medical education, postgraduate training, board certifications, "
        "hospital affiliations and spoken languages are source-reported from IDFPR public records. "
        "Missing dates do not establish current enrollment, completion, privileges or certification validity."
    ),
    TEXAS_SOURCE_KEY: (
        "Texas physician and physician-in-training license registration details and practice locations are "
        "source-reported from Texas Medical Board public records. Board certifications, training details, "
        "hospital privileges and clinical experience are not inferred."
    ),
    WASHINGTON_SOURCE_KEY: (
        "Washington physician and training license registration details are source-reported from Washington State "
        "Department of Health public credential records. Board certifications, hospital privileges and clinical "
        "experience are not inferred."
    ),
    CONNECTICUT_SOURCE_KEY: (
        "Connecticut physician and resident license registration details and practice addresses are source-reported "
        "from State of Connecticut public credential records. Board certifications, hospital privileges and clinical "
        "experience are not inferred."
    ),
    COLORADO_SOURCE_KEY: (
        "Colorado physician, compact, and training license registration details and self-reported specialties are "
        "source-reported from Colorado DORA public credential records. Board certifications, hospital privileges "
        "and clinical experience are not inferred."
    ),
    VIRGINIA_SOURCE_KEY: (
        "Virginia Board of Medicine license details are board-maintained; medical education, postgraduate training, "
        "board certifications, hospital affiliations, clinical practice years, academic appointments and publications "
        "are licensee self-reported as of their section update dates and are not independently verified by the Board."
    ),
    NEW_JERSEY_SOURCE_KEY: (
        "New Jersey Health Care Profile license and board certification details come from official NJ Division of "
        "Consumer Affairs records; spoken languages, hospital privileges and faculty appointments are practitioner "
        "self-reported and not independently verified by the Board."
    ),
    MARYLAND_SOURCE_KEY: (
        "Maryland Board of Physicians license details are board-maintained; medical education, postgraduate training, "
        "board certifications, practice areas, out-of-state licenses and hospital privileges are licensee self-reported "
        "and not independently verified by the Board. Missing training dates do not establish completion."
    ),
    ALABAMA_SOURCE_KEY: (
        "Alabama physician license details and medical education are source-reported from Alabama Board of Medical "
        "Examiners public roster records; specialties are self-reported. Board certifications, postgraduate training, "
        "hospital privileges and clinical experience are not inferred."
    ),
    DELAWARE_SOURCE_KEY: (
        "Delaware physician and ACGME training license registration details and practice locations are "
        "source-reported from Delaware Division of Professional Regulation public credential records. "
        "Board certifications, hospital privileges and clinical experience are not inferred."
    ),
    OREGON_SOURCE_KEY: (
        "Oregon Medical Board license details, medical education and postgraduate training are primary-source "
        "verified by the Board; specialties and spoken languages are licensee self-reported and do not establish "
        "specialty board certification or current hospital privileges."
    ),
    KANSAS_SOURCE_KEY: (
        "Kansas State Board of Healing Arts license details and medical education come from public KSBHA records; "
        "practice specialties are self-reported and not independently verified by the Board. Board certifications, "
        "postgraduate training and hospital privileges are not inferred."
    ),
    "cms-npd": (
        "CMS National Provider Directory roles, locations, endpoints, plans, networks, credentials and licenses are "
        "directory-reported. Inactive and ended roles are omitted; participation and patient acceptance are not "
        "independently verified."
    ),
    "cms-facility-affiliation": (
        "CMS Medicare facility affiliations are derived from Medicare claims and enrollment filings and reflect "
        "historical billing relationships, not guaranteed current hospital admitting privileges."
    ),
}


async def fetch_additional_state_profile_projections(npi: int) -> list[dict]:
    """Read state publication pointers, runs and facts in one database snapshot."""
    schema = ProviderProfileSourcePublication.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    table_by_role = {
        "publication": f"{schema}.{ProviderProfileSourcePublication.__tablename__}",
        "run": f"{schema}.{ProviderProfileImportRun.__tablename__}",
        "fact": f"{schema}.{ProviderProfileFact.__tablename__}",
    }
    if not await db.scalar(
        text(
            "SELECT to_regclass(:publication) IS NOT NULL "
            "AND to_regclass(:run) IS NOT NULL AND to_regclass(:fact) IS NOT NULL"
        ),
        **table_by_role,
    ):
        return []
    fact_rows = await db.all(
        text(f"""
        SELECT publication.source_key AS publication_source_key,
               publication.current_run_id AS generation_id,
               publication.published_at AS source_published_at,
               run.status AS run_status, run.schema_version AS run_schema_version, run.jurisdiction AS run_jurisdiction,
               run.source_manifest, fact.*
          FROM {table_by_role["publication"]} publication
          JOIN {table_by_role["run"]} run ON run.run_id = publication.current_run_id
                                  AND run.source_key = publication.source_key
          LEFT JOIN {table_by_role["fact"]} fact ON fact.run_id = publication.current_run_id
                                         AND fact.npi = :npi
         WHERE publication.source_key = ANY(CAST(:source_keys AS text[]))
         ORDER BY publication.source_key, fact.fact_id
    """),
        npi=npi,
        source_keys=list(STATE_SOURCE_KEYS),
    )
    rows_by_source = defaultdict(list)
    for fact_row in fact_rows:
        rows_by_source[fact_row._mapping["publication_source_key"]].append(fact_row._mapping)
    projections = []
    for source_key in STATE_SOURCE_KEYS:
        if rows_by_source[source_key]:
            projection = _state_projection(npi, rows_by_source[source_key], source_key=source_key)
            if projection is not None:
                projections.append(projection)
    return projections


def _state_projection(npi: int, fact_rows: list[Mapping], *, source_key: str = MASSACHUSETTS_SOURCE_KEY) -> dict | None:
    """Keep public assertion references separate from their parent profile record."""
    generation_ids = {fact_row["generation_id"] for fact_row in fact_rows}
    if len(generation_ids) != 1 or any(fact_row["run_status"] != "completed" for fact_row in fact_rows):
        raise RuntimeError("state_profile_publication_invalid")
    generation_id = next(iter(generation_ids))
    manifest = fact_rows[0]["source_manifest"]
    descriptor = manifest["source"]
    if (
        source_key not in STATE_SOURCE_KEYS
        or descriptor["source_key"] != source_key
        or descriptor["source_kind"] != "state_regulator"
    ):
        raise RuntimeError("state_profile_source_mismatch")
    loaded_categories = set(manifest["categories"])
    _validate_state_publication(fact_rows, descriptor, manifest["categories"])
    source_by_field = {field: descriptor[field] for field in SOURCE_FIELDS}
    grouped = defaultdict(dict)
    evidence_records = []
    for fact in fact_rows:
        if (
            not fact.get("fact_id")
            or fact["sensitive"]
            or not fact["public_default"]
            or fact["availability"] != "available"
        ):
            continue
        if fact["category"] not in loaded_categories:
            raise RuntimeError("state_profile_categories_invalid")
        _validate_state_fact(npi, generation_id, source_key, fact)
        evidence = fact["source_json"]
        # A profile contains many facts; page evidence must identify each assertion.
        public_record_id = f"{source_by_field['source_key']}:{fact['fact_id']}"
        profile_item = _profile_item({**fact, "source_record_id": public_record_id})
        profile_item["source_ids"] = [source_by_field["source_key"]]
        profile_item["quality_flags"] = list(evidence.get("quality_flags") or [])
        profile_item = _source_assertions(profile_item)
        grouped[fact["category"]][fact["fact_id"]] = profile_item
        evidence_records.append(
            {
                **copy.deepcopy(evidence),
                "source_record_id": public_record_id,
                "profile_source_record_id": fact["source_record_id"],
                "fact_id": fact["fact_id"],
            }
        )
    if not evidence_records:
        return None
    return {
        "generation_id": generation_id,
        "source": source_by_field,
        "categories": _profile_categories(grouped, loaded_categories),
        "evidence": {
            "schema_version": PROFILE_SCHEMA_VERSION,
            "npi": npi,
            "generation_id": generation_id,
            "records": evidence_records,
        },
    }


def _validate_state_fact(npi: int, generation_id: str, source_key: str, fact: Mapping) -> None:
    """Bind one served assertion to its source and existing source-specific policy."""
    evidence = fact["source_json"]
    if evidence["source_key"] != source_key or evidence["source_record_id"] != fact["source_record_id"]:
        raise RuntimeError("state_profile_source_mismatch")
    if source_key in NEW_YORK_SOURCES:
        _validate_new_york_fact(npi, generation_id, fact, source_key)
        return
    validator_by_source = {
        KENTUCKY_SOURCE_KEY: _validate_kentucky_fact,
        TN_SOURCE_KEY: _validate_tennessee_fact,
        RI_SOURCE_KEY: _validate_rhode_island_fact,
        ILLINOIS_SOURCE_KEY: _validate_illinois_fact,
        TEXAS_SOURCE_KEY: _validate_texas_fact,
        WASHINGTON_SOURCE_KEY: _validate_washington_fact,
        CONNECTICUT_SOURCE_KEY: _validate_connecticut_fact,
        COLORADO_SOURCE_KEY: _validate_colorado_fact,
        VIRGINIA_SOURCE_KEY: _validate_virginia_fact,
        NEW_JERSEY_SOURCE_KEY: _validate_new_jersey_fact,
        MARYLAND_SOURCE_KEY: _validate_maryland_fact,
        ALABAMA_SOURCE_KEY: _validate_alabama_fact,
        DELAWARE_SOURCE_KEY: _validate_delaware_fact,
        OREGON_SOURCE_KEY: _validate_oregon_fact,
        KANSAS_SOURCE_KEY: _validate_kansas_fact,
    }
    validator = validator_by_source.get(source_key)
    if validator is not None:
        validator(npi, generation_id, fact)


def _validate_state_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Apply the publication scope required by the source's projection."""
    source_key = descriptor["source_key"]
    if source_key in NEW_YORK_SOURCES:
        _validate_new_york_publication(fact_rows, descriptor, categories, source_key)
        return
    validator_by_source = {
        KENTUCKY_SOURCE_KEY: _validate_kentucky_publication,
        TN_SOURCE_KEY: _validate_tennessee_publication,
        RI_SOURCE_KEY: _validate_rhode_island_publication,
        ILLINOIS_SOURCE_KEY: _validate_illinois_publication,
        TEXAS_SOURCE_KEY: _validate_texas_publication,
        WASHINGTON_SOURCE_KEY: _validate_washington_publication,
        CONNECTICUT_SOURCE_KEY: _validate_connecticut_publication,
        COLORADO_SOURCE_KEY: _validate_colorado_publication,
        VIRGINIA_SOURCE_KEY: _validate_virginia_publication,
        NEW_JERSEY_SOURCE_KEY: _validate_new_jersey_publication,
        MARYLAND_SOURCE_KEY: _validate_maryland_publication,
        ALABAMA_SOURCE_KEY: _validate_alabama_publication,
        DELAWARE_SOURCE_KEY: _validate_delaware_publication,
        OREGON_SOURCE_KEY: _validate_oregon_publication,
        KANSAS_SOURCE_KEY: _validate_kansas_publication,
    }
    validator = validator_by_source.get(source_key)
    if validator is not None:
        validator(fact_rows, descriptor, categories)
        return
    if not set(categories) <= {"education", "training", "certifications", "specialties", "privileges", "languages"}:
        raise RuntimeError("state_profile_categories_invalid")


def _validate_kentucky_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Kentucky to one exact legacy or expanded profile scope."""
    if categories not in (["education"], ["education", "specialties", "services"]):
        raise RuntimeError("state_profile_categories_invalid")
    if (
        descriptor.get("agency") != "Kentucky Board of Medical Licensure"
        or descriptor.get("jurisdiction") != "KY"
        or any(fact_row.get("run_schema_version") != KENTUCKY_SCHEMA_VERSION for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != "KY" for fact_row in fact_rows)
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_kentucky_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep Kentucky evidence attached to the selected provider, generation and fact type."""
    if (fact["category"], fact["fact_type"]) not in STATE_FACT_TYPES[KENTUCKY_SOURCE_KEY]:
        raise RuntimeError("state_profile_categories_invalid")
    if fact["run_id"] != generation_id or fact["npi"] != npi:
        raise RuntimeError("state_profile_publication_invalid")
    evidence = fact["source_json"]
    if (
        evidence.get("schema_version") != KENTUCKY_SCHEMA_VERSION
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != "Kentucky Board of Medical Licensure"
        or evidence.get("jurisdiction") != "KY"
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_tennessee_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Tennessee's complete report scope to its exact registry snapshot."""
    if categories != ["education", "training", "specialties"]:
        raise RuntimeError("state_profile_categories_invalid")
    snapshot_sha256 = fact_rows[0]["source_manifest"].get("snapshot_sha256")
    if (
        descriptor.get("agency") != "Tennessee Department of Health"
        or descriptor.get("jurisdiction") != "TN"
        or descriptor.get("coverage_scope") != "regular_md_do_all_ranks_statuses_locations"
        or not isinstance(snapshot_sha256, str)
        or not re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256)
        or descriptor.get("registry_generation") != snapshot_sha256
        or any(fact_row.get("publication_source_key") != TN_SOURCE_KEY for fact_row in fact_rows)
        or any(fact_row.get("run_schema_version") != TN_SCHEMA_VERSION for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != "TN" for fact_row in fact_rows)
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_tennessee_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each Tennessee assertion attached to its provider and published generation."""
    if (fact["category"], fact["fact_type"]) not in STATE_FACT_TYPES[TN_SOURCE_KEY]:
        raise RuntimeError("state_profile_categories_invalid")
    if fact["run_id"] != generation_id or fact["npi"] != npi:
        raise RuntimeError("state_profile_publication_invalid")
    evidence = fact["source_json"]
    if (
        evidence.get("schema_version") != TN_SCHEMA_VERSION
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != "Tennessee Department of Health"
        or evidence.get("jurisdiction") != "TN"
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_rhode_island_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Rhode Island's full active physician scope to its retained registry."""
    if categories != ["education", "specialties", "privileges"]:
        raise RuntimeError("state_profile_categories_invalid")
    manifest = fact_rows[0]["source_manifest"]
    snapshot_sha256 = manifest.get("snapshot_sha256")
    if (
        descriptor.get("agency") != "Rhode Island Department of Health"
        or descriptor.get("jurisdiction") != "RI"
        or descriptor.get("coverage_scope") != "active_md_do_excluding_limited_volunteer"
        or not isinstance(snapshot_sha256, str)
        or not re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256)
        or descriptor.get("registry_generation") != snapshot_sha256
        or manifest.get("license_types") != ["MD", "DO"]
        or manifest.get("max_providers", "missing") is not None
        or manifest.get("resume_from", "missing") is not None
        or any(fact_row.get("publication_source_key") != RI_SOURCE_KEY for fact_row in fact_rows)
        or any(fact_row.get("run_schema_version") != RI_SCHEMA_VERSION for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != "RI" for fact_row in fact_rows)
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_rhode_island_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each Rhode Island fact attached to its provider and published generation."""
    if (fact["category"], fact["fact_type"]) not in STATE_FACT_TYPES[RI_SOURCE_KEY]:
        raise RuntimeError("state_profile_categories_invalid")
    if fact["run_id"] != generation_id or fact["npi"] != npi:
        raise RuntimeError("state_profile_publication_invalid")
    evidence = fact["source_json"]
    if (
        evidence.get("schema_version") != RI_SCHEMA_VERSION
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != "Rhode Island Department of Health"
        or evidence.get("jurisdiction") != "RI"
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_illinois_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Illinois IDFPR publications to their declared active-physician scope."""
    allowed_categories = {"education", "training", "certifications", "privileges", "languages", "licenses"}
    if not categories or not set(categories) <= allowed_categories:
        raise RuntimeError("state_profile_categories_invalid")
    snapshot_sha256 = fact_rows[0]["source_manifest"].get("snapshot_sha256")
    if (
        descriptor.get("agency") != "Illinois Department of Financial and Professional Regulation"
        or descriptor.get("jurisdiction") != "IL"
        or not isinstance(snapshot_sha256, str)
        or not re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256)
        or descriptor.get("registry_generation") != snapshot_sha256
        or any(fact_row.get("publication_source_key") != ILLINOIS_SOURCE_KEY for fact_row in fact_rows)
        or any(fact_row.get("run_schema_version") != ILLINOIS_SCHEMA_VERSION for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != "IL" for fact_row in fact_rows)
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_illinois_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each Illinois fact attached to its provider and published generation."""
    if (fact["category"], fact["fact_type"]) not in STATE_FACT_TYPES[ILLINOIS_SOURCE_KEY]:
        raise RuntimeError("state_profile_categories_invalid")
    if fact["run_id"] != generation_id or fact["npi"] != npi:
        raise RuntimeError("state_profile_publication_invalid")
    evidence = fact["source_json"]
    if (
        evidence.get("schema_version") != ILLINOIS_SCHEMA_VERSION
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != "Illinois Department of Financial and Professional Regulation"
        or evidence.get("jurisdiction") != "IL"
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_socrata_state_publication(
    fact_rows: list[Mapping],
    descriptor: Mapping,
    categories: list,
    *,
    source_key: str,
    schema_version: str,
    agency: str,
    jurisdiction: str,
    allowed_categories: set[str],
) -> None:
    if not categories or not set(categories) <= allowed_categories:
        raise RuntimeError("state_profile_categories_invalid")
    snapshot_sha256 = fact_rows[0]["source_manifest"].get("snapshot_sha256")
    if (
        descriptor.get("agency") != agency
        or descriptor.get("jurisdiction") != jurisdiction
        or not isinstance(snapshot_sha256, str)
        or not re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256)
        or descriptor.get("registry_generation") != snapshot_sha256
        or any(fact_row.get("publication_source_key") != source_key for fact_row in fact_rows)
        or any(fact_row.get("run_schema_version") != schema_version for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != jurisdiction for fact_row in fact_rows)
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_socrata_state_fact(
    npi: int,
    generation_id: str,
    fact: Mapping,
    *,
    source_key: str,
    schema_version: str,
    agency: str,
    jurisdiction: str,
) -> None:
    if (fact["category"], fact["fact_type"]) not in STATE_FACT_TYPES[source_key]:
        raise RuntimeError("state_profile_categories_invalid")
    if fact["run_id"] != generation_id or fact["npi"] != npi:
        raise RuntimeError("state_profile_publication_invalid")
    evidence = fact["source_json"]
    if (
        evidence.get("schema_version") != schema_version
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != agency
        or evidence.get("jurisdiction") != jurisdiction
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_texas_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Texas TMB publications to their declared active-physician and PIT scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=TEXAS_SOURCE_KEY,
        schema_version=TEXAS_SCHEMA_VERSION,
        agency="Texas Medical Board",
        jurisdiction="TX",
        allowed_categories={"licenses", "locations", "regulatory_actions"},
    )


def _validate_texas_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Texas fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=TEXAS_SOURCE_KEY,
        schema_version=TEXAS_SCHEMA_VERSION,
        agency="Texas Medical Board",
        jurisdiction="TX",
    )


def _validate_washington_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Washington DOH publications to their declared active-physician and training scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=WASHINGTON_SOURCE_KEY,
        schema_version=WASHINGTON_SCHEMA_VERSION,
        agency="Washington State Department of Health",
        jurisdiction="WA",
        allowed_categories={"licenses", "regulatory_actions"},
    )


def _validate_washington_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Washington fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=WASHINGTON_SOURCE_KEY,
        schema_version=WASHINGTON_SCHEMA_VERSION,
        agency="Washington State Department of Health",
        jurisdiction="WA",
    )


def _validate_connecticut_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Connecticut publications to their declared active physician and resident scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=CONNECTICUT_SOURCE_KEY,
        schema_version=CONNECTICUT_SCHEMA_VERSION,
        agency="Connecticut Department of Public Health",
        jurisdiction="CT",
        allowed_categories={"licenses", "locations", "regulatory_actions"},
    )


def _validate_connecticut_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Connecticut fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=CONNECTICUT_SOURCE_KEY,
        schema_version=CONNECTICUT_SCHEMA_VERSION,
        agency="Connecticut Department of Public Health",
        jurisdiction="CT",
    )


def _validate_colorado_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Colorado publications to their declared active physician, compact, and training scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=COLORADO_SOURCE_KEY,
        schema_version=COLORADO_SCHEMA_VERSION,
        agency="Colorado Department of Regulatory Agencies",
        jurisdiction="CO",
        allowed_categories={"licenses", "specialties", "regulatory_actions"},
    )


def _validate_colorado_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Colorado fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=COLORADO_SOURCE_KEY,
        schema_version=COLORADO_SCHEMA_VERSION,
        agency="Colorado Department of Regulatory Agencies",
        jurisdiction="CO",
    )


def _validate_virginia_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Virginia publications to their declared Board of Medicine physician scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=VIRGINIA_SOURCE_KEY,
        schema_version=VIRGINIA_SCHEMA_VERSION,
        agency="Virginia Board of Medicine",
        jurisdiction="VA",
        allowed_categories={
            "licenses",
            "education",
            "training",
            "certifications",
            "privileges",
            "specialties",
            "professional_experience",
            "academic_appointments",
            "publications",
            "regulatory_actions",
        },
    )


def _validate_virginia_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Virginia fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=VIRGINIA_SOURCE_KEY,
        schema_version=VIRGINIA_SCHEMA_VERSION,
        agency="Virginia Board of Medicine",
        jurisdiction="VA",
    )


def _validate_new_jersey_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind New Jersey publications to their declared NJHCP physician scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=NEW_JERSEY_SOURCE_KEY,
        schema_version=NEW_JERSEY_SCHEMA_VERSION,
        agency="New Jersey Division of Consumer Affairs",
        jurisdiction="NJ",
        allowed_categories={
            "licenses",
            "education",
            "training",
            "certifications",
            "specialties",
            "languages",
            "privileges",
            "academic_appointments",
            "regulatory_actions",
        },
    )


def _validate_new_jersey_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public New Jersey fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=NEW_JERSEY_SOURCE_KEY,
        schema_version=NEW_JERSEY_SCHEMA_VERSION,
        agency="New Jersey Division of Consumer Affairs",
        jurisdiction="NJ",
    )


def _validate_maryland_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Maryland publications to their declared MBP physician scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=MARYLAND_SOURCE_KEY,
        schema_version=MARYLAND_SCHEMA_VERSION,
        agency="Maryland Board of Physicians",
        jurisdiction="MD",
        allowed_categories={
            "licenses",
            "locations",
            "education",
            "training",
            "certifications",
            "specialties",
            "privileges",
            "regulatory_actions",
        },
    )


def _validate_maryland_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Maryland fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=MARYLAND_SOURCE_KEY,
        schema_version=MARYLAND_SCHEMA_VERSION,
        agency="Maryland Board of Physicians",
        jurisdiction="MD",
    )


def _validate_alabama_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Alabama ALBME publications to their declared active physician and limited scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=ALABAMA_SOURCE_KEY,
        schema_version=ALABAMA_SCHEMA_VERSION,
        agency="Alabama Board of Medical Examiners and Medical Licensure Commission",
        jurisdiction="AL",
        allowed_categories={"licenses", "education", "specialties", "regulatory_actions"},
    )


def _validate_alabama_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Alabama fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=ALABAMA_SOURCE_KEY,
        schema_version=ALABAMA_SCHEMA_VERSION,
        agency="Alabama Board of Medical Examiners and Medical Licensure Commission",
        jurisdiction="AL",
    )


def _validate_delaware_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Delaware DPR publications to their declared active physician and ACGME scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=DELAWARE_SOURCE_KEY,
        schema_version=DELAWARE_SCHEMA_VERSION,
        agency="Delaware Division of Professional Regulation",
        jurisdiction="DE",
        allowed_categories={"licenses", "locations", "regulatory_actions"},
    )


def _validate_delaware_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Delaware fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=DELAWARE_SOURCE_KEY,
        schema_version=DELAWARE_SCHEMA_VERSION,
        agency="Delaware Division of Professional Regulation",
        jurisdiction="DE",
    )


def _validate_oregon_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Oregon OMB publications to their declared physician verification scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=OREGON_SOURCE_KEY,
        schema_version=OREGON_SCHEMA_VERSION,
        agency="Oregon Medical Board",
        jurisdiction="OR",
        allowed_categories={
            "licenses",
            "demographics",
            "locations",
            "education",
            "training",
            "specialties",
            "languages",
            "regulatory_actions",
        },
    )


def _validate_oregon_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Oregon fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=OREGON_SOURCE_KEY,
        schema_version=OREGON_SCHEMA_VERSION,
        agency="Oregon Medical Board",
        jurisdiction="OR",
    )


def _validate_kansas_publication(fact_rows: list[Mapping], descriptor: Mapping, categories: list) -> None:
    """Bind Kansas KSBHA publications to their declared physician profile scope."""
    _validate_socrata_state_publication(
        fact_rows,
        descriptor,
        categories,
        source_key=KANSAS_SOURCE_KEY,
        schema_version=KANSAS_SCHEMA_VERSION,
        agency="Kansas State Board of Healing Arts",
        jurisdiction="KS",
        allowed_categories={"licenses", "locations", "education", "specialties", "regulatory_actions"},
    )


def _validate_kansas_fact(npi: int, generation_id: str, fact: Mapping) -> None:
    """Keep each public Kansas fact attached to its provider and published generation."""
    _validate_socrata_state_fact(
        npi,
        generation_id,
        fact,
        source_key=KANSAS_SOURCE_KEY,
        schema_version=KANSAS_SCHEMA_VERSION,
        agency="Kansas State Board of Healing Arts",
        jurisdiction="KS",
    )


def _validate_new_york_publication(
    fact_rows: list[Mapping],
    descriptor: Mapping,
    categories: list,
    source_key: str,
) -> None:
    """Keep each New York publication within its declared registry-derived cohort."""
    source = NEW_YORK_SOURCES[source_key]
    if categories != list(source["fact_types"]):
        raise RuntimeError("state_profile_categories_invalid")
    snapshot_sha256 = fact_rows[0]["source_manifest"].get("snapshot_sha256")
    if (
        descriptor.get("agency") != source["agency"]
        or descriptor.get("jurisdiction") != "NY"
        or descriptor.get("coverage_scope") != "supported_nppes_derived_ny_physician_license_roots"
        or not isinstance(snapshot_sha256, str)
        or not re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256)
        or descriptor.get("registry_generation") != snapshot_sha256
        or any(fact_row.get("publication_source_key") != source_key for fact_row in fact_rows)
        or any(fact_row.get("run_schema_version") != source["schema_version"] for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != "NY" for fact_row in fact_rows)
    ):
        raise RuntimeError("state_profile_source_mismatch")


def _validate_new_york_fact(npi: int, generation_id: str, fact: Mapping, source_key: str) -> None:
    """Bind public New York assertions without rewriting their captured evidence."""
    source = NEW_YORK_SOURCES[source_key]
    if source["fact_types"].get(fact["category"]) != fact["fact_type"]:
        raise RuntimeError("state_profile_categories_invalid")
    if fact["run_id"] != generation_id or fact["npi"] != npi:
        raise RuntimeError("state_profile_publication_invalid")
    evidence = fact["source_json"]
    if (
        evidence.get("schema_version") != source["schema_version"]
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != source["agency"]
        or evidence.get("jurisdiction") != "NY"
    ):
        raise RuntimeError("state_profile_source_mismatch")


def merge_state_profile_projection(
    npi: int, projection: Mapping | None, state_projection: Mapping | None
) -> dict | None:
    """Append one source under its actual identity, preserving legacy evidence."""
    if state_projection is None:
        return projection
    merged = copy.deepcopy(projection) if projection else {"profile": _empty_profile(npi)}
    if not isinstance(merged.get("profile"), Mapping):
        merged["profile"] = _empty_profile(npi)
    profile = merged["profile"]
    for category, source_group in state_projection["categories"].items():
        group = profile.setdefault("categories", {}).setdefault(category, {"availability": "unavailable", "items": []})
        group["items"].extend(copy.deepcopy(source_group["items"]))
        if group["items"]:
            group["availability"] = "available"
        elif group["availability"] == "unavailable":
            group["availability"] = source_group["availability"]
    profile.setdefault("sources", []).append(copy.deepcopy(state_projection["source"]))
    source_key = state_projection["source"]["source_key"]
    context_note = state_projection.get("important_context") or SOURCE_CONTEXT[source_key]
    profile.setdefault("important_context", []).append(context_note)
    if source_key == MASSACHUSETTS_SOURCE_KEY and any(
        state_projection["categories"][category]["items"] for category in ("certifications", "specialties")
    ):
        profile["important_context"].append(
            "Massachusetts board certifications and practice specialties are source-reported. "
            "Certification validity, expiration and taxonomy codes are not inferred."
        )
    if source_key == KENTUCKY_SOURCE_KEY and any(
        state_projection["categories"][category]["items"] for category in ("specialties", "services")
    ):
        profile["important_context"].append(
            "Kentucky areas and types of practice are source-reported. The Board does not verify current specialties. "
            "Practice type does not establish board certification, training, employment or patient acceptance."
        )
    merged["source_generations"] = {
        **_source_generation_ids(projection, projection.get("profile") if projection else None, None),
        source_key: state_projection["generation_id"],
    }
    merged.setdefault("additional_state_evidence", {})[source_key] = copy.deepcopy(state_projection["evidence"])
    return merged


def canonicalize_exact_category(group: dict) -> None:
    """Union support only for equal fact types and values with equal visibility."""
    exact_groups = defaultdict(list)
    for fact in group.get("items", []):
        key = (
            fact.get("type"),
            json.dumps(fact.get("value"), sort_keys=True, default=str),
            bool(fact.get("sensitive")),
            bool(fact.get("public_default")),
        )
        exact_groups[key].append(_source_assertions(fact))
    items = []
    for facts in exact_groups.values():
        merged = copy.deepcopy(facts[0])
        kinds, source_ids, record_ids = _provenance_sets(facts)
        _apply_provenance(merged, facts, kinds, source_ids, record_ids)
        merged["assertion_count"] = max(len(record_ids), *(int(fact.get("assertion_count") or 1) for fact in facts))
        merged["quality_flags"] = sorted({flag for fact in facts for flag in fact.get("quality_flags", [])})
        items.append(merged)
    group["items"] = items
