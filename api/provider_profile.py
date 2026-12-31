# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Compose state, CMS and Provider Directory facts into one public profile."""

from __future__ import annotations

import copy
import hashlib
import re
from typing import Any, Iterable, Mapping, MutableMapping

from sqlalchemy import text

from api.provider_education import canonicalize_education_category
from api.provider_language_merge import (
    canonicalize_language_category,
    evidence_value_key,
    expanded_evidence_value_keys,
)
from api.provider_profile_canonical_affiliations import (
    annotate_privilege_affiliation_overlap,
    canonicalize_academic_appointments_category,
    canonicalize_accepting_patients_category,
    canonicalize_affiliations_category,
    canonicalize_network_participation_category,
    canonicalize_organizations_category,
    canonicalize_privileges_category,
)
from api.provider_profile_canonical_clinical import (
    canonicalize_certifications_category,
    canonicalize_demographics_category,
    canonicalize_services_category,
    canonicalize_specialties_category,
    canonicalize_training_category,
)
from api.provider_profile_canonical_identity_contact import (
    canonicalize_contact_category,
    canonicalize_identity_category,
    canonicalize_licenses_category,
)
from api.provider_profile_cms import (
    fetch_cms_education_projection,
    merge_cms_education_projection,
)
from api.provider_profile_cms_npd import fetch_cms_npd_projection
from api.provider_profile_cms_open_payments_trials import (
    fetch_cms_fact_profile_projections,
)
from api.provider_profile_cms_utilization import (
    fetch_cms_utilization_projection,
)
from api.provider_profile_composer_parts import (
    PROFILE_COMPOSER_VERSION,
    _append_fhir_sources,
    _deduplicate_profile_sources,
    _fhir_source_rows,
    _finalize_profile_categories,
    _initialize_composed_profile,
    _merge_fhir_profile_facts,
    _paginate_profile_category,
)
from api.provider_profile_display import is_meaningful_contact_value
from api.provider_profile_enrichment import (
    fetch_nationwide_enrichment_projections,
    merge_nationwide_enrichment_projections,
)
from api.provider_profile_facility_affiliation import (
    fetch_cms_facility_affiliation_projection,
)
from api.provider_profile_overview import build_provider_profile_overview
from api.provider_profile_public_facts import (
    _professional_summary,
    _public_fhir_fact,
)
from api.provider_profile_states import (
    canonicalize_exact_category,
    fetch_additional_state_profile_projections,
    merge_state_profile_projection,
)
from db.models import ProviderProfileProjection, db
from process.florida_mqa_profile import PROFILE_SCHEMA_VERSION


async def fetch_state_profile_projection(npi: int) -> dict[str, Any] | None:
    """Load the published state-profile projection for one NPI."""
    schema = ProviderProfileProjection.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    table = f"{schema}.provider_profile_projection"
    if await db.scalar(text("SELECT to_regclass(:table)"), table=table) is None:
        return None
    row = await db.first(
        text(
            f"""
            SELECT profile_json, evidence_json, generation_id, published_at
              FROM {table}
             WHERE npi = :npi
            """
        ),
        npi=npi,
    )
    if row is None:
        return None
    mapping = row._mapping
    return {
        "profile": mapping["profile_json"],
        "evidence": mapping["evidence_json"],
        "generation_id": mapping["generation_id"],
        "published_at": mapping["published_at"],
    }


async def fetch_provider_profile_projection(npi: int, *, include_cms_directory: bool = True) -> dict[str, Any] | None:
    """Load independently published state and CMS facts without replacing either.

    Network-scoped callers pass ``include_cms_directory=False``: directory roles are not filtered by network.
    """
    state_projection = await fetch_state_profile_projection(npi)
    cms_projection = await fetch_cms_education_projection(npi)
    additional_state_projections = await fetch_additional_state_profile_projections(npi)
    projection = merge_cms_education_projection(npi, state_projection, cms_projection)
    for state_projection in additional_state_projections:
        projection = merge_state_profile_projection(npi, projection, state_projection)
    if include_cms_directory:
        projection = merge_state_profile_projection(npi, projection, await fetch_cms_npd_projection(npi))
    projection = merge_state_profile_projection(npi, projection, await fetch_cms_facility_affiliation_projection(npi))
    projection = merge_nationwide_enrichment_projections(
        npi,
        projection,
        await fetch_nationwide_enrichment_projections(npi),
    )
    projection = merge_state_profile_projection(npi, projection, await fetch_cms_utilization_projection(npi))
    for cms_fact_projection in await fetch_cms_fact_profile_projections(npi):
        projection = merge_state_profile_projection(npi, projection, cms_fact_projection)
    return projection


def _canonicalize_profile_categories(
    categories: Mapping[str, Any],
    fhir_profile: Mapping[str, Any] | None,
    language_availability: str,
) -> None:
    """Run domain and exact canonicalizers over every composed profile category."""
    fhir_source_rows = list(_fhir_source_rows(fhir_profile))
    canonicalize_education_category(categories["education"])
    for category_name, canonicalizer in (
        ("identity", canonicalize_identity_category),
        ("specialties", canonicalize_specialties_category),
        ("certifications", canonicalize_certifications_category),
        ("training", canonicalize_training_category),
        ("privileges", canonicalize_privileges_category),
        ("affiliations", canonicalize_affiliations_category),
        ("organizations", canonicalize_organizations_category),
        ("accepting_patients", canonicalize_accepting_patients_category),
        ("demographics", canonicalize_demographics_category),
        ("network_participation", canonicalize_network_participation_category),
        ("academic_appointments", canonicalize_academic_appointments_category),
        ("licenses", canonicalize_licenses_category),
        ("services", canonicalize_services_category),
    ):
        canonicalizer(categories[category_name], fhir_source_rows=fhir_source_rows)
    annotate_privilege_affiliation_overlap(categories["privileges"], categories["affiliations"])
    if "contact" in categories and isinstance(categories["contact"], MutableMapping):
        contact_group = categories["contact"]
        contact_group["items"] = [
            profile_item
            for profile_item in contact_group.get("items", [])
            if not isinstance(profile_item, Mapping)
            or profile_item.get("type") != "contact"
            or is_meaningful_contact_value(profile_item.get("value"))
        ]
        if not contact_group["items"] and contact_group.get("availability") == "available":
            contact_group["availability"] = "unavailable"
        canonicalize_contact_category(contact_group, fhir_source_rows=fhir_source_rows)
    for category in (
        "publications",
        "professional_experience",
        "program_reports",
        "prescribing_authorizations",
        "clinical_trials",
    ):
        if category in categories:
            canonicalize_exact_category(categories[category])
    canonicalize_language_category(
        categories["languages"],
        fhir_source_rows=fhir_source_rows,
        fallback_availability=language_availability,
    )


def _first_nonempty_line(raw_lines: Any) -> str | None:
    if not isinstance(raw_lines, list):
        return None
    for line_entry in raw_lines:
        if isinstance(line_entry, str) and line_entry.strip():
            return line_entry
    return None


def _extract_profile_first_line(fact_body: Mapping[str, Any]) -> str | None:
    addr = fact_body.get("address") if isinstance(fact_body.get("address"), Mapping) else fact_body
    for field_name in ("first_line", "line1", "address_line_1", "street", "street_1"):
        raw_line = addr.get(field_name)
        if isinstance(raw_line, str) and raw_line.strip():
            return raw_line
    for container in (addr, fact_body):
        first_line = _first_nonempty_line(container.get("address_lines")) or _first_nonempty_line(container.get("line"))
        if first_line is not None:
            return first_line
    return None


def _is_telehealth_profile_item(profile_item: Any) -> bool:
    """Return True when a profile location/contact item is flagged or classified as telehealth-only."""
    from process.telehealth_location_modality import is_telehealth_only_location

    if not isinstance(profile_item, Mapping):
        return False
    if profile_item.get("is_telehealth_only") is True:
        return True
    fact_body = profile_item.get("value")
    if not isinstance(fact_body, Mapping):
        return False
    if fact_body.get("is_telehealth_only") is True:
        return True
    first_line = _extract_profile_first_line(fact_body)
    has_location_fields = (
        any(fact_body.get(key) is not None for key in ("address", "address_lines", "physical_type_codes", "type_codes"))
        or first_line is not None
    )
    if not has_location_fields:
        return False
    return is_telehealth_only_location(
        physical_type_codes=fact_body.get("physical_type_codes"),
        type_codes=fact_body.get("type_codes"),
        name=fact_body.get("name"),
        description=fact_body.get("description"),
        first_line=first_line,
    )


def _filter_telehealth_profile_categories(categories: MutableMapping[str, Any]) -> None:
    """Remove telehealth-only location facts from profile categories before canonicalization and pagination."""
    for category_name in ("locations", "contact"):
        group = categories.get(category_name)
        if not isinstance(group, MutableMapping) or not isinstance(group.get("items"), list):
            continue
        group["items"] = [entry for entry in group["items"] if not _is_telehealth_profile_item(entry)]
        if not group["items"] and group.get("availability") == "available":
            group["availability"] = "unavailable"


def _compose_profile_body(
    npi: int,
    state_projection: Mapping[str, Any] | None,
    fhir_profile: Mapping[str, Any] | None,
    options_by_name: Mapping[str, Any],
) -> dict[str, Any] | None:
    """Compose profile categories with modality filtering, overview, pagination, and generation hash."""
    if state_projection is None and fhir_profile is None:
        return None
    include_telehealth = bool(options_by_name.get("include_telehealth", False))
    page_category = options_by_name.get("page_category")
    profile, categories, language_availability = _initialize_composed_profile(npi, state_projection, fhir_profile)
    _merge_fhir_profile_facts(categories, fhir_profile)
    _append_fhir_sources(profile, fhir_profile)
    if not include_telehealth:
        _filter_telehealth_profile_categories(categories)
    _canonicalize_profile_categories(categories, fhir_profile, language_availability)
    _finalize_profile_categories(
        profile,
        npi,
        categories,
        options_by_name.get("requested_categories"),
        bool(options_by_name.get("include_sensitive", False)),
    )
    profile.pop("overview", None)
    overview = build_provider_profile_overview(profile, page_category)
    if overview is not None:
        profile["overview"] = overview
    profile.pop("professional_summary", None)
    professional_summary = _professional_summary(profile, page_category)
    if professional_summary is not None:
        profile["professional_summary"] = professional_summary
    _paginate_profile_category(
        profile,
        page_category,
        int(options_by_name.get("page_limit", 25)),
        int(options_by_name.get("page_offset", 0)),
    )
    _deduplicate_profile_sources(profile)
    if profile.get("generation_id"):
        modality_tag = "include_telehealth=1" if include_telehealth else "include_telehealth=0"
        profile["generation_id"] = hashlib.sha256(f"{profile['generation_id']}:{modality_tag}".encode()).hexdigest()
    return profile


def compose_provider_profile(
    npi: int,
    *,
    state_projection: Mapping[str, Any] | None,
    fhir_profile: Mapping[str, Any] | None,
    requested_categories: Iterable[str] | None = None,
    include_sensitive: bool = False,
    page_category: str | None = None,
    page_limit: int = 25,
    page_offset: int = 0,
) -> dict[str, Any] | None:
    """Merge FHIR and independently published assertions into one physical-default provider profile."""
    return _compose_profile_body(
        npi,
        state_projection,
        fhir_profile,
        {
            "requested_categories": requested_categories,
            "include_sensitive": include_sensitive,
            "include_telehealth": False,
            "page_category": page_category,
            "page_limit": page_limit,
            "page_offset": page_offset,
        },
    )


def compose_modality_filtered_profile(
    npi: int,
    *,
    include_telehealth: bool = False,
    **profile_options_by_name: Any,
) -> dict[str, Any] | None:
    """Compose a provider profile honoring explicit include_telehealth modality opt-in."""
    if not include_telehealth:
        return compose_provider_profile(npi, **profile_options_by_name)
    state_projection = profile_options_by_name.get("state_projection")
    fhir_profile = profile_options_by_name.get("fhir_profile")
    return _compose_profile_body(
        npi,
        state_projection,
        fhir_profile,
        {**profile_options_by_name, "include_telehealth": True},
    )


def compose_source_filtered_profile(npi, min_address_sources, **profile_options_by_name):
    """Remove uncounted postal facts before the existing profile pagination."""
    include_telehealth = bool(profile_options_by_name.pop("include_telehealth", False))
    state_projection = profile_options_by_name.get("state_projection")
    if state_projection is not None:
        state_projection = _without_uncounted_postal_addresses(state_projection)
        locations = (state_projection.get("profile") or {}).get("categories", {}).get("locations")
        if locations is not None:
            locations["items"] = []
            locations["availability"] = "unavailable"
        profile_options_by_name["state_projection"] = state_projection
    fhir_profile = profile_options_by_name.get("fhir_profile")
    if fhir_profile is not None:
        profile_options_by_name["fhir_profile"] = _without_uncounted_postal_addresses(fhir_profile)
    profile = (
        compose_modality_filtered_profile(npi, include_telehealth=True, **profile_options_by_name)
        if include_telehealth
        else compose_provider_profile(npi, **profile_options_by_name)
    )
    if profile is not None:
        profile["generation_id"] = hashlib.sha256(
            f"{profile['generation_id']}:min_address_sources:{min_address_sources}".encode()
        ).hexdigest()
    return profile


def _without_uncounted_postal_addresses(profile_value, *, preserve_office_postal=False):
    """Keep unrelated profile facts while excluding unsupported postal contacts."""
    if isinstance(profile_value, list):
        return [
            _without_uncounted_postal_addresses(field_value, preserve_office_postal=preserve_office_postal)
            for field_value in profile_value
        ]
    if not isinstance(profile_value, Mapping):
        return profile_value
    street_fields = {
        "address_line_1",
        "address_line_2",
        "address_line_3",
        "first_line",
        "second_line",
    }
    has_unknown_postal = not preserve_office_postal and bool(street_fields.intersection(profile_value))
    postal_fields = street_fields | {
        "city",
        "city_name",
        "state",
        "state_name",
        "state_code",
        "zip_code",
        "zip5",
        "postal_code",
        "country",
        "country_code",
        "county",
        "formatted_address",
        "lat",
        "long",
    }
    return {
        key: _source_filtered_postal_field(key, field_value)
        for key, field_value in profile_value.items()
        if key not in {"practice_location", "practice_locations", "mailing_address"}
        and not (key == "address" and isinstance(field_value, (Mapping, list)))
        and not (has_unknown_postal and key in postal_fields)
    }


def _source_filtered_postal_field(key, value):
    """Preserve qualified office fields while filtering their nested metadata."""
    if key == "address_list":
        return _without_uncounted_postal_addresses(value, preserve_office_postal=True)
    if key == "address_groups" and isinstance(value, list):
        return [
            {
                field: _without_uncounted_postal_addresses(item, preserve_office_postal=field == "members")
                for field, item in group.items()
            }
            if isinstance(group, Mapping)
            else _without_uncounted_postal_addresses(group)
            for group in value
        ]
    if key in {"ffs_practice_cities", "ffs_practice_states", "ffs_practice_zip_codes"}:
        return []
    return _without_uncounted_postal_addresses(value)


def _returned_profile_items(
    provider_profile: Mapping[str, Any] | None,
) -> list[Mapping[str, Any]]:
    """Flatten only mapping-shaped facts returned on the composed page."""
    if not provider_profile:
        return []
    categories = provider_profile.get("categories", {})
    if not isinstance(categories, Mapping):
        return []
    returned_items: list[Mapping[str, Any]] = []
    for group in categories.values():
        if not isinstance(group, Mapping):
            continue
        returned_items.extend(
            profile_item for profile_item in group.get("items", []) if isinstance(profile_item, Mapping)
        )
    return returned_items


def _returned_projection_record_ids(
    returned_items: Iterable[Mapping[str, Any]],
) -> set[str]:
    """Collect direct and grouped source-record identities from visible facts."""
    returned_record_ids = {
        str(profile_item.get("source_record_id"))
        for profile_item in returned_items
        if profile_item.get("source_record_id")
    }
    returned_record_ids.update(
        str(record_id)
        for profile_item in returned_items
        for record_id in profile_item.get("source_record_ids", [])
        if record_id
    )
    for profile_item in returned_items:
        for assertion in profile_item.get("assertions") or ():
            if not isinstance(assertion, Mapping):
                continue
            if assertion.get("source_record_id"):
                returned_record_ids.add(str(assertion["source_record_id"]))
            for record_id in assertion.get("source_record_ids") or ():
                if record_id:
                    returned_record_ids.add(str(record_id))
    return returned_record_ids


def _projection_evidence_payload(
    source_evidence: Mapping[str, Any] | None,
    provider_profile: Mapping[str, Any] | None,
    returned_record_ids: set[str],
) -> dict[str, Any] | None:
    """Filter one source's evidence to records visible in the composed profile."""
    if not isinstance(source_evidence, Mapping):
        return None
    source_payload_by_key: dict[str, Any] = dict(copy.deepcopy(source_evidence))
    if provider_profile:
        source_payload_by_key["records"] = [
            source_record
            for source_record in source_payload_by_key.get("records", [])
            if isinstance(source_record, Mapping) and str(source_record.get("source_record_id")) in returned_record_ids
        ]
    return source_payload_by_key


_COMPATIBLE_FHIR_TYPES_BY_FACT: dict[str, tuple[str, ...]] = {
    "pecos_medicare_enrollment": ("medicare_enrollment",),
    "medicare_specialty": ("specialty", "taxonomy_qualification", "role"),
    "specialty": ("specialty", "taxonomy_qualification", "role"),
    "taxonomy_qualification": ("specialty", "taxonomy_qualification", "qualification", "qualification_detail"),
    "specialty_certification": (
        "board_certification",
        "qualification",
        "qualification_detail",
        "taxonomy_qualification",
    ),
    "board_certification": ("board_certification", "qualification", "qualification_detail", "taxonomy_qualification"),
    "credential": ("qualification_detail", "qualification"),
    "qualification": ("credential", "qualification_detail"),
    "qualification_detail": ("credential", "qualification"),
    "facility_affiliation": ("affiliation", "facility_affiliation"),
    "professional_affiliation": ("affiliation", "facility_affiliation"),
    "state_licensure_record": ("license", "qualification", "qualification_detail"),
    "state_license": ("license", "qualification", "qualification_detail"),
    "license": ("license", "qualification", "qualification_detail"),
    "name": ("name",),
    "contact": ("contact", "endpoint"),
    "role": ("role",),
}


def _returned_fhir_fact_keys(
    returned_items: Iterable[Mapping[str, Any]],
) -> set[tuple[str, str]]:
    """Return canonical FHIR fact keys represented by visible profile items."""
    returned_fhir_keys: set[tuple[str, str]] = set()
    for profile_item in returned_items:
        has_fhir_source = "provider_directory_fhir" in profile_item.get("source_kinds", [])
        fact_type = str(profile_item.get("type") or "")
        if has_fhir_source or not profile_item.get("source_record_id"):
            returned_fhir_keys.add((fact_type, evidence_value_key(fact_type, profile_item.get("value"))))
        candidate_types = {fact_type, *_COMPATIBLE_FHIR_TYPES_BY_FACT.get(fact_type, ())}
        for assertion in profile_item.get("assertions") or ():
            if not isinstance(assertion, Mapping):
                continue
            if assertion.get("source_kind") != "provider_directory_fhir" or "value" not in assertion:
                continue
            for candidate_type in candidate_types:
                returned_fhir_keys.add((candidate_type, evidence_value_key(candidate_type, assertion["value"])))
    return returned_fhir_keys


def _filtered_fhir_fact_group(
    fact_type: object,
    fact_group: Any,
    returned_fhir_keys: set[tuple[str, str]],
) -> dict[str, Any] | None:
    """Filter one FHIR evidence group to facts present on the public page."""
    group = fact_group if isinstance(fact_group, Mapping) else {}
    profile_items = []
    for profile_item in group.get("items", []):
        if not isinstance(profile_item, Mapping):
            continue
        value = profile_item.get("value")
        classified = _public_fhir_fact(str(fact_type), value)
        if classified is None:
            continue
        public_fact_type, _category = classified
        if any(
            (public_fact_type, candidate_key) in returned_fhir_keys
            for candidate_key in expanded_evidence_value_keys(public_fact_type, value)
        ):
            profile_items.append(profile_item)
    if not profile_items:
        return None
    filtered_group_by_field = dict(group)
    filtered_group_by_field["items"] = profile_items
    filtered_group_by_field["total"] = len(profile_items)
    filtered_group_by_field["truncated"] = False
    return filtered_group_by_field


def _filter_fhir_facts(
    facts: Mapping[str, Any],
    returned_fhir_keys: set[tuple[str, str]],
) -> dict[str, Any]:
    """Filter every FHIR evidence group without changing source order."""
    filtered_facts_by_type: dict[str, Any] = {}
    for fact_type, fact_group in facts.items():
        filtered_group = _filtered_fhir_fact_group(
            fact_type,
            fact_group,
            returned_fhir_keys,
        )
        if filtered_group is not None:
            filtered_facts_by_type[str(fact_type)] = filtered_group
    return filtered_facts_by_type


def _fhir_evidence_payload(
    fhir_evidence: Mapping[str, Any] | None,
    provider_profile: Mapping[str, Any] | None,
    returned_items: Iterable[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Filter FHIR evidence to facts visible in the composed profile."""
    if not isinstance(fhir_evidence, Mapping):
        return None
    fhir_payload_by_key: dict[str, Any] = dict(copy.deepcopy(fhir_evidence))
    if not provider_profile:
        return fhir_payload_by_key
    returned_fhir_keys = _returned_fhir_fact_keys(returned_items)
    facts = fhir_payload_by_key.get("facts", {})
    if isinstance(facts, Mapping):
        fhir_payload_by_key["facts"] = _filter_fhir_facts(facts, returned_fhir_keys)
    return fhir_payload_by_key


def compose_provider_profile_evidence(
    *,
    state_projection: Mapping[str, Any] | None,
    fhir_evidence: Mapping[str, Any] | None,
    provider_profile: Mapping[str, Any] | None = None,
    page_category: str | None = None,
) -> dict[str, Any] | None:
    """Return provenance limited to assertions visible on the composed profile page."""
    evidence_by_key = {"schema_version": PROFILE_SCHEMA_VERSION, "sources": {}}
    returned_items = _returned_profile_items(provider_profile)
    returned_record_ids = _returned_projection_record_ids(returned_items)
    for source_kind, evidence_field in (("state_regulator", "evidence"), ("cms_doctors", "cms_evidence")):
        source_payload = _projection_evidence_payload(
            state_projection.get(evidence_field) if state_projection else None,
            provider_profile,
            returned_record_ids,
        )
        if source_payload is not None:
            evidence_by_key["sources"][source_kind] = source_payload
    for source_key, source_evidence in (state_projection or {}).get("additional_state_evidence", {}).items():
        source_payload = _projection_evidence_payload(source_evidence, provider_profile, returned_record_ids)
        if source_payload is not None:
            evidence_by_key["sources"][source_key] = source_payload
    fhir_payload = _fhir_evidence_payload(
        fhir_evidence,
        provider_profile,
        returned_items,
    )
    if fhir_payload is not None:
        evidence_by_key["sources"]["provider_directory_fhir"] = fhir_payload
    return evidence_by_key if evidence_by_key["sources"] else None
