# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""FHIR telecom, location contacts, practitioner profiles, names, and address normalization."""

from __future__ import annotations

import datetime
import re
import urllib.parse
from typing import Any

from process.ext.contact_canon import canonicalize_batch as canonicalize_contact_batch
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.normalization.fhir_fields import _codings, _normalized_identifiers
from process.importers.provider_directory.normalization.primitives import (
    _clean_text,
    _normalize_country_code,
    _normalize_fhir_position,
    _normalize_state_code,
    _normalize_state_name,
    _profile_text,
)

__all__ = (
    "_address",
    "_administrative_gender",
    "_attach_location_contact_fields",
    "_derived_age",
    "_derived_years_of_practice",
    "_fax",
    "_full_fhir_date",
    "_has_missing_location_contact_fields",
    "_location_contact_fields",
    "_name",
    "_normalized_communications",
    "_normalized_fhir_addresses",
    "_normalized_human_names",
    "_normalized_organization_contacts",
    "_normalized_photo_metadata",
    "_normalized_qualifications",
    "_normalized_service_eligibility",
    "_period",
    "_phone",
    "_practitioner_derived_profile_fields",
    "_safe_profile_photo_url",
    "_telecom",
)


def _telecom(resource: dict[str, Any]) -> list[dict[str, Any]]:
    telecom = resource.get("telecom") or []
    return [item for item in telecom if isinstance(item, dict)]


def _phone(telecom: list[dict[str, Any]], *, system: str = "phone") -> str | None:
    clean_text = monolith_override("_clean_text", _clean_text)
    for item in telecom:
        if clean_text(item.get("system")) == system:
            return clean_text(item.get("value"))
    return None


def _fax(telecom: list[dict[str, Any]]) -> str | None:
    return monolith_override("_phone", _phone)(telecom, system="fax")


def _location_contact_fields(
    telephone_number: str | None,
    fax_number: str | None,
    country_code: str | None,
) -> dict[str, str | None]:
    canonicalize = monolith_override("canonicalize_contact_batch", canonicalize_contact_batch)
    canonical = canonicalize([(telephone_number, fax_number, country_code)])[0]
    phone_number = canonical.get("phone_number")
    fax_number_digits = canonical.get("fax_number_digits") or canonical.get("fax_number")
    phone_extension = canonical.get("phone_extension")
    fax_extension = canonical.get("fax_extension")
    return {
        "phone_number": phone_number if isinstance(phone_number, str) else None,
        "fax_number_digits": fax_number_digits if isinstance(fax_number_digits, str) else None,
        "phone_extension": phone_extension if isinstance(phone_extension, str) else None,
        "fax_extension": fax_extension if isinstance(fax_extension, str) else None,
    }


def _attach_location_contact_fields(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        return rows
    canonicalize = monolith_override("canonicalize_contact_batch", canonicalize_contact_batch)
    canonical_rows = canonicalize(
        (
            row.get("telephone_number"),
            row.get("fax_number"),
            row.get("country_code") or "US",
        )
        for row in rows
    )
    for row, canonical in zip(rows, canonical_rows):
        phone_number = canonical.get("phone_number")
        fax_number_digits = canonical.get("fax_number_digits") or canonical.get("fax_number")
        phone_extension = canonical.get("phone_extension")
        fax_extension = canonical.get("fax_extension")
        row["phone_number"] = phone_number if isinstance(phone_number, str) else None
        row["fax_number_digits"] = fax_number_digits if isinstance(fax_number_digits, str) else None
        row["phone_extension"] = phone_extension if isinstance(phone_extension, str) else None
        row["fax_extension"] = fax_extension if isinstance(fax_extension, str) else None
    return rows


def _has_missing_location_contact_fields(rows: list[dict[str, Any]]) -> bool:
    contact_keys = ("phone_number", "phone_extension", "fax_number_digits", "fax_extension")
    return any(
        (row.get("telephone_number") or row.get("fax_number")) and any(key not in row for key in contact_keys)
        for row in rows
    )


def _name(resource: dict[str, Any]) -> tuple[str | None, list[str], str | None]:
    clean_text = monolith_override("_clean_text", _clean_text)
    names = resource.get("name")
    if isinstance(names, dict):
        names = [names]
    if not isinstance(names, list) or not names:
        return None, [], clean_text(resource.get("name"))
    first = next((item for item in names if isinstance(item, dict)), None)
    if not first:
        return None, [], None
    family = clean_text(first.get("family"))
    given_names = [str(value) for value in first.get("given") or [] if clean_text(value)]
    text = clean_text(first.get("text"))
    if not text:
        parts = given_names + ([family] if family else [])
        text = " ".join(parts) if parts else None
    return family, given_names, text


def _derived_age(
    birth_date_value: Any,
    *,
    as_of: datetime.date,
) -> tuple[int | None, str | None]:
    birth_date_text = monolith_override("_clean_text", _clean_text)(birth_date_value)
    if not birth_date_text or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", birth_date_text):
        return None, None
    try:
        birth_date = datetime.date.fromisoformat(birth_date_text)
    except ValueError:
        return None, None
    age_years = as_of.year - birth_date.year - ((as_of.month, as_of.day) < (birth_date.month, birth_date.day))
    min_age = monolith_attr("MIN_CREDIBLE_PROVIDER_AGE_YEARS")
    max_age = monolith_attr("MAX_CREDIBLE_PROVIDER_AGE_YEARS")
    if not min_age <= age_years <= max_age:
        return None, None
    return age_years, as_of.isoformat()


def _full_fhir_date(value: Any) -> datetime.date | None:
    date_text = monolith_override("_clean_text", _clean_text)(value)
    if not date_text:
        return None
    matched = re.match(r"^(\d{4}-\d{2}-\d{2})(?:$|T)", date_text)
    if not matched:
        return None
    try:
        return datetime.date.fromisoformat(matched.group(1))
    except ValueError:
        return None


def _derived_years_of_practice(
    qualification_value: Any,
    *,
    as_of: datetime.date,
    birth_date_value: Any = None,
) -> tuple[int | None, str | None, str | None, str | None]:
    if not isinstance(qualification_value, list):
        return None, None, None, None
    birth_date = _full_fhir_date(birth_date_value)
    candidate_start_dates: list[datetime.date] = []
    for qualification in qualification_value:
        if not isinstance(qualification, dict):
            continue
        period = qualification.get("period")
        if not isinstance(period, dict):
            continue
        start_date = _full_fhir_date(period.get("start"))
        if start_date is None or start_date > as_of:
            continue
        if birth_date is not None:
            age_at_start = (
                start_date.year
                - birth_date.year
                - ((start_date.month, start_date.day) < (birth_date.month, birth_date.day))
            )
            if age_at_start < 16:
                continue
        candidate_start_dates.append(start_date)
    if not candidate_start_dates:
        return None, None, None, None
    earliest_start = min(candidate_start_dates)
    years = as_of.year - earliest_start.year - ((as_of.month, as_of.day) < (earliest_start.month, earliest_start.day))
    if not 0 <= years <= 80:
        return None, None, None, None
    return (
        years,
        as_of.isoformat(),
        "FHIR Practitioner.qualification.period.start",
        earliest_start.isoformat(),
    )


def _practitioner_derived_profile_fields(
    resource: dict[str, Any],
    *,
    as_of: datetime.date,
) -> dict[str, Any]:
    """Return privacy-safe age and estimated practice-tenure fields."""
    age_years, age_as_of = monolith_override("_derived_age", _derived_age)(
        resource.get("birthDate"),
        as_of=as_of,
    )
    (
        years_of_practice,
        years_of_practice_as_of,
        years_of_practice_basis,
        years_of_practice_start_date,
    ) = monolith_override("_derived_years_of_practice", _derived_years_of_practice)(
        resource.get("qualification"),
        as_of=as_of,
        birth_date_value=resource.get("birthDate"),
    )
    return {
        "age_years": age_years,
        "age_as_of": age_as_of,
        "years_of_practice": years_of_practice,
        "years_of_practice_as_of": years_of_practice_as_of,
        "years_of_practice_basis": years_of_practice_basis,
        "years_of_practice_start_date": years_of_practice_start_date,
    }


def _normalized_human_names(name_value: Any) -> list[dict[str, Any]]:
    names = [name_value] if isinstance(name_value, dict) else name_value
    if not isinstance(names, list):
        return []
    normalized_names: list[dict[str, Any]] = []
    for name in names:
        if not isinstance(name, dict):
            continue
        period = name.get("period") if isinstance(name.get("period"), dict) else {}
        profile_by_field = {
            "use": _profile_text(name.get("use"), max_length=32),
            "text": _profile_text(name.get("text"), max_length=512),
            "family": _profile_text(name.get("family"), max_length=256),
            "given": [
                text for given_value in name.get("given") or [] if (text := _profile_text(given_value, max_length=256))
            ],
            "prefix": [
                text
                for prefix_value in name.get("prefix") or []
                if (text := _profile_text(prefix_value, max_length=64))
            ],
            "suffix": [
                text
                for suffix_value in name.get("suffix") or []
                if (text := _profile_text(suffix_value, max_length=64))
            ],
            "period_start": _profile_text(period.get("start"), max_length=64),
            "period_end": _profile_text(period.get("end"), max_length=64),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_names.append(cleaned_by_field)
    return normalized_names


def _normalized_fhir_addresses(address_value: Any) -> list[dict[str, Any]]:
    addresses = [address_value] if isinstance(address_value, dict) else address_value
    if not isinstance(addresses, list):
        return []
    normalized_addresses: list[dict[str, Any]] = []
    for address in addresses:
        if not isinstance(address, dict):
            continue
        period = address.get("period") if isinstance(address.get("period"), dict) else {}
        profile_by_field = {
            "use": _profile_text(address.get("use"), max_length=32),
            "type": _profile_text(address.get("type"), max_length=32),
            "text": _profile_text(address.get("text"), max_length=1024),
            "line": [
                text for line_value in address.get("line") or [] if (text := _profile_text(line_value, max_length=512))
            ],
            "city": _profile_text(address.get("city"), max_length=256),
            "district": _profile_text(address.get("district"), max_length=256),
            "state": _profile_text(address.get("state"), max_length=128),
            "postal_code": _profile_text(address.get("postalCode"), max_length=32),
            "country": _profile_text(address.get("country"), max_length=128),
            "period_start": _profile_text(period.get("start"), max_length=64),
            "period_end": _profile_text(period.get("end"), max_length=64),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_addresses.append(cleaned_by_field)
    return normalized_addresses


def _normalized_qualifications(qualification_value: Any) -> list[dict[str, Any]]:
    if not isinstance(qualification_value, list):
        return []
    qualifications: list[dict[str, Any]] = []
    for qualification in qualification_value:
        if not isinstance(qualification, dict):
            continue
        period = qualification.get("period") if isinstance(qualification.get("period"), dict) else {}
        issuer = qualification.get("issuer") if isinstance(qualification.get("issuer"), dict) else {}
        profile_by_field = {
            "identifiers": _normalized_identifiers(qualification.get("identifier")),
            "code_codes": _codings(qualification.get("code")),
            "code_text": _profile_text(
                qualification.get("code", {}).get("text") if isinstance(qualification.get("code"), dict) else None,
                max_length=512,
            ),
            "period_start": _profile_text(period.get("start"), max_length=64),
            "period_end": _profile_text(period.get("end"), max_length=64),
            "issuer_ref": _profile_text(issuer.get("reference"), max_length=2048),
            "issuer_display": _profile_text(issuer.get("display"), max_length=512),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            qualifications.append(cleaned_by_field)
    return qualifications


def _normalized_communications(value: Any) -> list[dict[str, Any]]:
    communications = [value] if isinstance(value, dict) else value
    if not isinstance(communications, list):
        return []
    normalized_communications: list[dict[str, Any]] = []
    for communication in communications:
        if not isinstance(communication, dict):
            continue
        concept = communication.get("language") if isinstance(communication.get("language"), dict) else communication
        profile_by_field = {
            "codes": _codings(concept),
            "text": _profile_text(concept.get("text"), max_length=256),
            "preferred": communication.get("preferred") if isinstance(communication.get("preferred"), bool) else None,
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_communications.append(cleaned_by_field)
    return normalized_communications


def _safe_profile_photo_url(value: Any) -> str | None:
    url = _profile_text(value, max_length=2048)
    if not url:
        return None
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        return None
    return url


def _normalized_photo_metadata(value: Any) -> list[dict[str, Any]]:
    attachments = [value] if isinstance(value, dict) else value
    if not isinstance(attachments, list):
        return []
    photos: list[dict[str, Any]] = []
    for attachment in attachments:
        if not isinstance(attachment, dict):
            continue
        profile_by_field = {
            "content_type": _profile_text(attachment.get("contentType"), max_length=128),
            "language": _profile_text(attachment.get("language"), max_length=64),
            "url": _safe_profile_photo_url(attachment.get("url")),
            "title": _profile_text(attachment.get("title"), max_length=512),
            "creation": _profile_text(attachment.get("creation"), max_length=64),
            "size": attachment.get("size")
            if isinstance(attachment.get("size"), int) and 0 <= attachment["size"] <= 100_000_000
            else None,
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            photos.append(cleaned_by_field)
    return photos


def _normalized_organization_contacts(value: Any) -> list[dict[str, Any]]:
    contacts = [value] if isinstance(value, dict) else value
    if not isinstance(contacts, list):
        return []
    normalized_contacts: list[dict[str, Any]] = []
    for contact in contacts:
        if not isinstance(contact, dict):
            continue
        profile_by_field = {
            "purpose_codes": _codings(contact.get("purpose")),
            "name": _normalized_human_names(contact.get("name")),
            "telecom": [item for item in contact.get("telecom") or [] if isinstance(item, dict)],
            "address": _normalized_fhir_addresses(contact.get("address")),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            normalized_contacts.append(cleaned_by_field)
    return normalized_contacts


def _normalized_service_eligibility(value: Any) -> list[dict[str, Any]]:
    eligibility = [value] if isinstance(value, dict) else value
    if not isinstance(eligibility, list):
        return []
    rows: list[dict[str, Any]] = []
    for entry in eligibility:
        if not isinstance(entry, dict):
            continue
        profile_by_field = {
            "code_codes": _codings(entry.get("code")),
            "comment": _profile_text(entry.get("comment"), max_length=2048),
        }
        cleaned_by_field = {
            key: field_value for key, field_value in profile_by_field.items() if field_value not in (None, [], {})
        }
        if cleaned_by_field:
            rows.append(cleaned_by_field)
    return rows


def _administrative_gender(resource: dict[str, Any]) -> str | None:
    gender = monolith_override("_clean_text", _clean_text)(resource.get("gender"))
    return gender if gender in {"male", "female", "other", "unknown"} else None


def _period(resource: dict[str, Any]) -> tuple[str | None, str | None]:
    period = resource.get("period")
    if not isinstance(period, dict):
        return None, None
    clean_text = monolith_override("_clean_text", _clean_text)
    return clean_text(period.get("start")), clean_text(period.get("end"))


def _address(resource: dict[str, Any]) -> dict[str, Any]:
    clean_text = monolith_override("_clean_text", _clean_text)
    addresses = resource.get("address")
    if isinstance(addresses, dict):
        addresses = [addresses]
    first = next((address_entry for address_entry in addresses or [] if isinstance(address_entry, dict)), {})
    lines = [
        str(address_line_value).strip()
        for address_line_value in first.get("line") or []
        if clean_text(address_line_value)
    ]
    postal_code = clean_text(first.get("postalCode"))
    zip5 = None
    if postal_code:
        match = monolith_attr("ZIP5_RE").search(postal_code)
        zip5 = match.group(1) if match else None
    city = clean_text(first.get("city"))
    raw_state = clean_text(first.get("state"))
    state = monolith_override("_normalize_state_name", _normalize_state_name)(raw_state)
    state_code = monolith_override("_normalize_state_code", _normalize_state_code)(raw_state)
    country_code = monolith_override("_normalize_country_code", _normalize_country_code)(first.get("country"))
    raw_position = resource.get("position")
    position: dict[str, Any] = raw_position if isinstance(raw_position, dict) else {}
    latitude, longitude = monolith_override("_normalize_fhir_position", _normalize_fhir_position)(
        position, country_code=country_code
    )
    return {
        "first_line": lines[0] if lines else None,
        "second_line": lines[1] if len(lines) > 1 else None,
        "city_name": city,
        "state_name": state,
        "state_code": state_code,
        "postal_code": postal_code,
        "zip5": zip5,
        "city_norm": city.upper() if city else None,
        "country_code": country_code,
        "latitude": latitude,
        "longitude": longitude,
        "address_json": first if first else None,
    }
