# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source relationship projection against caller-pinned approved organization maps."""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time
from types import MappingProxyType
from uuid import NAMESPACE_URL, UUID, uuid5

from process.registry_fhir_catalog_extraction import (
    DEFAULT_BYTES,
    MAX_BYTES,
    FHIRCatalogOrganization,
    FHIRCatalogReferenceEdge,
    fhir_catalog_json_byte_len,
    fhir_catalog_json_bytes,
    fhir_catalog_text,
    fhir_network_reference_target,
    fhir_source_uri,
)

MAX_RECORDS = 1000
_GROUP_KINDS = ("corporate_parent", "naic_group")
_RELATIONSHIPS = ("reported_affiliation", "verified_ownership", "verified_no_affiliation")
# Exact HL7 identifier systems; source names and pseudo-identifiers are not identity evidence.
_IDENTIFIER_SYSTEMS = {
    "urn:oid:2.16.840.1.113883.4.4": "ein",
    "urn:oid:2.16.840.1.113883.6.300": "naic_company",
}
_FHIR_ORG_ID_RE = re.compile(r"[A-Za-z0-9.-]{1,64}")
_PLAN_TIMESTAMP_RE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?"
    r"(?:Z|[+-](?:(?:0[0-9]|1[0-3]):[0-5][0-9]|14:00))"
)
_EIN_DASHED_RE = re.compile(r"[0-9]{2}-[0-9]{7}")
_IDENTIFIER_DIGITS_RE = {"ein": re.compile(r"[0-9]{9}"), "naic_company": re.compile(r"[0-9]{5}")}
_EMPTY_SET: frozenset[str] = frozenset()
_UNSET = object()


class _FrozenList(tuple):
    """Immutable list snapshot distinguishing JSON lists from tuples during type-sensitive validation."""

    __slots__ = ()


_EMPTY_FROZEN_LIST = _FrozenList()


class FHIRCatalogEnrichmentError(ValueError):
    """Refuse malformed or overlarge projection inputs without changing any registry."""


@dataclass(frozen=True)
class FHIRCatalogEnrichmentContext:
    """Approval, source admission and crosswalk custody remain the caller's responsibility."""

    source_id: str
    as_of: date
    approved_companies: tuple[dict, ...]
    approved_groups: tuple[dict, ...]
    endpoint_id: str
    company_crosswalk: tuple[tuple[str, str], ...] = ()
    source_uri: str | None = None


@dataclass(frozen=True)
class FHIRCatalogApprovedEnrichmentMaps:
    """Immutable compiled approved company and group maps pinned to one as_of date."""

    as_of: date
    approved_companies: tuple[Mapping, ...]
    approved_groups: tuple[Mapping, ...]
    companies_by_id: Mapping[str, Mapping]
    groups_by_id: Mapping[str, Mapping]
    companies_by_identifier: Mapping[tuple[str, str], frozenset[str]]
    approved_companies_bytes: int
    approved_groups_bytes: int
    company_search_text_by_id: Mapping[str, str] = MappingProxyType({})


@dataclass(frozen=True)
class FHIRCatalogSourceEnrichmentContext:
    """Immutable compiled per-source enrichment snapshot reusing approved maps."""

    context: FHIRCatalogEnrichmentContext
    approved_maps: FHIRCatalogApprovedEnrichmentMaps
    source_uri: str | None
    crosswalk_by_organization: Mapping[str, frozenset[str]]
    company_crosswalk_bytes: int


@dataclass(frozen=True)
class FHIRCatalogEnrichedRelationship:
    document: dict
    network_resource_id: str | None
    company_search: str
    plan_search: str


def _fail():
    raise FHIRCatalogEnrichmentError("registry_fhir_catalog_enrichment_invalid")


def fhir_company_scope(source_id):
    """Return a bounded explicit source scope, without admitting a company assertion."""
    if fhir_catalog_text(source_id, 128, strip=False) != source_id or not source_id or source_id.strip() != source_id:
        _fail()
    return "fhir:" + hashlib.sha256(source_id.encode()).hexdigest()


def fhir_catalog_organization_id(endpoint_id, organization_id, kind):
    """Keep imported organization identity independent of names and source editions."""
    if kind not in {"company", "group"} or not fhir_catalog_text(endpoint_id, 64, strip=False):
        _fail()
    if type(organization_id) is not str or _FHIR_ORG_ID_RE.fullmatch(organization_id) is None:
        _fail()
    key = fhir_catalog_json_bytes([endpoint_id, organization_id]).decode()
    return str(uuid5(NAMESPACE_URL, "registry-fhir-catalog/" + kind + "/v1:" + key))


def _uuid_text(identifier):
    try:
        parsed = UUID(identifier) if type(identifier) is str else None
    except ValueError:
        _fail()
    if parsed is None or not parsed.int or str(parsed) != identifier:
        _fail()
    return identifier


def _date_text(value):
    if value is None:
        return None
    if type(value) is date:
        return value
    if type(value) is not str or len(value) != 10:
        _fail()
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _fail()
    if parsed.isoformat() != value:
        _fail()
    return parsed


def _period(document):
    start, end = _date_text(document.get("valid_from")), _date_text(document.get("valid_to"))
    if start is not None and end is not None and end < start:
        _fail()
    return start, end


def _is_effective(period, as_of):
    start, end = period
    return (start is None or start <= as_of) and (end is None or as_of <= end)


def _plan_period(edge):
    bounds = []
    for text in (edge.valid_from, edge.valid_to):
        if text is None:
            bounds.append(None)
            continue
        try:
            if len(text) == 10:
                bounds.append(_date_text(text))
            elif _PLAN_TIMESTAMP_RE.fullmatch(text):
                bounds.append(datetime.fromisoformat(text).date())
            else:
                return None
        except ValueError, FHIRCatalogEnrichmentError:
            return None
    if all(bounds) and bounds[1] < bounds[0]:
        return None
    return tuple(bounds)


def _has_overlap(first, second):
    first_start, first_end = first
    second_start, second_end = second
    return not (
        first_end is not None
        and second_start is not None
        and first_end < second_start
        or second_end is not None
        and first_start is not None
        and second_end < first_start
    )


def _record_map(documents, identity):
    if type(documents) is not tuple or len(documents) > MAX_RECORDS:
        _fail()
    records_by_id = {}
    for document in documents:
        if type(document) is not dict:
            _fail()
        identifier = _uuid_text(document.get(identity))
        if identifier in records_by_id or not document.get("display_name"):
            _fail()
        if fhir_catalog_text(document["display_name"], 512) != document["display_name"]:
            _fail()
        if type(document.get("archived", False)) is not bool:
            _fail()
        records_by_id[identifier] = document
    return records_by_id


def _approved_identifiers(companies_by_id, as_of):
    companies_by_identifier = {}
    for company_id, company in companies_by_id.items():
        assertions = company.get("identifier_assertions", [])
        if type(assertions) is not list or len(assertions) > 128:
            _fail()
        for assertion in assertions:
            if type(assertion) is not dict:
                _fail()
            kind, value = assertion.get("identifier_system"), assertion.get("identifier_value")
            if kind not in {"ein", "naic_company"}:
                continue
            period = _period(assertion)
            if period[0] is None or not fhir_catalog_text(assertion.get("identifier_scope"), 128):
                _fail()
            if not _is_effective(period, as_of):
                continue
            if type(value) is not str or _IDENTIFIER_DIGITS_RE[kind].fullmatch(value) is None or set(value) == {"0"}:
                _fail()
            companies_by_identifier.setdefault((kind, value), set()).add(company_id)
    return companies_by_identifier


def _is_source_bound_current(value, as_of, is_start):
    if value is None:
        return True
    try:
        if type(value) is str and len(value) == 10:
            bound = _date_text(value)
            return as_of >= bound if is_start else as_of <= bound
        if type(value) is str and len(value) > 10 and value[10] == "T":
            bound = datetime.fromisoformat(value)
            if bound.tzinfo is None:
                return None
            instant = datetime.combine(as_of, time.min, UTC)
            return instant >= bound if is_start else instant <= bound
    except ValueError, FHIRCatalogEnrichmentError:
        return None
    return None


def _is_source_identifier_current(identifier, as_of):
    """Evaluate timestamps at frozen midnight UTC; partial precision proves no mapping."""
    period = identifier.get("period") or {}
    if type(period) is not dict:
        return None
    values = (identifier.get("period_start", period.get("start")), identifier.get("period_end", period.get("end")))
    for index, value in enumerate(values):
        is_current = _is_source_bound_current(value, as_of, index == 0)
        if is_current is not True:
            return is_current
    return True


def _source_identifier_keys(organization, as_of):
    keys, has_unverified_period = [], False
    for identifier in organization.identifiers:
        system = identifier.get("system")
        kind = _IDENTIFIER_SYSTEMS.get(system) if type(system) is str else None
        value = identifier.get("value")
        if kind is None or type(value) is not str:
            continue
        value = value.strip()
        if kind == "ein" and _EIN_DASHED_RE.fullmatch(value):
            value = value.replace("-", "")
        if _IDENTIFIER_DIGITS_RE[kind].fullmatch(value) is None or set(value) == {"0"}:
            continue
        is_current = _is_source_identifier_current(identifier, as_of)
        if is_current is None:
            has_unverified_period = True
        elif is_current:
            keys.append((kind, value))
    return keys, has_unverified_period


def _validated_crosswalk_map(company_crosswalk, organizations_by_id=None):
    if type(company_crosswalk) is not tuple or len(company_crosswalk) > MAX_RECORDS:
        _fail()
    crosswalk_by_organization = {}
    for binding in company_crosswalk:
        if type(binding) is not tuple or len(binding) != 2:
            _fail()
        resource_id, company_id = binding
        if type(resource_id) is not str or _FHIR_ORG_ID_RE.fullmatch(resource_id) is None:
            _fail()
        _uuid_text(company_id)
        # Absent Organizations stay unresolved even when a retained policy mentions their IDs.
        if organizations_by_id is None or resource_id in organizations_by_id:
            crosswalk_by_organization.setdefault(resource_id, set()).add(company_id)
    return crosswalk_by_organization


def _crosswalk_map(context, organizations_by_id):
    return _validated_crosswalk_map(context.company_crosswalk, organizations_by_id)


def _freeze_value(value):
    value_type = type(value)
    if value_type is dict:
        return MappingProxyType({key: _freeze_value(item) for key, item in value.items()})
    if value_type is list:
        return _FrozenList(_freeze_value(item) for item in value)
    if value_type is tuple:
        return tuple(_freeze_value(item) for item in value)
    if value_type in {str, int, float, bool, date} or value is None:
        return value
    _fail()


def _exact_equal_frozen(raw, frozen):
    frozen_type = type(frozen)
    if frozen_type in {dict, list}:
        return False
    if raw is frozen:
        return True
    raw_type = type(raw)
    if frozen_type is MappingProxyType:
        if raw_type is not dict or len(raw) != len(frozen):
            return False
        for key, val in raw.items():
            if type(key) is str:
                frozen_val = frozen.get(key, _UNSET)
                if frozen_val is _UNSET or not _exact_equal_frozen(val, frozen_val):
                    return False
            elif not any(
                type(f_key) is type(key) and f_key == key and _exact_equal_frozen(val, f_val)
                for f_key, f_val in frozen.items()
            ):
                return False
        return True
    if frozen_type is _FrozenList:
        if raw_type is not list or len(raw) != len(frozen):
            return False
        return all(_exact_equal_frozen(r_item, f_item) for r_item, f_item in zip(raw, frozen, strict=True))
    if frozen_type is tuple:
        if raw_type is not tuple or len(raw) != len(frozen):
            return False
        return all(_exact_equal_frozen(r_item, f_item) for r_item, f_item in zip(raw, frozen, strict=True))
    if raw_type is not frozen_type:
        return False
    if raw_type is float:
        return raw == frozen and (raw != 0.0 or math.copysign(1.0, raw) == math.copysign(1.0, frozen))
    return raw == frozen


def _contexts_match(context, compiled_context):
    return (
        type(context.source_id) is str
        and context.source_id == compiled_context.source_id
        and type(context.as_of) is date
        and context.as_of == compiled_context.as_of
        and _exact_equal_frozen(context.endpoint_id, compiled_context.endpoint_id)
        and type(context.source_uri) is type(compiled_context.source_uri)
        and context.source_uri == compiled_context.source_uri
        and _exact_equal_frozen(context.company_crosswalk, compiled_context.company_crosswalk)
        and _exact_equal_frozen(context.approved_companies, compiled_context.approved_companies)
        and _exact_equal_frozen(context.approved_groups, compiled_context.approved_groups)
    )


def compile_fhir_catalog_approved_maps(approved_companies, approved_groups, as_of):
    """Validate and compile detached immutable approved company and group maps once."""
    if type(as_of) is not date:
        _fail()
    companies_by_id = _record_map(approved_companies, "company_id")
    _record_map(approved_groups, "group_id")
    companies_by_identifier = MappingProxyType(
        {key: frozenset(company_ids) for key, company_ids in _approved_identifiers(companies_by_id, as_of).items()}
    )
    company_search_text_by_id = MappingProxyType(
        {
            company_id: _search_text(company["display_name"], company.get("aliases", []))
            for company_id, company in companies_by_id.items()
        }
    )
    approved_companies_bytes = len(fhir_catalog_json_bytes(approved_companies))
    approved_groups_bytes = len(fhir_catalog_json_bytes(approved_groups))
    frozen_companies = tuple(_freeze_value(company) for company in approved_companies)
    frozen_groups = tuple(_freeze_value(group) for group in approved_groups)
    return FHIRCatalogApprovedEnrichmentMaps(
        as_of=as_of,
        approved_companies=frozen_companies,
        approved_groups=frozen_groups,
        companies_by_id=MappingProxyType({company["company_id"]: company for company in frozen_companies}),
        groups_by_id=MappingProxyType({group["group_id"]: group for group in frozen_groups}),
        companies_by_identifier=companies_by_identifier,
        approved_companies_bytes=approved_companies_bytes,
        approved_groups_bytes=approved_groups_bytes,
        company_search_text_by_id=company_search_text_by_id,
    )


def compile_fhir_catalog_enrichment_context(context, *, approved_maps=None):
    """Validate and compile a detached immutable per-source enrichment context."""
    if type(context) is not FHIRCatalogEnrichmentContext or type(context.as_of) is not date:
        _fail()
    fhir_company_scope(context.source_id)
    source_uri = fhir_source_uri(context.source_uri)
    if approved_maps is None:
        approved_maps = compile_fhir_catalog_approved_maps(
            context.approved_companies, context.approved_groups, context.as_of
        )
    else:
        if (
            type(approved_maps) is not FHIRCatalogApprovedEnrichmentMaps
            or type(approved_maps.as_of) is not date
            or approved_maps.as_of != context.as_of
        ):
            _fail()
        if not _exact_equal_frozen(context.approved_companies, approved_maps.approved_companies):
            _fail()
        if not _exact_equal_frozen(context.approved_groups, approved_maps.approved_groups):
            _fail()
    crosswalk_by_organization = MappingProxyType(
        {
            resource_id: frozenset(company_ids)
            for resource_id, company_ids in _validated_crosswalk_map(context.company_crosswalk).items()
        }
    )
    detached_context = FHIRCatalogEnrichmentContext(
        source_id=context.source_id,
        as_of=context.as_of,
        approved_companies=approved_maps.approved_companies,
        approved_groups=approved_maps.approved_groups,
        endpoint_id=_freeze_value(context.endpoint_id),
        company_crosswalk=context.company_crosswalk,
        source_uri=context.source_uri,
    )
    return FHIRCatalogSourceEnrichmentContext(
        context=detached_context,
        approved_maps=approved_maps,
        source_uri=source_uri,
        crosswalk_by_organization=crosswalk_by_organization,
        company_crosswalk_bytes=len(fhir_catalog_json_bytes(context.company_crosswalk)),
    )


def _company_resolution(organization, crosswalk_ids, companies_by_identifier, companies_by_id, context):
    if organization is None:
        return None, "unresolved", "source_organization_missing"
    identifier_keys, has_unverified_period = _source_identifier_keys(organization, context.as_of)
    identifier_ids = (
        set().union(*(companies_by_identifier.get(key, _EMPTY_SET) for key in identifier_keys))
        if identifier_keys
        else set()
    )
    candidates = crosswalk_ids or identifier_ids
    if len(candidates) > 1:
        return None, "conflict", "company_mapping_conflict"
    if not candidates:
        if organization.name:
            company_id = fhir_catalog_organization_id(context.endpoint_id, organization.resource_id, "company")
            company_by_field = companies_by_id.get(company_id)
            if company_by_field is None:
                company_by_field = {
                    "company_id": company_id,
                    "display_name": organization.name,
                    "aliases": list(organization.aliases),
                }
            if not company_by_field.get("archived", False):
                return company_by_field, "resolved", None
        reason = "company_identifier_period_unverified" if has_unverified_period else "company_mapping_missing"
        return None, "unresolved", reason
    company_by_field = companies_by_id.get(next(iter(candidates)))
    if company_by_field is None or company_by_field.get("archived", False):
        return None, "unresolved", "approved_company_unavailable"
    if crosswalk_ids and identifier_ids - crosswalk_ids:
        return company_by_field, "conflict", "company_identifier_conflict"
    return company_by_field, "resolved", None


def _group_document(assertion, groups_by_id, *, period=None):
    group_id = assertion.get("group_id")
    target = groups_by_id.get(group_id) if group_id is not None else None
    kind, relationship = assertion.get("group_kind"), assertion.get("relationship_kind")
    if kind not in _GROUP_KINDS or relationship not in _RELATIONSHIPS:
        _fail()
    if period is None:
        period = _period(assertion)
    if group_id is not None:
        _uuid_text(group_id)
    if relationship == "verified_no_affiliation" and (group_id is not None or period[0] is None):
        _fail()
    if target is not None and (target.get("archived", False) or target.get("group_kind") != kind):
        target = None
    return {
        "group_id": group_id if target is not None else None,
        "display_name": target["display_name"] if target is not None else None,
        "group_kind": kind,
        "relationship_kind": relationship,
        "valid_from": period[0].isoformat() if period[0] is not None else None,
        "valid_to": period[1].isoformat() if period[1] is not None else None,
    }


def _group_assertions_with_periods(company):
    is_frozen = type(company) is MappingProxyType
    expected_list = _FrozenList if is_frozen else list
    expected_dict = MappingProxyType if is_frozen else dict
    assertions = company.get("group_assertions", _EMPTY_FROZEN_LIST if is_frozen else [])
    if type(assertions) is not expected_list or len(assertions) > 128:
        _fail()
    validated_assertions = []
    for assertion in assertions:
        if type(assertion) is not expected_dict or assertion.get("company_id") != company["company_id"]:
            _fail()
        _uuid_text(assertion.get("assertion_id"))
        if assertion.get("group_kind") not in _GROUP_KINDS or assertion.get("relationship_kind") not in _RELATIONSHIPS:
            _fail()
        provenance = assertion.get("provenance")
        if type(provenance) is not expected_dict or provenance.get("kind") not in {
            "manual_reference",
            "source_reference",
        }:
            _fail()
        validated_assertions.append((assertion, _period(assertion)))
    return validated_assertions


def _group_assertions(company):
    return [assertion for assertion, _ in _group_assertions_with_periods(company)]


@dataclass(slots=True)
class _EnrichmentRunState:
    context: FHIRCatalogEnrichmentContext
    organizations_by_id: dict
    companies_by_id: Mapping
    groups_by_id: Mapping
    crosswalk_by_organization: Mapping
    companies_by_identifier: Mapping
    source_uri: str | None
    approved_company_search_by_id: Mapping | None = None
    company_resolutions: dict = field(default_factory=dict)
    company_search_by_id: dict = field(default_factory=dict)
    imported_parents: dict = field(default_factory=dict)
    group_rows_cache: dict = field(default_factory=dict)
    plan_periods_cache: dict = field(default_factory=dict)


def _cached_imported_parent(state, organization):
    if organization is None:
        return None
    org_id = organization.resource_id
    if org_id not in state.imported_parents:
        state.imported_parents[org_id] = _imported_parent(
            organization,
            state.organizations_by_id,
            state.groups_by_id,
            state.context,
            source_uri=state.source_uri,
        )
    cached = state.imported_parents[org_id]
    return dict(cached) if cached is not None else None


def _group_rows(state, company, organization, plan_period):
    cache_key = (company["company_id"], plan_period)
    cached_rows = state.group_rows_cache.get(cache_key)
    if cached_rows is None:
        cached_rows = tuple(
            company_group_rows(company, state.groups_by_id, state.context.as_of, plan_period=plan_period)
        )
        state.group_rows_cache[cache_key] = cached_rows
    for group, status, reason, assertion_id in cached_rows:
        if reason == "group_affiliation_unknown" and group["group_kind"] == "corporate_parent":
            imported = _cached_imported_parent(state, organization)
            if imported is not None:
                yield imported, "resolved", None, "source-parent:" + imported["group_id"]
                continue
        yield dict(group), status, reason, assertion_id


def _imported_parent(organization, organizations_by_id, groups_by_id, context, *, source_uri=_UNSET):
    if organization is None or organization.part_of_ref is None:
        return None
    normalized_uri = fhir_source_uri(context.source_uri) if source_uri is _UNSET else source_uri
    resource_id, reason = fhir_network_reference_target(organization.part_of_ref, normalized_uri)
    parent = organizations_by_id.get(resource_id)
    if reason is not None or parent is None or not parent.name:
        return None
    if parent.resource_id == organization.resource_id:
        return None
    group_id = fhir_catalog_organization_id(context.endpoint_id, parent.resource_id, "group")
    approved = groups_by_id.get(group_id)
    if approved is not None and (approved.get("archived", False) or approved.get("group_kind") != "corporate_parent"):
        return None
    return {
        "group_id": group_id,
        "display_name": approved["display_name"] if approved else parent.name,
        "group_kind": "corporate_parent",
        "relationship_kind": "reported_affiliation",
        "valid_from": None,
        "valid_to": None,
    }


def company_group_rows(company, groups_by_id, as_of, *, plan_period=(None, None)):
    """Resolve effective approved groups, with optional plan-period restrictions."""
    assertions_with_periods = _group_assertions_with_periods(company)
    for kind in _GROUP_KINDS:
        selected_assertions = [
            (assertion, period)
            for assertion, period in assertions_with_periods
            if assertion.get("group_kind") == kind
            and _is_effective(period, as_of)
            and plan_period is not None
            and _has_overlap(period, plan_period)
        ]
        manual_assertions = [
            (assertion, period)
            for assertion, period in selected_assertions
            if assertion.get("provenance", {}).get("kind") == "manual_reference"
        ]
        selected_assertions = manual_assertions or selected_assertions
        if not selected_assertions:
            unknown_group_by_field = {
                "group_id": None,
                "display_name": None,
                "group_kind": kind,
                "relationship_kind": "reported_affiliation",
                "valid_from": None,
                "valid_to": None,
            }
            yield (
                unknown_group_by_field,
                "unresolved",
                "plan_period_unverified" if plan_period is None else "group_affiliation_unknown",
                kind,
            )
            continue
        documents = [
            (_group_document(assertion, groups_by_id, period=period), assertion.get("assertion_id"))
            for assertion, period in selected_assertions
        ]
        has_conflict = len({(document["group_id"], document["relationship_kind"]) for document, _ in documents}) > 1
        for document, assertion_id in documents:
            if has_conflict:
                yield document, "conflict", "group_assertion_conflict", assertion_id
            elif document["group_id"] is None and document["relationship_kind"] != "verified_no_affiliation":
                yield document, "unresolved", "approved_group_unavailable", assertion_id
            else:
                yield document, "resolved", None, assertion_id


def _search_text(name, aliases):
    if type(aliases) not in {list, tuple, _FrozenList} or len(aliases) > 100:
        _fail()
    names = [name] if name is not None else []
    names.extend(fhir_catalog_text(alias, 512) for alias in aliases)
    if any(name is None for name in names):
        _fail()
    return "\n".join(dict.fromkeys(names)).lower()


def _company_search_text(company, state):
    if company is None:
        return ""
    company_id = company["company_id"]
    if state.approved_company_search_by_id is not None:
        approved_text = state.approved_company_search_by_id.get(company_id)
        if approved_text is not None:
            return approved_text
    cached_text = state.company_search_by_id.get(company_id)
    if cached_text is None:
        cached_text = _search_text(company["display_name"], company.get("aliases", []))
        state.company_search_by_id[company_id] = cached_text
    return cached_text


def _relationship(state, edge, role, reference, resolution, group_row, plan_search):
    company, company_status, company_reason = resolution
    group, group_status, group_reason, assertion_id = group_row
    status, reason = company_status, company_reason
    if status == "resolved":
        status, reason = group_status, group_reason
    if edge.resolution_reason is not None:
        status, reason = "unresolved", edge.resolution_reason
    source_id = state.context.source_id
    key = (
        source_id,
        edge.owner_resource_type,
        edge.owner_resource_id,
        edge.scope_path,
        edge.network_ref,
        role,
        reference,
        assertion_id,
    )
    plan = (
        None
        if edge.plan_resource_id is None
        else {
            "resource_id": edge.plan_resource_id,
            "scope_path": f"{edge.owner_resource_type}/{edge.owner_resource_id}{edge.scope_path}",
            "display_name": edge.plan_name,
            "valid_from": edge.valid_from,
            "valid_to": edge.valid_to,
        }
    )
    relationship_by_field = {
        "relationship_id": hashlib.sha256(fhir_catalog_json_bytes(key)).hexdigest(),
        "source_id": source_id,
        "plan": plan,
        "organization_reference": reference,
        "company_role": role,
        "company": None
        if company is None
        else {"company_id": company["company_id"], "display_name": company["display_name"]},
        "group": group,
        "resolution_status": status,
        "resolution_reason": reason,
    }
    return FHIRCatalogEnrichedRelationship(
        relationship_by_field,
        edge.network_resource_id,
        _company_search_text(company, state),
        plan_search,
    )


def _cached_plan_period(edge, plan_periods_cache):
    if (edge.valid_from is None or type(edge.valid_from) is str) and (
        edge.valid_to is None or type(edge.valid_to) is str
    ):
        period_key = (edge.valid_from, edge.valid_to)
        if period_key in plan_periods_cache:
            return plan_periods_cache[period_key]
        plan_period = _plan_period(edge)
        plan_periods_cache[period_key] = plan_period
        return plan_period
    return _plan_period(edge)


def _resolve_role_company(state, reference):
    resource_id, reference_reason = fhir_network_reference_target(reference, state.source_uri)
    if reference_reason is not None:
        return None, (None, "unresolved", "company_" + reference_reason)
    organization = state.organizations_by_id.get(resource_id)
    if resource_id in state.company_resolutions:
        return organization, state.company_resolutions[resource_id]
    crosswalk_ids = (
        state.crosswalk_by_organization.get(resource_id, _EMPTY_SET) if organization is not None else _EMPTY_SET
    )
    resolution = _company_resolution(
        organization,
        crosswalk_ids,
        state.companies_by_identifier,
        state.companies_by_id,
        state.context,
    )
    state.company_resolutions[resource_id] = resolution
    return organization, resolution


def _edge_relationships(state, edge):
    plan_search = _search_text(edge.plan_name, edge.plan_aliases)
    plan_period = _UNSET
    roles = [("insurer", edge.owner_ref)] if edge.plan_resource_id is not None else [(None, None)]
    if edge.administrator_ref is not None:
        roles.append(("administrator", edge.administrator_ref))
    for role, reference in roles:
        organization, resolution = _resolve_role_company(state, reference)
        company = resolution[0]
        if company is None:
            group_rows = [(None, "unresolved", resolution[2], None)]
        else:
            if plan_period is _UNSET:
                plan_period = _cached_plan_period(edge, state.plan_periods_cache)
            group_rows = _group_rows(state, company, organization, plan_period)
        for group_row in group_rows:
            yield _relationship(state, edge, role, reference, resolution, group_row, plan_search)


def _build_enrichment_state(organizations, edges, context, compiled):
    organizations_by_id = {organization.resource_id: organization for organization in organizations}
    if len(organizations_by_id) != len(organizations):
        _fail()
    input_documents = [organization.__dict__ for organization in organizations] + [edge.__dict__ for edge in edges]
    if compiled is not None:
        approved_maps = compiled.approved_maps
        total_input_bytes = (
            5
            + fhir_catalog_json_byte_len(input_documents)
            + approved_maps.approved_companies_bytes
            + approved_maps.approved_groups_bytes
            + compiled.company_crosswalk_bytes
        )
        state = _EnrichmentRunState(
            context=context,
            organizations_by_id=organizations_by_id,
            companies_by_id=approved_maps.companies_by_id,
            groups_by_id=approved_maps.groups_by_id,
            crosswalk_by_organization=compiled.crosswalk_by_organization,
            companies_by_identifier=approved_maps.companies_by_identifier,
            source_uri=compiled.source_uri,
            approved_company_search_by_id=approved_maps.company_search_text_by_id,
        )
    else:
        companies_by_id = _record_map(context.approved_companies, "company_id")
        groups_by_id = _record_map(context.approved_groups, "group_id")
        total_input_bytes = fhir_catalog_json_byte_len(
            (input_documents, context.approved_companies, context.approved_groups, context.company_crosswalk)
        )
        state = _EnrichmentRunState(
            context=context,
            organizations_by_id=organizations_by_id,
            companies_by_id=companies_by_id,
            groups_by_id=groups_by_id,
            crosswalk_by_organization=_crosswalk_map(context, organizations_by_id),
            companies_by_identifier=_approved_identifiers(companies_by_id, context.as_of),
            source_uri=fhir_source_uri(context.source_uri) if edges else None,
        )
    if total_input_bytes > MAX_BYTES:
        _fail()
    return state


def enrich_fhir_catalog_edges(organizations, edges, context, *, max_output_bytes=DEFAULT_BYTES, compiled=None):
    """Project current context only; retain source and approved history with the caller."""
    if type(context) is not FHIRCatalogEnrichmentContext or type(context.as_of) is not date:
        _fail()
    if compiled is not None:
        if (
            type(compiled) is not FHIRCatalogSourceEnrichmentContext
            or type(compiled.approved_maps) is not FHIRCatalogApprovedEnrichmentMaps
            or not _contexts_match(context, compiled.context)
        ):
            _fail()
    else:
        fhir_company_scope(context.source_id)
    if type(max_output_bytes) is not int or not 1 <= max_output_bytes <= MAX_BYTES:
        _fail()
    for entries, expected_type in ((organizations, FHIRCatalogOrganization), (edges, FHIRCatalogReferenceEdge)):
        if (
            type(entries) is not tuple
            or len(entries) > MAX_RECORDS
            or any(type(entry) is not expected_type for entry in entries)
        ):
            _fail()
    state = _build_enrichment_state(organizations, edges, context, compiled)
    relationships, used_bytes, relationship_ids = [], 2, set()
    for edge in edges:
        for relationship in _edge_relationships(state, edge):
            identifier = relationship.document["relationship_id"]
            if identifier in relationship_ids:
                continue
            used_bytes += fhir_catalog_json_byte_len(relationship.__dict__) + bool(relationships)
            if used_bytes > max_output_bytes:
                _fail()
            relationship_ids.add(identifier)
            relationships.append(relationship)
    return tuple(relationships)
