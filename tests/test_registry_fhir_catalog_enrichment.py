# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Approved organization evidence enriches sources without changing canonical records."""

from copy import deepcopy
from dataclasses import asdict, replace
from datetime import UTC, date, datetime

import pytest

import process.registry_fhir_catalog_enrichment as enrichment_module
from process.provider_directory_fhir import materialize_provider_directory_dataset_fhir_resource
from process.provider_directory_resource_hash import SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
from process.registry_fhir_catalog_enrichment import (
    FHIRCatalogApprovedEnrichmentMaps,
    FHIRCatalogEnrichmentContext,
    FHIRCatalogEnrichmentError,
    FHIRCatalogSourceEnrichmentContext,
    compile_fhir_catalog_approved_maps,
    compile_fhir_catalog_enrichment_context,
    enrich_fhir_catalog_edges,
    fhir_catalog_organization_id,
    fhir_company_scope,
)
from process.registry_fhir_catalog_extraction import (
    FHIRCatalogExtractionError,
    extract_fhir_catalog_batch,
    fhir_catalog_json_bytes,
)

COMPANY = "11111111-1111-4111-8111-111111111111"
ADMINISTRATOR = "22222222-2222-4222-8222-222222222222"
GROUP = "33333333-3333-4333-8333-333333333333"
OTHER_GROUP = "44444444-4444-4444-8444-444444444444"
ASSERTION = "55555555-5555-4555-8555-555555555555"
OTHER_ASSERTION = "66666666-6666-4666-8666-666666666666"


def source_row(resource_type, resource_id, fields):
    return {
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": "a" * 64,
        "payload_json": fields,
    }


def source_batch(*, organization_fields=None, plan_fields=None, include_owner=True):
    rows = [
        source_row(
            "Organization", "network", {"name": "Example Network", "type_codes": [{"code": "ntwk"}], "active": False}
        )
    ]
    if include_owner:
        rows.append(source_row("Organization", "insurer", {"name": "Example Insurance", **(organization_fields or {})}))
    rows.append(
        source_row(
            "InsurancePlan",
            "plan",
            {
                "name": "Example Gold",
                "aliases": ["Premium Choice"],
                "owned_by_ref": "Organization/insurer",
                "network_refs": ["Organization/network"],
                **(plan_fields or {}),
            },
        )
    )
    return extract_fhir_catalog_batch(rows, profile="retained_normalized")


def group_assertion(
    *,
    group_id=GROUP,
    assertion_id=ASSERTION,
    kind="corporate_parent",
    relationship="verified_ownership",
    provenance="manual_reference",
    start="2025-01-01",
    end=None,
):
    return {
        "assertion_id": assertion_id,
        "company_id": COMPANY,
        "group_id": group_id,
        "group_kind": kind,
        "relationship_kind": relationship,
        "valid_from": start,
        "valid_to": end,
        "provenance": {"kind": provenance, "evidence_ref": "reviewed-example"},
    }


def context(*, companies=None, groups=None, crosswalk=None, as_of=date(2026, 6, 1)):
    return FHIRCatalogEnrichmentContext(
        source_id="example-fhir",
        endpoint_id="example-endpoint",
        as_of=as_of,
        approved_companies=tuple(
            companies
            if companies is not None
            else [
                {
                    "company_id": COMPANY,
                    "display_name": "Example Insurance",
                    "aliases": ["Example Carrier"],
                    "group_assertions": [group_assertion()],
                }
            ]
        ),
        approved_groups=tuple(
            groups
            if groups is not None
            else [{"group_id": GROUP, "display_name": "Example Parent", "group_kind": "corporate_parent"}]
        ),
        company_crosswalk=tuple(crosswalk if crosswalk is not None else [("insurer", COMPANY)]),
    )


def project(batch, pinned_context):
    return enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned_context)


def test_explicit_crosswalk_preserves_roles_aliases_dates_and_source_inactive_inventory():
    batch = source_batch(
        plan_fields={
            "administered_by_ref": "Organization/administrator",
            "period_start": "2026-01-01",
            "period_end": "2026-12-31",
        }
    )
    administrator = source_row("Organization", "administrator", {"name": "Example Administrator"})
    admin_observation = extract_fhir_catalog_batch([administrator], profile="retained_normalized").organizations[0]
    batch = replace(batch, organizations=(*batch.organizations, admin_observation))
    pinned = context(
        companies=[
            {
                "company_id": COMPANY,
                "display_name": "Example Insurance",
                "aliases": ["Example Carrier"],
                "group_assertions": [group_assertion()],
            },
            {"company_id": ADMINISTRATOR, "display_name": "Example Administrator"},
        ],
        crosswalk=[("insurer", COMPANY), ("administrator", ADMINISTRATOR)],
    )
    before = deepcopy(pinned)
    relationships = project(batch, pinned)
    assert {relationship.document["company_role"] for relationship in relationships} == {"insurer", "administrator"}
    assert {relationship.network_resource_id for relationship in relationships} == {"network"}
    insurer = next(
        relationship
        for relationship in relationships
        if relationship.document["group"] is not None and relationship.document["group"]["group_id"] == GROUP
    )
    assert insurer.document["company"] == {"company_id": COMPANY, "display_name": "Example Insurance"}
    assert insurer.document["plan"] == {
        "resource_id": "plan",
        "scope_path": "InsurancePlan/plan/normalized_aggregate/0",
        "display_name": "Example Gold",
        "valid_from": "2026-01-01",
        "valid_to": "2026-12-31",
    }
    assert insurer.document["resolution_status"] == "resolved"
    assert "example carrier" in insurer.company_search and "premium choice" in insurer.plan_search
    assert pinned == before and batch.organizations[0].status == "inactive"
    assert all("archived" not in relationship.document for relationship in relationships)


@pytest.mark.parametrize(
    "owner_ref,include_owner,reason",
    [
        ("Organization/insurer", False, "source_organization_missing"),
        ("https://foreign.test/Organization/insurer", True, "company_reference_outside_source"),
        (None, True, "company_reference_missing"),
    ],
)
def test_names_missing_organizations_and_foreign_references_never_create_mappings(owner_ref, include_owner, reason):
    batch = source_batch(plan_fields={"owned_by_ref": owner_ref}, include_owner=include_owner)
    relationships = project(batch, context(crosswalk=[]))
    assert len(relationships) == 1
    assert relationships[0].document["company"] is None
    assert relationships[0].document["group"] is None
    assert relationships[0].document["resolution_status"] == "unresolved"
    assert relationships[0].document["resolution_reason"] == reason


@pytest.mark.parametrize(
    "system,value,kind,approved_value",
    [
        ("urn:oid:2.16.840.1.113883.4.4", "12-3456789", "ein", "123456789"),
        ("urn:oid:2.16.840.1.113883.6.300", "01234", "naic_company", "01234"),
    ],
)
def test_exact_standard_identifiers_join_only_approved_current_assertions(system, value, kind, approved_value):
    batch = source_batch(organization_fields={"identifiers": [{"system": system, "value": value}]})
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "identifier_assertions": [
            {
                "identifier_system": kind,
                "identifier_scope": "US",
                "identifier_value": approved_value,
                "valid_from": "2025-01-01",
                "valid_to": None,
            }
        ],
    }
    relationships = project(batch, context(companies=[company_by_field], crosswalk=[]))
    assert all(relationship.document["company"]["company_id"] == COMPANY for relationship in relationships)
    expired = deepcopy(company_by_field)
    expired["identifier_assertions"][0]["valid_to"] = "2025-12-31"
    assert project(batch, context(companies=[expired], crosswalk=[]))[0].document["company"]["company_id"] != COMPANY


@pytest.mark.parametrize(
    "system,value",
    [
        ("https://example.test/naic", "01234"),
        ("https://example.test/us-pseudo-ein", "123456789"),
        ("urn:oid:2.16.840.1.113883.6.300", "1234"),
        ("urn:oid:2.16.840.1.113883.6.300", "00000"),
        ("urn:oid:2.16.840.1.113883.4.4", "123 45 6789"),
    ],
)
def test_identifier_substrings_and_malformed_values_do_not_resolve_companies(system, value):
    batch = source_batch(organization_fields={"identifiers": [{"system": system, "value": value}]})
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "identifier_assertions": [
            {
                "identifier_system": "naic_company",
                "identifier_scope": "US",
                "identifier_value": "01234",
                "valid_from": "2025-01-01",
                "valid_to": None,
            }
        ],
    }
    assert (
        project(batch, context(companies=[company_by_field], crosswalk=[]))[0].document["company"]["company_id"]
        != COMPANY
    )


def test_archived_identifier_mapping_cannot_reappear_as_an_imported_company():
    batch = source_batch(
        organization_fields={
            "identifiers": [
                {
                    "system": "urn:oid:2.16.840.1.113883.6.300",
                    "value": "01234",
                }
            ]
        }
    )
    approved_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "archived": False,
        "identifier_assertions": [
            {
                "identifier_system": "naic_company",
                "identifier_scope": "US",
                "identifier_value": "01234",
                "valid_from": "2025-01-01",
                "valid_to": None,
            }
        ],
    }
    assert (
        project(batch, context(companies=[approved_by_field], crosswalk=[]))[0].document["company"]["company_id"]
        == COMPANY
    )
    archived_by_field = {**approved_by_field, "archived": True}
    suppressed_by_field = project(batch, context(companies=[archived_by_field], crosswalk=[]))[0].document
    assert suppressed_by_field["company"] is None
    assert suppressed_by_field["resolution_reason"] == "approved_company_unavailable"
    replacement_by_field = {"company_id": ADMINISTRATOR, "display_name": "Replacement"}
    explicit_by_field = project(
        batch, context(companies=[archived_by_field, replacement_by_field], crosswalk=[("insurer", ADMINISTRATOR)])
    )[0].document
    assert explicit_by_field["company"]["company_id"] == ADMINISTRATOR


def test_manual_crosswalk_target_survives_conflicting_source_identifier():
    batch = source_batch(
        organization_fields={"identifiers": [{"system": "urn:oid:2.16.840.1.113883.6.300", "value": "01234"}]}
    )
    companies = [
        {"company_id": COMPANY, "display_name": "Reviewed Company"},
        {
            "company_id": ADMINISTRATOR,
            "display_name": "Other Company",
            "identifier_assertions": [
                {
                    "identifier_system": "naic_company",
                    "identifier_value": "01234",
                    "identifier_scope": "US",
                    "valid_from": "2025-01-01",
                    "valid_to": None,
                }
            ],
        },
    ]
    relationships = project(batch, context(companies=companies))
    assert all(relationship.document["company"]["company_id"] == COMPANY for relationship in relationships)
    assert all(
        relationship.document["resolution_status"] == "conflict"
        and relationship.document["resolution_reason"] == "company_identifier_conflict"
        for relationship in relationships
    )
    assert (
        project(batch, context(companies=companies, crosswalk=[("insurer", COMPANY), ("insurer", ADMINISTRATOR)]))[
            0
        ].document["company"]
        is None
    )


def test_group_projection_uses_frozen_date_plan_overlap_and_manual_precedence():
    manual = group_assertion(group_id=None, relationship="verified_no_affiliation")
    source_assertion = group_assertion(assertion_id=OTHER_ASSERTION, provenance="source_reference")
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "group_assertions": [source_assertion, manual],
    }
    batch = source_batch(plan_fields={"period_start": "2026-01-01", "period_end": "2026-12-31"})
    relationships = project(batch, context(companies=[company_by_field]))
    parent = next(
        relationship.document
        for relationship in relationships
        if relationship.document["group"]["group_kind"] == "corporate_parent"
    )
    assert parent["group"]["group_id"] is None and parent["group"]["relationship_kind"] == "verified_no_affiliation"
    assert parent["resolution_status"] == "resolved"
    expired_company = deepcopy(company_by_field)
    for assertion in expired_company["group_assertions"]:
        assertion["valid_to"] = "2025-12-31"
    assert all(
        relationship.document["resolution_reason"] == "group_affiliation_unknown"
        for relationship in project(batch, context(companies=[expired_company]))
    )
    assert any(
        relationship.document["resolution_status"] == "resolved"
        for relationship in project(batch, context(companies=[company_by_field], as_of=date(2026, 7, 1)))
    )
    future_plan = source_batch(plan_fields={"period_start": "2027-01-01", "period_end": "2027-12-31"})
    ending_company = deepcopy(company_by_field)
    for assertion in ending_company["group_assertions"]:
        assertion["valid_to"] = "2026-12-31"
    assert all(
        relationship.document["resolution_status"] == "unresolved"
        for relationship in project(future_plan, context(companies=[ending_company]))
    )


def test_distinct_group_kinds_and_conflicting_assertions_remain_explicit():
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "group_assertions": [group_assertion(), group_assertion(group_id=OTHER_GROUP, assertion_id=OTHER_ASSERTION)],
    }
    groups = [
        {"group_id": GROUP, "display_name": "Parent One", "group_kind": "corporate_parent"},
        {"group_id": OTHER_GROUP, "display_name": "Parent Two", "group_kind": "corporate_parent"},
    ]
    relationships = project(source_batch(), context(companies=[company_by_field], groups=groups))
    conflicted_documents = [
        relationship.document
        for relationship in relationships
        if relationship.document["resolution_status"] == "conflict"
    ]
    assert {document["group"]["group_id"] for document in conflicted_documents} == {GROUP, OTHER_GROUP}
    assert any(
        relationship.document["group"]["group_kind"] == "naic_group"
        and relationship.document["resolution_status"] == "unresolved"
        for relationship in relationships
    )


def test_mapping_only_refresh_changes_context_without_changing_source_network():
    batch = source_batch()
    first = project(batch, context())
    corrected_company_by_field = {"company_id": ADMINISTRATOR, "display_name": "Corrected Company"}
    second = project(batch, context(companies=[corrected_company_by_field], crosswalk=[("insurer", ADMINISTRATOR)]))
    assert {relationship.network_resource_id for relationship in first + second} == {"network"}
    assert {relationship.document["company"]["company_id"] for relationship in second} == {ADMINISTRATOR}
    assert first == project(batch, context())


def test_raw_fhir_normalization_retains_insurer_administrator_and_parent():
    resources = [
        {"resourceType": "Organization", "id": "network", "name": "Source Network"},
        {
            "resourceType": "Organization",
            "id": "insurer",
            "name": "Source Insurance",
            "partOf": {"reference": "Organization/parent"},
        },
        {"resourceType": "Organization", "id": "parent", "name": "Source Parent"},
        {
            "resourceType": "InsurancePlan",
            "id": "plan",
            "name": "Source Plan",
            "network": [{"reference": "Organization/network"}],
            "ownedBy": {"reference": "Organization/insurer"},
            "administeredBy": {"reference": "Organization/parent"},
        },
    ]
    retained_rows = []
    for resource in resources:
        retained = materialize_provider_directory_dataset_fhir_resource(
            source_id="example-fhir",
            dataset_id="source-dataset",
            resource=resource,
            run_id="source-run",
            semantic_projection_as_of="2026-06-01",
            resource_hash_contract=SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        )
        retained_rows.append(
            {key: retained[key] for key in ("resource_type", "resource_id", "payload_hash", "payload_json")}
        )
    batch = extract_fhir_catalog_batch(retained_rows, profile="published_normalized")
    relationships = project(batch, context(companies=[], groups=[], crosswalk=[]))
    insurer = next(
        relationship.document
        for relationship in relationships
        if relationship.document["company_role"] == "insurer" and relationship.document["group"]["group_id"]
    )
    assert insurer["resolution_status"] == "resolved"
    assert insurer["company"] == {
        "company_id": fhir_catalog_organization_id("example-endpoint", "insurer", "company"),
        "display_name": "Source Insurance",
    }
    assert insurer["group"]["group_id"] == fhir_catalog_organization_id("example-endpoint", "parent", "group")
    assert insurer["group"]["display_name"] == "Source Parent"
    assert any(
        relationship.network_resource_id == "network"
        and relationship.document["company_role"] == "administrator"
        and relationship.document["company"]["display_name"] == "Source Parent"
        for relationship in relationships
    )


def imported_parent_case():
    batch = source_batch(organization_fields={"part_of_ref": "Organization/parent"})
    parent = extract_fhir_catalog_batch(
        [source_row("Organization", "parent", {"name": "Source Parent"})], profile="retained_normalized"
    ).organizations[0]
    return replace(batch, organizations=batch.organizations + (parent,))


def test_imported_company_and_parent_are_immediately_usable_with_stable_source_identity():
    batch = imported_parent_case()
    source_context = context(companies=[], groups=[], crosswalk=[])
    relationship = next(row.document for row in project(batch, source_context) if row.document["group"]["group_id"])
    assert relationship["company"]["display_name"] == "Example Insurance"
    assert relationship["group"]["display_name"] == "Source Parent"
    assert relationship["resolution_status"] == "resolved"
    renamed = replace(
        batch, organizations=tuple(replace(org, name=org.name + " Renamed") for org in batch.organizations)
    )
    updated = next(
        row.document
        for row in project(renamed, replace(source_context, source_id="renamed-alias"))
        if row.document["group"]["group_id"]
    )
    assert updated["company"]["company_id"] == relationship["company"]["company_id"]
    assert updated["group"]["group_id"] == relationship["group"]["group_id"]
    assert updated["company"]["display_name"].endswith("Renamed")
    assert fhir_catalog_organization_id("different-endpoint", "insurer", "company") != updated["company"]["company_id"]
    inactive = replace(renamed, organizations=tuple(replace(org, status="inactive") for org in renamed.organizations))
    retained = next(row.document for row in project(inactive, source_context) if row.document["group"]["group_id"])
    assert retained["company"] == updated["company"] and retained["group"] == updated["group"]


def test_unverifiable_source_dates_stay_reviewable_without_inventing_affiliation():
    partial = source_batch(plan_fields={"period_start": "2026"})
    invalid = source_batch(plan_fields={"period_start": "2026-99-99"})
    for batch in (partial, invalid):
        assert all(
            relationship.document["resolution_reason"] == "plan_period_unverified"
            for relationship in project(batch, context())
        )
    identifiers = source_batch(
        organization_fields={
            "identifiers": [{"system": "urn:oid:2.16.840.1.113883.6.300", "value": "01234", "period_start": "2026"}]
        }
    )
    projected = project(identifiers, context(crosswalk=[]))[0].document
    assert projected["company"]["company_id"] == fhir_catalog_organization_id("example-endpoint", "insurer", "company")
    assert projected["resolution_reason"] == "group_affiliation_unknown"


@pytest.mark.parametrize("field", ["period_start", "period_end"])
@pytest.mark.parametrize(
    "value",
    [
        "2026-01-01Tnot-a-time",
        "2026-01-01T25:00:00Z",
        "2026-01-01T12:60:00Z",
        "2026-01-01T12:00:60Z",
        "2026-01-01T12:00:00",
        "2026-01-01T12Z",
        "2026-01-01T12:00:00+00:60",
        "2026-01-01T12:00:00+14:01",
        "2026-01-01T12:00:00+24:00",
        "2026-01-01T12:00:00+01:00:30",
        "2026-01-01T12:00:00+01",
    ],
)
def test_malformed_plan_timestamps_remain_unverified_without_changing_source(field, value):
    batch = source_batch(plan_fields={field: value})
    before = deepcopy(batch)
    relationships = project(batch, context())
    assert all(relationship.document["resolution_reason"] == "plan_period_unverified" for relationship in relationships)
    assert all(relationship.document["group"]["group_id"] is None for relationship in relationships)
    assert batch == before


@pytest.mark.parametrize(
    "start,end",
    [
        ("2026-01-01", "2026-01-01"),
        ("2026-01-01T00:00:00Z", "2026-01-01T23:59:59Z"),
        ("2026-01-01T00:00:00.123456+14:00", "2026-01-01T00:00:00.123456+14:00"),
        ("2026-01-01T23:59:59-14:00", "2026-01-01T23:59:59-14:00"),
    ],
)
def test_verified_plan_dates_and_timestamps_keep_source_calendar_date_overlap(start, end):
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Example Insurance",
        "group_assertions": [group_assertion(start="2026-01-01", end="2026-01-01")],
    }
    batch = source_batch(plan_fields={"period_start": start, "period_end": end})
    relationships = project(batch, context(companies=[company_by_field], as_of=date(2026, 1, 1)))
    parent = next(item.document for item in relationships if item.document["group"]["group_kind"] == "corporate_parent")
    assert parent["resolution_status"] == "resolved" and parent["group"]["group_id"] == GROUP
    assert parent["plan"]["valid_from"] == start and parent["plan"]["valid_to"] == end


def test_identifier_timestamps_use_frozen_midnight_utc_without_rejecting_other_rows():
    batch = source_batch(
        organization_fields={
            "identifiers": [
                {
                    "system": "urn:oid:2.16.840.1.113883.6.300",
                    "value": "01234",
                    "period_start": "2026-06-01T12:00:00Z",
                    "period_end": "2026-12-31T23:59:59Z",
                }
            ]
        }
    )
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "identifier_assertions": [
            {
                "identifier_system": "naic_company",
                "identifier_scope": "US",
                "identifier_value": "01234",
                "valid_from": "2025-01-01",
                "valid_to": None,
            }
        ],
    }
    first_day = project(batch, context(companies=[company_by_field], crosswalk=[], as_of=date(2026, 6, 1)))
    next_day = project(batch, context(companies=[company_by_field], crosswalk=[], as_of=date(2026, 6, 2)))
    assert first_day[0].document["company"]["company_id"] != COMPANY
    assert all(relationship.document["company"]["company_id"] == COMPANY for relationship in next_day)


def test_bounds_and_invalid_context_refuse_without_partial_results():
    batch = source_batch()
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, context(), max_output_bytes=1)
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges * 1001, context())
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(batch, replace(context(), as_of="2026-06-01"))
    assert len(fhir_company_scope("source-" + "x" * 120)) == 69
    assert fhir_company_scope("one") != fhir_company_scope("two")


@pytest.mark.parametrize(
    "field,value",
    [
        ("company_id", 1),
        ("company_id", "not-a-uuid"),
        ("display_name", ""),
        ("display_name", "  padded name  "),
        ("archived", 1),
        ("aliases", None),
        ("aliases", [None]),
        ("identifier_assertions", None),
        ("identifier_assertions", [None]),
    ],
)
def test_invalid_approved_company_metadata_refuses_before_returning_mappings(field, value):
    company_by_field = {"company_id": COMPANY, "display_name": "Reviewed Company", field: value}
    with pytest.raises(ValueError):
        project(source_batch(), context(companies=[company_by_field]))


@pytest.mark.parametrize(
    "changes",
    [
        {"identifier_scope": ""},
        {"valid_from": None},
        {"valid_from": "2026-99-99"},
        {"valid_from": 2026},
        {"valid_to": "2024-12-31"},
        {"identifier_value": "00000"},
        {"identifier_value": "1234"},
    ],
)
def test_malformed_approved_identifier_assertions_cannot_establish_company_links(changes):
    assertion_by_field = {
        "identifier_system": "naic_company",
        "identifier_scope": "US",
        "identifier_value": "01234",
        "valid_from": "2025-01-01",
        "valid_to": None,
        **changes,
    }
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "identifier_assertions": [assertion_by_field],
    }
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(source_batch(), context(companies=[company_by_field]))


@pytest.mark.parametrize(
    "changes",
    [
        {"company_id": ADMINISTRATOR},
        {"assertion_id": "not-an-assertion"},
        {"group_kind": "unknown-kind"},
        {"relationship_kind": "unknown-relationship"},
        {"provenance": None},
        {"provenance": {"kind": "unreviewed"}},
        {"relationship_kind": "verified_no_affiliation"},
    ],
)
def test_invalid_group_assertions_cannot_supply_a_parent_relationship(changes):
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "group_assertions": [{**group_assertion(), **changes}],
    }
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(source_batch(), context(companies=[company_by_field]))


@pytest.mark.parametrize("parent_state", ["self", "foreign", "missing", "unnamed", "archived", "wrong_kind"])
def test_imported_parent_requires_an_available_distinct_source_organization(parent_state):
    batch = imported_parent_case()
    company_id = fhir_catalog_organization_id("example-endpoint", "insurer", "company")
    parent_id = fhir_catalog_organization_id("example-endpoint", "parent", "group")
    organizations = list(batch.organizations)
    if parent_state in {"self", "foreign", "missing"}:
        reference = {
            "self": "Organization/insurer",
            "foreign": "https://foreign.test/fhir/Organization/parent",
            "missing": "Organization/absent",
        }[parent_state]
        organizations[1] = replace(organizations[1], part_of_ref=reference)
    elif parent_state == "unnamed":
        organizations[-1] = replace(organizations[-1], name=None)
    groups = []
    if parent_state in {"archived", "wrong_kind"}:
        groups.append(
            {
                "group_id": parent_id,
                "display_name": "Reviewed Parent",
                "group_kind": "association" if parent_state == "wrong_kind" else "corporate_parent",
                "archived": parent_state == "archived",
            }
        )
    relationships = project(
        replace(batch, organizations=tuple(organizations)), context(companies=[], groups=groups, crosswalk=[])
    )
    assert relationships and all(
        relationship.document["company"]["company_id"] == company_id for relationship in relationships
    )
    assert all(relationship.document["group"]["group_id"] is None for relationship in relationships)
    assert all(relationship.document["resolution_status"] == "unresolved" for relationship in relationships)


@pytest.mark.parametrize("crosswalk", [(None,), (("Organization/insurer", COMPANY),)])
def test_crosswalks_require_closed_source_organization_ids(crosswalk):
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(source_batch(), replace(context(), company_crosswalk=crosswalk))


def test_duplicate_source_organizations_and_approved_company_ids_refuse_as_ambiguous():
    batch = source_batch()
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(replace(batch, organizations=batch.organizations + (batch.organizations[0],)), context())
    company_by_field = {"company_id": COMPANY, "display_name": "Reviewed Company"}
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(batch, context(companies=[company_by_field, deepcopy(company_by_field)]))


@pytest.mark.parametrize(
    "changes",
    [
        {"approved_companies": []},
        {"approved_companies": (None,)},
        {"approved_groups": []},
        {"company_crosswalk": []},
    ],
)
def test_caller_approval_and_crosswalk_collections_must_remain_closed(changes):
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(source_batch(), replace(context(), **changes))


@pytest.mark.parametrize("max_output_bytes", [True, 0, -1])
def test_invalid_output_budget_refuses_before_projecting_any_network(max_output_bytes):
    batch = source_batch()
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, context(), max_output_bytes=max_output_bytes)


@pytest.mark.parametrize("missing", ["name", "archived_generated_identity"])
def test_source_name_fallback_cannot_resurrect_an_archived_or_nameless_company(missing):
    batch = source_batch(organization_fields={"name": None} if missing == "name" else {})
    imported_id = fhir_catalog_organization_id("example-endpoint", "insurer", "company")
    companies = [] if missing == "name" else [{"company_id": imported_id, "display_name": "Old name", "archived": True}]
    rows = project(batch, context(companies=companies, crosswalk=[]))
    assert rows and all(row.document["company"] is None for row in rows)
    assert all(row.document["resolution_reason"] == "company_mapping_missing" for row in rows)


def test_retained_crosswalk_to_absent_organization_cannot_bind_a_different_source_company():
    batch = source_batch()
    rows = project(batch, context(crosswalk=[("absent-organization", COMPANY)]))
    imported_id = fhir_catalog_organization_id("example-endpoint", "insurer", "company")
    assert rows and all(row.document["company"]["company_id"] == imported_id for row in rows)
    assert imported_id != COMPANY


def test_nonobject_source_identifier_period_keeps_company_mapping_unverified():
    batch = source_batch(
        organization_fields={
            "name": None,
            "identifiers": [{"system": "urn:oid:2.16.840.1.113883.6.300", "value": "01234", "period": "unknown"}],
        }
    )
    company_by_field = {
        "company_id": COMPANY,
        "display_name": "Reviewed Company",
        "identifier_assertions": [
            {
                "identifier_system": "naic_company",
                "identifier_scope": "US",
                "identifier_value": "01234",
                "valid_from": "2025-01-01",
            }
        ],
    }
    rows = project(batch, context(companies=[company_by_field], crosswalk=[]))
    assert rows and all(row.document["company"] is None for row in rows)
    assert all(row.document["resolution_reason"] == "company_identifier_period_unverified" for row in rows)


def test_repeated_source_edges_are_idempotent_without_mutating_caller_approvals():
    batch, selected = source_batch(), context()
    before = deepcopy(selected)
    expected = project(batch, selected)
    assert project(replace(batch, edges=batch.edges * 3), selected) == expected
    assert selected == before


@pytest.mark.parametrize("field", ["identifier_assertions", "group_assertions"])
def test_nonlist_approved_assertions_refuse_instead_of_supplying_company_or_group_evidence(field):
    company_by_field = {"company_id": COMPANY, "display_name": "Reviewed Company", field: {"unreviewed": True}}
    with pytest.raises(FHIRCatalogEnrichmentError):
        project(source_batch(), context(companies=[company_by_field]))


def test_reviewed_company_does_not_hide_a_malformed_source_network_reference():
    batch = source_batch(plan_fields={"network_refs": ["not-a-fhir-reference"]})
    assert len(batch.edges) == 1 and batch.edges[0].resolution_reason is not None
    rows = project(batch, context())
    assert rows and all(row.document["company"]["company_id"] == COMPANY for row in rows)
    assert all(row.document["resolution_status"] == "unresolved" for row in rows)
    assert all(row.document["resolution_reason"] == batch.edges[0].resolution_reason for row in rows)


def test_approved_group_periods_accept_dates_but_refuse_noncanonical_iso_week_dates():
    from process.registry_fhir_catalog_enrichment import company_group_rows

    selected = context()
    company_by_field = deepcopy(selected.approved_companies[0])
    groups_by_id = {entry["group_id"]: entry for entry in selected.approved_groups}
    expected_group_rows = tuple(company_group_rows(company_by_field, groups_by_id, selected.as_of))
    company_by_field["group_assertions"][0]["valid_from"] = date(2025, 1, 1)
    assert tuple(company_group_rows(company_by_field, groups_by_id, selected.as_of)) == expected_group_rows
    company_by_field["group_assertions"][0]["valid_from"] = "2025-W01-3"
    with pytest.raises(FHIRCatalogEnrichmentError):
        tuple(company_group_rows(company_by_field, groups_by_id, selected.as_of))


def _rich_differential_org_rows():
    return [
        source_row(
            "Organization",
            "network",
            {"name": 'Example "Network" \\ Café', "type_codes": [{"code": "ntwk"}], "active": True},
        ),
        source_row(
            "Organization",
            "insurer",
            {
                "name": 'Example "Insurer" \\ One',
                "aliases": ['Carrier "A"', "Carrier \\ B"],
                "identifiers": [{"system": "urn:oid:2.16.840.1.113883.4.4", "value": "12-3456789"}],
            },
        ),
        source_row(
            "Organization",
            "administrator",
            {
                "name": "Example Administrator",
                "identifiers": [{"system": "urn:oid:2.16.840.1.113883.6.300", "value": "01234"}],
            },
        ),
        source_row(
            "Organization",
            "imported-insurer",
            {"name": "Imported Carrier", "part_of_ref": "https://example.test/fhir/Organization/imported-parent"},
        ),
        source_row("Organization", "imported-parent", {"name": "Imported Parent Group"}),
    ]


def _rich_differential_plan_rows():
    return [
        source_row(
            "InsurancePlan",
            "plan-one",
            {
                "name": 'Gold "Plan" \\ 2026',
                "aliases": ["Gold Plus", "Café Choice"],
                "owned_by_ref": "https://example.test/fhir/Organization/insurer",
                "administered_by_ref": "Organization/administrator",
                "network_refs": ["Organization/network"],
                "period_start": "2026-01-01",
                "period_end": "2026-12-31",
            },
        ),
        source_row(
            "InsurancePlan",
            "plan-two",
            {
                "name": "Imported Plan",
                "owned_by_ref": "Organization/imported-insurer",
                "administered_by_ref": "Organization/absent-org",
                "network_refs": ["Organization/network", "not-a-valid-ref"],
                "period_start": "2026-06-01T00:00:00Z",
                "period_end": "2026-12-31T23:59:59Z",
            },
        ),
        source_row(
            "InsurancePlan",
            "plan-foreign",
            {
                "name": "Foreign Plan",
                "owned_by_ref": "https://foreign.test/fhir/Organization/insurer",
                "network_refs": ["Organization/network"],
                "period_start": "2026",
            },
        ),
    ]


def _rich_differential_approved_records():
    companies = (
        {
            "company_id": COMPANY,
            "display_name": 'Reviewed "Company" \\ Café',
            "aliases": ['Reviewed "Alias"', "Alias \\ Two"],
            "identifier_assertions": [
                {
                    "identifier_system": "ein",
                    "identifier_scope": "US",
                    "identifier_value": "123456789",
                    "valid_from": "2025-01-01",
                    "valid_to": None,
                }
            ],
            "group_assertions": [
                group_assertion(provenance="source_reference", assertion_id=OTHER_ASSERTION, group_id=OTHER_GROUP),
                group_assertion(provenance="manual_reference", assertion_id=ASSERTION, group_id=GROUP),
            ],
        },
        {
            "company_id": ADMINISTRATOR,
            "display_name": "Reviewed Administrator",
            "identifier_assertions": [
                {
                    "identifier_system": "naic_company",
                    "identifier_scope": "US",
                    "identifier_value": "01234",
                    "valid_from": "2025-01-01",
                    "valid_to": None,
                }
            ],
            "group_assertions": [
                {
                    "assertion_id": OTHER_ASSERTION,
                    "company_id": ADMINISTRATOR,
                    "group_id": OTHER_GROUP,
                    "group_kind": "naic_group",
                    "relationship_kind": "reported_affiliation",
                    "valid_from": "2025-01-01",
                    "valid_to": "2026-12-31",
                    "provenance": {"kind": "source_reference", "evidence_ref": "naic-file"},
                }
            ],
        },
    )
    groups = (
        {"group_id": GROUP, "display_name": 'Parent "Group" \\ One', "group_kind": "corporate_parent"},
        {"group_id": OTHER_GROUP, "display_name": "NAIC Group Two", "group_kind": "naic_group"},
    )
    return companies, groups


def _rich_differential_case():
    source_rows = _rich_differential_org_rows() + _rich_differential_plan_rows()
    batch = extract_fhir_catalog_batch(source_rows, profile="retained_normalized")
    companies, groups = _rich_differential_approved_records()
    pinned = FHIRCatalogEnrichmentContext(
        source_id="example-fhir",
        as_of=date(2026, 6, 1),
        approved_companies=companies,
        approved_groups=groups,
        endpoint_id="example-endpoint",
        company_crosswalk=(("insurer", COMPANY), ("absent-org", COMPANY)),
        source_uri="https://example.test/fhir",
    )
    return batch, pinned


def test_compiled_enrichment_context_matches_uncompiled_across_roles_groups_crosswalks_and_periods():
    batch, pinned = _rich_differential_case()
    edges = batch.edges + batch.edges[:1]
    expected = enrich_fhir_catalog_edges(batch.organizations, edges, pinned)
    approved_maps = compile_fhir_catalog_approved_maps(pinned.approved_companies, pinned.approved_groups, pinned.as_of)
    compiled_shared = compile_fhir_catalog_enrichment_context(pinned, approved_maps=approved_maps)
    compiled_standalone = compile_fhir_catalog_enrichment_context(pinned)

    assert isinstance(approved_maps, FHIRCatalogApprovedEnrichmentMaps)
    assert isinstance(compiled_shared, FHIRCatalogSourceEnrichmentContext)
    assert compiled_shared.source_uri == "https://example.test/fhir/"
    assert compiled_shared.approved_maps is approved_maps

    actual_shared = enrich_fhir_catalog_edges(batch.organizations, edges, pinned, compiled=compiled_shared)
    actual_standalone = enrich_fhir_catalog_edges(batch.organizations, edges, pinned, compiled=compiled_standalone)
    actual_equal_copy = enrich_fhir_catalog_edges(
        batch.organizations, edges, deepcopy(pinned), compiled=compiled_shared
    )

    assert actual_shared == expected
    assert actual_standalone == expected
    assert actual_equal_copy == expected
    assert fhir_catalog_json_bytes([asdict(row) for row in actual_shared]) == fhir_catalog_json_bytes(
        [asdict(row) for row in expected]
    )

    second_source = replace(pinned, source_id="second-fhir", company_crosswalk=(("absent-org", ADMINISTRATOR),))
    compiled_second = compile_fhir_catalog_enrichment_context(second_source, approved_maps=approved_maps)
    assert compiled_second.approved_maps is approved_maps
    assert enrich_fhir_catalog_edges(batch.organizations, edges, second_source, compiled=compiled_second) == (
        enrich_fhir_catalog_edges(batch.organizations, edges, second_source)
    )


def test_compiled_enrichment_snapshots_are_immutable_and_validate_exact_inputs():
    batch, pinned = _rich_differential_case()
    approved_maps = compile_fhir_catalog_approved_maps(pinned.approved_companies, pinned.approved_groups, pinned.as_of)
    compiled = compile_fhir_catalog_enrichment_context(pinned, approved_maps=approved_maps)

    with pytest.raises(AttributeError):
        approved_maps.as_of = date(2026, 7, 1)
    with pytest.raises(TypeError):
        approved_maps.companies_by_id[COMPANY] = {}
    with pytest.raises(TypeError):
        approved_maps.groups_by_id[GROUP] = {}
    with pytest.raises(TypeError):
        approved_maps.companies_by_identifier[("ein", "123456789")] = frozenset()
    with pytest.raises(AttributeError):
        compiled.source_uri = None
    with pytest.raises(TypeError):
        compiled.crosswalk_by_organization["insurer"] = frozenset()

    for bad_as_of in ("2026-06-01", datetime(2026, 6, 1, tzinfo=UTC), None):
        with pytest.raises(FHIRCatalogEnrichmentError):
            compile_fhir_catalog_approved_maps(pinned.approved_companies, pinned.approved_groups, bad_as_of)

    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context("not-a-context")
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(replace(pinned, source_id=""))
    with pytest.raises(FHIRCatalogExtractionError):
        compile_fhir_catalog_enrichment_context(replace(pinned, source_uri="ftp://example.test/fhir"))
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(pinned, approved_maps={"not": "compiled"})
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(replace(pinned, as_of=date(2026, 6, 2)), approved_maps=approved_maps)
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(replace(pinned, approved_companies=()), approved_maps=approved_maps)
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(replace(pinned, approved_groups=()), approved_maps=approved_maps)

    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned, compiled="not-compiled")
    for mismatched in (
        replace(pinned, source_id="other-fhir"),
        replace(pinned, as_of=date(2026, 6, 2)),
        replace(pinned, company_crosswalk=()),
        replace(pinned, source_uri=None),
        replace(pinned, approved_companies=()),
        replace(pinned, approved_groups=()),
    ):
        with pytest.raises(FHIRCatalogEnrichmentError):
            enrich_fhir_catalog_edges(batch.organizations, batch.edges, mismatched, compiled=compiled)


def test_compiled_enrichment_matches_uncompiled_input_and_output_byte_boundaries():
    batch, pinned = _rich_differential_case()
    compiled = compile_fhir_catalog_enrichment_context(pinned)
    input_documents = [asdict(organization) for organization in batch.organizations] + [
        asdict(edge) for edge in batch.edges
    ]
    exact_input_bytes = len(
        fhir_catalog_json_bytes(
            (input_documents, pinned.approved_companies, pinned.approved_groups, pinned.company_crosswalk)
        )
    )
    compiled_input_bytes = (
        5
        + len(fhir_catalog_json_bytes(input_documents))
        + compiled.approved_maps.approved_companies_bytes
        + compiled.approved_maps.approved_groups_bytes
        + compiled.company_crosswalk_bytes
    )
    assert compiled_input_bytes == exact_input_bytes

    expected = enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned)
    exact_output_bytes = (
        2 + sum(len(fhir_catalog_json_bytes(asdict(row))) for row in expected) + max(len(expected) - 1, 0)
    )
    assert (
        enrich_fhir_catalog_edges(
            batch.organizations, batch.edges, pinned, max_output_bytes=exact_output_bytes, compiled=compiled
        )
        == expected
    )
    assert (
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned, max_output_bytes=exact_output_bytes)
        == expected
    )
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(
            batch.organizations, batch.edges, pinned, max_output_bytes=exact_output_bytes - 1, compiled=compiled
        )
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned, max_output_bytes=exact_output_bytes - 1)


def test_compiled_enrichment_matches_uncompiled_max_input_bytes_boundary(monkeypatch):
    batch, pinned = _rich_differential_case()
    # Use a single edge with a padded approved company so padded_input_bytes >= output_bytes.
    single_edge = batch.edges[:1]
    padded_company = {**pinned.approved_companies[0], "note": "x" * 4096}
    padded_context = replace(pinned, approved_companies=(padded_company, *pinned.approved_companies[1:]))
    padded_compiled = compile_fhir_catalog_enrichment_context(padded_context)
    padded_input_documents = [asdict(organization) for organization in batch.organizations] + [
        asdict(edge) for edge in single_edge
    ]
    padded_input_bytes = len(
        fhir_catalog_json_bytes(
            (
                padded_input_documents,
                padded_context.approved_companies,
                padded_context.approved_groups,
                padded_context.company_crosswalk,
            )
        )
    )
    padded_expected = enrich_fhir_catalog_edges(batch.organizations, single_edge, padded_context)
    monkeypatch.setattr(enrichment_module, "MAX_BYTES", padded_input_bytes)
    assert (
        enrich_fhir_catalog_edges(
            batch.organizations,
            single_edge,
            padded_context,
            max_output_bytes=padded_input_bytes,
            compiled=padded_compiled,
        )
        == padded_expected
    )
    assert (
        enrich_fhir_catalog_edges(batch.organizations, single_edge, padded_context, max_output_bytes=padded_input_bytes)
        == padded_expected
    )

    monkeypatch.setattr(enrichment_module, "MAX_BYTES", padded_input_bytes - 1)
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(
            batch.organizations,
            single_edge,
            padded_context,
            max_output_bytes=padded_input_bytes - 1,
            compiled=padded_compiled,
        )
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(
            batch.organizations, single_edge, padded_context, max_output_bytes=padded_input_bytes - 1
        )


def test_compiled_enrichment_skips_rebuilding_approved_and_crosswalk_maps(monkeypatch):
    batch, pinned = _rich_differential_case()
    expected = enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned)
    compiled = compile_fhir_catalog_enrichment_context(pinned)

    def fail_if_called(*args, **kwargs):
        raise AssertionError("compiled enrichment rebuilt precomputed maps")

    seen_search_names = []
    real_search_text = enrichment_module._search_text

    def traced_search_text(name, aliases):
        seen_search_names.append(name)
        return real_search_text(name, aliases)

    monkeypatch.setattr(enrichment_module, "_record_map", fail_if_called)
    monkeypatch.setattr(enrichment_module, "_approved_identifiers", fail_if_called)
    monkeypatch.setattr(enrichment_module, "_crosswalk_map", fail_if_called)
    monkeypatch.setattr(enrichment_module, "_search_text", traced_search_text)

    assert enrich_fhir_catalog_edges(batch.organizations, batch.edges, pinned, compiled=compiled) == expected
    assert 'Reviewed "Company" \\ Café' not in seen_search_names
    assert "Reviewed Administrator" not in seen_search_names


def _assert_compiled_snapshot_mismatch(batch, live_context, approved_maps, compiled):
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(live_context, approved_maps=approved_maps)
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, live_context, compiled=compiled)


def test_compiled_enrichment_snapshots_detach_nested_mutations():
    batch, pinned = _rich_differential_case()
    companies = deepcopy(pinned.approved_companies)
    companies[0]["archived"] = False
    groups = deepcopy(pinned.approved_groups)
    live_context = replace(pinned, approved_companies=companies, approved_groups=groups)

    approved_maps = compile_fhir_catalog_approved_maps(companies, groups, live_context.as_of)
    compiled = compile_fhir_catalog_enrichment_context(live_context, approved_maps=approved_maps)
    expected = enrich_fhir_catalog_edges(batch.organizations, batch.edges, live_context, compiled=compiled)

    assert (
        approved_maps.company_search_text_by_id[COMPANY] == 'reviewed "company" \\ café\nreviewed "alias"\nalias \\ two'
    )
    with pytest.raises(TypeError):
        approved_maps.company_search_text_by_id[COMPANY] = "mutated"
    with pytest.raises(TypeError):
        approved_maps.approved_companies[0]["display_name"] = "mutated"
    with pytest.raises(AttributeError):
        approved_maps.approved_companies[0]["aliases"].append("extra")
    with pytest.raises(TypeError):
        approved_maps.approved_companies[0]["group_assertions"][0]["valid_to"] = "2020-01-01"
    with pytest.raises(TypeError):
        approved_maps.companies_by_id[COMPANY]["display_name"] = "mutated"
    with pytest.raises(TypeError):
        approved_maps.groups_by_id[GROUP]["display_name"] = "mutated"

    original_company_name = companies[0]["display_name"]
    companies[0]["display_name"] = "Mutated After Compile"
    assert approved_maps.companies_by_id[COMPANY]["display_name"] == original_company_name
    _assert_compiled_snapshot_mismatch(batch, live_context, approved_maps, compiled)
    companies[0]["display_name"] = original_company_name

    companies[0]["aliases"].append("Post-Compile Alias")
    _assert_compiled_snapshot_mismatch(batch, live_context, approved_maps, compiled)
    companies[0]["aliases"].pop()

    companies[0]["group_assertions"][0]["provenance"]["evidence_ref"] = "tampered"
    _assert_compiled_snapshot_mismatch(batch, live_context, approved_maps, compiled)
    companies[0]["group_assertions"][0]["provenance"]["evidence_ref"] = "reviewed-example"

    groups[0]["display_name"] = "Mutated Group"
    _assert_compiled_snapshot_mismatch(batch, live_context, approved_maps, compiled)
    groups[0]["display_name"] = 'Parent "Group" \\ One'

    assert enrich_fhir_catalog_edges(batch.organizations, batch.edges, live_context, compiled=compiled) == expected


def test_compiled_enrichment_snapshots_enforce_exact_types_and_reject_subclasses():
    batch, pinned = _rich_differential_case()
    companies = deepcopy(pinned.approved_companies)
    companies[0]["archived"] = False
    groups = deepcopy(pinned.approved_groups)
    live_context = replace(pinned, approved_companies=companies, approved_groups=groups)
    approved_maps = compile_fhir_catalog_approved_maps(companies, groups, live_context.as_of)
    compiled = compile_fhir_catalog_enrichment_context(live_context, approved_maps=approved_maps)

    int_archived_companies = deepcopy(companies)
    int_archived_companies[0]["archived"] = 0
    _assert_compiled_snapshot_mismatch(
        batch, replace(live_context, approved_companies=int_archived_companies), approved_maps, compiled
    )

    tuple_alias_companies = deepcopy(companies)
    tuple_alias_companies[0]["aliases"] = tuple(tuple_alias_companies[0]["aliases"])
    _assert_compiled_snapshot_mismatch(
        batch, replace(live_context, approved_companies=tuple_alias_companies), approved_maps, compiled
    )

    class ContextSubclass(FHIRCatalogEnrichmentContext):
        pass

    class MapsSubclass(FHIRCatalogApprovedEnrichmentMaps):
        pass

    class CompiledSubclass(FHIRCatalogSourceEnrichmentContext):
        pass

    sub_context = ContextSubclass(**live_context.__dict__)
    sub_maps = MapsSubclass(**approved_maps.__dict__)
    sub_compiled = CompiledSubclass(**compiled.__dict__)
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(sub_context, approved_maps=approved_maps)
    with pytest.raises(FHIRCatalogEnrichmentError):
        compile_fhir_catalog_enrichment_context(live_context, approved_maps=sub_maps)
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, sub_context, compiled=compiled)
    with pytest.raises(FHIRCatalogEnrichmentError):
        enrich_fhir_catalog_edges(batch.organizations, batch.edges, live_context, compiled=sub_compiled)
