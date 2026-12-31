# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed enriched reads retain exact pins, literal filters and last-good data."""

import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import registry_fhir_catalog_read as catalog
from process.registry_catalog_policy import RegistryOrganizationVisibility

COMPANY = "11111111-1111-4111-8111-111111111111"
GROUP = "33333333-3333-4333-8333-333333333333"


def relationship_document():
    return {
        "relationship_id": "b" * 64,
        "source_id": "sample-fhir",
        "plan": {
            "resource_id": "plan-one",
            "scope_path": "InsurancePlan/plan-one/plan/0",
            "display_name": "Example Gold Plan",
            "valid_from": None,
            "valid_to": None,
        },
        "organization_reference": "Organization/insurer-one",
        "company_role": "insurer",
        "company": {"company_id": COMPANY, "display_name": "Example Insurance"},
        "group": {
            "group_id": GROUP,
            "display_name": "Example Parent",
            "group_kind": "corporate_parent",
            "relationship_kind": "verified_ownership",
            "valid_from": "2025-01-01",
            "valid_to": None,
        },
        "resolution_status": "resolved",
        "resolution_reason": None,
    }


def test_manual_company_link_does_not_invent_a_fhir_role():
    relationship_by_field = {
        **relationship_document(),
        "source_id": "registry-manual",
        "plan": None,
        "organization_reference": None,
        "company_role": None,
    }
    assert catalog._relationship_document(relationship_by_field) == relationship_by_field
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._relationship_document({**relationship_by_field, "source_id": "sample-fhir"})


@pytest.mark.parametrize("aliases", [None, "Alias", [None], [""], ["a" * 513], ["Alias", "Alias"], ["a"] * 101])
def test_plan_rejects_malformed_aliases(aliases):
    document = relationship_document()
    document["plan"]["aliases"] = aliases
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog.fhir_catalog_relationship_document(document)


def binding_document():
    return {
        "namespace": "source_binding",
        "binding_id": "44444444-4444-4444-8444-444444444444",
        "revision": 1,
        "source_system": "fhir",
        "source_id": "sample-fhir",
        "dataset_schema": "sample_source",
        "dataset_id": "capture-one",
        "producer_id": "registry-retained-normalized-fhir-v1",
        "edition_id": "edition-one",
        "source_key": "network-one",
        "source_scope": {"organization_id": "network-one", "capture_sha256": "c" * 64},
        "evidence_id": "sample-evidence",
        "evidence_sha256": "d" * 64,
        "metadata_sha256": "e" * 64,
        "accepted_at": "2026-01-01T00:00:00Z",
        "status": "current",
    }


def catalog_binding_document():
    binding = binding_document()
    binding["producer_id"] = "registry-fhir-catalog-v1"
    binding["source_scope"] = {"organization_id": "network-one", "source_generation": "c" * 64}
    binding["evidence_id"] = "c" * 64 + ":Organization/network-one"
    return binding


def test_catalog_binding_scope_is_enriched_only_and_sealer_uses_same_validator():
    binding = catalog_binding_document()
    assert catalog._fhir_binding_document(binding) == binding
    legacy_by_field = {key: entry for key, entry in binding.items() if key not in catalog._BINDING_METADATA}
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog.catalog_binding_document(legacy_by_field)


def test_reviewed_product_binding_requires_its_enclosing_network_in_reader_and_sealer():
    binding = binding_document()
    binding["source_key"] = "InsurancePlan/plan-one"
    binding["source_scope"] = {
        "insurance_plan_id": "plan-one",
        "capture_sha256": "c" * 64,
        "product_network_id": 7,
    }
    assert catalog.fhir_catalog_binding_document(binding, network_id=7) == binding
    for network_id in (None, 8):
        with pytest.raises(catalog.RegistryNetworkCatalogError):
            catalog.fhir_catalog_binding_document(binding, network_id=network_id)


@pytest.mark.parametrize(
    "field,replacement",
    [
        ("producer_id", "registry-retained-normalized-fhir-v1"),
        ("source_system", "ptg"),
        ("source_key", "another-network"),
        ("evidence_id", "c" * 64 + ":Organization/another-network"),
        ("source_scope", {"organization_id": "network-one", "source_generation": "C" * 64}),
        ("source_scope", {"organization_id": "network_one", "source_generation": "c" * 64}),
        ("source_scope", {"organization_id": "network-one", "source_generation": "c" * 63}),
        ("source_scope", {"organization_id": "network-one", "source_generation": "c" * 64, "extra": True}),
        ("source_scope", {"organization_id": "network-one", "capture_sha256": "c" * 64}),
        ("extra", True),
    ],
)
def test_catalog_binding_scope_rejects_wrong_authority_and_malformed_fields(field, replacement):
    binding = catalog_binding_document()
    binding[field] = replacement
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._fhir_binding_document(binding)


def nested_document(entries, total=None):
    total = len(entries) if total is None else total
    return {
        "total": total,
        "offset": 0,
        "limit": 5,
        "items": entries,
        "next_offset": len(entries) if len(entries) < total else None,
    }


def network_document():
    return {
        "network_id": 7,
        "display_name": "Example Network",
        "aliases": ["Example Alias"],
        "archived": False,
        "revision": 3,
        "directory_available": True,
        "priceable": None,
        "benefit_codes": None,
        "matching_relationships": nested_document([relationship_document()]),
        "source_bindings": nested_document([binding_document()]),
    }


@pytest.fixture
def page_boundary(monkeypatch):
    monkeypatch.setattr(catalog, "_NETWORK_COMPANY_SCHEMAS", {})
    connection = SimpleNamespace(
        fetchrow=AsyncMock(), fetchval=AsyncMock(return_value=True), is_in_transaction=lambda: True
    )
    manifest = SimpleNamespace(
        generation_id=9,
        manifest_sha256="f" * 64,
        approved_custom_revision=4,
        compact_layout=None,
        schema_name="sample_memberships",
    )
    snapshot_by_field = {
        "metadata_generation": "a" * 64,
        "network_generation": 9,
        "manifest_sha256": "f" * 64,
        "metadata_approved_revision": 6,
        "schema_name": "sample_metadata",
        "custody_json": {},
        "source_vector_json": [],
    }
    monkeypatch.setattr(catalog, "read_published_api_pin", AsyncMock(return_value=(manifest, None, None)))
    monkeypatch.setattr(catalog, "_metadata_pin", AsyncMock(return_value=snapshot_by_field))
    connection.fetchrow.return_value = {"total": 1, "rows_json": json.dumps([network_document()])}
    return connection, manifest, snapshot_by_field


@pytest.mark.parametrize(
    "change",
    [
        {"limit": 101},
        {"company_search": "ab"},
        {"plan_search": "  "},
        {"company_id": "company"},
        {"group_id": "00000000-0000-0000-0000-000000000000"},
        {"metadata_generation": "A" * 64},
        {"offset": 1},
        {"binding_offset": 1},
        {"relationship_offset": -1},
    ],
)
def test_reject_invalid_queries(change):
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog.FHIRCatalogQuery(**change)


def test_literal_unicode_search_and_continuation():
    query = catalog.FHIRCatalogQuery(
        company_search="  Česká_100%  ",
        plan_search="Gold\\Plan",
        offset=3,
        generation_id=9,
        metadata_generation="a" * 64,
        continuation_scope_sha256="b" * 64,
    )
    assert query.company_search == "Česká_100%"
    assert catalog._literal_pattern(query.company_search) == "%česká\\_100\\%%"
    assert catalog._literal_pattern(query.plan_search) == "%gold\\\\plan%"


@pytest.mark.parametrize(
    ("text", "pattern"),
    [(None, None), ("Example PPO", "%example%ppo%"), ("100%  Gold_Plan\\", "%100\\%%gold\\_plan\\\\%")],
)
def test_human_search_matches_ordered_literal_terms(text, pattern):
    assert catalog._literal_pattern(text) == pattern


def source_company_document(source_id="sample-fhir", name="Example Carrier"):
    return {
        "source_id": source_id,
        "endpoint_id": "sample-endpoint",
        "display_name": name,
        "provenance": "source_registration",
    }


@pytest.mark.parametrize("restricted", ["company", "group", None])
def test_source_labels_are_pinned_metadata_and_hidden_under_organization_restrictions(restricted):
    snapshot_by_field = {
        "source_vector_json": [
            {
                "source_generation": "c" * 64,
                "source_id": "sample-fhir",
                "status": "last_good",
                "source_companies": [source_company_document()],
            }
        ]
    }
    policy = RegistryOrganizationVisibility(
        (COMPANY,) if restricted == "company" else (), (GROUP,) if restricted == "group" else ()
    )
    labels = json.loads(catalog._source_company_parameters(snapshot_by_field, policy))
    if restricted:
        assert labels == []
    else:
        assert labels == [
            {"source_generation": "c" * 64, "status": "last_good", "source_companies": [source_company_document()]}
        ]
    encoded_snapshot_by_field = {"source_vector_json": json.dumps(snapshot_by_field["source_vector_json"])}
    assert json.loads(catalog._source_company_parameters(encoded_snapshot_by_field, policy)) == labels


def test_source_company_field_is_optional_and_does_not_claim_legal_ownership():
    document = network_document()
    assert catalog._network_item(document, catalog.FHIRCatalogQuery()) == document
    document["source_companies"] = [source_company_document()]
    assert catalog._network_item(document, catalog.FHIRCatalogQuery()) == document
    document["matching_relationships"]["items"][0]["company"] = None
    document["matching_relationships"]["items"][0]["group"] = None
    document["matching_relationships"]["items"][0]["organization_reference"] = None
    document["matching_relationships"]["items"][0]["resolution_status"] = "unresolved"
    document["matching_relationships"]["items"][0]["resolution_reason"] = "company_reference_missing"
    assert catalog._network_item(document, catalog.FHIRCatalogQuery())["source_companies"]
    for policy in (RegistryOrganizationVisibility((COMPANY,), ()), RegistryOrganizationVisibility((), (GROUP,))):
        with pytest.raises(catalog.RegistryNetworkCatalogError, match="policy_invalid"):
            catalog._visible_items([document], catalog.FHIRCatalogQuery(), (), policy)


def _merged_source_company_document(snapshot, count=1001):
    records = [
        {**source_company_document(f"source-{index:04}"), "endpoint_id": f"endpoint-{index // 100}"}
        for index in range(count)
    ]
    snapshot["source_vector_json"] = [
        {
            "source_generation": f"{start + 1:064x}",
            "source_id": records[start]["source_id"],
            "status": "current",
            "source_companies": [dict(record) for record in records[start : start + 100]],
        }
        for start in range(0, count, 100)
    ]
    return {**network_document(), "source_companies": records}


@pytest.mark.asyncio
@pytest.mark.parametrize("network_id", [None, 7])
async def test_merged_source_labels_above_one_source_limit_fit_list_and_detail(page_boundary, network_id):
    connection, _, snapshot = page_boundary
    document = _merged_source_company_document(snapshot)
    connection.fetchrow.return_value["rows_json"] = json.dumps([document])
    page = await catalog.read_fhir_catalog(
        connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), network_id=network_id
    )
    assert page["items"][0]["source_companies"] == document["source_companies"]
    assert len(page["items"][0]["source_companies"]) == 1001
    assert len(json.dumps(page).encode()) < catalog.MAX_CORE_BYTES


@pytest.mark.asyncio
@pytest.mark.parametrize("network_id", [None, 7])
@pytest.mark.parametrize("damage", ["type", "duplicate", "order", "field", "text", "bytes"])
async def test_merged_source_labels_keep_record_order_and_page_bounds(page_boundary, network_id, damage):
    connection, _, snapshot = page_boundary
    document = _merged_source_company_document(snapshot, 1500 if damage == "bytes" else 1001)
    records = document["source_companies"]
    if damage == "type":
        document["source_companies"] = {}
    if damage == "duplicate":
        records[500] = dict(records[499])
    if damage == "order":
        records[499], records[500] = records[500], records[499]
    if damage == "field":
        records[-1]["company_id"] = COMPANY
    if damage == "text":
        records[-1]["display_name"] = "Invalid\nCarrier"
    if damage == "bytes":
        for record in records:
            record["display_name"] = "é" * 256
    encoded = json.dumps([document], ensure_ascii=False)
    assert (len(encoded.encode()) > catalog.MAX_CORE_BYTES) is (damage == "bytes")
    connection.fetchrow.return_value["rows_json"] = encoded
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        await catalog.read_fhir_catalog(
            connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), network_id=network_id
        )


@pytest.mark.asyncio
async def test_unattached_metadata_never_pins_or_reads_directory_tables(page_boundary):
    connection, _, snapshot = page_boundary
    snapshot.update(network_generation=None, manifest_sha256=None)
    network = network_document()
    network["directory_available"] = False
    connection.fetchrow.return_value["rows_json"] = json.dumps([network])
    page = await catalog.read_fhir_catalog(
        connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), control_schema="sample_control"
    )
    assert page["generation"] is None and page["approved_custom_revision"] is None
    assert page["metadata_generation"] == "a" * 64 and page["metadata_approved_revision"] == "6"
    assert page["items"][0]["directory_available"] is False
    catalog.read_published_api_pin.assert_not_awaited()
    assert "network_membership" not in connection.fetchrow.call_args.args[0]


@pytest.mark.asyncio
async def test_unattached_read_keeps_the_readonly_repeatable_snapshot_guard(page_boundary):
    connection, _, snapshot = page_boundary
    snapshot.update(network_generation=None, manifest_sha256=None)
    connection.fetchval.return_value = False
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="transaction_required"):
        await catalog.read_fhir_catalog(connection, catalog.FHIRCatalogQuery(), excluded_network_ids=())
    connection.fetchrow.assert_not_awaited()
    catalog.read_published_api_pin.assert_not_awaited()


@pytest.mark.parametrize("attachment", [(None, "f" * 64), (9, None), (None, None), (10, "f" * 64)])
@pytest.mark.asyncio
async def test_nullable_attachment_and_explicit_generation_must_agree(page_boundary, attachment):
    connection, _, snapshot = page_boundary
    snapshot.update(zip(("network_generation", "manifest_sha256"), attachment, strict=True))
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await catalog.read_fhir_catalog(
            connection,
            catalog.FHIRCatalogQuery(generation_id=9),
            excluded_network_ids=(),
            control_schema="sample_control",
        )
    catalog.read_published_api_pin.assert_not_awaited()


@pytest.mark.asyncio
async def test_metadata_only_continuation_binds_optional_directory_attachment(page_boundary):
    connection, _, snapshot = page_boundary
    page = await catalog.read_fhir_catalog(
        connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), control_schema="sample_control"
    )
    pinned = catalog.FHIRCatalogQuery(
        metadata_generation="a" * 64, continuation_scope_sha256=page["continuation_scope_sha256"]
    )
    assert (await catalog.read_fhir_catalog(connection, pinned, excluded_network_ids=()))["generation"] == "9"
    snapshot.update(network_generation=None, manifest_sha256=None)
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await catalog.read_fhir_catalog(connection, pinned, excluded_network_ids=())


@pytest.mark.asyncio
async def test_last_good_keeps_identity_and_serving(page_boundary):
    connection, manifest, snapshot = page_boundary
    query = catalog.FHIRCatalogQuery()
    current = await catalog.read_fhir_catalog(
        connection, query, excluded_network_ids=(), control_schema="sample_control"
    )
    network = network_document()
    network["source_bindings"]["items"][0]["status"] = "last_good"
    connection.fetchrow.return_value["rows_json"] = json.dumps([network])
    retained = await catalog.read_fhir_catalog(
        connection, query, excluded_network_ids=(), control_schema="sample_control"
    )
    assert retained["items"][0]["network_id"] == current["items"][0]["network_id"] == 7
    assert retained["items"][0]["directory_available"] is True
    assert retained["generation"] == current["generation"] == str(manifest.generation_id)
    assert retained["metadata_approved_revision"] == str(snapshot["metadata_approved_revision"])
    assert retained["approved_custom_revision"] == "4"
    sql = connection.fetchrow.call_args.args[0]
    assert '"sample_metadata".registry_fhir_catalog_relationship' in sql
    assert '"sample_memberships".network_membership' in sql


@pytest.mark.asyncio
async def test_policy_and_same_edge_parameters(page_boundary):
    connection, _, _ = page_boundary
    policy = RegistryOrganizationVisibility((COMPANY,), (GROUP,))
    connection.fetchrow.return_value = {"total": 0, "rows_json": "[]"}
    await catalog.read_fhir_catalog(
        connection,
        catalog.FHIRCatalogQuery(company_id=COMPANY, plan_search="Gold Plan", search="Example PPO"),
        excluded_network_ids=(8,),
        organization_policy=policy,
        control_schema="sample_control",
    )
    sql, *parameters = connection.fetchrow.call_args.args
    assert parameters[1] == (8,)
    assert str(parameters[2][0]) == COMPANY and str(parameters[3][0]) == GROUP
    assert parameters[7] == "%gold%plan%" and parameters[9] == "%example%ppo%"
    assert "edge.company_id=$5" in sql and "edge.plan_search LIKE $8" in sql
    assert "edge.company_search LIKE $10" in sql and "edge.plan_search LIKE $10" in sql
    assert "GROUP BY network_id,visible_document" in sql


@pytest.mark.asyncio
async def test_byte_short_page_has_explicit_continuation(page_boundary):
    connection, _, _ = page_boundary
    connection.fetchrow.return_value["total"] = 20
    page = await catalog.read_fhir_catalog(
        connection, catalog.FHIRCatalogQuery(limit=10), excluded_network_ids=(), control_schema="sample_control"
    )
    assert len(page["items"]) == 1 and page["next_offset"] == 1 and page["limit"] == 10


@pytest.mark.asyncio
async def test_missing_or_hidden_network_refuses_detail(page_boundary):
    connection, _, _ = page_boundary
    connection.fetchrow.return_value = {"total": 0, "rows_json": "[]"}
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="detail_denied"):
        await catalog.read_fhir_catalog(
            connection,
            catalog.FHIRCatalogQuery(limit=1),
            excluded_network_ids=(),
            control_schema="sample_control",
            network_id=7,
        )


@pytest.mark.parametrize(
    "path,replacement",
    [
        (("source_bindings", "items", 0, "extra"), True),
        (("source_bindings", "items", 0, "source_scope", "capture_sha256"), "A" * 64),
        (("source_bindings", "items", 0, "producer_id"), "unadmitted-producer"),
        (("source_bindings", "items", 0, "accepted_at"), "2026-01-01T00:00:00+01:00"),
        (("source_bindings", "items", 0, "status"), "removed"),
        (("matching_relationships", "items", 0, "group", "group_id"), None),
    ],
)
def test_reject_malformed_nested_documents(path, replacement):
    network = network_document()
    parent = network
    for key in path[:-1]:
        parent = parent[key]
    parent[path[-1]] = replacement
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())


def test_nested_continuation_is_exact_and_distinct():
    network = network_document()
    network["matching_relationships"]["total"] = 6
    network["matching_relationships"]["next_offset"] = 1
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())
    network = network_document()
    network["matching_relationships"] = nested_document([relationship_document(), relationship_document()])
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())


def test_legacy_companies_and_boolean_offsets_refuse():
    network = network_document()
    network["companies"] = []
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())
    network = network_document()
    network["matching_relationships"]["offset"] = False
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())


@pytest.mark.asyncio
async def test_continuation_binds_policy_and_filters(page_boundary):
    connection, _, _ = page_boundary
    query = catalog.FHIRCatalogQuery(plan_search="Gold")
    page = await catalog.read_fhir_catalog(
        connection, query, excluded_network_ids=(), control_schema="sample_control", access_scope_sha256="1" * 64
    )
    pinned = catalog.FHIRCatalogQuery(
        generation_id=9,
        metadata_generation="a" * 64,
        plan_search="Gold",
        continuation_scope_sha256=page["continuation_scope_sha256"],
    )
    for changes in ({"access_scope_sha256": "2" * 64}, {"query": replace(pinned, plan_search="Silver")}):
        parameters = {"access_scope_sha256": "1" * 64, "query": pinned} | changes
        with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
            await catalog.read_fhir_catalog(
                connection, excluded_network_ids=(), control_schema="sample_control", **parameters
            )
    changed_policy = catalog.RegistryOrganizationVisibility((COMPANY,), ())
    initial = await catalog.read_fhir_catalog(
        connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), control_schema="sample_control"
    )
    pinned = catalog.FHIRCatalogQuery(
        generation_id=9, metadata_generation="a" * 64, continuation_scope_sha256=initial["continuation_scope_sha256"]
    )
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await catalog.read_fhir_catalog(
            connection,
            pinned,
            excluded_network_ids=(),
            organization_policy=changed_policy,
            control_schema="sample_control",
        )


@pytest.mark.asyncio
async def test_scope_allows_list_to_detail(page_boundary):
    connection, _, _ = page_boundary
    page = await catalog.read_fhir_catalog(
        connection,
        catalog.FHIRCatalogQuery(company_search="Example"),
        excluded_network_ids=(),
        control_schema="sample_control",
    )
    query = catalog.FHIRCatalogQuery(
        limit=1,
        company_search=" Example ",
        generation_id=9,
        metadata_generation="a" * 64,
        continuation_scope_sha256=page["continuation_scope_sha256"],
    )
    detail = await catalog.read_fhir_catalog(
        connection, query, excluded_network_ids=(), control_schema="sample_control", network_id=7
    )
    assert detail["continuation_scope_sha256"] == page["continuation_scope_sha256"]
    assert detail["limit"] == 1 and detail["items"][0]["network_id"] == 7


@pytest.mark.parametrize(
    "path,value",
    [
        (("plan", "resource_id"), "bad/id"),
        (("company_role",), "owner"),
        (("resolution_status",), "assumed"),
        (("group", "group_kind"), "unverified"),
        (("group", "relationship_kind"), "guessed"),
        (("group", "relationship_kind"), "verified_no_affiliation"),
        (("group", "valid_from"), "2026-1-1"),
        (("group", "valid_to"), "2024-01-01"),
    ],
)
def test_relationship_read_refuses_invalid_product_and_ownership_claims(path, value):
    document = relationship_document()
    target = document
    for component in path[:-1]:
        target = target[component]
    target[path[-1]] = value
    with pytest.raises((catalog.RegistryNetworkCatalogError, ValueError)):
        catalog.fhir_catalog_relationship_document(document)


def test_explicit_no_affiliation_keeps_a_company_without_an_invented_group():
    document = relationship_document()
    document["group"].update(group_id=None, display_name=None, relationship_kind="verified_no_affiliation")
    assert catalog.fhir_catalog_relationship_document(document) is document
    document["group"]["relationship_kind"] = "reported_affiliation"
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog.fhir_catalog_relationship_document(document)


@pytest.mark.asyncio
@pytest.mark.parametrize("hidden", ["network", "company", "group", "duplicate"])
async def test_returned_rows_cannot_bypass_visibility_policy(page_boundary, hidden):
    connection, _, _ = page_boundary
    options_by_name = {"excluded_network_ids": ()}
    if hidden == "network":
        options_by_name["excluded_network_ids"] = (7,)
    elif hidden == "company":
        options_by_name["organization_policy"] = RegistryOrganizationVisibility((COMPANY,), ())
    elif hidden == "group":
        options_by_name["organization_policy"] = RegistryOrganizationVisibility((), (GROUP,))
    else:
        connection.fetchrow.return_value = {"total": 2, "rows_json": json.dumps([network_document()] * 2)}
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        await catalog.read_fhir_catalog(connection, catalog.FHIRCatalogQuery(), **options_by_name)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entry",
    [None, {"total": 1, "rows_json": "[]"}, {"total": 1, "rows_json": "{}"}, {"total": 0, "rows_json": "[{}]"}],
)
async def test_incomplete_or_inconsistent_page_never_returns_a_partial_success(page_boundary, entry):
    connection, _, _ = page_boundary
    connection.fetchrow.return_value = entry
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        await catalog.read_fhir_catalog(connection, catalog.FHIRCatalogQuery(), excluded_network_ids=())


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["query", "detail_offset", "nested_offset", "policy"])
async def test_invalid_read_contract_refuses_before_metadata_pin(page_boundary, case):
    connection, _, _ = page_boundary
    options_by_name = {"query": catalog.FHIRCatalogQuery(), "excluded_network_ids": ()}
    if case == "query":
        options_by_name["query"] = SimpleNamespace()
    elif case == "detail_offset":
        options_by_name.update(
            query=catalog.FHIRCatalogQuery(offset=1, metadata_generation="a" * 64, continuation_scope_sha256="b" * 64),
            network_id=7,
        )
    elif case == "nested_offset":
        options_by_name["query"] = catalog.FHIRCatalogQuery(
            binding_offset=1, metadata_generation="a" * 64, continuation_scope_sha256="b" * 64
        )
    else:
        options_by_name["organization_policy"] = {"excluded_company_ids": []}
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        await catalog.read_fhir_catalog(connection, **options_by_name)
    catalog._metadata_pin.assert_not_awaited()
    connection.fetchrow.assert_not_awaited()


@pytest.mark.parametrize("mutation", ["missing_metadata", "namespace", "organization"])
def test_retained_binding_requires_its_closed_identity_and_metadata(mutation):
    binding = binding_document()
    if mutation == "missing_metadata":
        binding.pop("metadata_sha256")
    elif mutation == "namespace":
        binding["namespace"] = "assumed"
    else:
        binding["source_scope"]["organization_id"] = "bad/id"
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog.fhir_catalog_binding_document(binding)


def test_nested_paging_requires_exact_offset_and_next_cursor():
    network = network_document()
    network["source_bindings"]["next_offset"] = 1
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())
    network["source_bindings"]["next_offset"] = None
    network["source_bindings"]["limit"] = 4
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog._network_item(network, catalog.FHIRCatalogQuery())


@pytest.mark.parametrize("field", ["company_search", "plan_search"])
@pytest.mark.parametrize("value", [True, 123, ["Example"]])
def test_search_text_must_be_literal_text_instead_of_an_untyped_filter(field, value):
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="request_invalid"):
        catalog.FHIRCatalogQuery(**{field: value})


def test_relationship_dates_refuse_noncanonical_iso_week_spelling():
    document = relationship_document()
    document["group"]["valid_from"] = "2025-W01-3"
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        catalog.fhir_catalog_relationship_document(document)


@pytest.mark.asyncio
async def test_changed_pinned_directory_manifest_refuses_before_reading_network_rows(page_boundary):
    connection, manifest, _snapshot = page_boundary
    catalog.read_published_api_pin.return_value = (
        SimpleNamespace(**{**vars(manifest), "manifest_sha256": "e" * 64}),
        None,
        None,
    )
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await catalog.read_fhir_catalog(connection, catalog.FHIRCatalogQuery(), excluded_network_ids=())
    connection.fetchrow.assert_not_awaited()


@pytest.mark.asyncio
async def test_unattached_metadata_cannot_claim_provider_directory_availability(page_boundary):
    connection, _, snapshot = page_boundary
    snapshot.update(network_generation=None, manifest_sha256=None)
    with pytest.raises(catalog.RegistryNetworkCatalogError):
        await catalog.read_fhir_catalog(connection, catalog.FHIRCatalogQuery(), excluded_network_ids=())
    catalog.read_published_api_pin.assert_not_awaited()


def _near_limit_network_documents():
    documents = []
    for network_id in range(1, 101):
        document = network_document()
        document.update(
            network_id=network_id,
            aliases=[],
            matching_relationships=nested_document([]),
            source_bindings=nested_document([]),
        )
        documents.append(document)
    remaining = catalog.MAX_CORE_BYTES - 100 - len(json.dumps(documents, separators=(",", ":")).encode())
    for document in documents:
        for index in range(100):
            overhead = 3 if document["aliases"] else 2
            width = min(512, remaining - overhead)
            if width < 1:
                break
            prefix = str(index) + ":"
            alias = prefix + "x" * (width - len(prefix)) if width >= len(prefix) else "z" * width
            document["aliases"].append(alias)
            remaining -= width + overhead
    return documents


@pytest.mark.asyncio
async def test_final_response_envelope_is_bounded_even_when_every_network_row_fits(page_boundary):
    connection, _, _ = page_boundary
    rows_json = json.dumps(_near_limit_network_documents(), separators=(",", ":"))
    assert 0 <= catalog.MAX_CORE_BYTES - len(rows_json.encode()) <= 104
    connection.fetchrow.return_value = {"total": 100, "rows_json": rows_json}
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="response_bounds"):
        await catalog.read_fhir_catalog(connection, catalog.FHIRCatalogQuery(limit=100), excluded_network_ids=())


def test_page_sql_guards_search_materialized_ctes_when_unfiltered():
    assert "WHERE edge.metadata_generation=$1 AND $10::text IS NOT NULL" in catalog._PAGE_SQL
    assert "AND ($7::text IS NOT NULL OR $10::text IS NOT NULL)" in catalog._PAGE_SQL


@pytest.mark.parametrize("summary", ["", "company", "plan", "rollup"])
def test_page_sql_reads_filtered_networks_by_index(summary):
    summarized = bool(summary)
    sql, _ = catalog._catalog_page_statement({"schema_name": "sample_metadata"}, None, summary=summary)
    edge_networks = sql.split("edge_networks AS MATERIALIZED (")[1].split("), visible_edges")[0]
    assert "$5::uuid IS NOT NULL OR $6::uuid IS NOT NULL OR $7::text IS NOT NULL" in edge_networks
    # A label disjunction here would hide the company trigram index from the planner.
    assert "source_companies" not in edge_networks and "EXISTS" not in edge_networks
    assert ("registry_fhir_catalog_network_company" in sql) is summarized
    assert "network.network_id IN (SELECT network_id FROM edge_networks)" in sql
    assert "candidate.document_json->>'evidence_id') COLLATE \"C\">=company.source_generation" in sql
    # Shared documents, redaction and nested offsets keep the grouped read for that page row.
    assert "GROUP BY network_id,visible_document" in sql
    assert ("WHERE NOT summary.exact" in sql) is summarized
    # Plan filters read the summary only when its key holds plan_search.
    assert ("summary.plan_search LIKE $8" in sql) is (summary == "plan")
    assert ("EXISTS(SELECT 1 FROM company_keys edge" in sql) is summarized
    # Text search matches summary keys only when they also hold plan_search.
    assert ("JOIN searched_edges searched" in sql) is (summary != "plan")
    assert ("summary.company_search LIKE $10" in sql) is (summary == "plan")
    # The roll-up across plans answers plan-free reads in place of the plan-split summary.
    assert ("registry_fhir_catalog_network_company_rollup" in sql) is (summary == "rollup")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "plan_search", "summary"),
    [
        ("rollup", None, "rollup"),
        ("rollup", "Gold Plan", "plan"),
        ("plan", None, "plan"),
        ("plan", "Gold Plan", "plan"),
        ("company", None, "company"),
        ("company", "Gold Plan", ""),
        ("", None, ""),
        (None, None, ""),
    ],
)
async def test_summary_statement_matches_the_stored_summary(page_boundary, stored, plan_search, summary):
    connection, _, _ = page_boundary
    connection.fetchval.side_effect = lambda sql, *args: stored if "to_regclass" in sql else True
    for _ in range(2):
        await catalog.read_fhir_catalog(
            connection,
            catalog.FHIRCatalogQuery(company_search="Example", plan_search=plan_search),
            excluded_network_ids=(),
            control_schema="sample_control",
        )
        sql = connection.fetchrow.call_args.args[0]
        assert ('"sample_metadata".registry_fhir_catalog_network_company' in sql) is bool(summary)
        assert ("summary.plan_search LIKE $8" in sql) is (summary == "plan")
        assert ("registry_fhir_catalog_network_company_rollup" in sql) is (summary == "rollup")
    lookups = [call for call in connection.fetchval.call_args_list if "to_regclass" in call.args[0]]
    # One lookup per published schema.
    assert len(lookups) == 1


@pytest.mark.asyncio
async def test_control_row_validates_once(monkeypatch):
    from process import registry_fhir_catalog_custody as custody

    validate = AsyncMock(side_effect=[ValueError("rejected"), None, None, None])
    monkeypatch.setattr(custody, "validate_fhir_catalog_snapshot_record", validate)
    monkeypatch.setattr(catalog, "_VALIDATED_ROW", {})
    connection = SimpleNamespace(execute=AsyncMock(), is_in_transaction=lambda: True)
    snapshot_by_field = {"metadata_generation": "a" * 64, "source_vector_json": "[]"}
    with pytest.raises(ValueError, match="rejected"):
        await catalog._validated_snapshot(connection, snapshot_by_field)
    await catalog._validated_snapshot(connection, snapshot_by_field)
    await catalog._validated_snapshot(connection, dict(snapshot_by_field))
    assert validate.await_count == 2
    connection.execute.assert_not_awaited()
    await catalog._validated_snapshot(connection, snapshot_by_field | {"source_vector_json": "[{}]"})
    connection.is_in_transaction = lambda: False
    await catalog._validated_snapshot(connection, snapshot_by_field | {"source_vector_json": "[{}]"})
    assert validate.await_count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("metadata_approved_revision", [6, 9])
async def test_standalone_catalog_serves_with_native_manifest_when_generation_and_digest_match(
    page_boundary, metadata_approved_revision
):
    connection, manifest, snapshot = page_boundary
    native_manifest = SimpleNamespace(**{**vars(manifest), "source_generations": {"fhir_catalog": "b" * 64}})
    catalog.read_published_api_pin.return_value = (native_manifest, None, None)
    snapshot.update(
        metadata_generation="a" * 64,
        metadata_approved_revision=metadata_approved_revision,
        accounting_json={"registry_fhir_catalog_network": {"rows": 1}},
    )
    page = await catalog.read_fhir_catalog(
        connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), control_schema="sample_control"
    )
    assert page["generation"] == "9"
    assert page["metadata_generation"] == "a" * 64
    assert page["metadata_approved_revision"] == str(metadata_approved_revision)
    detail = await catalog.read_fhir_catalog(
        connection,
        catalog.FHIRCatalogQuery(
            generation_id=9,
            metadata_generation="a" * 64,
            continuation_scope_sha256=page["continuation_scope_sha256"],
        ),
        excluded_network_ids=(),
        network_id=7,
        control_schema="sample_control",
    )
    assert detail["generation"] == "9"
    assert detail["metadata_generation"] == "a" * 64


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "imported_accounting_dict",
        "imported_accounting_str",
        "imported_custody_inputs",
        "wrong_digest",
        "native_revision_exceeds_manifest",
    ],
)
async def test_directory_manifest_rejects_repointed_imported_or_mismatched_catalog(page_boundary, damage):
    """Reject imported-inventory, mismatched-digest, and over-revision snapshots against native manifests."""
    connection, manifest, snapshot = page_boundary
    native_manifest = SimpleNamespace(**{**vars(manifest), "source_generations": {"fhir_catalog": "b" * 64}})
    catalog.read_published_api_pin.return_value = (native_manifest, None, None)
    inventory = {"contract": "registry-imported-catalog-inputs-v1", "token": "c" * 64, "native_sources": []}
    if damage == "imported_accounting_dict":
        snapshot["accounting_json"] = {"imported_source_inventory": inventory}
    if damage == "imported_accounting_str":
        snapshot["accounting_json"] = json.dumps({"imported_source_inventory": inventory})
    if damage == "imported_custody_inputs":
        snapshot["custody_json"] = {"inputs": {"imported_source_inventory": inventory}}
    if damage == "wrong_digest":
        catalog.read_published_api_pin.return_value = (
            SimpleNamespace(**{**vars(native_manifest), "manifest_sha256": "e" * 64}),
            None,
            None,
        )
    if damage == "native_revision_exceeds_manifest":
        snapshot.update(metadata_generation="b" * 64, metadata_approved_revision=7)
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await catalog.read_fhir_catalog(
            connection, catalog.FHIRCatalogQuery(), excluded_network_ids=(), control_schema="sample_control"
        )
    connection.fetchrow.assert_not_awaited()
