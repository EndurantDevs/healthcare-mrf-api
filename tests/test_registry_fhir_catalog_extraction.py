# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Catalog extraction retains source scope without allocating registry identities."""

import json
from copy import deepcopy
from dataclasses import asdict
from unittest.mock import AsyncMock, Mock

import pytest

from process.registry_fhir_catalog_extraction import (
    FHIRCatalogExtractionError,
    extract_fhir_catalog_batch,
    fhir_catalog_text,
    fhir_source_uri,
    is_non_fhir_insurance_plan_row,
    is_non_fhir_organization_row,
    is_source_resource_id_for_kind,
    iter_fhir_catalog_pages,
)


@pytest.fixture(autouse=True)
def legacy_storage_layout(monkeypatch):
    """These protocol mocks describe the existing ordinary resource heap."""
    from process import provider_directory_compact_edition

    monkeypatch.setattr(provider_directory_compact_edition, "compact_edition_tables", AsyncMock(return_value=None))


def row(resource_type, resource_id, payload, *, raw=False):
    return {
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": "a" * 64,
        "payload_json": {"resourceType": resource_type, "id": resource_id, **payload} if raw else payload,
    }


def test_raw_declared_and_ordinary_organizations_remain_source_observations():
    batch = extract_fhir_catalog_batch(
        [
            row(
                "Organization",
                "network",
                {"name": "Example Network", "type": [{"text": "ntwk"}], "active": False},
                raw=True,
            ),
            row("Organization", "owner", {"name": "Example Insurer", "alias": ["Example"]}, raw=True),
        ],
        profile="raw_fhir",
    )
    assert [
        (organization.resource_id, organization.declared_network, organization.status)
        for organization in batch.organizations
    ] == [("network", True, "inactive"), ("owner", False, "unknown")]
    assert batch.organizations[1].aliases == ("Example",)
    assert batch.edges == () and batch.source_rows == 2
    assert all("archived" not in asdict(organization) for organization in batch.organizations)


def test_raw_plan_edges_keep_exact_scope_and_distinct_owner_and_administrator():
    plan = row(
        "InsurancePlan",
        "plan",
        {
            "name": "Example Choice",
            "alias": ["Choice"],
            "status": "active",
            "identifier": [{"system": "urn:example:product", "value": "product"}],
            "ownedBy": {"reference": "Organization/insurer"},
            "administeredBy": {"reference": "Organization/administrator"},
            "period": {"start": "2026-01-01", "end": "2026-12-31"},
            "coverageArea": [{"reference": "Location/state"}],
            "network": [{"reference": "Organization/network"}],
            "plan": [{"identifier": [{"value": "plan-variant"}], "network": [{"reference": "Organization/network"}]}],
            "coverage": [
                {
                    "type": {"coding": [{"code": "medical"}]},
                    "network": [{"reference": "Organization/network-two"}],
                    "benefit": [{"type": {"text": "Medical"}, "requirement": "Referral"}],
                }
            ],
        },
        raw=True,
    )
    batch = extract_fhir_catalog_batch([plan], profile="raw_fhir")
    assert [edge.scope_path for edge in batch.edges] == ["/network/0", "/plan/0/network/0", "/coverage/0/network/0"]
    assert [edge.network_resource_id for edge in batch.edges] == ["network", "network", "network-two"]
    assert all(edge.plan_resource_id == "plan" and edge.plan_name == "Example Choice" for edge in batch.edges)
    assert all(
        edge.owner_ref == "Organization/insurer"
        and edge.administrator_ref == "Organization/administrator"
        and edge.valid_from == "2026-01-01"
        and edge.valid_to == "2026-12-31"
        for edge in batch.edges
    )
    assert batch.edges[1].scope_identifiers == ({"value": "plan-variant"},)
    assert batch.edges[2].benefits[0]["requirement"] == "Referral"
    assert batch.edges[2].geography == ("Location/state",)


def test_normalized_aggregate_does_not_invent_top_level_scope_or_merge_networks():
    batch = extract_fhir_catalog_batch(
        [
            row("Organization", "unreferenced", {"name": "Shared Name", "type_codes": [{"code": "ntwk"}]}),
            row("Organization", "network", {"name": "Shared Name", "type_codes": [{"text": "ntwk"}]}),
            row(
                "InsurancePlan",
                "plan",
                {
                    "name": "Choice",
                    "aliases": ["Option"],
                    "owned_by_ref": "Organization/owner",
                    "network_refs": ["Organization/network"],
                    "plan_backbones": [
                        {"network_refs": ["Organization/network"], "identifiers": [{"value": "variant"}]}
                    ],
                    "coverage": [
                        {"network_refs": ["Organization/network"], "benefits": [{"type_codes": [{"code": "medical"}]}]}
                    ],
                },
            ),
        ],
        profile="retained_normalized",
    )
    assert len(batch.organizations) == 2 and all(organization.declared_network for organization in batch.organizations)
    assert [edge.scope_path for edge in batch.edges] == [
        "/normalized_aggregate/0",
        "/plan/0/network/0",
        "/coverage/0/network/0",
    ]
    assert batch.edges[2].benefits == ({"type_codes": [{"code": "medical"}]},)
    assert all(edge.plan_aliases == ("Option",) for edge in batch.edges)


def test_published_normalized_payloads_keep_normalized_scope_without_claiming_raw_fhir():
    rows = [
        row("Organization", "network", {"name": "Example", "type_codes": [{"text": "ntwk"}]}),
        row(
            "InsurancePlan",
            "plan",
            {
                "name": "Choice",
                "owned_by_ref": "Organization/insurer",
                "network_refs": ["Organization/network"],
                "coverage": [{"network_refs": ["Organization/network"]}],
            },
        ),
    ]
    batch = extract_fhir_catalog_batch(rows, profile="published_normalized")
    assert batch.organizations[0].declared_network
    assert [edge.scope_path for edge in batch.edges] == ["/normalized_aggregate/0", "/coverage/0/network/0"]
    assert all(edge.owner_ref == "Organization/insurer" for edge in batch.edges)
    with pytest.raises(FHIRCatalogExtractionError):
        extract_fhir_catalog_batch(rows, profile="raw_fhir")


def alias_row(resource_type, profile, aliases, *, name="Example"):
    is_raw = profile == "raw_fhir"
    payload = {"name": name, "alias" if is_raw else "aliases": aliases}
    if resource_type == "InsurancePlan":
        payload.update(
            {"network": [{"reference": "Organization/network"}]}
            if is_raw
            else {"network_refs": ["Organization/network"]}
        )
    return row(resource_type, "example", payload, raw=is_raw)


@pytest.mark.parametrize("profile", ["raw_fhir", "published_normalized", "retained_normalized"])
@pytest.mark.parametrize("resource_type", ["Organization", "InsurancePlan"])
def test_optional_aliases_keep_valid_text_without_changing_source_facts(resource_type, profile):
    aliases = [
        " Good ",
        "é" * 256,
        "é" * 257,
        "x" * 513,
        "bad\nalias",
        "bad\x7falias",
        "",
        "  ",
        None,
        7,
        "Good",
        "Second",
    ]
    source_row = alias_row(resource_type, profile, aliases)
    original = deepcopy(source_row)
    batch = extract_fhir_catalog_batch([source_row], profile=profile)
    valid_aliases = ["Good", "é" * 256, "Second"]
    assert batch == extract_fhir_catalog_batch([alias_row(resource_type, profile, valid_aliases)], profile=profile)
    assert source_row == original
    if resource_type == "Organization":
        fact = batch.organizations[0]
        assert (fact.resource_id, fact.name, fact.aliases) == ("example", "Example", tuple(valid_aliases))
        assert not fact.declared_network
    else:
        fact = batch.edges[0]
        assert (fact.plan_resource_id, fact.plan_name, fact.plan_aliases) == (
            "example",
            "Example",
            tuple(valid_aliases),
        )
        assert fact.network_resource_id == "network"
    assert fact.source_hash == source_row["payload_hash"]


@pytest.mark.parametrize("profile", ["raw_fhir", "published_normalized", "retained_normalized"])
@pytest.mark.parametrize("resource_type", ["Organization", "InsurancePlan"])
def test_optional_alias_filter_retains_collection_input_and_primary_name_guards(resource_type, profile):
    def extract(aliases, **options):
        name = options.pop("name", "Example")
        return extract_fhir_catalog_batch(
            [alias_row(resource_type, profile, aliases, name=name)], profile=profile, **options
        )

    assert extract(["x" * 513] * 100) == extract([])
    for aliases in (["Good"] * 101, ["x" * 513] * 101, "Good", {"alias": "Good"}):
        with pytest.raises(FHIRCatalogExtractionError):
            extract(aliases)
    for name in (7, {"name": "Example"}, "\ud800", "a" * 512 + "\ud800"):
        with pytest.raises(FHIRCatalogExtractionError):
            extract(["Good"], name=name)
    for raw_name, expected in (
        ("Example\rHealth", "Example Health"),
        ("Sample\x1aClinic", "Sample Clinic"),
        ("Example\r\n\tPlan", "Example Plan"),
        ("Example\x7fName", "Example Name"),
        (" \r\n\x1a\x7f ", None),
        ("x" * 513, "x" * 512),
        ("é" * 257, "é" * 256),
        ("a" + "é" * 256, "a" + "é" * 255),
        ("a" * 511 + " é", "a" * 511),
        ("\r\n" + "x" * 512, "x" * 512),
    ):
        batch = extract(["Good"], name=raw_name)
        extracted_name = batch.organizations[0].name if resource_type == "Organization" else batch.edges[0].plan_name
        assert extracted_name == expected
        if extracted_name is not None:
            assert len(extracted_name.encode()) <= 512
    for strict_bad in ("bad\nname", "bad\x7fname", "x" * 513, "é" * 257):
        with pytest.raises(FHIRCatalogExtractionError):
            fhir_catalog_text(strict_bad, 512)
    with pytest.raises(FHIRCatalogExtractionError, match="input_bounds"):
        extract(["x" * 2048], max_input_bytes=1024)


def test_foreign_missing_and_malformed_references_remain_unresolved():
    batch = extract_fhir_catalog_batch(
        [
            row(
                "InsurancePlan",
                "plan",
                {
                    "network": [
                        {"reference": "https://example.test/fhir/Organization/local"},
                        {"reference": "https://foreign.test/fhir/Organization/local"},
                        {"reference": "https://example.test/fhir-other/Organization/local"},
                        {"identifier": {"value": "unknown"}},
                        {"reference": " Organization/local "},
                        {"reference": "Organization/not-imported"},
                    ]
                },
                raw=True,
            )
        ],
        profile="raw_fhir",
        source_uri="https://example.test/fhir",
    )
    assert [(edge.network_resource_id, edge.resolution_reason) for edge in batch.edges] == [
        ("local", None),
        (None, "reference_outside_source"),
        (None, "reference_outside_source"),
        (None, "reference_missing"),
        (None, "reference_invalid"),
        ("not-imported", None),
    ]
    assert batch.edges[3].network_ref is None


def test_role_and_affiliation_references_include_recognized_raw_extensions():
    batch = extract_fhir_catalog_batch(
        [
            row(
                "PractitionerRole",
                "role",
                {
                    "network": [{"reference": "Organization/direct"}],
                    "extension": [
                        {
                            "url": "https://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                            "valueReference": {"reference": "Organization/extended"},
                        }
                    ],
                },
                raw=True,
            ),
            row(
                "OrganizationAffiliation",
                "affiliation",
                {"network": [{"reference": "Organization/affiliated"}]},
                raw=True,
            ),
        ],
        profile="raw_fhir",
    )
    assert [edge.network_resource_id for edge in batch.edges] == ["direct", "extended", "affiliated"]
    assert all(edge.plan_resource_id is None and edge.plan_name is None for edge in batch.edges)


def test_replay_and_rename_never_allocate_or_change_source_identity():
    original_rows = [row("Organization", "network", {"name": "Original", "type_codes": [{"code": "ntwk"}]})]
    first = extract_fhir_catalog_batch(original_rows, profile="retained_normalized")
    assert first == extract_fhir_catalog_batch(original_rows, profile="retained_normalized")
    renamed = extract_fhir_catalog_batch(
        [row("Organization", "network", {"name": "Renamed", "type_codes": [{"code": "ntwk"}], "active": False})],
        profile="retained_normalized",
    )
    assert first.organizations[0].resource_id == renamed.organizations[0].resource_id
    assert set(asdict(renamed.organizations[0])) == {
        "resource_id",
        "name",
        "aliases",
        "declared_network",
        "status",
        "identifiers",
        "source_hash",
        "part_of_ref",
    }


def test_unreferenced_plan_and_nested_metadata_remain_unassigned_observations():
    batch = extract_fhir_catalog_batch(
        [
            row(
                "InsurancePlan",
                "unreferenced",
                {
                    "name": "Unassigned Choice",
                    "owned_by_ref": "Organization/insurer",
                    "plan_backbones": [{"identifiers": [{"value": "variant"}], "network_refs": []}],
                    "coverage": [{"benefits": [{"requirement": "Referral"}]}],
                },
            )
        ],
        profile="retained_normalized",
    )
    assert [edge.scope_path for edge in batch.edges] == [
        "/normalized_aggregate/0",
        "/plan/0/network/0",
        "/coverage/0/network/0",
    ]
    assert all(
        edge.network_ref is None and edge.network_resource_id is None and edge.resolution_reason == "reference_missing"
        for edge in batch.edges
    )
    assert all(
        edge.plan_name == "Unassigned Choice" and edge.owner_ref == "Organization/insurer" for edge in batch.edges
    )
    assert batch.edges[1].scope_identifiers == ({"value": "variant"},)
    assert batch.edges[2].benefits == ({"requirement": "Referral"},)


@pytest.mark.parametrize("mutation", ["hash", "duplicate", "profile", "identity", "name", "input", "output"])
def test_invalid_or_overlarge_batch_refuses_without_truncation(mutation):
    rows = [row("Organization", "network", {"name": "Example"})]
    options_by_name = {"profile": "retained_normalized"}
    if mutation == "hash":
        rows[0]["payload_hash"] = "A" * 64
    if mutation == "duplicate":
        rows *= 2
    if mutation == "profile":
        options_by_name["profile"] = "unknown"
    if mutation == "identity":
        rows[0]["payload_json"]["resource_id"] = "different"
    if mutation == "name":
        rows[0]["payload_json"]["name"] = 123
    if mutation in {"input", "output"}:
        options_by_name["max_" + mutation + "_bytes"] = 1
    with pytest.raises(FHIRCatalogExtractionError):
        extract_fhir_catalog_batch(rows, **options_by_name)


def page_record(resource_id, *, size=400):
    return {
        **row("Organization", resource_id, {"name": "Example"}),
        "row_bytes": size,
        "payload_json": json.dumps({"name": "Example"}),
    }


@pytest.mark.asyncio
async def test_page_iterator_advances_exact_keyset_and_never_writes_or_commits():
    connection = Mock(
        is_in_transaction=Mock(return_value=True),
        fetchval=AsyncMock(return_value="repeatable read"),
        fetch=AsyncMock(side_effect=[[page_record("one")], [page_record("two")], []]),
    )
    pages = [
        page
        async for page in iter_fhir_catalog_pages(
            connection, schema_name="source_schema", dataset_id="dataset", page_rows=2, page_bytes=1024
        )
    ]
    assert [page[0]["resource_id"] for page in pages] == ["one", "two"]
    assert connection.fetch.await_args_list[1].args[3:5] == ("Organization", "one")
    assert connection.fetch.await_args_list[2].args[3:5] == ("Organization", "two")
    query = connection.fetch.await_args_list[0].args[0]
    assert 'resource_type COLLATE "C"' in query and "sum(row_bytes)" in query
    assert 'resource_type COLLATE "C"=$3::text AND $3::text=ANY($2::text[])' in query
    assert 'resource_type COLLATE "C"=ANY($2::text[])' in query and 'resource_type COLLATE "C">$3::text' in query
    assert 'resource_id COLLATE "C")>(' not in query
    assert not any(call[0] in {"execute", "executemany", "commit", "transaction"} for call in connection.mock_calls)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["no-transaction", "read-committed", "oversize"])
async def test_page_iterator_refuses_unpinned_or_overlarge_pages(mode):
    connection = Mock(
        is_in_transaction=Mock(return_value=mode != "no-transaction"),
        fetchval=AsyncMock(return_value="read committed" if mode == "read-committed" else "repeatable read"),
        fetch=AsyncMock(return_value=[page_record("one", size=2048)]),
    )
    with pytest.raises(FHIRCatalogExtractionError):
        async for page in iter_fhir_catalog_pages(
            connection, schema_name="source_schema", dataset_id="dataset", page_bytes=1024
        ):
            pytest.fail(f"refused page unexpectedly yielded {len(page)} rows")
    if mode != "oversize":
        connection.fetch.assert_not_awaited()


@pytest.mark.asyncio
async def test_named_pages_keep_one_global_keyset_and_bound():
    connection = Mock(
        is_in_transaction=Mock(return_value=True),
        fetchval=AsyncMock(return_value="repeatable read"),
        fetch=AsyncMock(side_effect=[[page_record("one")], [page_record("two")], []]),
    )
    pages = [
        page
        async for page in iter_fhir_catalog_pages(
            connection,
            schema_name="source_schema",
            dataset_id="dataset",
            resource_relation={"schema": "source_schema", "name": "dataset_resources"},
            page_rows=2,
            page_bytes=1024,
        )
    ]
    assert [page[0]["resource_id"] for page in pages] == ["one", "two"]
    calls = connection.fetch.await_args_list
    assert calls[1].args[3:5] == ("Organization", "one")
    assert calls[2].args[3:5] == ("Organization", "two")
    sql = calls[0].args[0]
    assert 'FROM "source_schema"."dataset_resources"' in sql
    assert sql.count("LIMIT $5") == 3 and sql.count("sum(row_bytes)") == 1
    assert calls[0].args[-2:] == (2, 1024)


@pytest.mark.asyncio
async def test_page_iteration_refuses_ended_transaction_before_next_query():
    connection = Mock(
        is_in_transaction=Mock(return_value=True),
        fetchval=AsyncMock(return_value="repeatable read"),
        fetch=AsyncMock(return_value=[page_record("one")]),
    )
    pages = iter_fhir_catalog_pages(connection, schema_name="source_schema", dataset_id="dataset")
    assert (await anext(pages))[0]["resource_id"] == "one"
    connection.is_in_transaction.return_value = False
    with pytest.raises(ValueError, match="transaction_required"):
        await anext(pages)
    assert connection.fetch.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "relation", [None, {}, {"schema": "other", "name": "rows"}, {"schema": "source_schema", "name": 'bad"name'}]
)
async def test_named_pages_validate_relation_names_before_query(relation):
    relation_by_field = relation
    if relation_by_field is None:
        relation_by_field = {"schema": "source_schema", "name": "rows", "extra": True}
    connection = Mock(
        is_in_transaction=Mock(return_value=True), fetchval=AsyncMock(return_value="repeatable read"), fetch=AsyncMock()
    )
    with pytest.raises(ValueError):
        await anext(
            iter_fhir_catalog_pages(
                connection, schema_name="source_schema", dataset_id="dataset", resource_relation=relation_by_field
            )
        )
    connection.fetch.assert_not_awaited()


@pytest.mark.parametrize(
    "payload",
    [
        {"name": "\ud800"},
        {"aliases": ["\ud800"]},
        {"aliases": ["alias"] * 101},
        {"aliases": "alias"},
        {"identifiers": ["not-an-object"]},
        {"active": 1},
        {"part_of_ref": {}},
    ],
)
def test_malformed_organization_metadata_never_becomes_an_observation(payload):
    with pytest.raises(FHIRCatalogExtractionError):
        extract_fhir_catalog_batch([row("Organization", "network", payload)], profile="retained_normalized")


@pytest.mark.parametrize(
    "source_uri",
    ["", "https://[invalid", "file:///source", "https://example.test/?query=1", "https://user@example.test/fhir"],
)
def test_source_uri_refuses_ambiguous_or_credentialed_reference_namespaces(source_uri):
    with pytest.raises(FHIRCatalogExtractionError):
        fhir_source_uri(source_uri)
    assert fhir_source_uri("https://example.test/fhir///") == "https://example.test/fhir/"


@pytest.mark.parametrize(
    "resource",
    [
        {**row("Organization", "network", {}), "unexpected": True},
        row("Patient", "patient", {}),
        row("Organization", "bad/id", {}),
        {**row("Organization", "network", {}), "payload_json": []},
        row("InsurancePlan", "plan", {"period": []}, raw=True),
        row("InsurancePlan", "plan", {"network": ["Organization/network"]}, raw=True),
    ],
)
def test_extraction_rejects_malformed_resource_identity_and_reference_containers(resource):
    with pytest.raises(FHIRCatalogExtractionError):
        extract_fhir_catalog_batch([resource], profile="raw_fhir")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options",
    [
        {"page_rows": True},
        {"schema_name": "bad.schema"},
        {"dataset_id": " dataset "},
        {"resource_types": []},
        {"resource_types": ("Patient",)},
        {"resource_types": ("Organization", "Organization")},
        {"after_resource": ["Organization", "one"]},
        {"after_resource": ("Patient", "one")},
        {"after_resource": ("Organization", "bad/id")},
    ],
)
async def test_invalid_page_coordinates_refuse_before_any_database_read(options):
    connection = Mock(fetch=AsyncMock(), fetchval=AsyncMock())
    arguments_by_name = {"schema_name": "source_schema", "dataset_id": "dataset", **options}
    with pytest.raises(FHIRCatalogExtractionError):
        await anext(iter_fhir_catalog_pages(connection, **arguments_by_name))
    connection.fetch.assert_not_awaited()
    connection.fetchval.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("payload,page_bytes", [("{", 1024), ([], 1024), ('{"name":"' + "x" * 500 + '"}', 300)])
async def test_page_decode_refuses_invalid_or_underreported_json_before_yield(payload, page_bytes):
    record_by_name = {**page_record("one", size=1), "payload_json": payload}
    connection = Mock(
        is_in_transaction=Mock(return_value=True),
        fetchval=AsyncMock(return_value="repeatable read"),
        fetch=AsyncMock(return_value=[record_by_name]),
    )
    with pytest.raises(FHIRCatalogExtractionError):
        await anext(
            iter_fhir_catalog_pages(
                connection, schema_name="source_schema", dataset_id="dataset", page_bytes=page_bytes
            )
        )
    connection.fetch.assert_awaited_once()


@pytest.mark.parametrize("profile", ["raw_fhir", "published_normalized", "retained_normalized"])
def test_non_fhir_insurance_plan_row_classifier_accepts_only_intact_plan_ids(profile):
    is_raw = profile == "raw_fhir"
    for bad_id in ("plan-100`", "plan_100", "p" * 65):
        candidate = row("InsurancePlan", bad_id, {"name": "Synthetic Plan"}, raw=is_raw)
        assert is_non_fhir_insurance_plan_row(candidate, profile) is True
        with pytest.raises(FHIRCatalogExtractionError):
            extract_fhir_catalog_batch([candidate], profile=profile)

    assert (
        is_non_fhir_insurance_plan_row(row("InsurancePlan", "plan-100", {"name": "Valid"}, raw=is_raw), profile)
        is False
    )
    assert (
        is_non_fhir_insurance_plan_row(row("Organization", "org-100`", {"name": "Org"}, raw=is_raw), profile) is False
    )
    assert is_non_fhir_insurance_plan_row(row("InsurancePlan", "", {"name": "Empty"}, raw=is_raw), profile) is False
    assert is_non_fhir_insurance_plan_row(row("InsurancePlan", "   ", {"name": "Blank"}, raw=is_raw), profile) is False
    assert (
        is_non_fhir_insurance_plan_row(row("InsurancePlan", "plan\n1", {"name": "Ctrl"}, raw=is_raw), profile) is False
    )
    assert (
        is_non_fhir_insurance_plan_row(row("InsurancePlan", "p" * 257, {"name": "Long"}, raw=is_raw), profile) is False
    )

    bad_hash_row = row("InsurancePlan", "plan-100`", {"name": "Synthetic"}, raw=is_raw)
    bad_hash_row["payload_hash"] = "A" * 64
    assert is_non_fhir_insurance_plan_row(bad_hash_row, profile) is False

    mismatched = row("InsurancePlan", "plan-100`", {"name": "Synthetic"}, raw=is_raw)
    mismatched["payload_json"]["id" if is_raw else "resource_id"] = "other-id`"
    assert is_non_fhir_insurance_plan_row(mismatched, profile) is False
    assert (
        is_non_fhir_insurance_plan_row(row("InsurancePlan", "plan-100`", {"name": "X"}, raw=is_raw), "unknown") is False
    )


@pytest.mark.parametrize("profile", ["raw_fhir", "published_normalized", "retained_normalized"])
def test_non_fhir_organization_classifier(profile):
    """Accept only intact non-network Organization rows with printable non-slash ASCII ids."""
    is_raw = profile == "raw_fhir"
    type_field = "type" if is_raw else "type_codes"
    group_by_field = {"name": "Provider Group", "active": True, type_field: [{"text" if is_raw else "code": "prvgrp"}]}
    for bad_id in ("#ORG001", "100-GROUP NAME-200", "org_100", "o" * 65):
        candidate = row("Organization", bad_id, group_by_field, raw=is_raw)
        assert is_non_fhir_organization_row(candidate, profile) is True
        with pytest.raises(FHIRCatalogExtractionError):
            extract_fhir_catalog_batch([candidate], profile=profile)

    network_by_field = {
        "name": "Declared Net",
        type_field: [{"coding": [{"code": "ntwk"}]}] if is_raw else [{"code": "ntwk"}],
    }
    rejected_rows = (
        row("Organization", "#NET001", network_by_field, raw=is_raw),
        row("Organization", "org-100", {"name": "Valid"}, raw=is_raw),
        row("InsurancePlan", "#PLAN001", {"name": "Plan"}, raw=is_raw),
        row("Organization", "org/100", {"name": "Slash"}, raw=is_raw),
        row("Organization", "org\n1", {"name": "Ctrl"}, raw=is_raw),
        row("Organization", "   ", {"name": "Blank"}, raw=is_raw),
        row("Organization", "o" * 257, {"name": "Long"}, raw=is_raw),
        row("Organization", "#ORG001", {"active": "yes"}, raw=is_raw),
        row("Organization", "#ORG001", {type_field: "bad"}, raw=is_raw),
    )
    for rejected in rejected_rows:
        assert is_non_fhir_organization_row(rejected, profile) is False


@pytest.mark.asyncio
async def test_stage_plan_observations_skips_non_fhir_rows(monkeypatch):
    from process import registry_fhir_catalog_sync as sync

    pages = [
        (
            row("Organization", "net-1", {"name": "Example Network", "type_codes": [{"code": "ntwk"}]}),
            row("Organization", "#ORG001", {"name": "Provider Group", "type_codes": [{"code": "prvgrp"}]}),
            row("Organization", "100-GROUP NAME-200", {"name": "Spaced Group", "active": True}),
            row("InsurancePlan", "plan-100`", {"name": "Backtick Plan", "network_refs": ["Organization/net-1"]}),
            row("InsurancePlan", "plan-200", {"name": "Valid Plan", "network_refs": ["Organization/net-1"]}),
        ),
        (row("InsurancePlan", "plan-300`", {"name": "Only Skipped Page", "network_refs": ["Organization/net-1"]}),),
    ]

    async def fake_pages(*_args, **_kwargs):
        for page in pages:
            yield page

    monkeypatch.setattr(sync, "iter_fhir_catalog_pages", fake_pages)
    written_rows = []

    async def capture(rows):
        written_rows.extend(rows)

    descriptor_map = {
        "profile": "published_normalized",
        "source_uri": "https://example.test/fhir",
        "coordinates": {"source_id": "src-example"},
    }
    source_count = await sync._stage_plan_observations(
        None, "source_schema", "dataset-1", descriptor_map, None, capture, "b" * 64
    )
    assert source_count == 6
    assert [(observation[1], observation[2]) for observation in written_rows] == [
        ("InsurancePlan", "plan-200"),
        ("Organization", "net-1"),
    ]


@pytest.mark.asyncio
async def test_stage_plan_observations_rejects_invalid_or_duplicate_ids(monkeypatch):
    from process import registry_fhir_catalog_sync as sync

    descriptor_map = {
        "profile": "published_normalized",
        "source_uri": "https://example.test/fhir",
        "coordinates": {"source_id": "src-example"},
    }
    duplicate_plan = row("InsurancePlan", "plan-100`", {"name": "Dup Plan"})
    duplicate_org = row("Organization", "#ORG001", {"name": "Dup Group"})
    non_fhir_network_org = row("Organization", "#NET001", {"name": "Bad Net", "type_codes": [{"code": "ntwk"}]})
    slash_org = row("Organization", "org/100", {"name": "Slash Org"})

    for bad_page in (
        (duplicate_plan, duplicate_plan),
        (duplicate_org, duplicate_org),
        (non_fhir_network_org,),
        (slash_org,),
    ):

        async def fake_pages(*_args, _page=bad_page, **_kwargs):
            yield _page

        monkeypatch.setattr(sync, "iter_fhir_catalog_pages", fake_pages)
        with pytest.raises(FHIRCatalogExtractionError):
            await sync._stage_plan_observations(
                None, "source_schema", "dataset-1", descriptor_map, None, AsyncMock(), "b" * 64
            )


def test_witness_resource_id_allows_printable_non_slash_ascii_ids():
    from types import SimpleNamespace

    from process.network_fhir_retained_capture_contract import registry_location_id
    from process.network_fhir_typed_source import _page_rows, _target

    for kind in (
        "InsurancePlan",
        "Organization",
        "Location",
        "Practitioner",
        "PractitionerRole",
        "OrganizationAffiliation",
    ):
        for valid_id in ("id-100", "123_group_456", "#ORG001", "100-GROUP NAME-200", 'LOC"A1","20260101"99', "p" * 256):
            assert is_source_resource_id_for_kind(kind, valid_id) is True
        for bad_id in ("", "   ", "id/100", "id\n100", "id\x7f100", "idé", "p" * 257, 123):
            assert is_source_resource_id_for_kind(kind, bad_id) is False

    assert str(registry_location_id("source-one", "#LOC001")) == "3fa4a3c7-100a-5c1f-83c4-d11a3b47d3f1"
    assert str(registry_location_id("source-one", 'LOC"A1","20260101"99')) == "7b508f89-43a3-522c-b24d-d09fabba1bbf"
    assert _target("Location/#LOC001", "Location", "https://example.test/fhir") == "#LOC001"
    assert _target("Practitioner/#PRAC001", "Practitioner", "https://example.test/fhir") == "#PRAC001"
    assert _target("Location/bad/id", "Location", "https://example.test/fhir") is None

    origin = SimpleNamespace(
        dataset_id="ds-1",
        source_id="src-1",
        resource_counts=(("InsurancePlan", 1), ("Organization", 1)),
    )
    counts_by_kind = {"InsurancePlan": 0, "Organization": 0}
    plan_row_map = {
        "dataset_id": "ds-1",
        "resource_type": "InsurancePlan",
        "resource_id": "plan-100`",
        "payload_hash": "a" * 64,
        "payload_json": '{"resource_id":"plan-100`"}',
        "acquired_resource_sha256": None,
    }
    wire_rows, after = _page_rows((plan_row_map,), origin, counts_by_kind, None)
    assert wire_rows == []
    assert after == ("InsurancePlan", "plan-100`")
    assert counts_by_kind == {"InsurancePlan": 1, "Organization": 0}

    bad_org_map = {**plan_row_map, "resource_type": "Organization", "resource_id": "org/100"}
    with pytest.raises(ValueError, match="resource_identity"):
        _page_rows((bad_org_map,), origin, {"InsurancePlan": 0, "Organization": 0}, None)


def test_humana_gateway_source_uri_resolves_paired_legacy_references_only():
    from process.network_fhir_typed_source import _target
    from process.network_fhir_typed_sql import reference_sql
    from process.provider_directory_humana import API_BASE, LEGACY_BASE
    from process.registry_fhir_catalog_extraction import (
        fhir_equivalent_reference_source_uris,
        fhir_network_reference_target,
        fhir_source_uri,
    )

    gateway_uri = fhir_source_uri(API_BASE)
    assert fhir_equivalent_reference_source_uris(API_BASE) == (f"{LEGACY_BASE}/",)
    assert fhir_equivalent_reference_source_uris("https://example.test/fhir") == ()

    assert fhir_network_reference_target(f"{LEGACY_BASE}/Organization/net-1", gateway_uri) == ("net-1", None)
    assert fhir_network_reference_target(f"{API_BASE}/Organization/net-2", gateway_uri) == ("net-2", None)
    assert fhir_network_reference_target("https://foreign.test/Organization/net-1", gateway_uri) == (
        None,
        "reference_outside_source",
    )
    assert fhir_network_reference_target(f"{LEGACY_BASE}/Organization/net-1", "https://example.test/fhir/") == (
        None,
        "reference_outside_source",
    )

    batch = extract_fhir_catalog_batch(
        [
            row(
                "InsurancePlan",
                "plan-1",
                {
                    "resource_id": "plan-1",
                    "network_refs": [
                        f"{LEGACY_BASE}/Organization/net-1",
                        f"{API_BASE}/Organization/net-2",
                        "https://foreign.test/Organization/net-3",
                    ],
                },
                raw=False,
            )
        ],
        profile="published_normalized",
        source_uri=API_BASE,
    )
    assert [(edge.network_resource_id, edge.resolution_reason) for edge in batch.edges] == [
        ("net-1", None),
        ("net-2", None),
        (None, "reference_outside_source"),
    ]

    assert _target(f"{LEGACY_BASE}/Practitioner/prac-1", "Practitioner", API_BASE) == "prac-1"
    assert _target(f"{LEGACY_BASE}/Location/loc-1", "Location", API_BASE) == "loc-1"
    assert _target(f"{LEGACY_BASE}/Organization/org-1", "Organization", API_BASE) == "org-1"
    assert _target(f"{LEGACY_BASE}/Organization/org-1", "Organization", "https://example.test/fhir") is None

    rendered_sql = reference_sql("raw.ref")
    assert API_BASE in rendered_sql and f"{LEGACY_BASE}/" in rendered_sql
