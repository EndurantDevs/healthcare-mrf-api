# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Network Health Wisconsin public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

import copy
import gzip
import importlib
import json
import ssl
from unittest.mock import AsyncMock
from urllib.parse import urlsplit

import pytest
from aiohttp import web

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_network_health_wi as network_health_wi
from process import provider_directory_uhc_scan as uhc_scan

directory = importlib.import_module("process.provider_directory_fhir")

_SYNTHETIC_NEXT_CURSOR = (
    f"{network_health_wi.API_BASE}/PractitionerRole"
    "?_count=100&_after=1700000000000%20synthetic%2Bcursor%2Fvalue%3D&_offset=100"
)


def _network_health_wi_source(monkeypatch) -> dict:
    monkeypatch.setattr(directory, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, _metrics = directory._seed_rows_from_supplemental_catalogs(source_query="Network Health Wisconsin")
    assert len(seed_rows) == 1
    return directory._source_row_from_seed(seed_rows[0])


def test_network_health_wi_seed_identity_and_catalog_contract(monkeypatch):
    """Verify catalog identity, 1upHealth same-collection contract, and checkpoint registration."""
    carrier_source = _network_health_wi_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == network_health_wi.ENTRY_ID
    )

    assert carrier_source["source_id"] == network_health_wi.SOURCE_ID
    assert catalog_entry["source_ids"] == [network_health_wi.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == network_health_wi.API_BASE
    assert catalog_entry["canonical_base"] == network_health_wi.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(network_health_wi.RESOURCES)
    assert directory._resource_acquisition_blocked_reason(carrier_source) is None
    assert directory._is_source_bulk_export_requested(carrier_source, False) is False
    assert directory._expected_nonempty_resource_types(carrier_source) == set(
        network_health_wi.EXPECTED_NONEMPTY_RESOURCES
    )
    assert directory._source_resource_scan_concurrency(carrier_source) == network_health_wi.RESOURCE_SCAN_CONCURRENCY
    assert network_health_wi.API_BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory.source_selection.requires_verified_session(directory, carrier_source) is True
    assert (
        directory.source_selection.full_refresh_page_counts(directory)[network_health_wi.API_BASE]
        == network_health_wi.PAGE_COUNT
    )

    expected_resources = [
        "PractitionerRole",
        "Practitioner",
        "Location",
        "Organization",
        "InsurancePlan",
        "OrganizationAffiliation",
        "HealthcareService",
        "Endpoint",
    ]
    assert directory._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == expected_resources

    for resource in network_health_wi.RESOURCES:
        assert (
            directory._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{network_health_wi.API_BASE}/{resource}?_count=100"
        )
        assert (
            directory.source_selection.resource_timeout_mins(directory)[(network_health_wi.API_BASE, resource)]
            == network_health_wi.REQUEST_TIMEOUT_SECONDS
        )

    scope = directory._pagination_checkpoint_scope_identity(carrier_source, [carrier_source["source_id"]])
    assert scope is not None and scope[0] == network_health_wi.API_BASE
    changed = copy.deepcopy(carrier_source)
    changed["metadata_json"].pop("provider_directory_pagination_same_collection")
    assert directory._pagination_checkpoint_scope_identity(changed, [carrier_source["source_id"]]) != scope


def test_network_health_wi_same_collection_cursor_boundaries(monkeypatch):
    """Preserve exact byte-encoded _after/_offset cursors and block cross-collection or cross-tenant paths."""
    carrier_source = _network_health_wi_source(monkeypatch)
    start_url = f"{network_health_wi.API_BASE}/PractitionerRole?_count=100"
    assert (
        directory._resolved_fhir_next_url(carrier_source, start_url, _SYNTHETIC_NEXT_CURSOR) == _SYNTHETIC_NEXT_CURSOR
    )

    for bad_path in (
        "/v1/network/r4/public/Practitioner",
        "/v1/other-payer/r4/public/PractitionerRole",
        "/v1/network/r4/PractitionerRole",
    ):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            directory._resolved_fhir_next_url(
                carrier_source,
                start_url,
                f"https://gateway.1up.health{bad_path}?_after=synthetic&_offset=100",
            )


@pytest.mark.asyncio
async def test_network_health_wi_transport_preserves_bytes_and_gzip(monkeypatch):
    """Keep byte-exact cursors, disabled redirects, verified TLS session, and gzip decoding."""
    observed_requests: list[tuple[str, str]] = []

    async def handle(request):
        observed_requests.append((request.raw_path, request.headers.get("Accept-Encoding", "")))
        if "redirect" in request.query:
            return web.Response(status=302, headers={"Location": "/v1/other/r4/public/PractitionerRole"})
        payload = json.dumps({"resourceType": "Bundle", "type": "searchset", "total": 0}).encode("utf-8")
        return web.Response(
            status=200,
            body=gzip.compress(payload),
            headers={"Content-Type": "application/fhir+json", "Content-Encoding": "gzip"},
        )

    application = web.Application()
    application.router.add_get("/{path:.*}", handle)
    runner = web.AppRunner(application)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        carrier_source = _network_health_wi_source(monkeypatch)
        request_url = _SYNTHETIC_NEXT_CURSOR.replace("https://gateway.1up.health", f"http://127.0.0.1:{port}")
        monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _source: {})
        async with directory._source_http_session_scope(force=True, require_verified_tls=True):
            session = directory._SOURCE_HTTP_SESSION.get()
            assert session.connector._ssl.check_hostname is True
            assert session.connector._ssl.verify_mode == ssl.CERT_REQUIRED
            response = await directory._fetch_source_json_unpaced(carrier_source, request_url, timeout=5)
            redirected = await directory._fetch_source_json_unpaced(
                carrier_source, request_url + "&redirect=1", timeout=5
            )
        assert response[0] == 200 and response[2] is None
        assert response[1] == {"resourceType": "Bundle", "type": "searchset", "total": 0}
        assert redirected[0] == 302
        parsed = urlsplit(request_url)
        assert [entry[0] for entry in observed_requests] == [
            parsed.path + "?" + parsed.query,
            parsed.path + "?" + parsed.query + "&redirect=1",
        ]
        assert all("gzip" in entry[1].lower() for entry in observed_requests)
    finally:
        await runner.cleanup()


def test_network_health_wi_normalizes_empty_network_reference():
    """Replace empty network-reference stubs with the canonical network reference without mutating input."""
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-synthetic-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/prac-synthetic-1"},
        "location": [{"reference": "Location/loc-synthetic-1"}],
        "extension": [
            {"url": network_health_wi.NETWORK_REFERENCE_EXTENSION_URL},
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [{"url": "acceptingPatients", "valueCodeableConcept": {"coding": [{"code": "newpt"}]}}],
            },
        ],
    }
    snapshot = copy.deepcopy(role_by_field)

    normalized, normalized_url = directory.source_selection.normalize_resource_and_url(
        network_health_wi.SOURCE_ID,
        role_by_field,
        f"{network_health_wi.API_BASE}/PractitionerRole/role-synthetic-1",
    )

    assert role_by_field == snapshot
    assert normalized_url == f"{network_health_wi.API_BASE}/PractitionerRole/role-synthetic-1"
    assert len(normalized["extension"]) == 2
    assert normalized["extension"][0]["url"].endswith("/newpatients")
    assert normalized["extension"][1] == {
        "url": network_health_wi.NETWORK_REFERENCE_EXTENSION_URL,
        "valueReference": {
            "reference": f"Organization/{network_health_wi.CANONICAL_NETWORK_ID}",
            "display": network_health_wi.CANONICAL_NETWORK_NAME,
        },
    }

    parsed = directory.parse_fhir_resource(
        network_health_wi.SOURCE_ID,
        role_by_field,
        resource_url=normalized_url,
        acquisition=directory.FHIRAcquisitionContext(
            self_url=normalized_url,
            fetch_url=f"{network_health_wi.API_BASE}/PractitionerRole",
            fetch_mode="rest_bundle",
        ),
        run_id="run-test",
    )
    assert parsed is not None
    model, parsed_role = parsed
    assert model is directory.ProviderDirectoryPractitionerRole
    assert parsed_role["network_refs"] == [f"Organization/{network_health_wi.CANONICAL_NETWORK_ID}"]
    assert parsed_role["practitioner_ref"] == "Practitioner/prac-synthetic-1"
    assert parsed_role["location_refs"] == ["Location/loc-synthetic-1"]


def test_network_health_wi_keeps_upstream_network_reference():
    """Keep populated upstream network references intact and never rewrite unrelated sources."""
    upstream_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-synthetic-2",
        "extension": [
            {"url": network_health_wi.NETWORK_REFERENCE_EXTENSION_URL},
            {
                "url": network_health_wi.NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": "Organization/upstream-net-1", "display": "Upstream Net"},
            },
        ],
    }
    normalized, _ = network_health_wi.normalize_resource_and_url(
        network_health_wi.SOURCE_ID,
        upstream_role_by_field,
        None,
    )
    assert normalized["extension"] == [
        {
            "url": network_health_wi.NETWORK_REFERENCE_EXTENSION_URL,
            "valueReference": {"reference": "Organization/upstream-net-1", "display": "Upstream Net"},
        }
    ]

    other_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-other",
        "extension": [{"url": network_health_wi.NETWORK_REFERENCE_EXTENSION_URL}],
    }
    untouched, _ = directory.source_selection.normalize_resource_and_url("pdfhir_other", other_role_by_field, None)
    assert untouched is other_role_by_field


def test_network_health_wi_promotes_location_alias_name():
    """Promote first non-empty Location alias when name is omitted, while keeping explicit names untouched."""
    missing_name_location_by_field = {
        "resourceType": "Location",
        "id": "loc-synthetic-1",
        "status": "active",
        "alias": ["   ", "SYNTHETIC CLINIC WEST", "SYNTHETIC CLINIC ALT"],
        "address": {
            "line": ["100 MAIN ST"],
            "city": "Madison",
            "state": "WI",
            "postalCode": "53703",
        },
    }
    snapshot = copy.deepcopy(missing_name_location_by_field)
    normalized, _ = network_health_wi.normalize_resource_and_url(
        network_health_wi.SOURCE_ID,
        missing_name_location_by_field,
        None,
    )
    assert missing_name_location_by_field == snapshot
    assert normalized["name"] == "SYNTHETIC CLINIC WEST"
    assert normalized["alias"] == snapshot["alias"]

    parsed = directory.parse_fhir_resource(
        network_health_wi.SOURCE_ID,
        missing_name_location_by_field,
        resource_url=f"{network_health_wi.API_BASE}/Location/loc-synthetic-1",
        acquisition=directory.FHIRAcquisitionContext(
            self_url=f"{network_health_wi.API_BASE}/Location/loc-synthetic-1",
            fetch_url=f"{network_health_wi.API_BASE}/Location",
            fetch_mode="rest_bundle",
        ),
        run_id="run-test",
    )
    assert parsed is not None
    model, parsed_location = parsed
    assert model is directory.ProviderDirectoryLocation
    assert parsed_location["name"] == "SYNTHETIC CLINIC WEST"

    named_location_by_field = {
        "resourceType": "Location",
        "id": "loc-synthetic-2",
        "name": "EXPLICIT CLINIC NAME",
        "alias": ["ALIAS NAME"],
    }
    untouched, _ = network_health_wi.normalize_resource_and_url(
        network_health_wi.SOURCE_ID, named_location_by_field, None
    )
    assert untouched is named_location_by_field

    nameless_location_by_field = {"resourceType": "Location", "id": "loc-synthetic-3", "status": "active"}
    still_nameless, _ = network_health_wi.normalize_resource_and_url(
        network_health_wi.SOURCE_ID, nameless_location_by_field, None
    )
    assert still_nameless is nameless_location_by_field


@pytest.mark.asyncio
async def test_network_health_wi_close_references_persists_network(monkeypatch):
    """Persist the canonical plannet-Network Organization only after all scanned collections complete."""
    carrier_source = _network_health_wi_source(monkeypatch)
    persisted_batches: list[tuple[type, list[dict]]] = []

    async def persist(model, persisted_rows):
        persisted_batches.append((model, list(persisted_rows)))
        return len(persisted_rows)

    diagnostics_by_type = {
        resource_type: {"complete": True, "error": None} for resource_type in network_health_wi.RESOURCES
    }
    count_by_type = {"Organization": 10, "Location": 5, "Practitioner": 4, "PractitionerRole": 8}

    await uhc_scan.close_references(
        directory,
        carrier_source,
        persist,
        diagnostics_by_type,
        count_by_type,
        timeout=60,
        run_id="run-test",
    )

    assert len(persisted_batches) == 1
    model, persisted_orgs = persisted_batches[0]
    assert model is directory.ProviderDirectoryOrganization
    assert len(persisted_orgs) == 1
    assert persisted_orgs[0]["resource_id"] == network_health_wi.CANONICAL_NETWORK_ID
    assert persisted_orgs[0]["name"] == network_health_wi.CANONICAL_NETWORK_NAME
    assert persisted_orgs[0]["active"] is True
    assert any(code.get("code") == "ntwk" for code in persisted_orgs[0]["type_codes"])
    assert count_by_type["Organization"] == 11
    assert diagnostics_by_type["Organization"]["network_health_wi_networks"] == {
        "canonical_network_ids": [network_health_wi.CANONICAL_NETWORK_ID],
        "rows_written": 1,
    }


@pytest.mark.asyncio
async def test_network_health_wi_close_references_skips_incomplete(monkeypatch):
    """Do not persist canonical network rows when any collection scan did not reach completion."""
    carrier_source = _network_health_wi_source(monkeypatch)
    persist = AsyncMock(return_value=1)
    diagnostics_by_type = {
        resource_type: {"complete": True, "error": None} for resource_type in network_health_wi.RESOURCES
    }
    diagnostics_by_type["PractitionerRole"]["complete"] = False
    count_by_type = {"Organization": 10}

    await uhc_scan.close_references(
        directory,
        carrier_source,
        persist,
        diagnostics_by_type,
        count_by_type,
        timeout=60,
        run_id="run-test",
    )

    persist.assert_not_awaited()
    assert count_by_type["Organization"] == 10
    assert "network_health_wi_networks" not in diagnostics_by_type["Organization"]
