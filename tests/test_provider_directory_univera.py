# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Univera Healthcare full A6 partitioned acquisition and reference closure."""

from __future__ import annotations

import base64
import contextlib
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlencode, urlsplit

import pytest

from process import provider_directory_excellus as excellus
from process import provider_directory_excellus_partition as excellus_partition
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan
from process import provider_directory_univera as univera

directory = importlib.import_module("process.provider_directory_fhir")
_REPO_ROOT = Path(__file__).resolve().parents[1]
_ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NET_EXT_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def _source_record() -> dict:
    return {
        "source_id": univera.SOURCE_ID,
        "api_base": univera.API_BASE,
        "canonical_api_base": univera.API_BASE,
        "org_name": "Univera Healthcare",
        "_endpoint_dataset_id": "pdds_univera_test",
        "metadata_json": {
            "provider_directory_coverage_mode": "full",
            "provider_directory_acquisition_enabled": True,
            "provider_directory_supported_resources": list(univera.RESOURCES),
            "provider_directory_fully_enumerable_resources": list(univera.RESOURCES),
        },
    }


def _bundle(resources: list[dict], *, total: int | None = None, next_url: str | None = None) -> dict:
    bundle_by_field: dict = {
        "resourceType": "Bundle",
        "type": "searchset",
        "total": len(resources) if total is None else total,
        "entry": [
            {
                "fullUrl": f"{univera.API_BASE}/{entry_res['resourceType']}/{entry_res['id']}",
                "resource": entry_res,
            }
            for entry_res in resources
        ],
    }
    if next_url:
        bundle_by_field["link"] = [{"relation": "next", "url": next_url}]
    return bundle_by_field


def _not_found(message: str = "Not found") -> tuple[int, dict, None, int]:
    return (
        404,
        {
            "resourceType": "OperationOutcome",
            "issue": [{"severity": "error", "code": "processing", "diagnostics": message}],
        },
        None,
        5,
    )


def _org(
    rid: str,
    name: str,
    *,
    code: str | None = None,
    part_of: str | None = None,
    npi: str | None = None,
) -> dict:
    org_by_field: dict = {"resourceType": "Organization", "id": rid, "active": True, "name": name}
    if code:
        org_by_field["type"] = [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": code}]}]
    if part_of:
        org_by_field["partOf"] = {"reference": part_of}
    if npi:
        org_by_field["identifier"] = [{"system": "http://hl7.org/fhir/sid/us-npi", "value": npi}]
    return org_by_field


def _fixture_organizations(*, include_univera_payer: bool, include_excellus_payer: bool) -> dict[str, dict]:
    organizations_by_id: dict[str, dict] = {
        "10-50-0002": _org("10-50-0002", "Univera HMO", code="ntwk", part_of="Organization/10-40-0002"),
        "10-50-0004": _org("10-50-0004", "Univera PPO and EPO", code="ntwk", part_of="Organization/10-40-0002"),
        "10-50-0025": _org("10-50-0025", "Partner Network", code="ntwk", part_of="Organization/10-40-0021"),
        "10-70-000000000033": _org("10-70-000000000033", "Seneca Health Care Center", npi="1003803271"),
        "10-70-000000000099": _org("10-70-000000000099", "Buffalo General Medical Center", npi="1234567893"),
    }
    if include_univera_payer:
        organizations_by_id["10-40-0002"] = _org("10-40-0002", "Univera Healthcare", code="payer")
    if include_excellus_payer:
        organizations_by_id["10-40-0001"] = _org("10-40-0001", "Excellus BlueCross BlueShield", code="payer")
    return organizations_by_id


def _fixture_affiliations() -> dict[str, dict]:
    return {
        "10-70-000000000033": {
            "resourceType": "OrganizationAffiliation",
            "id": "10-70-000000000033",
            "active": True,
            "participatingOrganization": {"reference": "Organization/10-70-000000000033"},
            "network": [
                {"reference": "Organization/10-50-0002"},
                {"reference": "Organization/10-50-0004"},
                {"reference": "Organization/10-50-0025"},
            ],
            "location": [{"reference": "Location/10-70-000000000033-0"}],
        },
    }


def _fixture_practitioners() -> dict[str, dict]:
    entries = (
        ("10-70-000000005443", "1003008285", "Applegate", "Monie"),
        ("10-70-000000005455", "1417649401", "Sieminski", "Mark"),
        ("10-70-000000005457", "1417649402", "Snyder", "Sam"),
    )
    return {
        rid: {
            "resourceType": "Practitioner",
            "id": rid,
            "active": True,
            "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": npi}],
            "name": [{"family": family, "given": [given]}],
        }
        for rid, npi, family, given in entries
    }


def _fixture_roles() -> dict[str, dict]:
    return {
        "10-70-000000005443": {
            "resourceType": "PractitionerRole",
            "id": "10-70-000000005443",
            "active": True,
            "practitioner": {"reference": "Practitioner/10-70-000000005443"},
            "organization": {"reference": "Organization/10-70-000000000099"},
            "location": [{"reference": "Location/10-70-000000005443-0"}],
            "extension": [
                {"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0004"}},
                {"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0002"}},
            ],
        },
        "10-70-000000005455": {
            "resourceType": "PractitionerRole",
            "id": "10-70-000000005455",
            "active": True,
            "practitioner": {"reference": "Practitioner/10-70-000000005455"},
            "location": [{"reference": "Location/10-70-000000005455-0"}],
            "extension": [{"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0004"}}],
        },
    }


def _fixture_locations() -> dict[str, dict]:
    entries = (
        ("10-70-000000000033-0", "Seneca Health Care Center", "2987 Seneca St", "Buffalo", "14224"),
        ("10-70-000000005443-0", "Williamsville Clinic", "1630 Maple Rd", "Williamsville", "14221"),
        ("10-70-000000005455-0", "Maple Rd Office", "1540 Maple Rd", "Williamsville", "14221"),
    )
    return {
        rid: {
            "resourceType": "Location",
            "id": rid,
            "status": "active",
            "name": name,
            "address": {"line": [line], "city": city, "state": "NY", "postalCode": postal},
        }
        for rid, name, line, city, postal in entries
    }


def _fixture_plans() -> dict[str, dict]:
    entries = (
        ("10-60-00041548-A001-A2", "ActiveUnivera Copay Plan", "Organization/10-50-0004"),
        ("10-60-00130661-A001-DAA", "Univera PPO Signature Copay 1", "Organization/10-50-0004"),
        ("10-60-00500378-M001-0J", "Medicare Univera PPO Small Group Option 1", "Organization/10-50-0002"),
    )
    return {
        rid: {
            "resourceType": "InsurancePlan",
            "id": rid,
            "status": "active",
            "name": name,
            "ownedBy": {"reference": "Organization/10-40-0002"},
            "network": [{"reference": net_ref}],
        }
        for rid, name, net_ref in entries
    }


class _UniveraFakeServer:
    def __init__(self, *, include_excellus_payer: bool = True, include_univera_payer: bool = True) -> None:
        self.calls: list[str] = []
        self.organizations = _fixture_organizations(
            include_univera_payer=include_univera_payer,
            include_excellus_payer=include_excellus_payer,
        )
        self.affiliations = _fixture_affiliations()
        self.practitioners = _fixture_practitioners()
        self.roles = _fixture_roles()
        self.locations = _fixture_locations()
        self.plans = _fixture_plans()
        self.by_type = {
            "Organization": self.organizations,
            "OrganizationAffiliation": self.affiliations,
            "Practitioner": self.practitioners,
            "PractitionerRole": self.roles,
            "Location": self.locations,
            "InsurancePlan": self.plans,
        }

    def _paged(
        self,
        resource_type: str,
        matched_resources: list[dict],
        params_by_name: dict[str, str],
        *,
        page_size: int = 1,
    ) -> dict:
        page_num = int(params_by_name.get("_page") or "1")
        start = (page_num - 1) * page_size
        page_items = matched_resources[start : start + page_size]
        next_url = None
        if start + page_size < len(matched_resources):
            meta = base64.b64encode(str(len(matched_resources)).encode()).decode()
            filter_key = next(key for key in ("family", "name", "network") if key in params_by_name)
            query = urlencode(
                {
                    filter_key: params_by_name[filter_key],
                    "_searchmeta": meta,
                    "_pagesize": page_size,
                    "_page": page_num + 1,
                }
            )
            next_url = f"{univera.API_BASE}/{resource_type}?{query}"
        return _bundle(page_items, total=len(matched_resources), next_url=next_url)

    async def fetch(self, _source_record: dict, url: str, *, timeout: int = 30) -> tuple[int, dict, None, int]:
        del timeout
        assert url.startswith(univera.API_BASE + "/")
        self.calls.append(url)
        parsed = urlsplit(url)
        rel_parts = [part for part in parsed.path.removeprefix("/fhir/api").strip("/").split("/") if part]
        params_by_name = dict(parse_qsl(parsed.query, keep_blank_values=False))
        resource_type = rel_parts[0]
        if len(rel_parts) == 2:
            found = self.by_type.get(resource_type, {}).get(rel_parts[1])
            return (200, found, None, 5) if found is not None else _not_found(f"Missing {rel_parts[1]}")
        if "_id" in params_by_name:
            requested_ids = [rid for rid in params_by_name["_id"].split(",") if rid]
            matches = [
                self.by_type[resource_type][rid] for rid in requested_ids if rid in self.by_type.get(resource_type, {})
            ]
            return 200, _bundle(matches, total=len(matches)), None, 5
        if resource_type == "OrganizationAffiliation" and "network" in params_by_name:
            target_ref = f"Organization/{params_by_name['network']}"
            matched_affiliations = [
                {**aff, "network": [{"reference": target_ref}]}
                for aff in self.affiliations.values()
                if any(net.get("reference") == target_ref for net in aff.get("network") or [])
            ]
            return 200, self._paged(resource_type, matched_affiliations, params_by_name, page_size=1), None, 5
        if resource_type == "Practitioner" and "family" in params_by_name:
            prefix = params_by_name["family"].upper()
            matched_practitioners = [
                practitioner
                for practitioner in self.practitioners.values()
                if practitioner["name"][0]["family"].upper().startswith(prefix)
            ]
            return 200, self._paged(resource_type, matched_practitioners, params_by_name, page_size=1), None, 5
        if resource_type == "InsurancePlan" and "name" in params_by_name:
            prefix = params_by_name["name"].upper()
            matched_plans = [plan for plan in self.plans.values() if plan["name"].upper().startswith(prefix)]
            return 200, self._paged(resource_type, matched_plans, params_by_name, page_size=1), None, 5
        return 400, {"resourceType": "OperationOutcome", "issue": [{"code": "processing"}]}, None, 5


def _wire_storage(monkeypatch):
    stored_by_type: dict[str, dict[str, dict]] = {}
    checkpoints_by_type: dict[str, dict] = {}

    @contextlib.asynccontextmanager
    async def fake_tx(_db, *, schema=None):
        del schema
        yield

    async def fake_save_cp(_ctx, resource_type, **kwargs):
        checkpoints_by_type[resource_type] = kwargs

    async def persist(model, batch_rows):
        resource_type = directory.RESOURCE_TYPES_BY_MODEL[model]
        bucket = stored_by_type.setdefault(resource_type, {})
        for parsed_row in batch_rows:
            bucket[parsed_row["resource_id"]] = parsed_row
        return len(batch_rows)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_row in list(stored_by_type.get(resource_type, {}).values()):
            yield stored_row

    monkeypatch.setattr(directory, "source_checkpoint_transaction", fake_tx)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", fake_save_cp)
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    return stored_by_type, checkpoints_by_type, persist


async def _run_full_a6_phases(source_record: dict, persist, checkpoints_by_type: dict[str, dict]) -> tuple[dict, dict]:
    models_by_type = {rt: mdl for mdl, rt in directory.RESOURCE_TYPES_BY_MODEL.items()}
    checkpoint_ctx = SimpleNamespace(acquisition_root_run_id="run_univera_1")
    diagnostics_by_type: dict[str, dict] = {}
    count_by_type: dict[str, int] = {}
    for resource_type in univera.FETCH_ORDER:
        fetch_outcome = await source_selection.dispatch_resource_scan(
            directory,
            is_anthem_source=False,
            source_record=source_record,
            resource_type=resource_type,
            model=models_by_type[resource_type],
            checkpoint_context=checkpoint_ctx,
            checkpoint_start_url=f"{univera.API_BASE}/{resource_type}",
            resume_state=None,
            page_count=100,
            timeout=60,
            deadline_at=None,
            run_id="run_univera_1",
            row_batch_handler=persist,
        )
        assert fetch_outcome is not None and fetch_outcome.complete is True and fetch_outcome.error is None
        assert univera.PARTITION_PLAN_KEY in checkpoints_by_type[resource_type]["completeness"]
        diagnostics_by_type[resource_type] = {
            "complete": True,
            "next_url_remaining": False,
            "error": None,
            "rows_fetched": fetch_outcome.rows_fetched,
        }
        count_by_type[resource_type] = fetch_outcome.rows_fetched
    return diagnostics_by_type, count_by_type


def test_univera_identity_and_spec_alignment(monkeypatch):
    """Verify Univera canonical identity, stable source ID, probe URL, and routing tables."""
    supplemental_rows = json.loads((_REPO_ROOT / "specs/provider_directory_supplemental_sources.json").read_text())
    univera_seed = next(entry for entry in supplemental_rows if entry.get("id") == "univera-public-provider-directory")
    assert directory._stable_source_id(univera_seed) == univera.SOURCE_ID
    assert univera_seed["api_base"] == univera.API_BASE
    assert univera_seed["endpoint_organization"] == f"{univera.API_BASE}/Organization?_id=10-40-0002"
    assert univera_seed["metadata_json"]["provider_directory_probe_resource"] == "Organization"

    manifest = json.loads((_REPO_ROOT / "specs/provider_directory_endpoint_acquisition_manifest.json").read_text())
    manifest_entry = next(entry for entry in manifest["entries"] if entry["entry_id"] == univera.ENTRY_ID)
    assert manifest_entry["source_ids"] == [univera.SOURCE_ID]
    assert manifest_entry["canonical_base"] == univera.API_BASE
    assert manifest_entry["resource_profile"] == "A6"
    assert tuple(manifest_entry["resources"]) == univera.RESOURCES

    source_record = _source_record()
    excellus_source_by_field = {
        "source_id": excellus.SOURCE_ID,
        "api_base": excellus.API_BASE,
        "canonical_api_base": excellus.API_BASE,
        "metadata_json": {"provider_directory_coverage_mode": "full"},
    }
    assert univera.is_source(directory, source_record) is True
    assert univera.is_source(directory, excellus_source_by_field) is False
    assert excellus.is_source(directory, source_record) is False
    assert univera.API_BASE in source_selection.BCBS_CHECKPOINT_API_BASES
    assert source_selection.full_refresh_page_counts(directory)[univera.API_BASE] == 100
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert source_selection._uses_gzip_source_transport(directory, source_record) is True
    assert excellus.ORGANIZATION_BATCH_SIZE == 25

    monkeypatch.setattr(excellus, "DEFAULT_CONCURRENCY", 18)
    assert univera.partition_concurrency() == 18
    assert univera.request_concurrency(directory, [source_record]) == 36
    assert univera.request_concurrency(directory, [excellus_source_by_field]) == 0
    assert (
        source_proxy._is_proxy_403_block(directory, univera.API_BASE, f"{univera.API_BASE}/Organization/10-40-0002")
        is True
    )
    assert (
        source_proxy._is_proxy_403_block(
            directory, univera.API_BASE, f"{univera.API_BASE}/Practitioner?family=S&_page=2"
        )
        is True
    )


@pytest.mark.asyncio
async def test_univera_full_a6_scan_and_reference_closure(monkeypatch):
    """Run all six Univera A6 phases through dispatch_resource_scan and verify reference closure."""
    excellus_partition.clear_runtimes()
    server = _UniveraFakeServer()
    stored_by_type, checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(directory, "_fetch_source_json", server.fetch)
    monkeypatch.setattr(excellus, "NETWORK_ID_RANGE_END", 40)
    monkeypatch.setattr(excellus, "NETWORK_BATCH_SIZE", 20)
    monkeypatch.setattr(excellus_partition, "ALPHABET", ("A", "M", "S", "U"))
    monkeypatch.setattr(excellus_partition, "DIGITS", ())

    source_record = _source_record()
    diagnostics_by_type, count_by_type = await _run_full_a6_phases(source_record, persist, checkpoints_by_type)
    assert set(stored_by_type["InsurancePlan"]) == {
        "10-60-00041548-A001-A2",
        "10-60-00130661-A001-DAA",
        "10-60-00500378-M001-0J",
    }
    assert set(stored_by_type["Practitioner"]) == {
        "10-70-000000005443",
        "10-70-000000005455",
        "10-70-000000005457",
    }
    assert set(stored_by_type["PractitionerRole"]) == {"10-70-000000005443", "10-70-000000005455"}
    assert set(stored_by_type["Location"]) == {
        "10-70-000000000033-0",
        "10-70-000000005443-0",
        "10-70-000000005455-0",
    }
    assert len(stored_by_type["OrganizationAffiliation"]["10-70-000000000033"]["network_refs"]) == 3

    await uhc_scan.close_references(
        directory,
        source_record,
        persist,
        diagnostics_by_type,
        count_by_type,
        timeout=60,
        run_id="run_univera_1",
    )
    assert {"10-40-0002", "10-40-0001", "10-70-000000000033", "10-70-000000000099"} <= set(
        stored_by_type["Organization"]
    )
    assert diagnostics_by_type["Organization"]["error"] is None
    acq = diagnostics_by_type["Organization"]["univera_acquisition"]
    assert acq["confirmed_not_found"] == 1
    assert acq["unresolved_references"] == 0
    assert count_by_type["Organization"] == 7


@pytest.mark.asyncio
async def test_univera_primary_payer_guard_requires_10_40_0002_only(monkeypatch):
    """Fail closed if Univera primary payer 10-40-0002 is missing, but tolerate missing 10-40-0001."""
    excellus_partition.clear_runtimes()
    _stored_by_type, _checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(excellus, "NETWORK_ID_RANGE_END", 20)
    monkeypatch.setattr(excellus, "NETWORK_BATCH_SIZE", 20)

    missing_primary_server = _UniveraFakeServer(include_univera_payer=False, include_excellus_payer=True)
    monkeypatch.setattr(directory, "_fetch_source_json", missing_primary_server.fetch)
    failed = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="Organization",
            model=directory.ProviderDirectoryOrganization,
            checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_missing_primary"),
            checkpoint_start_url=f"{univera.API_BASE}/Organization",
            resume_state=None,
            page_count=100,
            timeout=60,
            deadline_at=None,
            run_id="run_missing_primary",
            row_batch_handler=persist,
        ),
        profile=univera.PROFILE,
    )
    assert failed is not None and failed.complete is False and failed.error == "univera_primary_payer_missing"

    missing_sibling_server = _UniveraFakeServer(include_univera_payer=True, include_excellus_payer=False)
    monkeypatch.setattr(directory, "_fetch_source_json", missing_sibling_server.fetch)
    succeeded = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="Organization",
            model=directory.ProviderDirectoryOrganization,
            checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_missing_sibling"),
            checkpoint_start_url=f"{univera.API_BASE}/Organization",
            resume_state=None,
            page_count=100,
            timeout=60,
            deadline_at=None,
            run_id="run_missing_sibling",
            row_batch_handler=persist,
        ),
        profile=univera.PROFILE,
    )
    assert succeeded is not None and succeeded.complete is True and succeeded.error is None


@pytest.mark.asyncio
async def test_univera_close_references_fails_closed_on_transport_error(monkeypatch):
    """Refuse to complete Univera reference closure when upstream returns a persistent transport error."""
    excellus_partition.clear_runtimes()
    stored_by_type, _checkpoints_by_type, persist = _wire_storage(monkeypatch)
    stored_by_type["Organization"] = {
        "10-40-0002": {"resource_id": "10-40-0002"},
        "10-50-0004": {"resource_id": "10-50-0004", "part_of_ref": "Organization/10-40-0002"},
    }
    stored_by_type["OrganizationAffiliation"] = {
        "10-70-000000000033": {
            "resource_id": "10-70-000000000033",
            "participating_organization_ref": "Organization/10-70-000000000033",
        }
    }

    async def failing_fetch(_source_record: dict, _url: str, *, timeout: int = 30):
        del timeout
        return 503, None, "http_503", 10

    monkeypatch.setattr(directory, "_fetch_source_json", failing_fetch)
    monkeypatch.setattr(excellus, "REPAIR_RETRY_DELAYS", (0.0,))

    diagnostics_by_type = {
        rt: {"complete": True, "next_url_remaining": False, "error": None} for rt in univera.RESOURCES
    }
    count_by_type = dict.fromkeys(univera.RESOURCES, 1)
    await univera.close_references(
        directory,
        _source_record(),
        persist,
        diagnostics_by_type,
        count_by_type,
        timeout=60,
        run_id="run_err",
    )
    assert diagnostics_by_type["Organization"]["error"] == univera.REFERENCE_REPAIR_ERROR
    assert diagnostics_by_type["Organization"]["univera_acquisition"]["unresolved_references"] == 1
