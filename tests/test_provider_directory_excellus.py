# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Excellus BlueCross BlueShield full A6 partitioned acquisition and closure."""

from __future__ import annotations

import base64
import contextlib
import importlib
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlencode, urlsplit

import pytest

from process import provider_directory_excellus as excellus
from process import provider_directory_excellus_partition as excellus_partition
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan

directory = importlib.import_module("process.provider_directory_fhir")
_ORG_TYPE_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NET_EXT_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def _source_record() -> dict:
    return {
        "source_id": excellus.SOURCE_ID,
        "api_base": excellus.API_BASE,
        "canonical_api_base": excellus.API_BASE,
        "org_name": "Excellus BlueCross BlueShield",
        "_endpoint_dataset_id": "pdds_excellus_test",
        "metadata_json": {
            "provider_directory_coverage_mode": "full",
            "provider_directory_acquisition_enabled": True,
            "provider_directory_supported_resources": list(excellus.RESOURCES),
            "provider_directory_fully_enumerable_resources": list(excellus.RESOURCES),
        },
    }


def _bundle(resources: list[dict], *, total: int | None = None, next_url: str | None = None) -> dict:
    bundle_by_field: dict = {
        "resourceType": "Bundle",
        "type": "searchset",
        "total": len(resources) if total is None else total,
        "entry": [
            {
                "fullUrl": f"{excellus.API_BASE}/{res['resourceType']}/{res['id']}",
                "resource": res,
            }
            for res in resources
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


def _fixture_organizations() -> dict[str, dict]:
    return {
        "10-40-0001": _org("10-40-0001", "Excellus BlueCross BlueShield", code="payer"),
        "10-40-0002": _org("10-40-0002", "Univera Healthcare", code="payer"),
        "10-50-0001": _org("10-50-0001", "Blue Choice HMO", code="ntwk", part_of="Organization/10-40-0001"),
        "10-50-0002": _org("10-50-0002", "Univera HMO", code="ntwk", part_of="Organization/10-40-0002"),
        "10-50-0025": _org("10-50-0025", "Partner Network", code="ntwk", part_of="Organization/10-40-0021"),
        "10-70-000000000034": _org("10-70-000000000034", "Regional Medical Center", npi="1003806563"),
        "10-70-000000001376": _org("10-70-000000001376", "Mercy Hospital", npi="1234567893"),
    }


def _fixture_affiliations() -> dict[str, dict]:
    return {
        "10-70-000000000034": {
            "resourceType": "OrganizationAffiliation",
            "id": "10-70-000000000034",
            "active": True,
            "participatingOrganization": {"reference": "Organization/10-70-000000000034"},
            "network": [
                {"reference": "Organization/10-50-0001"},
                {"reference": "Organization/10-50-0002"},
                {"reference": "Organization/10-50-0025"},
            ],
            "location": [{"reference": "Location/10-70-000000000034-0"}],
        },
    }


def _fixture_practitioners() -> dict[str, dict]:
    entries = [
        ("10-70-000000005501", "1417649401", "Adams", "Alice"),
        ("10-70-000000005502", "1417649402", "Allen", "Alan"),
        ("10-70-000000005503", "1417649403", "Arthur", "Art"),
        ("10-70-000000005599", "1417649499", "Baker", "Bob"),
    ]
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
        "10-70-000000005501": {
            "resourceType": "PractitionerRole",
            "id": "10-70-000000005501",
            "active": True,
            "practitioner": {"reference": "Practitioner/10-70-000000005501"},
            "organization": {"reference": "Organization/10-70-000000001376"},
            "location": [{"reference": "Location/10-70-000000005501-0"}],
            "extension": [
                {"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0001"}},
                {"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0002"}},
                {"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0050"}},
            ],
        },
        "10-70-000000005502": {
            "resourceType": "PractitionerRole",
            "id": "10-70-000000005502",
            "active": True,
            "practitioner": {"reference": "Practitioner/10-70-000000005502"},
            "location": [{"reference": "Location/10-70-000000005501-0"}],
            "extension": [{"url": _NET_EXT_URL, "valueReference": {"reference": "Organization/10-50-0001"}}],
        },
        "10-70-000000005503": {
            "resourceType": "PractitionerRole",
            "id": "10-70-000000005503",
            "active": True,
            "practitioner": {"reference": "Practitioner/10-70-000000005503"},
            "location": [{"reference": "Location/10-70-000000005503-0"}],
        },
    }


def _fixture_locations() -> dict[str, dict]:
    entries = [
        ("10-70-000000000034-0", "Regional Medical Center", "29 Elm St", "Potsdam", "13676"),
        ("10-70-000000005501-0", "Rochester Clinic", "100 Main St", "Rochester", "14607"),
        ("10-70-000000005503-0", "Buffalo Office", "200 Oak St", "Buffalo", "14202"),
    ]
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
    entries = [
        ("10-60-0001", "AMC PPO Hybrid", "Organization/10-50-0001"),
        ("10-60-0002", "Excellus Blue PPO", "Organization/10-50-0001"),
        ("10-60-0003", "Excellus Classic Blue", "Organization/10-50-0002"),
    ]
    return {
        rid: {
            "resourceType": "InsurancePlan",
            "id": rid,
            "status": "active",
            "name": name,
            "ownedBy": {"reference": "Organization/10-40-0001"},
            "network": [{"reference": net_ref}],
        }
        for rid, name, net_ref in entries
    }


class _FakeExcellusServer:
    """In-memory Excellus HAPI FHIR server fixture exercising all six A6 collections."""

    def __init__(self, *, duplicate_network_batch: bool = False) -> None:
        self.duplicate_network_batch = duplicate_network_batch
        self.calls: list[str] = []
        self.organizations = _fixture_organizations()
        self.affiliations = _fixture_affiliations()
        self.practitioners = _fixture_practitioners()
        self.roles = _fixture_roles()
        self.locations = _fixture_locations()
        self.plans = _fixture_plans()

    def _paginate(
        self, resource_type: str, param: str, val: str, entries: list[dict], params_by_name: dict[str, str]
    ) -> dict:
        page_size = int(params_by_name.get("_pagesize") or params_by_name.get("_count") or 2)
        page_num = int(params_by_name.get("_page") or 1)
        start = (page_num - 1) * page_size
        chunk = entries[start : start + page_size]
        next_url = None
        if start + page_size < len(entries):
            searchmeta = base64.b64encode(str(len(entries)).encode()).decode()
            next_qs = urlencode({param: val, "_searchmeta": searchmeta, "_pagesize": page_size, "_page": page_num + 1})
            next_url = f"{excellus.API_BASE}/{resource_type}?{next_qs}"
        return _bundle(chunk, total=len(entries), next_url=next_url)

    def _stores_by_type(self) -> dict[str, dict[str, dict]]:
        return {
            "Organization": self.organizations,
            "OrganizationAffiliation": self.affiliations,
            "Practitioner": self.practitioners,
            "PractitionerRole": self.roles,
            "Location": self.locations,
            "InsurancePlan": self.plans,
        }

    async def fetch(self, _source_record: dict, url: str, *, timeout: int = 60):
        """Serve synthetic Excellus FHIR direct reads, _id batches, and paginated searches."""
        del timeout
        self.calls.append(url)
        parsed = urlsplit(url)
        parts = parsed.path.removeprefix("/fhir/api/").strip("/").split("/")
        params_by_name = dict(parse_qsl(parsed.query))
        rt = parts[0]
        stores_by_type = self._stores_by_type()
        if len(parts) == 2:
            rid = parts[1]
            resource_body = stores_by_type[rt].get(rid)
            if resource_body is None:
                return _not_found(f"No Networks found using {rid[-4:]}")
            return 200, resource_body, None, 4
        if "_id" in params_by_name:
            requested_ids = [token for token in params_by_name["_id"].split(",") if token]
            found_entries = [stores_by_type[rt][rid] for rid in requested_ids if rid in stores_by_type[rt]]
            if rt == "Organization" and self.duplicate_network_batch and "10-50-0001" in requested_ids:
                return 200, _bundle([*found_entries, found_entries[0]], total=len(found_entries) + 1), None, 4
            return 200, _bundle(found_entries, total=len(found_entries)), None, 4
        if rt == "OrganizationAffiliation" and "network" in params_by_name:
            net = params_by_name["network"]
            projected_entries = [
                {**oa, "network": [{"reference": f"Organization/{net}"}]}
                for oa in self.affiliations.values()
                if any(net_ref["reference"] == f"Organization/{net}" for net_ref in oa.get("network", []))
            ]
            return 200, self._paginate(rt, "network", net, projected_entries, params_by_name), None, 4
        if rt == "Practitioner" and "family" in params_by_name:
            fam = params_by_name["family"].upper()
            matched_practitioners = [
                prac for prac in self.practitioners.values() if prac["name"][0]["family"].upper().startswith(fam)
            ]
            return 200, self._paginate(rt, "family", fam, matched_practitioners, params_by_name), None, 4
        if rt == "InsurancePlan" and "name" in params_by_name:
            prefix = params_by_name["name"].upper()
            matched_plans = [plan for plan in self.plans.values() if plan["name"].upper().startswith(prefix)]
            return 200, self._paginate(rt, "name", prefix, matched_plans, params_by_name), None, 4
        return 400, {"resourceType": "OperationOutcome"}, None, 4


def _wire_storage(monkeypatch):
    stored_by_type: dict[str, dict[str, dict]] = {}
    checkpoints_by_type: dict[str, dict] = {}

    @contextlib.asynccontextmanager
    async def fake_tx(_db, *, schema=None):
        del schema
        yield

    async def fake_save_cp(_ctx, resource_type, **kwargs):
        checkpoints_by_type[resource_type] = kwargs

    async def fake_row_batch_handler(model, batch_rows):
        rt = directory.RESOURCE_TYPES_BY_MODEL[model]
        bucket = stored_by_type.setdefault(rt, {})
        for stored_row in batch_rows:
            bucket[stored_row["resource_id"]] = stored_row
        return len(batch_rows)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_row in stored_by_type.get(resource_type, {}).values():
            yield stored_row

    monkeypatch.setattr(directory, "source_checkpoint_transaction", fake_tx)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", fake_save_cp)
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    return stored_by_type, checkpoints_by_type, fake_row_batch_handler


async def _run_all_six_scans(source_record, ctx, persist, checkpoints_by_type):
    diagnostics_by_type: dict[str, dict] = {}
    counts_by_type: dict[str, int] = {}
    for resource_type in excellus.FETCH_ORDER:
        scan_outcome = await source_selection.dispatch_resource_scan(
            directory,
            is_anthem_source=False,
            source_record=source_record,
            resource_type=resource_type,
            model=directory.RESOURCE_MODELS_BY_TYPE[resource_type],
            checkpoint_context=ctx,
            checkpoint_start_url=f"{excellus.API_BASE}/{resource_type}?_count=2",
            resume_state=None,
            page_count=2,
            timeout=30,
            deadline_at=None,
            run_id="run_test_1",
            row_batch_handler=persist,
            row_batch_size=100,
            retain_rows=False,
        )
        assert scan_outcome is not None
        assert scan_outcome.complete is True, f"{resource_type} failed: {scan_outcome.error}"
        assert scan_outcome.error is None
        assert checkpoints_by_type[resource_type]["next_url"] is None
        diagnostics_by_type[resource_type] = {"complete": True, "error": None, "next_url_remaining": False}
        counts_by_type[resource_type] = scan_outcome.rows_written
    return diagnostics_by_type, counts_by_type


@pytest.mark.asyncio
async def test_excellus_full_a6_scan_and_reference_closure(monkeypatch):
    """Run all six A6 resource scans plus reference closure and verify canonical hydration."""
    excellus_partition.clear_runtimes()
    server = _FakeExcellusServer(duplicate_network_batch=True)
    stored_by_type, checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(directory, "_fetch_source_json", server.fetch)
    monkeypatch.setattr(excellus, "NETWORK_ID_RANGE_END", 40)
    monkeypatch.setattr(excellus, "NETWORK_BATCH_SIZE", 20)
    monkeypatch.setattr(excellus_partition, "ALPHABET", ("A", "B", "E", "Q"))

    source_record = _source_record()
    ctx = SimpleNamespace(dataset_id="pdds_excellus_test", acquisition_root_run_id="run_test_1")
    diagnostics_by_type, counts_by_type = await _run_all_six_scans(source_record, ctx, persist, checkpoints_by_type)

    aff_row = stored_by_type["OrganizationAffiliation"]["10-70-000000000034"]
    assert sorted(aff_row["network_refs"]) == [
        "Organization/10-50-0001",
        "Organization/10-50-0002",
        "Organization/10-50-0025",
    ]
    assert sorted(stored_by_type["Practitioner"]) == [
        "10-70-000000005501",
        "10-70-000000005502",
        "10-70-000000005503",
        "10-70-000000005599",
    ]
    assert sorted(stored_by_type["PractitionerRole"]) == [
        "10-70-000000005501",
        "10-70-000000005502",
        "10-70-000000005503",
    ]
    assert sorted(stored_by_type["Location"]) == [
        "10-70-000000000034-0",
        "10-70-000000005501-0",
        "10-70-000000005503-0",
    ]
    assert sorted(stored_by_type["InsurancePlan"]) == ["10-60-0001", "10-60-0002", "10-60-0003"]

    await uhc_scan.close_references(
        directory, source_record, persist, diagnostics_by_type, counts_by_type, timeout=30, run_id="run_test_1"
    )
    assert sorted(stored_by_type["Organization"]) == [
        "10-40-0001",
        "10-40-0002",
        "10-50-0001",
        "10-50-0002",
        "10-50-0025",
        "10-70-000000000034",
        "10-70-000000001376",
    ]
    summary = diagnostics_by_type["Organization"]["excellus_acquisition"]
    assert summary["unresolved_references"] == 0
    assert summary["confirmed_not_found"] == 2
    assert diagnostics_by_type["Organization"]["error"] is None
    assert counts_by_type["Organization"] == 7


@pytest.mark.asyncio
async def test_excellus_practitioner_resumes_from_saved_checkpoint(monkeypatch):
    """Resume Practitioner alphabet partitioning without re-fetching completed pages."""
    excellus_partition.clear_runtimes()
    server = _FakeExcellusServer()
    stored_by_type, checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(directory, "_fetch_source_json", server.fetch)
    monkeypatch.setattr(excellus_partition, "ALPHABET", ("A", "B"))

    source_record = _source_record()
    ctx = SimpleNamespace(dataset_id="pdds_excellus_test", acquisition_root_run_id="run_resume_1")
    sm_a = base64.b64encode(b"3").decode()
    resume_state = SimpleNamespace(
        pages_processed=1,
        rows_processed=2,
        completeness={
            excellus.PARTITION_PLAN_KEY: {
                "kind": "alphabet_prefix",
                "param": "family",
                "partitions": [
                    {"id": "A", "s": "a", "t": 3, "sm": sm_a, "nu": None, "ps": 2, "np": 2, "p": 1, "r": 2},
                    {"id": "B", "s": "a", "t": None, "sm": None, "nu": None, "ps": 2, "np": 1, "p": 0, "r": 0},
                ],
            }
        },
    )
    scan_outcome = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=source_record,
            resource_type="Practitioner",
            model=directory.RESOURCE_MODELS_BY_TYPE["Practitioner"],
            checkpoint_context=ctx,
            checkpoint_start_url=f"{excellus.API_BASE}/Practitioner?_count=2",
            resume_state=resume_state,
            page_count=2,
            timeout=30,
            deadline_at=None,
            run_id="run_resume_1",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert scan_outcome is not None
    assert scan_outcome.complete is True
    assert sorted(stored_by_type["Practitioner"]) == ["10-70-000000005503", "10-70-000000005599"]
    assert not any("family=A&_count=" in call for call in server.calls)
    assert checkpoints_by_type["Practitioner"]["next_url"] is None


@pytest.mark.asyncio
async def test_excellus_close_references_fails_closed_on_transport_error(monkeypatch):
    """Fail closed when reference repair encounters persistent upstream errors."""
    excellus_partition.clear_runtimes()
    stored_by_type, _checkpoints_by_type, persist = _wire_storage(monkeypatch)
    stored_by_type["Organization"] = {"10-40-0001": {"resource_id": "10-40-0001"}}
    stored_by_type["PractitionerRole"] = {
        "10-70-1": {"resource_id": "10-70-1", "organization_ref": "Organization/10-70-9999"}
    }

    async def failing_fetch(_source_record, _url, *, timeout=60):
        del timeout
        return 503, None, "upstream_unavailable", 5

    monkeypatch.setattr(directory, "_fetch_source_json", failing_fetch)
    monkeypatch.setattr(excellus, "REPAIR_RETRY_DELAYS", (0.0,))
    diagnostics_by_type = {
        rt: {"complete": True, "error": None, "next_url_remaining": False} for rt in excellus.FETCH_ORDER
    }
    counts_by_type = dict.fromkeys(excellus.RESOURCES, 1)
    await excellus.close_references(
        directory, _source_record(), persist, diagnostics_by_type, counts_by_type, timeout=10, run_id="run_fail_1"
    )
    assert diagnostics_by_type["Organization"]["error"] == excellus.REFERENCE_REPAIR_ERROR
    assert diagnostics_by_type["Organization"]["excellus_acquisition"]["unresolved_references"] == 1


@pytest.mark.asyncio
async def test_excellus_organization_affiliation_resumes_by_network_window(monkeypatch):
    """Resume OrganizationAffiliation scanning from a saved network index without re-hydrating stored IDs."""
    excellus_partition.clear_runtimes()
    server = _FakeExcellusServer()
    server.affiliations["10-70-000000001376"] = {
        "resourceType": "OrganizationAffiliation",
        "id": "10-70-000000001376",
        "active": True,
        "participatingOrganization": {"reference": "Organization/10-70-000000001376"},
        "network": [{"reference": "Organization/10-50-0025"}],
        "location": [{"reference": "Location/10-70-000000005503-0"}],
    }
    stored_by_type, checkpoints_by_type, persist = _wire_storage(monkeypatch)
    stored_by_type["Organization"] = {nid: {"resource_id": nid} for nid in ("10-50-0001", "10-50-0002", "10-50-0025")}
    stored_by_type["OrganizationAffiliation"] = {"10-70-000000000034": {"resource_id": "10-70-000000000034"}}
    monkeypatch.setattr(directory, "_fetch_source_json", server.fetch)
    monkeypatch.setattr(excellus_partition, "_AFFILIATION_NETWORK_WINDOW", 1)

    ctx = SimpleNamespace(dataset_id="pdds_excellus_test", acquisition_root_run_id="run_oa_resume_1")
    resume_state = SimpleNamespace(
        pages_processed=2,
        rows_processed=1,
        completeness={
            excellus.PARTITION_PLAN_KEY: {
                "kind": "organization_affiliation",
                "next_net_idx": 1,
                "total_networks": 3,
                "p": 2,
                "r": 1,
            }
        },
    )
    scan_outcome = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="OrganizationAffiliation",
            model=directory.RESOURCE_MODELS_BY_TYPE["OrganizationAffiliation"],
            checkpoint_context=ctx,
            checkpoint_start_url=f"{excellus.API_BASE}/OrganizationAffiliation?_count=2",
            resume_state=resume_state,
            page_count=2,
            timeout=30,
            deadline_at=None,
            run_id="run_oa_resume_1",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert scan_outcome is not None
    assert scan_outcome.complete is True
    assert sorted(stored_by_type["OrganizationAffiliation"]) == ["10-70-000000000034", "10-70-000000001376"]
    assert not any("network=10-50-0001" in call for call in server.calls)
    assert not any("_id=10-70-000000000034" in call for call in server.calls)
    assert checkpoints_by_type["OrganizationAffiliation"]["next_url"] is None


def test_excellus_source_proxy_rotates_on_waf_403_and_429():
    """Rotate 50-egress proxies when an Excellus partition or batch URL hits 403 or 429."""
    from process import provider_directory_source_proxy as source_proxy

    source_record = _source_record()
    for url in (
        f"{excellus.API_BASE}/Practitioner?family=A&_count=100",
        f"{excellus.API_BASE}/Location?_id=10-70-1,10-70-2&_count=100",
        f"{excellus.API_BASE}/Organization/10-40-0001",
    ):
        assert excellus.is_partition_or_continuation_url(directory, url) is True
        kind_403, boundary_403 = source_proxy._proxy_deferral(
            directory, source_record, excellus.API_BASE, url, (403, {"resourceType": "OperationOutcome"}, None, 10)
        )
        assert kind_403 == "rate_limit" and boundary_403 is not None
        kind_429, boundary_429 = source_proxy._proxy_deferral(
            directory, source_record, excellus.API_BASE, url, (429, {}, None, 10)
        )
        assert kind_429 == "rate_limit" and boundary_429 is not None
    assert excellus.is_partition_or_continuation_url(directory, f"{excellus.API_BASE}/metadata") is False


@pytest.mark.asyncio
async def test_excellus_empty_tail_continues(monkeypatch):
    """Continue following present next links across empty tail pages without truncating."""
    excellus_partition.clear_runtimes()
    stored_by_type, checkpoints_by_type, persist = _wire_storage(monkeypatch)
    pr_tail_row = _FakeExcellusServer().practitioners["10-70-000000005599"]
    next_p2 = f"{excellus.API_BASE}/Practitioner?family=B&_searchmeta=MQ==&_pagesize=1&_page=2"
    next_p3 = f"{excellus.API_BASE}/Practitioner?family=B&_searchmeta=MQ==&_pagesize=1&_page=3"

    async def empty_middle_fetch(_source_record, url, *, timeout=60):
        del timeout
        if "_page=2" in url:
            return 200, _bundle([], total=1, next_url=next_p3), None, 4
        if "_page=3" in url:
            return 200, _bundle([pr_tail_row], total=1, next_url=None), None, 4
        return 200, _bundle([], total=1, next_url=next_p2), None, 4

    monkeypatch.setattr(directory, "_fetch_source_json", empty_middle_fetch)
    monkeypatch.setattr(excellus_partition, "ALPHABET", ("B",))
    ctx = SimpleNamespace(dataset_id="pdds_excellus_test", acquisition_root_run_id="run_tail_1")
    scan_outcome = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="Practitioner",
            model=directory.RESOURCE_MODELS_BY_TYPE["Practitioner"],
            checkpoint_context=ctx,
            checkpoint_start_url=f"{excellus.API_BASE}/Practitioner?_count=1",
            resume_state=None,
            page_count=1,
            timeout=30,
            deadline_at=None,
            run_id="run_tail_1",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert scan_outcome is not None and scan_outcome.complete is True
    assert list(stored_by_type["Practitioner"]) == ["10-70-000000005599"]
    assert checkpoints_by_type["Practitioner"]["next_url"] is None


@pytest.mark.asyncio
async def test_excellus_endless_empty_tail_fails(monkeypatch):
    """Fail closed when empty affiliation tail pages keep advertising next links past the cap."""
    excellus_partition.clear_runtimes()
    stored_by_type, _checkpoints_by_type, persist = _wire_storage(monkeypatch)
    stored_by_type["Organization"] = {"10-50-0001": {"resource_id": "10-50-0001"}}
    monkeypatch.setattr(excellus_partition, "_MAX_TAIL_PAGES", 2)
    loop_next = f"{excellus.API_BASE}/OrganizationAffiliation?network=10-50-0001&_searchmeta=MQ==&_pagesize=1&_page=99"

    async def endless_empty_oa(_source_record, _url, *, timeout=60):
        del timeout
        return 200, _bundle([], total=1, next_url=loop_next), None, 4

    monkeypatch.setattr(directory, "_fetch_source_json", endless_empty_oa)
    failed_outcome = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="OrganizationAffiliation",
            model=directory.RESOURCE_MODELS_BY_TYPE["OrganizationAffiliation"],
            checkpoint_context=SimpleNamespace(dataset_id="pdds_excellus_test", acquisition_root_run_id="run_tail_2"),
            checkpoint_start_url=f"{excellus.API_BASE}/OrganizationAffiliation?_count=1",
            resume_state=None,
            page_count=1,
            timeout=30,
            deadline_at=None,
            run_id="run_tail_2",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert failed_outcome is not None and failed_outcome.complete is False
    assert failed_outcome.error == "excellus_affiliation_10-50-0001_tail_exceeded"


def test_excellus_bundle_and_not_found_guards():
    """Reject paged _id batches, non-Bundle HTTP 200 payloads, and bodyless 404 responses."""
    paged_bundle = _bundle(
        [{"resourceType": "Organization", "id": "10-50-0001"}],
        total=None,
        next_url=f"{excellus.API_BASE}/Organization?_id=10-50-0001,10-50-0002&_page=2",
    )
    assert (
        excellus_partition._valid_batch_bundle(directory, "Organization", ["10-50-0001", "10-50-0002"], paged_bundle)
        is None
    )
    assert (
        excellus_partition._is_failed_bundle_outcome(
            excellus_partition._FetchOutcome(200, {"resourceType": "Parameters"}, None, 1)
        )
        is True
    )
    assert excellus.is_confirmed_not_found(404, None) is False
    assert excellus.is_confirmed_not_found(404, {"resourceType": "OperationOutcome"}) is True


@pytest.mark.asyncio
async def test_excellus_resumed_org_scan_skips_partial_cache(monkeypatch):
    """Avoid caching partial network IDs when Organization scan resumes from a later block."""
    excellus_partition.clear_runtimes()
    stored_by_type, _checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(excellus, "NETWORK_ID_RANGE_END", 40)
    monkeypatch.setattr(excellus, "NETWORK_BATCH_SIZE", 20)
    stored_by_type["Organization"] = {
        "10-40-0001": {"resource_id": "10-40-0001"},
        "10-40-0002": {"resource_id": "10-40-0002"},
        "10-50-0001": {"resource_id": "10-50-0001"},
    }

    async def second_block_fetch(_source_record, url, *, timeout=60):
        del timeout
        if "10-50-0020" in url:
            net_org_by_field = {
                "resourceType": "Organization",
                "id": "10-50-0020",
                "type": [{"coding": [{"code": "ntwk"}]}],
            }
            return 200, _bundle([net_org_by_field], total=1), None, 4
        return 200, _bundle([], total=0), None, 4

    monkeypatch.setattr(directory, "_fetch_source_json", second_block_fetch)
    resumed_plan_by_field = {
        "kind": "organization_networks",
        "payers_done": True,
        "next_block": 1,
        "total_blocks": 2,
        "p": 1,
        "r": 1,
        "n": 1,
    }
    outcome = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="Organization",
            model=directory.RESOURCE_MODELS_BY_TYPE["Organization"],
            checkpoint_context=SimpleNamespace(
                dataset_id="pdds_excellus_test", acquisition_root_run_id="run_resume_net"
            ),
            checkpoint_start_url=f"{excellus.API_BASE}/Organization?_count=100",
            resume_state=SimpleNamespace(completeness={excellus.PARTITION_PLAN_KEY: resumed_plan_by_field}),
            page_count=100,
            timeout=30,
            deadline_at=None,
            run_id="run_resume_net",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert outcome is not None and outcome.complete is True
    assert excellus_partition._RUNTIMES_BY_KEY
    assert all(rt.discovered_network_ids is None for rt in excellus_partition._RUNTIMES_BY_KEY.values())


@pytest.mark.asyncio
async def test_excellus_empty_network_discovery_resets_cursor(monkeypatch):
    """Reset next_block to 0 when network discovery finishes empty so retries re-query upstream."""
    excellus_partition.clear_runtimes()
    _stored_by_type, checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(excellus, "NETWORK_ID_RANGE_END", 40)
    monkeypatch.setattr(excellus, "NETWORK_BATCH_SIZE", 20)

    async def empty_net_fetch(_source_record, url, *, timeout=60):
        del timeout
        if "/Organization/10-40-" in url:
            rid = url.rsplit("/", 1)[-1]
            return 200, {"resourceType": "Organization", "id": rid, "name": rid}, None, 4
        return 200, _bundle([], total=0), None, 4

    monkeypatch.setattr(directory, "_fetch_source_json", empty_net_fetch)
    empty_out = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="Organization",
            model=directory.RESOURCE_MODELS_BY_TYPE["Organization"],
            checkpoint_context=SimpleNamespace(
                dataset_id="pdds_excellus_test", acquisition_root_run_id="run_empty_net"
            ),
            checkpoint_start_url=f"{excellus.API_BASE}/Organization?_count=100",
            resume_state=None,
            page_count=100,
            timeout=30,
            deadline_at=None,
            run_id="run_empty_net",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert empty_out is not None and empty_out.complete is False
    assert empty_out.error == "excellus_network_discovery_empty"
    assert checkpoints_by_type["Organization"]["completeness"][excellus.PARTITION_PLAN_KEY]["next_block"] == 0


@pytest.mark.asyncio
async def test_excellus_insurance_plan_scans_digit_prefixes(monkeypatch):
    """Scan digit-prefixed InsurancePlan names alongside A-Z partitions."""
    excellus_partition.clear_runtimes()
    stored_by_type, _checkpoints_by_type, persist = _wire_storage(monkeypatch)
    monkeypatch.setattr(excellus_partition, "ALPHABET", ("A",))
    monkeypatch.setattr(excellus_partition, "DIGITS", ("1",))

    async def digit_plan_fetch(_source_record, url, *, timeout=60):
        del timeout
        if "name=1" in url:
            return (
                200,
                _bundle([{"resourceType": "InsurancePlan", "id": "10-60-1199", "name": "1199 PPO"}], total=1),
                None,
                4,
            )
        return 200, _bundle([], total=0), None, 4

    monkeypatch.setattr(directory, "_fetch_source_json", digit_plan_fetch)
    plan_out = await excellus_partition.maybe_fetch_partitioned(
        directory,
        excellus_partition.ExcellusPartitionRequest(
            source_record=_source_record(),
            resource_type="InsurancePlan",
            model=directory.RESOURCE_MODELS_BY_TYPE["InsurancePlan"],
            checkpoint_context=SimpleNamespace(
                dataset_id="pdds_excellus_test", acquisition_root_run_id="run_digit_plan"
            ),
            checkpoint_start_url=f"{excellus.API_BASE}/InsurancePlan?_count=100",
            resume_state=None,
            page_count=100,
            timeout=30,
            deadline_at=None,
            run_id="run_digit_plan",
            row_batch_handler=persist,
            row_batch_size=100,
        ),
    )
    assert plan_out is not None and plan_out.complete is True
    assert list(stored_by_type["InsurancePlan"]) == ["10-60-1199"]
