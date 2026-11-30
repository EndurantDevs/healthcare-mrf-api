# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise validation, error handling, store merges, sweep splits, and transport edge branches."""

import json
import sqlite3
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import ameritas_directory_capture as capture_mod
from process import ameritas_directory_integration as integration_mod
from process import ameritas_directory_normalization as norm_mod
from process import ameritas_directory_npi_resolution as npi_mod
from process import ameritas_directory_sweep as sweep_mod
from process.ameritas_directory_store import AmeritasCapture, sanitize_provider_row
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import GeoTile
from tests.test_ameritas_directory_normalization import VALID_NPI_ONE, VALID_NPI_TWO, make_synthetic_row


def test_normalization_and_contract_edges():
    assert integration_mod.endpoint_contract()["adapter"] == capture_mod.ADAPTER_ID
    assert norm_mod.clean_field_text({}, "missing") == ""
    cases = [
        (norm_mod.clean_field_text, ({"k": 123}, "k"), "text_invalid"),
        (norm_mod.require_digits_id, ({"k": "abc"}, "k"), "publisher_id_invalid"),
        (norm_mod.validate_network_flags, ({**make_synthetic_row(), "isClassic": "yes"},), "network_flag_invalid"),
        (norm_mod._parsed_person_name, ("",), "practitioner_name_missing"),
        (norm_mod._parsed_person_name, (" , Jordan",), "practitioner_name_missing"),
        (norm_mod._position_map, ({"latitude": [], "longitude": 1},), "position_invalid"),
        (norm_mod._position_map, ({"latitude": "bad", "longitude": "1"},), "position_invalid"),
        (norm_mod._position_map, ({"latitude": 95.0, "longitude": 0.0},), "position_invalid"),
        (norm_mod.build_location_resource, (make_synthetic_row(stdCity=""),), "address_invalid"),
    ]
    for fn, args, match in cases:
        with pytest.raises(ValueError, match=match):
            fn(*args)
    assert norm_mod._parsed_person_name("Jordan A Rivera Jr") == {
        "family": "Rivera",
        "given": ["Jordan", "A"],
        "suffix": ["Jr"],
    }
    assert norm_mod._parsed_person_name("Rivera, Jordan A Jr")["suffix"] == ["Jr"]
    assert norm_mod._position_map({"latitude": None, "longitude": None}) is None
    assert norm_mod._position_map({"latitude": 0.0, "longitude": 0.0}) is None


def test_normalization_bare_and_inactive_entries():
    bare_entry = make_synthetic_row(
        ain="000900001",
        providerId="000900001",
        businessName="",
        stdAddress2="",
        stdCounty="",
        zipExp="",
        phone="",
        fax="",
        email="",
        webAddress="",
        gender="M",
        providerTitle="",
        license="",
        specialtyCode="CUSTOM",
        acceptingNewPatients=None,
    )
    inactive_entry = make_synthetic_row(
        ain="000900002",
        providerId="000900002",
        isClassic=False,
        isClassicPlus=False,
        isPlatinumCoinsurance=False,
        isValue=False,
    )
    projected = norm_mod.normalize_captured_rows([bare_entry, inactive_entry], {}, ("classic-ppo",))
    roles = [resource for resource in projected if resource["resourceType"] == "PractitionerRole"]
    assert len(roles) == 1 and roles[0]["specialty"][0]["text"] == "CUSTOM"


def test_store_merges_and_request_ledger_guards(tmp_path):
    for bad_entry, match in [
        ("not-a-dict", "provider_row_invalid"),
        (make_synthetic_row(providerId="999999999"), "provider_id_mismatch"),
        (make_synthetic_row(stdState="USA"), "address_invalid"),
    ]:
        with pytest.raises(ValueError, match=match):
            sanitize_provider_row(bad_entry)

    plan_full = canonical_json({"regions": [1], "networks": ["classic-ppo", "value"]})
    plan_sub = canonical_json({"regions": [1], "networks": ["classic-ppo"]})
    scope_full = canonical_json(["adapter", plan_full])
    scope_sub = canonical_json(["adapter", plan_sub])
    db_file = tmp_path / "store.sqlite3"
    with closing(sqlite3.connect(db_file)) as conn:
        cap = AmeritasCapture(conn, scope_full, 2, is_fresh=True)
        cap.set_last_updated("2026-11-28T00:00:00Z")
        cap.set_last_updated("2026-11-29T00:00:00Z")
        assert cap.last_updated() == "2026-11-29T00:00:00Z"
        cap.add_circle("s", (30.0, -97.0), 0.0)
        entry_a = sanitize_provider_row(make_synthetic_row(latitude="30.2672", longitude="bad", isValue=False))
        entry_b = sanitize_provider_row(make_synthetic_row(latitude=None, longitude=None, isValue=True))
        far_entry = sanitize_provider_row(
            make_synthetic_row(ain="000800002", providerId="000800002", latitude=35.0, longitude=-97.0)
        )
        cap.record_providers("s", [entry_a, far_entry], [])
        cap.record_providers("s", [entry_b], [])
        assert cap.multi_dentist_offices_in_circle((30.2672, -97.7431), 1.0) == []
        with pytest.raises(ValueError, match="provider_row_conflict"):
            cap.record_providers("s", [sanitize_provider_row(make_synthetic_row(name="Other, Person"))], [])
        _exercise_ledger_errors(cap)

    with closing(sqlite3.connect(db_file)) as conn_sub:
        AmeritasCapture(conn_sub, scope_sub, 5, is_fresh=False)
        for bad_scope in ("not-json", "[1]", canonical_json(["other", plan_sub]), canonical_json(["adapter", "[]"])):
            with pytest.raises(ValueError, match="retained_scope_changed"):
                AmeritasCapture(conn_sub, bad_scope, 5, is_fresh=False)


def _exercise_ledger_errors(cap):
    cap.reserve("search", "k1")
    for op in (
        lambda: cap.reserve("search", "k1"),
        lambda: cap.lookup("search", "k1"),
        lambda: cap.summary(("Organization",)),
    ):
        with pytest.raises(ValueError, match="request_outcome_unresolved"):
            op()
    cap.reserve("search", "k2")
    with pytest.raises(ValueError, match="request_budget_exhausted"):
        cap.reserve("search", "k3")
    with pytest.raises(ValueError, match="request_outcome_unresolved"):
        cap.retain("search", "missing", b"{}")
    cap.retain("search", "k1", b"{}")
    cap.retain("search", "k2", b"{}")
    cap.record_gap(["s", [0, 1, 0, 1]], "s", "cap", 200)
    with pytest.raises(ValueError, match="coverage_incomplete"):
        cap.summary(("Organization",))


def _ambiguous_entries():
    """Build synthetic captured rows exercising publisher and ambiguity fallbacks."""
    return [
        make_synthetic_row(ain="000700001", providerId="000700001", name="Doe, Jane", npi=VALID_NPI_ONE),
        make_synthetic_row(
            ain="000700002", providerId="000700002", name="Smith, Pat", npi=VALID_NPI_ONE, stdAddress="10 A St"
        ),
        make_synthetic_row(ain="000700003", providerId="000700003", name="Alpha, Kim", stdAddress="20 B St"),
        make_synthetic_row(ain="000700004", providerId="000700004", name="Beta, Kim", stdAddress="30 C St"),
        make_synthetic_row(ain="000700005", providerId="000700005", name="Gamma, Lee", stdAddress="40 D St"),
        make_synthetic_row(
            ain="000700006", providerId="000700006", name="Delta, Sam", stdAddress="50 E St", phone="5125550177"
        ),
        make_synthetic_row(
            ain="000700007", providerId="000700007", name="Eps, Ray", stdAddress="60 F St", phone="", stdZip="78709"
        ),
        make_synthetic_row(
            ain="000700008", providerId="000700008", name="Zeta, Jo", stdAddress="70 G St", phone="", stdZip="79999"
        ),
    ]


def _ambiguous_npi_fixture():
    """Populate a synthetic reference index with cross-surname and multi-NPI collisions."""
    cand_dmd_by_field = {
        "npi": VALID_NPI_ONE,
        "provider_last_name": "DOE",
        "provider_first_name": "JANE",
        "provider_middle_name": "",
        "provider_sex_code": "F",
        "cred": "D.M.D.",
        "tax": [],
    }
    entries = _ambiguous_entries()
    keys_by_office = npi_mod.compute_office_address_keys(entries)
    _, pk_amb = keys_by_office["40 D St", "Ste 200", "Austin", "TX", "78701"]
    ref_index = npi_mod.empty_reference_index()
    ref_index["publisher_meta_by_npi"][VALID_NPI_ONE] = (1, {"DOE", "JANE"})
    ref_index["cands_by_state_last"]["TX", "ALPHA"].append(
        {**cand_dmd_by_field, "npi": VALID_NPI_TWO, "provider_last_name": "ALPHA", "provider_first_name": "KIM"}
    )
    ref_index["cands_by_state_last"]["TX", "BETA"].append(
        {
            **cand_dmd_by_field,
            "npi": VALID_NPI_TWO,
            "provider_last_name": "ALPHA",
            "provider_first_name": "KIM",
            "provider_other_last_name": "BETA",
            "provider_other_first_name": "KIM",
        }
    )
    ref_index["cands_by_pk"][pk_amb].extend(
        [
            {**cand_dmd_by_field, "npi": VALID_NPI_ONE, "provider_last_name": "GAMMA", "provider_first_name": "LEE"},
            {**cand_dmd_by_field, "npi": VALID_NPI_TWO, "provider_last_name": "GAMMA", "provider_first_name": "LEE"},
        ]
    )
    for last_tok, given_tok, ph_list, zp_list in [
        ("DELTA", "SAM", ["5125550177"], []),
        ("EPS", "RAY", [], ["78709"]),
        ("ZETA", "JO", [], ["75001"]),
    ]:
        for npi_val in (VALID_NPI_ONE, VALID_NPI_TWO):
            ref_index["cands_by_state_last"]["TX", last_tok].append(
                {
                    **cand_dmd_by_field,
                    "npi": npi_val,
                    "provider_last_name": last_tok,
                    "provider_first_name": given_tok,
                    "phones": ph_list,
                    "zips": zp_list,
                }
            )
    return entries, keys_by_office, ref_index, cand_dmd_by_field


@pytest.mark.asyncio
async def test_npi_resolution_remaining_branches(monkeypatch):
    assert npi_mod.clean_name_tokens("") == []
    assert npi_mod.parse_clinician_name("Jordan Rivera") == ("RIVERA", ["JORDAN"])
    assert not npi_mod._is_given_sequence_compatible([], ["JORDAN"], [])
    assert npi_mod._is_given_sequence_compatible(["MARIA", "TERESA", "L"], ["MARIA", "TERESA"], ["LOPEZ"])
    assert not npi_mod._is_given_sequence_compatible(["JORDAN", "ANN"], ["JORDAN"], ["LEE"])

    entries, keys_by_office, ref_index, cand_dmd_by_field = _ambiguous_npi_fixture()
    cand_md_by_field = {**cand_dmd_by_field, "cred": "MD"}
    assert npi_mod._is_dental_candidate(cand_dmd_by_field) and not npi_mod._is_dental_candidate(cand_md_by_field)
    assert not npi_mod.is_exact_clinician_match("DOE", ["JANE"], cand_dmd_by_field, "M")
    assert npi_mod.is_exact_clinician_match("GLEN", ["ASTER"], {"l2": "Glen", "f1": "Aster", "sex": "F"}, "F")

    out_by_ain = {
        ain: (npi, tier)
        for ain, npi, tier in npi_mod.resolve_rows_from_reference_index(entries, keys_by_office, ref_index)
    }
    assert out_by_ain["000700001"] == (VALID_NPI_ONE, "tier_0_publisher_npi")
    assert out_by_ain["000700003"] == (None, "ambiguous_cross_surname")
    for ain in ("000700005", "000700006", "000700007", "000700008"):
        assert out_by_ain[ain] == (None, "ambiguous")

    @asynccontextmanager
    async def fake_ro(_db, *, isolation):
        assert isolation == "read committed"
        yield object()

    token = npi_mod._FACTORY.set(object())
    try:
        monkeypatch.setattr(npi_mod, "source_readonly_transaction", fake_ro)
        monkeypatch.setattr(
            npi_mod, "_copy_driver", AsyncMock(return_value=SimpleNamespace(fetchval=AsyncMock(return_value=False)))
        )
        empty_by_kind = await npi_mod.load_reference_index_from_db(
            SimpleNamespace(db=object(), _schema=lambda: "mrf"), entries[:1], keys_by_office, AsyncMock()
        )
        assert empty_by_kind["alias_by_ak"] == {}
    finally:
        npi_mod._FACTORY.reset(token)


def test_sweep_plan_validation(tmp_path):
    """Reject malformed national sweep plans across rate, region, network, and budget guards."""
    plan_file = tmp_path / "bad_plan.json"
    base_regs = [
        {"state": st, "zip_code": "10001", "bounds": [30.0, 31.0, -98.0, -97.0]}
        for st in sorted(sweep_mod.JURISDICTIONS)
    ]
    valid_base_by_field = {
        "regions": base_regs,
        "networks": ["classic-ppo"],
        "requests_per_second": 1,
        "max_origin_requests": 999,
    }
    bad_plans = [
        ("[]", "plan_invalid"),
        ({**valid_base_by_field, "max_concurrency": 0}, "concurrency_invalid"),
        ({**valid_base_by_field, "requests_per_second": 0}, "rate_invalid"),
        ({**valid_base_by_field, "regions": []}, "regions_missing"),
        ({**valid_base_by_field, "regions": base_regs[:1]}, "jurisdiction_coverage_incomplete"),
        ({**valid_base_by_field, "networks": []}, "networks_invalid"),
        ({**valid_base_by_field, "networks": ["bad"]}, "networks_invalid"),
        ({**valid_base_by_field, "networks": ["classic-ppo", "classic-ppo"]}, "networks_duplicate"),
        ({**valid_base_by_field, "max_origin_requests": 1}, "budget_invalid"),
    ]
    for candidate_plan, match in bad_plans:
        plan_file.write_text(candidate_plan if isinstance(candidate_plan, str) else json.dumps(candidate_plan))
        with pytest.raises(ValueError, match=match):
            sweep_mod.load_plan(plan_file, tmp_path)


def test_sweep_region_and_response_validation():
    """Reject invalid region descriptors, unknown networks, and non-mapping search payloads."""
    for bad_reg in [
        "x",
        {"state": "XX", "zip_code": "78701", "bounds": [0, 1, 0, 1]},
        {"state": "TX", "zip_code": "78701", "bounds": [0, 1]},
    ]:
        with pytest.raises(ValueError, match="region_invalid"):
            sweep_mod._parse_region(bad_reg)
    with pytest.raises(ValueError, match="business_rules_invalid"):
        sweep_mod._active_api_networks_for_state({}, ("classic-ppo",))
    with pytest.raises(ValueError, match="network_unknown"):
        sweep_mod._active_api_networks_for_state({"businessRule": {"networks": ["Mystery"]}}, ("classic-ppo",))
    with pytest.raises(ValueError, match="search_response_invalid"):
        sweep_mod.parse_search_response("bad", (30.0, -97.0), 5)
    assert (
        sweep_mod.parse_search_response(
            {"availableProvidersCount": 0, "finalProvidersCount": 0, "providers": None}, (30.0, -97.0), 5
        )[0]
        == 0
    )


@pytest.mark.asyncio
async def test_sweep_large_tile_splits(tmp_path):
    """Subdivide wide regions exceeding the search radius and skip covered sibling tiles."""
    conn = sqlite3.connect(":memory:")
    cap = AmeritasCapture(conn, '["a","{}"]', 5000, is_fresh=True)
    big_plan = sweep_mod.SearchPlan(
        root=tmp_path,
        regions=(
            sweep_mod.SearchRegion("TX", "78701", GeoTile(25.0, 35.0, -105.0, -93.0)),
            sweep_mod.SearchRegion("TX", "78702", GeoTile(29.9, 30.0, -99.1, -99.0)),
        ),
        networks=("classic-ppo",),
        requests_per_second=50.0,
        max_origin_requests=5000,
        identity="{}",
        max_concurrency=2,
    )

    async def empty_req(kind, _fields):
        if kind == "initialize":
            return {"lastUpdatedDate": "2026-11-29T00:00:00Z"}
        if kind == "rules":
            return {"businessRule": {"networks": ["Classic (PPO)"], "specialties": []}}
        return {"availableProvidersCount": 0, "finalProvidersCount": 0, "providers": []}

    proof_by_field = await sweep_mod.capture_directory(cap, big_plan, empty_req, AsyncMock(), AsyncMock())
    assert proof_by_field["coverage"]["complete_windows"] >= 4
    assert proof_by_field["coverage"]["covered_by_prior_circle"] >= 1
    conn.close()


@pytest.mark.asyncio
async def test_capture_proxy_and_acquisition_guards(tmp_path):
    """Enforce proxy binding, wire content validation, and retained-capture root preconditions."""
    with pytest.raises(SourceProxyError, match="authenticated_proxy_required"):
        capture_mod._select_proxy_route(None, capture_mod.ENDPOINT_SCOPE)
    for kind in ("initialize", "rules"):
        with pytest.raises(SourceProxyError, match="response_content_invalid"):
            capture_mod._sanitize_retained_wire(kind, b"{}")
    binding = Mock()
    route = SimpleNamespace(proxy_id="r1", request_options={})
    with pytest.raises(capture_mod._RetryableProxyFailure):
        await capture_mod._read_http_response(SimpleNamespace(status=502, headers={}), binding, route, "search", {})
    with pytest.raises(SourceProxyError, match="response_status_invalid"):
        await capture_mod._read_http_response(SimpleNamespace(status=418, headers={}), binding, route, "search", {})
    fake_plan = SimpleNamespace(root=tmp_path, max_origin_requests=100, identity="{}")
    with pytest.raises(ValueError, match="acquisition_root_invalid"):
        async with capture_mod.acquire_directory(
            fake_plan, "bad/root", object(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            raise AssertionError("unreachable")
    with pytest.raises(SourceProxyError, match="authenticated_proxy_required"):
        async with capture_mod.acquire_directory(
            fake_plan, "root_ok", None, cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
        ):
            raise AssertionError("unreachable")
    with pytest.raises(ValueError, match="retained_capture_required"):
        async with capture_mod.acquire_directory(
            fake_plan,
            "root_missing",
            object(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            require_retained=True,
        ):
            raise AssertionError("unreachable")


@pytest.mark.asyncio
async def test_sweep_response_and_parallel_error():
    assert sweep_mod._offset_point((30.0, -97.0), 0.0, 0.0) == (30.0, -97.0)
    assert sweep_mod._verified_row_position({"latitude": None, "longitude": 1}, (30.0, -97.0), 1) is None
    assert sweep_mod._verified_row_position({"latitude": "bad", "longitude": "1"}, (30.0, -97.0), 1) is None
    assert sweep_mod._verified_row_position({"latitude": 95.0, "longitude": 0.0}, (30.0, -97.0), 1) is None

    dup_row = make_synthetic_row(latitude=30.267, longitude=-97.743)
    avail, _, _, rows_out, _ = sweep_mod.parse_search_response(
        {
            "availableProvidersCount": 1,
            "finalProvidersCount": 1,
            "providers": [{**dup_row, "groupedProviders": [dup_row]}],
        },
        (30.267, -97.743),
        5,
    )
    assert avail == 1 and len(rows_out) == 1
    for bad_payload, match in [
        ({"availableProvidersCount": 1, "finalProvidersCount": 1, "providers": ["bad"]}, "search_card_invalid"),
        (
            {
                "availableProvidersCount": 1,
                "finalProvidersCount": 1,
                "providers": [{**dup_row, "groupedProviders": "bad"}],
            },
            "grouped_providers_invalid",
        ),
    ]:
        with pytest.raises(ValueError, match=match):
            sweep_mod.parse_search_response(bad_payload, (30.267, -97.743), 5)

    with pytest.raises(RuntimeError, match="boom"):

        async def fail_op(val, req):
            if val == 0:
                raise RuntimeError("boom")
            await req("search", {})

        await sweep_mod._run_limited([0, 1, 2, 3], 2, AsyncMock(), fail_op)


@pytest.mark.asyncio
async def test_sweep_capped_split_reconciles(tmp_path):
    """Recover a missing provider from a child tile when the parent search is truncated."""
    conn = sqlite3.connect(":memory:")
    cap = AmeritasCapture(conn, '["a","{}"]', 5000, is_fresh=True)
    med_plan = sweep_mod.SearchPlan(
        root=tmp_path,
        regions=(sweep_mod.SearchRegion("TX", "78701", GeoTile(30.24, 30.29, -97.77, -97.71)),),
        networks=("classic-ppo",),
        requests_per_second=50.0,
        max_origin_requests=5000,
        identity="{}",
        max_concurrency=1,
    )
    card_entries = [
        make_synthetic_row(
            ain=f"{700000000 + i:09d}", providerId=f"{700000000 + i:09d}", latitude=30.265, longitude=-97.745
        )
        for i in range(201)
    ]
    child_queries = []

    async def med_req(kind, fields):
        if kind == "initialize":
            return {"lastUpdatedDate": "2026-11-29T00:00:00Z"}
        if kind == "rules":
            return {"businessRule": {"networks": ["Classic (PPO)"], "specialties": []}}
        if fields["distance"] == "5":
            return {"availableProvidersCount": 201, "finalProvidersCount": 201, "providers": card_entries[:200]}
        child_queries.append(fields["distance"])
        return {"availableProvidersCount": 1, "finalProvidersCount": 1, "providers": [card_entries[200]]}

    proof_med = await sweep_mod.capture_directory(cap, med_plan, med_req, AsyncMock(), AsyncMock())
    assert proof_med["coverage"]["reconciled_windows"] >= 1
    assert child_queries
    assert {entry["ain"] for entry in cap.iter_provider_rows()} >= {"700000200"}
    conn.close()


@pytest.mark.asyncio
async def test_unresolved_gap_and_capture_retry_edges(tmp_path, monkeypatch):
    conn = sqlite3.connect(":memory:")
    cap = AmeritasCapture(conn, '["a","{}"]', 5000, is_fresh=True)
    tiny_plan = sweep_mod.SearchPlan(
        root=tmp_path,
        regions=(sweep_mod.SearchRegion("TX", "78701", GeoTile(30.264, 30.266, -97.746, -97.744)),),
        networks=("classic-ppo",),
        requests_per_second=50.0,
        max_origin_requests=5000,
        identity="{}",
        max_concurrency=1,
    )
    with pytest.raises(ValueError, match="initialize_invalid"):
        await sweep_mod.capture_directory(cap, tiny_plan, AsyncMock(return_value={}), AsyncMock(), AsyncMock())

    card_entries = [
        make_synthetic_row(
            ain=f"{600000000 + i:09d}", providerId=f"{600000000 + i:09d}", latitude=30.265, longitude=-97.745
        )
        for i in range(200)
    ]

    async def stuck_req(kind, _fields):
        if kind == "initialize":
            return {"lastUpdatedDate": "2026-11-29T00:00:00Z"}
        if kind == "rules":
            return {"businessRule": {"networks": ["Classic (PPO)"], "specialties": []}}
        if kind == "additional":
            return []
        return {"availableProvidersCount": 250, "finalProvidersCount": 250, "providers": card_entries}

    with pytest.raises(ValueError, match="coverage_incomplete"):
        await sweep_mod.capture_directory(cap, tiny_plan, stuck_req, AsyncMock(), AsyncMock())
    cap.store_resources([{"resourceType": "Organization", "id": "org-1"}])
    assert list(cap.iter_resources()) == [{"id": "org-1", "resourceType": "Organization"}]
    conn.close()


@pytest.mark.asyncio
async def test_capture_lock_cached_lookup_and_npi_token_edges(tmp_path, monkeypatch):
    assert npi_mod._is_given_sequence_compatible(["MARIATERESA"], ["MARIA", "TERESA"], [])
    assert not npi_mod._is_given_sequence_compatible(["MARIATERESA"], ["MARIA", "LUISA"], [])
    assert not npi_mod._is_given_sequence_compatible(["JORDAN", "A"], ["JORDAN", "B"], [])
    assert npi_mod._clean_phone10("12345") == ""
    assert capture_mod._sanitize_retained_wire(
        "rules", b'{"businessRule":{"networks":["Classic (PPO)"],"specialties":["GEN"]}}'
    )

    from process.ptg_parts.artifacts import PTG2ArtifactStore

    lock = PTG2ArtifactStore(tmp_path).named_lock(capture_mod.SOURCE_ID, "source-acquisition")
    acquired = lock.try_acquire()
    assert acquired is not None
    try:
        fake_plan = SimpleNamespace(
            root=tmp_path, max_origin_requests=50, identity="{}", max_concurrency=1, requests_per_second=10.0
        )
        with pytest.raises(ValueError, match="capture_active"):
            async with capture_mod.acquire_directory(
                fake_plan, "root_locked", object(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
            ):
                raise AssertionError("unreachable")
    finally:
        lock.release()

    monkeypatch.setattr(capture_mod.asyncio, "sleep", AsyncMock())
    with closing(sqlite3.connect(":memory:")) as conn:
        cap = AmeritasCapture(conn, '["a","{}"]', 50, is_fresh=True)
        cap.reserve("search", '{"q":"cached"}')
        cap.retain("search", '{"q":"cached"}', b'{"cached":true}')
        route = SimpleNamespace(proxy_id="r1", request_options={})

        def choose(_b, _u, _c=None, exclude=frozenset()):
            if exclude:
                raise SourceProxyUnavailable("2099-01-01T00:00:00+00:00")
            return route

        monkeypatch.setattr(capture_mod, "_select_proxy_route", choose)

        @asynccontextmanager
        async def always_502(_url, **_opts):
            yield SimpleNamespace(status=502, headers={})

        req = capture_mod.AmeritasRequests(
            SimpleNamespace(root=tmp_path, max_concurrency=1, requests_per_second=50.0),
            cap,
            Mock(),
            AsyncMock(),
            AsyncMock(),
            SimpleNamespace(get=always_502),
        )
        assert await req("search", {"q": "cached"}) == {"cached": True}
        with pytest.raises(capture_mod._RetryableProxyFailure):
            await req("search", {"q": "502"})


def test_final_branch_edges(tmp_path, monkeypatch):
    """Exercise mononym parsing, plan size limits, and scope drift guards."""
    assert norm_mod._parsed_person_name("Mononym") == {"family": "Mononym"}
    assert len(norm_mod._specialty_concepts({"GEN", ""})) == 1
    e1 = make_synthetic_row(ain="000500001", providerId="000500001", npi=VALID_NPI_ONE, gender="", specialtyCode="")
    e2 = make_synthetic_row(ain="000500002", providerId="000500002", npi=VALID_NPI_ONE, gender="", specialtyCode="GEN")
    norm_mod.normalize_captured_rows(
        [e1, e2], {"000500001": VALID_NPI_ONE, "000500002": VALID_NPI_ONE}, ("classic-ppo",)
    )

    with pytest.raises(ValueError, match="region_invalid"):
        sweep_mod._parse_region({"state": "TX", "zip_code": "bad", "bounds": [0, 1, 0, 1]})
    monkeypatch.setattr(sweep_mod, "_MAX_PLAN_BYTES", 5)
    big_file = tmp_path / "huge.json"
    big_file.write_text('{"too":"large"}')
    with pytest.raises(ValueError, match="plan_too_large"):
        sweep_mod.load_plan(big_file, tmp_path)
    assert sweep_mod._active_api_networks_for_state(
        {"businessRule": {"networks": ["Classic (PPO)", "Value"]}}, ("classic-ppo",)
    ) == ("Classic (PPO)",)


@pytest.mark.asyncio
async def test_two_mile_parent_splits_into_one_mile_child_recovery(tmp_path):
    """Ensure a two-mile parent window delegates to one-mile children when capped."""
    with closing(sqlite3.connect(tmp_path / "edge.sqlite3")) as conn:
        cap = AmeritasCapture(
            conn, '["a","{\\"regions\\":[1],\\"networks\\":[\\"classic-ppo\\"]}"]', 500, is_fresh=True
        )
        clean_e = sanitize_provider_row(make_synthetic_row(latitude=30.26, longitude=-97.75))
        cap.record_providers("s", [clean_e], [(clean_e["ain"], 30.26, -97.75)])
        cap.record_providers("s", [clean_e], [])
        with pytest.raises(ValueError, match="retained_scope_changed"):
            AmeritasCapture(conn, "123", 500, is_fresh=False)

        r2_plan = sweep_mod.SearchPlan(
            root=tmp_path,
            regions=(sweep_mod.SearchRegion("TX", "78701", GeoTile(30.24, 30.27, -97.77, -97.74)),),
            networks=("classic-ppo",),
            requests_per_second=50.0,
            max_origin_requests=500,
            identity="{}",
            max_concurrency=1,
        )
        row_entries = [
            make_synthetic_row(
                ain=f"{500000000 + i:09d}", providerId=f"{500000000 + i:09d}", latitude=30.255, longitude=-97.755
            )
            for i in range(201)
        ]
        seen_distances = []

        async def r2_req(kind, fields):
            if kind == "initialize":
                return {"lastUpdatedDate": "2026-11-29T00:00:00Z"}
            if kind == "rules":
                return {"businessRule": {"networks": ["Classic (PPO)"], "specialties": []}}
            seen_distances.append(fields["distance"])
            if fields["distance"] == "2":
                return {"availableProvidersCount": 201, "finalProvidersCount": 201, "providers": row_entries[:200]}
            return {"availableProvidersCount": 1, "finalProvidersCount": 1, "providers": [row_entries[200]]}

        await sweep_mod.capture_directory(cap, r2_plan, r2_req, AsyncMock(), AsyncMock())
        assert "2" in seen_distances and "1" in seen_distances
        assert {entry["ain"] for entry in cap.iter_provider_rows()} >= {"500000200"}


@pytest.mark.asyncio
async def test_overlapping_specialty_union_does_not_false_certify_parent(tmp_path):
    """Reject parent certification when overlapping specialty counts reach avail with an AIN missing."""
    with closing(sqlite3.connect(":memory:")) as conn:
        cap = AmeritasCapture(conn, '["a","{}"]', 5000, is_fresh=True)
        unit_plan = sweep_mod.SearchPlan(
            root=tmp_path,
            regions=(sweep_mod.SearchRegion("TX", "78701", GeoTile(30.264, 30.266, -97.746, -97.744)),),
            networks=("classic-ppo",),
            requests_per_second=50.0,
            max_origin_requests=5000,
            identity="{}",
            max_concurrency=1,
        )
        card_entries = [
            make_synthetic_row(
                ain=f"{800000000 + i:09d}", providerId=f"{800000000 + i:09d}", latitude=30.265, longitude=-97.745
            )
            for i in range(200)
        ]

        async def overlap_req(kind, fields):
            if kind == "initialize":
                return {"lastUpdatedDate": "2026-11-29T00:00:00Z"}
            if kind == "rules":
                return {"businessRule": {"networks": ["Classic (PPO)"], "specialties": []}}
            spec = fields.get("specialties")
            if not spec:
                return {"availableProvidersCount": 201, "finalProvidersCount": 201, "providers": card_entries}
            if spec == "GEN":
                return {"availableProvidersCount": 101, "finalProvidersCount": 101, "providers": card_entries[:101]}
            if spec == "END":
                return {"availableProvidersCount": 100, "finalProvidersCount": 100, "providers": card_entries[100:200]}
            return {"availableProvidersCount": 0, "finalProvidersCount": 0, "providers": []}

        with pytest.raises(ValueError, match="coverage_incomplete"):
            await sweep_mod.capture_directory(cap, unit_plan, overlap_req, AsyncMock(), AsyncMock())


def test_store_coordinate_merge_and_covered_gap_retirement(tmp_path):
    """Verify uninitialized SQLite detection, coordinate backfill, and covered child-gap retirement."""
    uninit_path = tmp_path / "uninit.sqlite3"
    uninit_path.write_bytes(b"")
    with closing(sqlite3.connect(uninit_path)) as conn:
        assert not capture_mod.is_initialized_capture(conn)
        cap = AmeritasCapture(conn, '["a","{}"]', 500, is_fresh=True)
        assert capture_mod.is_initialized_capture(conn)
        no_coord = sanitize_provider_row(make_synthetic_row(ain="000910001", providerId="000910001", latitude=None))
        with_coord = sanitize_provider_row(
            make_synthetic_row(ain="000910001", providerId="000910001", latitude=30.265, longitude=-97.745)
        )
        cap.record_providers("s", [no_coord], [])
        cap.record_providers("s", [with_coord], [("000910001", 30.265, -97.745)])
        assert len(cap.multi_dentist_offices_in_circle((30.265, -97.745), 1.0)) == 1
        cap.record_gap(["s", [30.264, 30.266, -97.746, -97.744]], "s", "cap", 201)
        cap.record_gap(["other", [30.264, 30.266, -97.746, -97.744]], "other", "cap", 201)
        cap.add_circle("s", (30.265, -97.745), 1.0)
        assert conn.execute("SELECT scope FROM gap").fetchall() == [("other",)]


def test_per_network_newpt_and_named_practice_exemplar():
    """Verify practice exemplar ignores blank businessName and newpt tracks per network."""
    blank_prac = make_synthetic_row(
        ain="000920001",
        providerId="000920001",
        businessName="",
        isClassic=True,
        isValue=False,
        acceptingNewPatients=False,
    )
    named_prac = make_synthetic_row(
        ain="000920002",
        providerId="000920002",
        businessName="Civic Dental Group",
        isClassic=False,
        isValue=True,
        acceptingNewPatients=True,
    )
    projected = norm_mod.normalize_captured_rows(
        [blank_prac, named_prac],
        {"000920001": VALID_NPI_ONE, "000920002": VALID_NPI_ONE},
        ("classic-ppo", "value"),
    )
    orgs_by_name = {
        resource_by_field["name"]: resource_by_field
        for resource_by_field in projected
        if resource_by_field["resourceType"] == "Organization"
    }
    assert "Civic Dental Group" in orgs_by_name
    roles = [
        resource_by_field for resource_by_field in projected if resource_by_field["resourceType"] == "PractitionerRole"
    ]
    assert len(roles) == 1
    newpt_by_net = {
        ext["extension"][1]["valueReference"]["reference"]: ext["extension"][0]["valueCodeableConcept"]["coding"][0][
            "code"
        ]
        for ext in roles[0]["extension"]
        if ext["url"].endswith("newpatients")
    }
    assert newpt_by_net == {
        "Organization/ameritas-network-classic-ppo": "nopt",
        "Organization/ameritas-network-value": "newpt",
    }


@pytest.mark.asyncio
async def test_rate_floor_and_deferred_route_revalidation(tmp_path, monkeypatch):
    """Preserve base rate interval on 429 and retry when a route enters cooldown during admission."""
    monkeypatch.setattr(capture_mod.asyncio, "sleep", AsyncMock())
    with closing(sqlite3.connect(":memory:")) as conn:
        cap = AmeritasCapture(conn, '["a","{}"]', 50, is_fresh=True)
        routes = [
            SimpleNamespace(proxy_id="r1", request_options={}),
            SimpleNamespace(proxy_id="r2", request_options={}),
        ]
        binding = Mock()
        binding.cooldown_snapshot.side_effect = [
            {"cooldowns": [{"proxy_id": "r1", "retry_not_before": "2099-01-01T00:00:00Z"}]},
            {"cooldowns": []},
        ]
        monkeypatch.setattr(
            capture_mod,
            "_select_proxy_route",
            lambda _b, _u, _c=None, exclude=frozenset(): routes[1 if "r1" in exclude else 0],
        )

        monkeypatch.setattr(
            capture_mod,
            "_json_body",
            AsyncMock(return_value=b'{"lastUpdatedDate":"2026-11-29T00:00:00Z"}'),
        )

        @asynccontextmanager
        async def ok_init(_url, **_opts):
            yield SimpleNamespace(status=200, headers={})

        req = capture_mod.AmeritasRequests(
            SimpleNamespace(root=tmp_path, max_concurrency=2, requests_per_second=0.5),
            cap,
            binding,
            AsyncMock(),
            AsyncMock(),
            SimpleNamespace(get=ok_init),
        )
        req._adjust_rate_on_limit()
        assert req.admission.interval >= 2.0
        init_by_field = await req("initialize", {"isPartner": "false"})
        assert init_by_field == {"lastUpdatedDate": "2026-11-29T00:00:00Z"}
        assert req.route_ids == {"r2"}
        with pytest.raises(SourceProxyError, match="response_content_invalid"):
            capture_mod._sanitize_retained_wire(
                "search", b'{"availableProvidersCount":0,"finalProvidersCount":1,"providers":[]}'
            )
