# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and SQL contract tests for local plan pricing, standard summaries, batch formulary, and hospital geo filters."""

from __future__ import annotations

import datetime
import json
from types import SimpleNamespace

import pytest
import sanic.exceptions
from sqlalchemy.dialects import postgresql

from api.care_compare_serving import _parse_compare_params
from api.endpoint.formulary import batch_check_plan_drugs
from api.endpoint.plan import (
    _summary_attributes_to_dict,
    find_a_plan,
    get_price_plan,
    get_price_plans_bulk,
    plan_prices_table,
    plan_search_summary_table,
    plan_table,
)
from api.formulary_batch import parse_batch_plan_drug_request
from api.hospital_price_status import FacilityLocationFilter, _is_location_match, _parse_physical_address_location
from api.plan_local_pricing import (
    LocalPriceScope,
    apply_scoped_price_bounds,
    build_local_price_stats_cte,
    build_plan_order_expressions,
    collect_scoped_price_bounds,
    effective_age_band_clause,
    filter_age_specific_price_rows,
)
from process.plan_summary import _build_attribute_summary_subquery, _build_price_summary_subquery
from tests.test_plan_api import FakeSession, SimpleResult, make_facet_results, make_request

_SCOPED_PRICE_FIXTURES = [
    {
        "plan_id": "P_STD",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 40,
        "max_age": 40,
        "rate_effective_date": datetime.date(2026, 1, 1),
        "rate_expiration_date": datetime.date(2026, 6, 30),
        "tobacco": "Tobacco User/Non-Tobacco User",
        "individual_rate": 420.0,
        "individual_tobacco_rate": 525.0,
    },
    {
        "plan_id": "P_STD",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 40,
        "max_age": 40,
        "rate_effective_date": datetime.date(2026, 10, 1),
        "rate_expiration_date": datetime.date(2026, 12, 31),
        "tobacco": "Tobacco User/Non-Tobacco User",
        "individual_rate": 480.0,
        "individual_tobacco_rate": 600.0,
    },
    {
        "plan_id": "P_STD",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 40,
        "max_age": 40,
        "rate_effective_date": None,
        "tobacco": "No Preference",
        "individual_rate": 300.0,
    },
    {
        "plan_id": "P_NOPREF",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 40,
        "max_age": 40,
        "tobacco": "No Preference",
        "individual_rate": 390.0,
    },
    {
        "plan_id": "P_SPLIT",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 40,
        "max_age": 40,
        "tobacco": "Non-Tobacco User",
        "individual_rate": 410.0,
    },
    {
        "plan_id": "P_SPLIT",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 40,
        "max_age": 40,
        "tobacco": "Tobacco User",
        "individual_rate": 610.0,
    },
    {
        "plan_id": "P_FAM",
        "year": 2026,
        "rating_area_id": "Rating Area 1",
        "min_age": 0,
        "max_age": 125,
        "individual_rate": 9999.0,
        "couple": 720.0,
    },
]


def _compile_pg(stmt) -> str:
    return str(stmt.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))


class _RecordingSession(FakeSession):
    def __init__(self, results=None):
        super().__init__(results)
        self.executed = []

    async def execute(self, stmt, *args, **kwargs):
        self.executed.append(stmt)
        return await super().execute(stmt, *args, **kwargs)


def _recording_request(results, *, args=None):
    req = make_request(results, args=args)
    req.ctx.sa_session = _RecordingSession(results)
    return req


def test_effective_age_band_clause_and_specificity_filtering() -> None:
    """Direct age bands override 64/64 fallback and 0..125 family-option rows per plan/year/area."""
    sql_under = _compile_pg(effective_age_band_clause(plan_prices_table, 40))
    assert "min_age = 64" not in sql_under
    sql_over = _compile_pg(effective_age_band_clause(plan_prices_table, 67))
    assert "min_age = 64" in sql_over and "max_age = 64" in sql_over

    coexisting_rows = [
        {
            "plan_id": "P1",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 64,
            "max_age": 64,
            "individual_rate": 900.0,
        },
        {
            "plan_id": "P1",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 65,
            "max_age": 125,
            "individual_rate": 1020.0,
        },
        {
            "plan_id": "P2",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 64,
            "max_age": 64,
            "individual_rate": 880.0,
        },
    ]
    selected_66 = filter_age_specific_price_rows(coexisting_rows, 66)
    assert [(price_row["plan_id"], price_row["individual_rate"]) for price_row in selected_66] == [
        ("P1", 1020.0),
        ("P2", 880.0),
    ]

    mixed_family_rows = [
        {
            "plan_id": "P3",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 40,
            "max_age": 40,
            "individual_rate": 315.0,
        },
        {
            "plan_id": "P3",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 0,
            "max_age": 125,
            "individual_rate": 570.0,
        },
    ]
    selected_40 = filter_age_specific_price_rows(mixed_family_rows, 40)
    assert [price_row["individual_rate"] for price_row in selected_40] == [315.0]


def test_collect_scoped_price_bounds_active_window_tobacco_and_family_tier() -> None:
    """Active effective window beats future quarterly rates, tobacco isolates cleanly, and family tier skips local_monthly_premium."""
    as_of = datetime.date(2026, 3, 15)
    non_tob = collect_scoped_price_bounds(
        SimpleResult(_SCOPED_PRICE_FIXTURES),
        row_to_dict=lambda price_row: price_row,
        result_rows=lambda res: res.all(),
        is_tobacco=False,
        age=40,
        as_of_date=as_of,
    )
    assert non_tob[("P_STD", 2026)]["min"] == 420.0 and non_tob[("P_STD", 2026)]["max"] == 420.0
    assert non_tob[("P_SPLIT", 2026)]["min"] == 410.0
    assert non_tob[("P_SPLIT", 2026)]["tobacco_min"] == 610.0
    assert non_tob[("P_FAM", 2026)]["rate_basis"] == "family_tier"

    tob_bounds = collect_scoped_price_bounds(
        SimpleResult(_SCOPED_PRICE_FIXTURES),
        row_to_dict=lambda price_row: price_row,
        result_rows=lambda res: res.all(),
        is_tobacco=True,
        age=40,
        as_of_date=as_of,
    )
    assert tob_bounds[("P_SPLIT", 2026)]["min"] == 610.0 and tob_bounds[("P_SPLIT", 2026)]["max"] == 610.0
    assert tob_bounds[("P_SPLIT", 2026)]["rate_basis"] == "individual_tobacco"
    assert tob_bounds[("P_NOPREF", 2026)]["min"] == 390.0
    assert tob_bounds[("P_NOPREF", 2026)]["rate_basis"] == "individual_non_tobacco"

    lookup_by_key = {
        ("P_STD", 2026): {"plan_id": "P_STD", "year": 2026, "state": "FL"},
        ("P_FAM", 2026): {"plan_id": "P_FAM", "year": 2026, "state": "FL"},
    }
    scope = LocalPriceScope(zip_rating_areas_by_state={"FL": ["Rating Area 1"]}, age=40, state="FL", year=2026)
    apply_scoped_price_bounds(lookup_by_key, non_tob, scope=scope)
    assert lookup_by_key[("P_STD", 2026)]["local_monthly_premium"] == 420.0
    assert "local_monthly_premium" not in lookup_by_key[("P_FAM", 2026)]


def test_local_price_cte_float_zip_pushdown_and_sort_order() -> None:
    """Verify Float cast, zip_states pushdown alongside rating_area, no summary sort fallback, and year tie-breaker."""
    scope = LocalPriceScope(
        rating_area="Rating Area 1",
        zip_states=["FL"],
        age=45,
        year=2026,
        is_tobacco=False,
        as_of_date=datetime.date(2026, 6, 1),
    )
    cte = build_local_price_stats_cte(
        plan_prices_table, scope, paired_rating_area_clause=lambda *_args, **_kwargs: plan_prices_table.c.state == "FL"
    )
    cte_sql = _compile_pg(cte.select())
    assert "DOUBLE PRECISION" in cte_sql.upper() or "FLOAT" in cte_sql.upper()
    assert "state = ANY" in cte_sql and "'FL'" in cte_sql
    assert "rating_area_id = 'Rating Area 1'" in cte_sql

    primary, secondary = build_plan_order_expressions(
        order_by="premium_min",
        order="asc",
        plan_table=plan_table,
        summary_table=plan_search_summary_table,
        local_price_cte=cte,
    )
    primary_sql = _compile_pg(primary)
    assert "local_premium_min" in primary_sql and "plan_search_summary" not in primary_sql
    assert "NULLS LAST" in primary_sql
    assert any("year DESC" in _compile_pg(expr) for expr in secondary)


def test_plan_summary_builders_prefer_standard_variants_safe_float_and_active_window() -> None:
    """Summary builders extract safe regex floats, prefer -01 then -00 variants, and align attributes dict order."""
    attr_sql = _compile_pg(_build_attribute_summary_subquery())
    assert "TEHBDedInnTier1Individual" in attr_sql
    assert "TEHBInnTier1IndividualMOOP" in attr_sql
    assert "-01'" in attr_sql and "-00'" in attr_sql
    assert "substring(" in attr_sql.lower()

    price_sql = _compile_pg(_build_price_summary_subquery())
    assert "9999.0" in price_sql and "individual_tobacco_rate" not in price_sql
    assert "chosen_rate_effective_date" in price_sql

    attrs_map = _summary_attributes_to_dict(
        [
            {"attr_name": "MEHBDedInnTier1Individual", "attr_value": "$5000", "full_plan_id": "12345FL0010001-01"},
            {"attr_name": "MEHBDedInnTier1Individual", "attr_value": "$0", "full_plan_id": "12345FL0010001-02"},
        ]
    )
    assert attrs_map["MEHBDedInnTier1Individual"]["attr_value"] == "$5000"


@pytest.mark.asyncio
async def test_find_a_plan_local_pricing_and_per_issuer_ranking() -> None:
    """Verify narrow-scope local CTE, issuer exclusion, top-N per issuer, and resolved_rating_areas."""
    plan_row_map = {
        "plan_id": "30252FL0010001",
        "year": 2026,
        "state": "FL",
        "issuer_id": 30252,
        "marketing_name": "BlueOptions Silver",
        "premium_min": 120.0,
        "premium_max": 950.0,
        "deductible_inn_individual": 5500.0,
        "moop_inn_individual": 9200.0,
        "attributes": [],
        "plan_benefits": [],
    }
    price_rows = [
        {
            "plan_id": "30252FL0010001",
            "year": 2026,
            "rating_area_id": "Rating Area 43",
            "min_age": 42,
            "max_age": 42,
            "individual_rate": 510.0,
            "individual_tobacco_rate": 612.0,
        }
    ]
    req = _recording_request(
        [
            SimpleResult([("FL",)]),
            SimpleResult([("FL", "Miami-Dade")]),
            SimpleResult([("FL", "Miami-Dade", "331", "Rating Area 43", "Individual")]),
            SimpleResult([(1,)]),
            *make_facet_results(plan_types=[("EPO", 1)]),
            SimpleResult([plan_row_map]),
            SimpleResult(price_rows),
            SimpleResult([{"issuer_id": 30252, "issuer_name": "Florida Blue", "plan_count": 1}]),
        ],
        args={
            "zip_code": "33131",
            "year": "2026",
            "age": "42",
            "q": "Florida Blue",
            "exclude_issuer_ids": "11111,22222",
            "top_plans_per_issuer": "2",
            "order_by": "premium_min",
            "premium_max": "1000000",
        },
    )
    body = json.loads((await find_a_plan(req)).body)
    assert body["resolved_rating_areas"] == ["Rating Area 43"]
    assert body["results"][0]["rating_area_id"] == "Rating Area 43"
    assert body["results"][0]["local_monthly_premium"] == 510.0

    count_sql = _compile_pg(req.ctx.sa_session.executed[3])
    assert "candidate_plans" in count_sql and "local_price_stats" in count_sql
    assert "local_premium_max <= 1000000" in count_sql
    assert "PARTITION BY coalesce(CAST(mrf.plan.issuer_id AS VARCHAR), mrf.plan.plan_id), mrf.plan.year" in count_sql


@pytest.mark.asyncio
async def test_find_a_plan_scope_warning_zip_not_found_and_bounds() -> None:
    """Bare nationwide tobacco sort warns cleanly, zip_not_found returns empty resolved areas, and bounds reject overflows."""
    bare_req = _recording_request(
        [SimpleResult([(0,)]), SimpleResult([])],
        args={"tobacco": "true", "order_by": "premium_min", "include_facets": "false"},
    )
    bare_body = json.loads((await find_a_plan(bare_req)).body)
    assert any(warn["code"] == "local_pricing_scope_required" for warn in bare_body["warnings"])
    assert "local_price_stats" not in _compile_pg(bare_req.ctx.sa_session.executed[0])

    nf_req = make_request([SimpleResult([]), SimpleResult([]), SimpleResult([])], args={"zip_code": "00000"})
    nf_body = json.loads((await find_a_plan(nf_req)).body)
    assert nf_body["resolved_rating_areas"] == []

    with pytest.raises(sanic.exceptions.BadRequest):
        await find_a_plan(make_request([], args={"age": "200"}))
    with pytest.raises(sanic.exceptions.BadRequest):
        await find_a_plan(make_request([], args={"exclude_issuer_ids": "99999999999"}))


@pytest.mark.asyncio
async def test_price_endpoints_enforce_age_bounds_and_direct_band_preference() -> None:
    """Single and bulk price endpoints reject invalid ages/booleans and prefer explicit 65+ over 64/64."""
    price_rows = [
        {
            "plan_id": "P1",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 64,
            "max_age": 64,
            "individual_rate": 900.0,
        },
        {
            "plan_id": "P1",
            "year": 2026,
            "rating_area_id": "RA1",
            "min_age": 65,
            "max_age": 125,
            "individual_rate": 1000.0,
        },
    ]
    single_resp = await get_price_plan(make_request([SimpleResult(price_rows)], args={"age": "67"}), "P1")
    assert [price_row["individual_rate"] for price_row in json.loads(single_resp.body)] == [1000.0]

    bulk_req = SimpleNamespace(
        ctx=SimpleNamespace(sa_session=FakeSession([SimpleResult(price_rows)])), json={"plan_ids": ["P1"], "age": 67}
    )
    bulk_body = json.loads((await get_price_plans_bulk(bulk_req)).body)
    assert [price_row["individual_rate"] for price_row in bulk_body["results"]["P1"]] == [1000.0]

    for bad_age in (True, 200, 40000, 40.5):
        bad_req = SimpleNamespace(
            ctx=SimpleNamespace(sa_session=FakeSession([])), json={"plan_ids": ["P1"], "age": bad_age}
        )
        with pytest.raises(sanic.exceptions.BadRequest):
            await get_price_plans_bulk(bad_req)


@pytest.mark.asyncio
async def test_batch_plan_drug_coverage_validation_missing_stats_probe_and_tier_slug() -> None:
    """Batch formulary rejects malformed inputs, probes PlanDrugRaw when stats are absent, and fixes non-preferred slugs."""
    for bad_body in (
        {"plan_ids": [{"bad": 1}], "rxnorm_ids": ["860975"]},
        {"plan_ids": ["P1\x00"], "rxnorm_ids": ["860975"]},
        {"plan_ids": ["P1"], "rxnorm_ids": ["860975"], "year": 2026.9},
        {"plan_ids": ["P1"], "rxnorm_ids": ["860975"], "year": 99999999999},
        {"plan_ids": ["P1"] * 300, "rxnorm_ids": ["860975"]},
    ):
        with pytest.raises(sanic.exceptions.InvalidUsage):
            parse_batch_plan_drug_request(bad_body)

    session = FakeSession(
        [
            SimpleResult(
                [
                    {"plan_id": "P_LOADED", "year": 2025},
                    {"plan_id": "P_LOADED", "year": 2026},
                    {"plan_id": "P_NOSTATS", "year": 2025},
                    {"plan_id": "P_EMPTY", "year": 2025},
                ]
            ),
            SimpleResult(
                [{"plan_id": "P_LOADED", "total_drugs": 4200, "last_updated_on": datetime.datetime(2026, 1, 10, 12, 0)}]
            ),
            SimpleResult(
                [
                    {
                        "plan_id": "P_LOADED",
                        "rxnorm_id": "860975",
                        "drug_name": "metformin",
                        "drug_tier": "NON-PREFERRED BRAND",
                        "prior_authorization": False,
                        "step_therapy": False,
                        "quantity_limit": False,
                        "last_updated_on": None,
                    }
                ]
            ),
            SimpleResult([{"plan_id": "P_NOSTATS"}]),
        ]
    )
    req = SimpleNamespace(
        ctx=SimpleNamespace(sa_session=session),
        json={
            "plan_ids": ["P_LOADED", "P_NOSTATS", "P_EMPTY", "P_MISSING"],
            "rxnorm_ids": ["860975", "314076"],
            "year": 2025,
        },
    )
    body = json.loads((await batch_check_plan_drugs(req)).body)
    assert body["missing_plan_ids"] == ["P_MISSING"]
    assert body["formulary_year_scoped"] is False
    assert body.get("warnings")
    by_id = {entry["plan_id"]: entry for entry in body["plans"]}
    assert by_id["P_LOADED"]["matched_drugs"]["860975"]["drug_tier_slug"] == "non_preferred_brand"
    assert by_id["P_NOSTATS"]["formulary_loaded"] is True and by_id["P_NOSTATS"]["drug_count"] is None
    assert by_id["P_EMPTY"]["formulary_loaded"] is False and by_id["P_EMPTY"]["drug_count"] == 0


def test_care_compare_sort_aliases_and_physical_hospital_location_parser() -> None:
    """Verify Care Compare sort aliases and strict physical-address parsing without street/name/license false positives."""
    assert (
        _parse_compare_params({"code": "27447", "code_type": "CPT", "state": "TX", "sort": "cash_asc"})["sort"]
        == "cash_price_asc"
    )
    assert (
        _parse_compare_params({"code": "27447", "code_type": "CPT", "state": "TX", "sort": "negotiated_asc"})["sort"]
        == "min_negotiated_asc"
    )

    assert _parse_physical_address_location("1200 Austin St, Dallas, TX 75201") == ("dallas", "TX", "75201")
    assert _parse_physical_address_location("100 Main St, Austin, Texas 78701") == ("austin", "TX", "78701")
    assert _parse_physical_address_location("1 Barnes-Jewish Plz, St. Louis, MO 63110") == (
        "saint louis",
        "MO",
        "63110",
    )

    covington_item_map = {
        "metadata": {
            "hospital_address": "1 Medical Village Dr, Covington, KY 41011",
            "location_name": "Miami Valley Covington",
            "source_license_states": ["KY", "OH"],
        }
    }
    houston_item_map = {
        "metadata": {
            "hospital_address": "10001 Dallas St, Houston, TX 77001",
            "location_name": "Houston General",
            "source_license_states": ["TX"],
        }
    }
    apt_item_map = {
        "metadata": {
            "hospital_address": "100 Main St, Apt in 78701",
            "location_name": "Downtown Clinic",
            "source_license_states": [],
        }
    }
    st_louis_item_map = {
        "metadata": {
            "hospital_address": "1 Barnes-Jewish Plz, St. Louis, MO 63110",
            "location_name": "Barnes-Jewish Hospital",
            "source_license_states": ["MO"],
        }
    }
    assert _is_location_match(covington_item_map, FacilityLocationFilter.from_raw(state="OH")) is False
    assert _is_location_match(covington_item_map, FacilityLocationFilter.from_raw(state="KY")) is True
    assert _is_location_match(covington_item_map, FacilityLocationFilter.from_raw(city="Miami")) is False
    assert _is_location_match(houston_item_map, FacilityLocationFilter.from_raw(city="Dallas")) is False
    assert _is_location_match(houston_item_map, FacilityLocationFilter.from_raw(zip_code="10001")) is False
    assert (
        _is_location_match(houston_item_map, FacilityLocationFilter.from_raw(city="Houston", zip_code="77001")) is True
    )
    assert _is_location_match(apt_item_map, FacilityLocationFilter.from_raw(state="IN")) is False
    assert (
        _is_location_match(st_louis_item_map, FacilityLocationFilter.from_raw(city="Saint Louis", state="MO")) is True
    )
