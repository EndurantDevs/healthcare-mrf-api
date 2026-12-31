# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and Rust-to-Python parity tests for V5 address corroboration scoring."""

from __future__ import annotations

import importlib.util
import json
import math
from pathlib import Path

import pytest

from api.endpoint import npi as npi_module
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import cms_npd_typed_addresses as npd_typed

REPO_ROOT = Path(__file__).resolve().parent.parent
MIGRATION_PATH = REPO_ROOT / "alembic" / "versions" / "20261207150000_address_payer_corroboration_columns.py"


def _load_migration_module():
    spec = importlib.util.spec_from_file_location("v5_corrob_mig", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_normalize_building_key_consolidates_suites_and_number_words():
    assert scoring.normalize_building_key("1521 GULL RD STE 146 E", "49048-1610") == "1521|GULL|49048"
    assert scoring.normalize_building_key("1521 Gull Rd 146 E", "49048") == "1521|GULL|49048"
    assert scoring.normalize_building_key("39500 West Five Mile Rd", "48170") == "39500|5|48170"
    assert scoring.normalize_building_key("200 First St SW", "55905") == "200|1ST|55905"
    assert scoring.normalize_building_key("PO BOX 123", "48170", "ABC-DEF") == "uuid:abc-def"
    assert scoring.normalize_building_key("", "", "") is None


@pytest.mark.parametrize(
    ("org", "api", "group", "expected"),
    [
        ("17808", "https://apis.humana.com/v1/cms/providers-54.json", None, "HUMANA"),
        ("41809", "", "Humana Insurance Company", "HUMANA"),
        ("17859", "https://json.bestlife.com/cms/2026/providers_wnpi.json", None, "HOST:json.bestlife.com"),
        ("26075", "https://json.bestlife.com/cms/2027/providers_wnpi.json", None, "HOST:json.bestlife.com"),
        ("Blue Cross Blue Shield of Texas", "", None, "HCSC"),
        ("Blue Cross Blue Shield of Illinois", "", None, "HCSC"),
        ("Blue Cross and Blue Shield of Texas", "https://cmsinterop.tmhp.com/tmhp/fhir/pd/R4", None, "HCSC"),
        ("State of Texas", "https://cmsinterop.tmhp.com/tmhp/fhir/pd/R4", None, "HCSC"),
        ("Superior Health Plan", "", None, "CENTENE"),
        ("QCA Health Plan, Inc.", "", None, "CENTENE"),
        ("QualChoice Life and Health", "", None, "CENTENE"),
        ("Arizona Complete Health", "", None, "CENTENE"),
        ("Iowa Total Care", "", None, "CENTENE"),
        ("Common Ground Healthcare Cooperative", "", None, "CARESOURCE"),
        ("Community Insurance Company", "", None, "ELEVANCE_HEALTH"),
        ("Healthy Alliance Life Insurance Company", "", None, "ELEVANCE_HEALTH"),
        ("Compcare Health Services Insurance", "", None, "ELEVANCE_HEALTH"),
        ("BridgeSpan Health Company", "", None, "CAMBIA_REGENCE"),
        ("Health Options, Inc.", "", None, "FLORIDA_BLUE"),
        ("Medical Health Insuring Corp of Ohio", "", None, "MEDICAL_MUTUAL"),
        ("Louisiana Health Service & Indemnity", "", None, "BCBS_LOUISIANA"),
        ("Regional Plan", "https://fhir.1up.health/r4", None, "ORG:REGIONAL_PLAN"),
        ("HAP", "", None, "HAP"),
    ],
)
def test_normalize_payer_parent_key_collapses_clones_and_subsidiaries(org, api, group, expected):
    assert scoring.normalize_payer_parent_key(org, api, group) == expected


def test_npi_level_fhir_overrides_mrf_dedup():
    scored = scoring.score_address_corroboration(
        fhir_parent_n_locs={"CVS_AETNA": 1},
        mrf_parent_n_locs={"HUMANA": 1, "CENTENE": 1},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"CVS_AETNA", "HUMANA"},
            npi_all_mrf_parents={"HUMANA", "CENTENE"},
        ),
    )
    # HUMANA is active in FHIR for this NPI, so its MRF row on another building gets zero credit.
    assert scored.distinct_fhir_payer_count == 1
    assert scored.distinct_mrf_only_payer_count == 1
    assert scored.distinct_payer_count == 2


def test_exact_additive_loo_matches_direct_recomputation():
    reliability_by_parent = {
        "UNITEDHEALTH_GROUP": scoring.SourceReliability(p=0.84, q=0.19, avg_locs_per_npi=2.04),
        "CVS_AETNA": scoring.SourceReliability(p=0.82, q=0.22, avg_locs_per_npi=2.06),
        "CIGNA_GROUP": scoring.SourceReliability(p=0.83, q=0.35, avg_locs_per_npi=2.84),
    }
    anchor = scoring.AnchorEvidence(
        has_cms_doctors=True,
        npi_has_primary_anywhere=True,
        distance_to_anchor_miles=5.0,
        is_distance_anchor=False,
    )
    glob = scoring.score_address_corroboration(
        fhir_parent_n_locs={"UNITEDHEALTH_GROUP": 1, "CVS_AETNA": 2},
        anchor=anchor,
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"UNITEDHEALTH_GROUP", "CVS_AETNA", "CIGNA_GROUP"},
            fhir_reliability=reliability_by_parent,
        ),
    )
    direct_loo = scoring.score_address_corroboration(
        fhir_parent_n_locs={"UNITEDHEALTH_GROUP": 1, "CVS_AETNA": 2},
        anchor=anchor,
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"UNITEDHEALTH_GROUP", "CVS_AETNA", "CIGNA_GROUP"},
            fhir_reliability=reliability_by_parent,
            self_parent="UNITEDHEALTH_GROUP",
        ),
    )
    sub_logit = scoring.compute_loo_logit(
        glob.global_logit,
        reliability_by_parent["UNITEDHEALTH_GROUP"].llr_pos,
    )
    assert abs(sub_logit - direct_loo.global_logit) < 1e-4
    assert scoring.score_from_logit(sub_logit) == direct_loo.score

    # Single-payer-only row becoming zero-evidence matches exact recomputation too.
    solo_glob = scoring.score_address_corroboration(
        fhir_parent_n_locs={"HAP": 2},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"HAP"},
            fhir_reliability={"HAP": reliability_by_parent["CIGNA_GROUP"]},
        ),
    )
    solo_loo = scoring.score_address_corroboration(
        fhir_parent_n_locs={"HAP": 2},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"HAP"},
            fhir_reliability={"HAP": reliability_by_parent["CIGNA_GROUP"]},
            self_parent="HAP",
        ),
    )
    solo_sub = scoring.compute_loo_logit(
        solo_glob.global_logit,
        reliability_by_parent["CIGNA_GROUP"].llr_pos,
        becomes_zero_evidence=True,
    )
    assert abs(solo_sub - solo_loo.global_logit) < 1e-4


def test_listing_and_silence_count_in_full():
    reliability = scoring.SourceReliability(p=0.8, q=0.2)
    options = scoring.CorroborationScoreOptions(
        npi_all_fhir_parents={"PAYER_ONE"}, fhir_reliability={"PAYER_ONE": reliability}
    )
    listed = scoring.score_address_corroboration(fhir_parent_n_locs={"PAYER_ONE": 3}, options=options)
    silent = scoring.score_address_corroboration(
        fhir_parent_n_locs={}, anchor=scoring.AnchorEvidence(has_cms_doctors=True), options=options
    )
    assert listed.global_logit == pytest.approx(scoring.V5_LOGIT_BIAS + reliability.llr_pos, abs=1e-5)
    assert silent.global_logit == pytest.approx(
        scoring.V5_LOGIT_BIAS + reliability.llr_neg + scoring.W_CMS_DOCTORS, abs=1e-5
    )


@pytest.mark.parametrize("common", [math.nextafter(2.7, 0), 2.7, math.nextafter(2.7, math.inf)])
def test_offices_exactly_at_the_margin_keep_their_score(common):
    best = common + scoring.W_CMS_DOCTORS
    nearby = common + scoring.W_CMS_DOCTORS_ABSENT + scoring.GEO_NEAR_BONUS
    assert scoring.cap_below_best_office(nearby, best) == nearby
    assert scoring.cap_below_best_office(nearby - 1e-10, best) == scoring.BELOW_DEFAULT_LOGIT


def test_office_far_below_the_best_office_stays_under_the_default_cut():
    assert scoring.score_from_logit(scoring.V5_LOGIT_BIAS + 1.0) == 45
    assert scoring.cap_below_best_office(2.0, 3.0) == 2.0
    assert scoring.score_from_logit(scoring.cap_below_best_office(1.0, 3.0)) == 44
    assert scoring.cap_below_best_office(-4.0, 3.0) == -4.0
    reliability_by_parent = {"PAYER_ONE": scoring.SourceReliability(p=0.8, q=0.2)}
    alone = scoring.score_address_corroboration(
        fhir_parent_n_locs={"PAYER_ONE": 1},
        options=scoring.CorroborationScoreOptions(fhir_reliability=reliability_by_parent),
    )
    beside_a_better_office = scoring.score_address_corroboration(
        fhir_parent_n_locs={"PAYER_ONE": 1},
        options=scoring.CorroborationScoreOptions(
            fhir_reliability=reliability_by_parent, npi_best_logit=alone.global_logit + 2.0
        ),
    )
    assert alone.score >= 45
    assert beside_a_better_office.score == 44


@pytest.mark.parametrize(
    ("exact_anchor", "payer_count", "remaining_logit", "expected"),
    [
        (True, 2, 1.70, 4.0),
        (False, 2, 1.70, scoring.BELOW_DEFAULT_LOGIT),
        (True, 1, 1.70, scoring.BELOW_DEFAULT_LOGIT),
        (True, 2, 1.69, scoring.BELOW_DEFAULT_LOGIT),
    ],
)
def test_office_cap_requires_independent_support(exact_anchor, payer_count, remaining_logit, expected):
    # The remaining evidence rounds to 85 at 1.70 and 84 at 1.69.
    assert (
        scoring.cap_below_best_office(
            4.0, 7.0, exact_anchor=exact_anchor, payer_count=payer_count, strongest_vote=4.0 - remaining_logit
        )
        == expected
    )


def test_office_cap_excludes_the_strongest_payer_across_both_channels():
    strong = scoring.SourceReliability(p=0.9, q=0.01)
    weak = scoring.SourceReliability(p=0.6, q=0.4)

    def score(fhir, marketplace):
        return scoring.score_address_corroboration(
            fhir_parent_n_locs={"A": 1},
            mrf_parent_n_locs={"A": 1, "B": 1},
            anchor=scoring.AnchorEvidence(has_exact_office_anchor=True),
            options=scoring.CorroborationScoreOptions(
                fhir_reliability={"A": fhir},
                mrf_reliability={"A": strong, "B": marketplace},
                npi_best_logit=12.0,
                address_precision="street",
            ),
        )

    assert score(strong, weak).score == 44
    assert score(weak, strong).score == 44
    protected = score(strong, strong)
    assert protected.distinct_payer_count == 2
    assert protected.global_logit == pytest.approx(scoring.V5_LOGIT_BIAS + 2 * strong.llr_pos, abs=1e-5)
    assert protected.score == 100


def test_continuous_geo_distance_and_oos_fallback():
    near = scoring.geo_distance_logit(4.2, is_anchor=False, moved_out_of_state=True)
    mid = scoring.geo_distance_logit(25.0, is_anchor=False, moved_out_of_state=True)
    far_mid = scoring.geo_distance_logit(95.0, is_anchor=False, moved_out_of_state=False)
    far = scoring.geo_distance_logit(240.0, is_anchor=False, moved_out_of_state=False)
    oos_fb = scoring.geo_distance_logit(None, is_anchor=False, moved_out_of_state=True)
    assert near == pytest.approx(scoring.GEO_NEAR_BONUS)
    assert mid == 0.0
    assert far_mid == pytest.approx(scoring.GEO_MID_PENALTY)
    assert far == pytest.approx(scoring.GEO_FAR_PENALTY)
    assert oos_fb == pytest.approx(scoring.MOVED_OOS_FALLBACK_PENALTY)


def test_mail_unknown_and_city_zip_overrides():
    mail = scoring.score_address_corroboration(
        fhir_parent_n_locs={"UNITEDHEALTH_GROUP": 1, "CVS_AETNA": 1},
        anchor=scoring.AnchorEvidence(has_nppes_primary=True),
        options=scoring.CorroborationScoreOptions(address_type="mail"),
    )
    assert mail.score == 0 and mail.tier == 1 and mail.global_logit == -15.0

    unknown = scoring.score_address_corroboration(
        fhir_parent_n_locs={"UNITEDHEALTH_GROUP": 1},
        anchor=scoring.AnchorEvidence(has_nppes_primary=True),
        options=scoring.CorroborationScoreOptions(address_precision="unknown"),
    )
    assert unknown.score == 0 and unknown.tier == 1

    city_zip = scoring.score_address_corroboration(
        fhir_parent_n_locs={"UNITEDHEALTH_GROUP": 1, "CVS_AETNA": 1},
        anchor=scoring.AnchorEvidence(has_nppes_primary=True, has_cms_doctors=True),
        options=scoring.CorroborationScoreOptions(address_precision="city_zip"),
    )
    assert city_zip.score <= 10


def test_self_role_zombie_lag_guarded_to_periodic_full_refresh():
    assert scoring.is_periodic_full_refresh_distribution(0.82) is True
    assert scoring.is_periodic_full_refresh_distribution(0.12) is False
    lazy = scoring.SelfRoleModifiers(role_stale_days=120, is_periodic_full_refresh_source=False)
    periodic = scoring.SelfRoleModifiers(role_stale_days=120, is_periodic_full_refresh_source=True)
    assert lazy.logit_delta() == 0.0
    assert periodic.logit_delta() == pytest.approx(scoring.SELF_ROLE_STALE_DAYS_HIGH_PENALTY)


def test_cluster_clone_sources_merges_near_clones():
    pairs = [(1000 + i, f"{i}|MAIN|48104") for i in range(60)]
    merged_by_parent = scoring.cluster_clone_sources(
        {"HUMANA": pairs, "HIOS_CLONE": pairs[:55], "INDEPENDENT": [(9000 + i, f"{i}|OAK|48104") for i in range(60)]},
        min_pairs=20,
    )
    assert merged_by_parent == {"HIOS_CLONE": "HUMANA"}


def test_select_hybrid_locations_uses_address_score_with_fallback():
    locs = [{"id": "a", "address_score": 25}, {"id": "b", "address_score": 12}]
    assert [x["id"] for x in scoring.select_hybrid_locations(locs, high_threshold=45, floor_threshold=20)] == ["a"]
    high_locations = [{"id": "a", "address_score": 62}, {"id": "b", "address_score": 28}]
    assert [
        x["id"] for x in scoring.select_hybrid_locations(high_locations, high_threshold=45, floor_threshold=20)
    ] == ["a"]


def test_sql_builders_include_all_v5_dedup_fixes():
    fhir_sql = scoring.load_fhir_payer_corroboration_sql(
        "mrf",
        "stage_pcorrob",
        config=scoring.FhirCorroborationSqlConfig(
            shards=16, has_source_table=True, has_dataset_table=True, has_eligible_column=True
        ),
    )
    assert "fhir_src_best" in fhir_sql
    assert "corroboration_eligible" in fhir_sql
    assert "tmhp" in fhir_sql and "'HCSC'" in fhir_sql

    mrf_sql = scoring.load_mrf_payer_corroboration_sql(
        "mrf", "stage_pcorrob", shards=16, has_registry_tables=True, has_year_column=True
    )
    assert "COALESCE(m.source_url, '')" in mrf_sql
    assert "LEFT JOIN mrf.company_registry AS comp" in mrf_sql
    assert "LEFT JOIN mrf.registry_company_group_assertion AS cga" in mrf_sql
    assert "issuer_max_year" in mrf_sql
    assert "blue cross blue shield of texas" in mrf_sql
    assert "superior health plan" in mrf_sql

    shard_sql = scoring.apply_payer_corroboration_shard_sql(
        "mrf",
        "stage_t",
        "stage_pcorrob",
        config=scoring.ShardCorroborationSqlConfig(shards=16, shard=0, has_source_stats_table=True),
    )
    assert "npi_fhir_parents" in shard_sql
    assert "is_mail" in shard_sql
    assert "global_logit" in shard_sql
    assert "building_key" in shard_sql
    assert "best_guard_logit" in shard_sql
    assert "bldg_gls_totals" in shard_sql
    assert "npi_revoke_eval" in shard_sql
    assert "-1.5000" in shard_sql
    assert "sr.is_mail" not in shard_sql.split("UPDATE mrf.stage_t", 1)[1]


def test_migration_is_additive_non_blocking_with_no_fks_or_triggers():
    source_text = MIGRATION_PATH.read_text(encoding="utf-8")
    upper = source_text.upper()
    assert "LOCK_TIMEOUT = '1S'" in upper
    assert "FOREIGN KEY" not in upper
    assert "REFERENCES " not in upper
    assert "CREATE TRIGGER" not in upper
    assert "CREATE FUNCTION" not in upper
    mod = _load_migration_module()
    assert mod.revision == "20261207150000_address_payer_corroboration_columns"
    assert npd_typed.BUILD_VERSION == 3


def test_public_address_payload_emits_address_score_and_hides_internals():
    address_by_field = {
        "first_line": "361 N Canton Center Rd",
        "city_name": "Canton",
        "state_name": "MI",
        "postal_code": "48187",
        "premise_key": "pk-1",
        "building_key": "361|CANTON|48187",
        "global_logit": 1.95,
        "confidence_score": 88,
        "confidence_tier": 5,
        "distinct_payer_count": 4,
    }
    out = npi_module._finalize_public_provider_address(
        dict(address_by_field), include_sources=False, include_evidence=False
    )
    assert out["address_score"] == 88
    assert out["address_score_tier"] == 5
    assert "building_key" not in out
    assert "global_logit" not in out
    assert "premise_key" not in out

    redacted = npi_module._redact_internal_address_fields({"addresses": [dict(address_by_field)]})
    assert redacted["addresses"][0]["address_score"] == 88
    assert redacted["addresses"][0]["address_score_tier"] == 5
    assert "global_logit" not in redacted["addresses"][0]

    merged_by_field = {"address_score": 40, "confidence_score": 40, "distinct_payer_count": 1}
    npi_module._merge_duplicate_address(
        merged_by_field, {"address_score": 82, "confidence_score": 82, "distinct_payer_count": 4}
    )
    assert merged_by_field["address_score"] == 82
    assert merged_by_field["distinct_payer_count"] == 4

    ranked = npi_module._rank_provider_locations(
        [
            {"address_key": "k-low", "type": "practice", "address_score": 18},
            {"address_key": "k-hi", "type": "practice", "address_score": 84},
        ]
    )
    assert ranked[0]["address_key"] == "k-hi"


def _write_rust_stage_and_fhir_fixtures(tmp_path: Path) -> dict[str, Path]:
    stage = tmp_path / "stage.tsv"
    fhir_src = tmp_path / "fhir_sources.tsv"
    fhir = tmp_path / "fhir.tsv"
    # NPI 1003000001 has 3 buildings: primary clinic (good), far stale clinic, mail address, city_zip row.
    stage.write_text(
        "\n".join(
            [
                "lk_good\t1003000001\t100 North Parkview Road STE 200\t\t48104\tpk1\tak1\tprimary\t5\t2026-01-15\tMI\t42.2808\t-83.7430\tpremise\tindividual",
                "lk_good_unit\t1003000001\t100 N PKVW RD STE 200\t\t48104\tpk1\tak1\tpractice\t0\t\\N\tMI\t42.2808\t-83.7430\tpremise\tindividual",
                "lk_other_center\t1003000002\t100 North Parkview Rd\t\t48104\tpk-other\tak-other\tpractice\t0\t\\N\tMI\t\\N\t\\N\tpremise\tindividual",
                "lk_other_ctr\t1003000002\t100 N PKVW RD STE 200\t\t48104\tpk-other\tak-other-suite\tpractice\t0\t\\N\tMI\t\\N\t\\N\tpremise\tindividual",
                "lk_stale\t1003000001\t500 Far Away Rd\t\t49684\tpk2\tak2\tpractice\t0\t\\N\tMI\t44.7631\t-85.6206\tpremise\tindividual",
                "lk_mail\t1003000001\t100 N PKVW RD STE 200\t\t48104\tpk1\tak1m\tmail\t1\t2026-01-15\tMI\t42.2808\t-83.7430\tpremise\tindividual",
                "lk_cz\t1003000001\t100 North Parkview Road STE 200\t\t48104\tpk1\tak1c\tpractice\t0\t\\N\tMI\t42.2808\t-83.7430\tcity_zip\tindividual",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    fhir_src.write_text(
        "\n".join(
            [
                "src_uhc\tUnitedHealthcare\thttps://uhc.com/fhir\t2026-11-01T00:00:00\tt",
                "src_aetna\tAetna\thttps://aetna.com/fhir\t2026-11-01T00:00:00\tt",
                "src_hap_old\tHAP\thttps://provider-directory-r4.api.hap.org\t2026-08-19T00:00:00\tt",
                "src_hap_new\tHealth Alliance Plan\thttps://provider-directory-r4.api.hap.org\t2026-10-28T00:00:00\tt",
                "src_tx_1\tBlue Cross and Blue Shield of Texas\thttps://cmsinterop.tmhp.com/tmhp/fhir/pd/R4\t2026-11-01T00:00:00\tt",
                "src_tx_2\tState of Texas\thttps://cmsinterop.tmhp.com/tmhp/fhir/pd/R4\t2026-11-01T00:00:00\tt",
                "src_quar\tBroken Feed\thttps://broken.example.org/fhir\t2026-11-01T00:00:00\tf",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    fhir.write_text(
        "\n".join(
            [
                "1003000001\t100 North Parkview Road\t\t48104\tpk1\tak1\tsrc_uhc",
                "1003000001\t100 N PKVW RD Suite 200\t\t48104\tpk1\tak1\tsrc_aetna",
                # Stale HAP source claims lk_stale — dropped because src_hap_new is newer.
                "1003000001\t500 Far Away Rd\t\t49684\tpk2\tak2\tsrc_hap_old",
                # Quarantined source claims lk_stale — dropped.
                "1003000001\t500 Far Away Rd\t\t49684\tpk2\tak2\tsrc_quar",
                # Active HAP + duplicate tmhp.com both claim lk_good -> tmhp collapses to 1 HCSC.
                "1003000001\t100 North Parkview Road\t\t48104\tpk1\tak1\tsrc_hap_new",
                "1003000001\t100 North Parkview Road\t\t48104\tpk1\tak1\tsrc_tx_1",
                "1003000001\t100 North Parkview Road\t\t48104\tpk1\tak1\tsrc_tx_2",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return {"stage": stage, "fhir_src": fhir_src, "fhir": fhir}


def _write_rust_mrf_and_hospital_fixtures(tmp_path: Path) -> dict[str, Path]:
    issuer_parents = tmp_path / "issuer_parents.tsv"
    mrf = tmp_path / "mrf.tsv"
    hosp = tmp_path / "hospitals.tsv"
    issuer_parents.write_text("41809\tHumana Insurance Company\t\n", encoding="utf-8")
    mrf.write_text(
        "\n".join(
            [
                # 3 cloned Humana HIOS entries -> collapse to 1 HUMANA.
                "1003000001\t100 N PKVW RD\t\t48104\tak1\t15980\tHumana\thttps://humana.example/providers.json",
                "1003000001\t100 N PKVW RD\t\t48104\tak1\t17808\t17808\thttps://humana.example/providers.json",
                "1003000001\t100 N PKVW RD\t\t48104\tak1\t41809\t41809\t",
                # 2 HIOS entries sharing one directory host -> collapse to 1 HOST:directory.example.
                "1003000001\t100 N PKVW RD\t\t48104\tak1\t17859\t17859\thttps://directory.example/cms/2026/p.json",
                "1003000001\t100 N PKVW RD\t\t48104\tak1\t26075\t26075\thttps://directory.example/cms/2026/p.json",
                # UHC stale MRF row on lk_stale -> suppressed because UHC is in FHIR for this NPI.
                "1003000001\t500 Far Away Rd\t\t49684\tak2\t99999\tUnitedHealthcare\thttps://uhc.com/mrf.json",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    hosp.write_text("500 Far Away Rd\t49684\n100 N PKVW RD\t48104\n", encoding="utf-8")
    return {"issuer_parents": issuer_parents, "mrf": mrf, "hosp": hosp}


def _assert_rust_score_rows(rows_by_key: dict[str, list[str]]) -> None:
    # Confirmed aliases share a building -> 4 FHIR (UHC, Aetna, HAP, HCSC) + 2 MRF (Humana, bestlife).
    assert rows_by_key["lk_good"][1] == "100|PARKVIEW|48104"
    assert rows_by_key["lk_good_unit"][1] == "100|PARKVIEW|48104"
    assert int(rows_by_key["lk_good"][2]) == 6
    assert int(rows_by_key["lk_good"][3]) == 4
    assert int(rows_by_key["lk_good"][4]) == 2
    assert rows_by_key["lk_good"][7] == rows_by_key["lk_good_unit"][7] == "t"
    assert rows_by_key["lk_mail"][1] == "100|PKVW|48104" and rows_by_key["lk_mail"][7] == "f"
    assert json.loads(rows_by_key["lk_mail"][12]) == {}
    assert rows_by_key["lk_other_center"][1] == "100|PARKVIEW|48104"
    assert rows_by_key["lk_other_center"][7] == "f"
    assert rows_by_key["lk_other_ctr"][1] == "100|PKVW|48104" and rows_by_key["lk_other_ctr"][7] == "t"
    assert rows_by_key["lk_good"][10] == rows_by_key["lk_good_unit"][10]

    # lk_stale had stale HAP, quarantined feed, and UHC MRF -> 0 counted payers, hospital=t.
    assert int(rows_by_key["lk_stale"][2]) == 0
    assert rows_by_key["lk_stale"][7] == "t"
    assert int(rows_by_key["lk_stale"][10]) < 15

    # lk_mail reset to 0, lk_cz capped at 10.
    assert int(rows_by_key["lk_mail"][10]) == 0 and int(rows_by_key["lk_mail"][11]) == 1
    assert int(rows_by_key["lk_cz"][10]) <= 10


def _assert_rust_credit_rows(credits_out: Path, rows_by_key: dict[str, list[str]]) -> None:
    credit_lines = [line.split("\t") for line in credits_out.read_text(encoding="utf-8").splitlines()]
    assert len(credit_lines) == 6
    weights_by_parent = {cols[2]: float(cols[4]) for cols in credit_lines}
    for location in ("lk_good", "lk_good_unit", "lk_cz"):
        loaded = json.loads(rows_by_key[location][12])
        assert loaded == {**weights_by_parent, "_anchored": 1, "_complete_debit": 1}
        assert type(loaded["_anchored"]) is int and type(loaded["_complete_debit"]) is int
        assert all(cols[1] == rows_by_key[location][1] for cols in credit_lines)
    assert {credit_cols[2] for credit_cols in credit_lines} == {
        "UNITEDHEALTH_GROUP",
        "CVS_AETNA",
        "HAP",
        "HCSC",
        "HUMANA",
        "HOST:directory.example",
    }


def _build_rust_parity_v11_payers(stat_by_key: dict[tuple[str, str], dict]) -> list:
    """Build active V11 payer inputs matching the Rust binary's fitted calibration stats."""
    from process import address_corroboration_v11 as v11

    payers = []
    for channel, parent_key in (
        ("f", "UNITEDHEALTH_GROUP"),
        ("f", "CVS_AETNA"),
        ("f", "HAP"),
        ("f", "HCSC"),
        ("m", "HUMANA"),
        ("m", "HOST:directory.example"),
    ):
        stat = stat_by_key.get((channel, parent_key))
        rel = scoring.DEFAULT_FHIR_RELIABILITY if channel == "f" else scoring.DEFAULT_MRF_RELIABILITY
        payers.append(
            v11.PyV11ActivePayer(
                channel=channel,
                parent_key=parent_key,
                family_key=parent_key,
                n_locs=1,
                p=stat["p"] if stat else rel.p,
                q=stat["q"] if stat else rel.q,
                llr_pos=stat["llr_pos"] if stat else rel.llr_pos,
                llr_neg=stat["llr_neg"] if stat else rel.llr_neg,
                n_npis=stat["n_npis"] if stat else 0,
                covered_states=(),
                npi_states=("MI",),
            )
        )
    return payers


def _assert_rust_python_parity(
    rows_by_key: dict[str, list[str]],
    stats_out: Path,
    credits_out: Path,
) -> None:
    """Verify compiled Rust scorer outputs match the pure-Python V11 reference oracle."""
    from process import address_corroboration_v11 as v11

    report_by_field = json.loads(stats_out.read_text(encoding="utf-8"))
    assert report_by_field["scoring_version"] == scoring.SCORING_VERSION
    assert report_by_field["building_identity_version"] == 4
    assert report_by_field["canon_ruleset_version"] == 9
    assert "src_hap_old" in report_by_field["dropped_stale_fhir_sources"]
    assert "src_quar" in report_by_field["dropped_stale_fhir_sources"]
    stat_by_key = {(entry["channel"], entry["parent_key"]): entry for entry in report_by_field["sources"]}
    active_payers = _build_rust_parity_v11_payers(stat_by_key)
    dist_stale = scoring.haversine_miles(42.2808, -83.7430, 44.7631, -85.6206)
    py_good, py_stale = v11.score_npi_v11_py(
        [
            v11.PyV11BuildingInput(
                has_cms_doctors=True,
                has_pecos_ffs=False,
                eff_has_nppes_primary=True,
                has_recent_nppes_primary=True,
                has_street_row=True,
                state="MI",
                distance_to_anchor_miles=0.0,
                is_distance_anchor=True,
                moved_out_of_state=False,
                present_payer_indices=tuple(range(len(active_payers))),
            ),
            v11.PyV11BuildingInput(
                has_cms_doctors=False,
                has_pecos_ffs=False,
                eff_has_nppes_primary=False,
                has_recent_nppes_primary=False,
                has_street_row=True,
                state="MI",
                distance_to_anchor_miles=dist_stale,
                is_distance_anchor=False,
                moved_out_of_state=False,
                present_payer_indices=(),
            ),
        ],
        active_payers,
        n_doc_bldgs=1,
        n_pecos_bldgs=0,
        eff_has_pri_any=True,
        is_organization=False,
    )
    good_score = scoring.score_from_logit(py_good.pre_suite_logit)
    assert abs(float(rows_by_key["lk_good"][9]) - py_good.pre_suite_logit) < 1e-4
    assert int(rows_by_key["lk_good"][10]) == good_score
    assert int(rows_by_key["lk_good"][11]) == scoring.confidence_tier_for_score(good_score)
    assert abs(float(rows_by_key["lk_stale"][9]) - py_stale.pre_suite_logit) < 1e-4
    assert int(rows_by_key["lk_stale"][10]) == scoring.score_from_logit(py_stale.pre_suite_logit)
    _assert_rust_credit_rows(credits_out, rows_by_key)


def test_scores_from_a_scorer_built_for_another_formula_are_refused():
    valid_report_map = {
        "scoring_version": scoring.SCORING_VERSION,
        "building_identity_version": 4,
        "canon_ruleset_version": 9,
        "total_stage_rows_in": 0,
        "total_stage_rows": 0,
        "stage_rows_skipped": 0,
    }
    rust_runner._require_scoring_version(valid_report_map, Path("scorer"))
    for stale_report in (
        {**valid_report_map, "scoring_version": scoring.SCORING_VERSION - 1},
        {**valid_report_map, "building_identity_version": 3},
        {**valid_report_map, "canon_ruleset_version": 8},
        {},
    ):
        with pytest.raises(RuntimeError, match="Rebuild the Rust scorer"):
            rust_runner._require_scoring_version(stale_report, Path("scorer"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply",
    [
        "exit 1",
        "echo 1",
        "printf 'address-corroboration/5\\n'",
        "printf 'address-corroboration/6\\n'",
        "printf 'address-corroboration/7\\n'",
        "printf 'address-corroboration/8\\n'",
        "printf 'address-corroboration/9\\n'",
        "printf 'address-corroboration/10\\nextra\\n'",
    ],
)
async def test_incompatible_scorer_refused_before_export(tmp_path, monkeypatch, reply):
    binary = tmp_path / "scorer"
    binary.write_text(f"#!/bin/sh\n{reply}\n")
    binary.chmod(0o700)
    config = rust_runner.RustCorroborationConfig(
        has_overlay=False,
        has_source=False,
        has_dataset=False,
        has_eligible_column=False,
        has_overlay_premise=False,
        has_mrf_evidence=False,
        has_mrf_year=False,
        has_registry=False,
        has_hospital=False,
        alias_query="SELECT 1",
        overlay_table="overlay",
    )
    with pytest.raises(RuntimeError, match=f"Rebuild the Rust scorer or set {scoring.RUST_SCORER_BIN_ENV}"):
        await rust_runner.run_rust_payer_corroboration(
            binary,
            "candidate",
            "stage",
            config,
            temp_dir=tmp_path / "missing",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("with_aliases", [False, True])
async def test_rust_binary_end_to_end_parity_and_dedup(tmp_path: Path, with_aliases):
    """Verify Rust binary dedup, overrides, credits, and numerical parity with Python scoring."""
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None:
        pytest.skip("address_corroboration_score binary not built in local target directory")

    await rust_runner._require_scorer_protocol(binary)
    paths_by_name = {
        **_write_rust_stage_and_fhir_fixtures(tmp_path),
        **_write_rust_mrf_and_hospital_fixtures(tmp_path),
    }
    scores_out = tmp_path / "scores.tsv"
    credits_out = tmp_path / "credits.tsv"
    stats_out = tmp_path / "stats.json"
    command_args = rust_runner.build_rust_scorer_command(
        binary,
        rust_runner.RustScorerCommandConfig(
            stage_path=paths_by_name["stage"],
            work_dir=tmp_path / "work",
            scores_out=scores_out,
            fhir_path=paths_by_name["fhir"],
            fhir_sources_path=paths_by_name["fhir_src"],
            mrf_path=paths_by_name["mrf"],
            issuer_parents_path=paths_by_name["issuer_parents"],
            hospitals_path=paths_by_name["hosp"],
            credits_out=credits_out,
            stats_out=stats_out,
            recent_cutoff="2024-12-07",
            shards=4,
            sample_mod=1,
            clone_min_pairs=50,
            em_iters=4,
            threads=2,
        ),
    )
    if with_aliases:
        aliases = tmp_path / "office_aliases.tsv"
        aliases.write_text("1003000001\t100|PKVW|48104\t100|PARKVIEW|48104\n", encoding="utf-8")
        command_args += ["--office-aliases", str(aliases)]
    await rust_runner._execute_rust_scorer(command_args)

    rows_by_key = {
        cols[0]: cols for line in scores_out.read_text(encoding="utf-8").splitlines() for cols in (line.split("\t"),)
    }
    if not with_aliases:
        assert rows_by_key["lk_good"][1:5] == ["100|PARKVIEW|48104", "3", "3", "0"]
        assert rows_by_key["lk_good_unit"][1:5] == ["100|PKVW|48104", "3", "1", "2"]
        assert rows_by_key["lk_good"][7] == "f" and rows_by_key["lk_good_unit"][7] == "t"
        return
    _assert_rust_score_rows(rows_by_key)
    _assert_rust_python_parity(rows_by_key, stats_out, credits_out)


def test_copy_fhir_overlay_export_sql_guards_stale_dataset_run_mismatch():
    """Superseded-run filter must check sibling endpoint runs, acquisition roots, and timestamps."""
    sql_without_pub = scoring.copy_fhir_overlay_export_sql(
        "mrf",
        has_dataset_table=True,
        overlay_table="custom_overlay",
        has_overlay_published_at=False,
    )
    assert "FROM mrf.provider_directory_source AS sib" in sql_without_pub
    assert "JOIN mrf.custom_overlay AS cur_ov" in sql_without_pub
    assert "cur_ov.last_seen_run_id = ds.import_run_id" in sql_without_pub
    assert "overlay.published_at <= ds.published_at" not in sql_without_pub

    sql_with_root = scoring.copy_fhir_overlay_export_sql(
        "mrf",
        has_dataset_table=True,
        overlay_table="custom_overlay",
        has_overlay_published_at=True,
        has_dataset_acquisition_root=True,
    )
    assert "overlay.published_at <= ds.published_at" in sql_with_root
    assert "COALESCE(ds.acquisition_root_run_id, ds.import_run_id)" in sql_with_root
    assert scoring.geo_distance_logit(0.0, is_anchor=False, moved_out_of_state=True) == scoring.GEO_NEAR_BONUS
    assert scoring.geo_distance_logit(0.0, is_anchor=True, moved_out_of_state=True) == 0.0


def test_rust_report_and_export_accounting_fail_closed():
    """Protocol 9 validation rejects missing, wrong-mode, boolean, negative, and mismatched counters."""
    from process import address_corroboration_parallel_io as parallel_io
    from process.ext.address_canon import CURRENT_ADDRESS_CANON_RULESET_VERSION

    valid_report_by_field = {
        "scoring_version": scoring.SCORING_VERSION,
        "building_identity_version": scoring.BUILDING_IDENTITY_VERSION,
        "canon_ruleset_version": CURRENT_ADDRESS_CANON_RULESET_VERSION,
        "calibration_mode": "pinned",
        "total_stage_rows_in": 12,
        "total_stage_rows": 10,
        "stage_rows_skipped": 2,
        "total_fhir_rows_in": 7,
        "total_mrf_rows_in": 4,
    }
    manifest = parallel_io.CorroborationExportManifest(
        stage_paths=(Path("stage.tsv"),),
        fhir_paths=(Path("fhir.tsv"),),
        fhir_sources_path=None,
        mrf_paths=(Path("mrf.tsv"),),
        issuer_parents_path=None,
        hospitals_path=None,
        aliases_path=None,
        npi_taxonomy_path=None,
        stage_rows=12,
        fhir_rows=7,
        mrf_rows=4,
    )
    rust_runner._require_scoring_version(valid_report_by_field, Path("scorer"), expected_mode="pinned")
    rust_runner._require_export_accounting(valid_report_by_field, manifest)

    for bad_report in (
        {**valid_report_by_field, "calibration_mode": "fitted"},
        {field: val for field, val in valid_report_by_field.items() if field != "total_stage_rows_in"},
        {field: val for field, val in valid_report_by_field.items() if field != "stage_rows_skipped"},
        {**valid_report_by_field, "total_stage_rows": True},
        {**valid_report_by_field, "stage_rows_skipped": -1},
        {**valid_report_by_field, "total_stage_rows": 11},
    ):
        with pytest.raises(RuntimeError):
            rust_runner._require_scoring_version(bad_report, Path("scorer"), expected_mode="pinned")

    for bad_export in (
        {field: val for field, val in valid_report_by_field.items() if field != "total_fhir_rows_in"},
        {field: val for field, val in valid_report_by_field.items() if field != "total_mrf_rows_in"},
        {**valid_report_by_field, "total_fhir_rows_in": False},
        {**valid_report_by_field, "total_mrf_rows_in": 3},
    ):
        with pytest.raises(RuntimeError):
            rust_runner._require_export_accounting(bad_export, manifest)
