# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Differential parity tests verifying Rust and Python same-site collapse equivalence."""

from __future__ import annotations

import copy
import itertools
import random
from uuid import UUID

import pytest

from api import npi_address_site_collapse_native as collapse_native
from api.npi_address_alias_hydration import DEDUPED_LINE_VARIANTS_FIELD
from api.npi_address_score_helpers import _rank_provider_locations
from api.npi_address_site_collapse import collapse_same_site_addresses
from api.npi_address_unit_signature import UnitSignature, parse_unit_signature

ptg2_address_canon = pytest.importorskip("ptg2_address_canon")

NPI_PARITY = 1234567890

_CURATED_LINE_PAIRS: tuple[tuple[str, str], ...] = (
    ("100 Main St", ""),
    ("100 Main St", "Suite 200"),
    ("100 Main St", "Ste 0200"),
    ("100 Main St", "Unit 200"),
    ("100 Main St", "Room 200"),
    ("100 Main St", "Apt 200"),
    ("100 Main St", "Ste 3-21"),
    ("100 Main St", "Ste 100-105"),
    ("100 Main St", "Ste 100–200"),
    ("100 Main St", "Ste 100—200"),
    ("100 Main St", "Ste 100 to 105"),
    ("100 Main St", "Ste A-C"),
    ("100 Main St", "Ste 100A-100C"),
    ("100 Main St", "Ste A100-A105"),
    ("100 Main St", "Ste 100A-200A"),
    ("100 Main St", "Ste 1-10 - 1-20"),
    ("100 Main St", "Ste 200 & 201"),
    ("100 Main St", "Ste 200/201"),
    ("100 Main St", "Ste 200, 201"),
    ("100 Main St", "Ste 200, Fl 2"),
    ("100 Main St", "Ste 200, 2nd Floor"),
    ("100 Main St", "Ste 200, B Wing"),
    ("100 Main St", "Bldg B, Ste 200"),
    ("100 Main St", "Bldg B, Ste 200, 3rd Fl East Wing"),
    ("100 Oak Road", "Suite A-SuiteC"),
    ("100 Oak Road", "Floor 2thru4 Suite 100"),
    ("100 Oak Road", "Room 500 Basement101-103"),
    ("100 Oak Road", "Suite 100 2nd Floor 3 Floor"),
    ("100 Oak Road", "Bldg A-2nd Floor"),
    ("100 Oak Road", "Suite 100 FlTBD"),
    ("100 Oak Road", "Unit 100 FlTBD"),
    ("100 Oak Road", "RoomTBD"),
    ("100 Oak Road", "SuiteNA"),
    ("100 Oak Road", "UnitTBD"),
    ("100 Oak Road", "SteTBD"),
    ("100 Oak Road", "RoomN/A"),
    ("100 Oak Road", "Ste100 Ste100"),
    ("100 Oak Road", "Suite 3-21-22"),
    ("100 Oak Road", "Suite 2-104-105"),
    ("100 Oak Road", "Suite 12-1-5"),
    ("100 Oak Road", "C-2 Floor"),
    ("100 Oak Road", "A-2nd Floor"),
    ("100 Main St", "Suite A-1 - A1"),
    ("100 Main St", "2nd Floor 3 Floor"),
    ("100 Main St", "Ste Room / IV"),
    ("100 Main St", "Ste Suite&12A-IV-and- two"),
    ("100 Main St", "Floor / Floor"),
    ("100 Main St", "Flr-Flr"),
    ("100 Main St", "TechnoA1 - A3"),
    ("100 Main St", "3-21 - 99999"),
    ("100 Oak Road", "Basement101 thru 103"),
    ("100 Oak Road", "Suite A thru SuiteC"),
    ("100 Oak Road", "FL2THRUFL4"),
    ("100 Oak Road", "FL2toFL4"),
    ("100 Oak Road", "Floor 2thruFL4 Suite 100"),
    ("100 Tower A-3 Road", ""),
    ("100 Bldg 2-104 St", ""),
    ("100 Tower 863-23 St", ""),
    ("100 Main St", "North Tower Ste 400"),
    ("100 Main St", "Medical Building Ste 120"),
    ("100 Main St", "Bldg II, Ste 105"),
    ("100 Main St", "Bldg IV, Ste 105"),
    ("100 Main St", "Bldg 4, Bldg 4"),
    ("100 Main St", "Building 4, Building 4"),
    ("100 Main St", "Suite Suite 100"),
    ("100 Main St", "Suite Range"),
    ("100 Main St", "Suite N/A"),
    ("100 Main St", "Suite TBD"),
    ("100 Main St", "Fl 2"),
    ("100 Main St", "Floor 2-3"),
    ("100 Main St", "Fl 2-mezz"),
    ("100 Main St", "Fl mezz-b1"),
    ("100 Main St", "Fl 2a-3a"),
    ("100 Main St", "Fl -2"),
    ("100 Main St", "-2nd Floor"),
    ("100 Main St", "2nd Floor 3"),
    ("100 Main St", "2nd Floor 3rd Floor"),
    ("100 Main St", "Ground Floor"),
    ("100 Main St", "Basement"),
    ("100 Main St", "Mezzanine"),
    ("100 Main St", "Penthouse"),
    ("100 Main St", "1st & 2nd Floor"),
    ("100 Main St", "2nd, 3rd and 4th Floor"),
    ("100 Main St", "Fl 00"),
    ("100 Main St", "Fl 0A"),
    ("100 Main St", "Wing Central"),
    ("100 Main St", "East Wing"),
    ("100 Main St", "D Wing"),
    ("100 Main St", "PMB 402"),
    ("100 Main St", "Private Mail Box 402"),
    ("100 Main St", "P.O. Box 12"),
    ("100 Main St", "Ste No. 200"),
    ("100 Main St", "Ste No200"),
    ("100 Main St", "Ste #200"),
    ("100 Main St", "Suite Office 200"),
    ("100 Main St", "Office B"),
    ("100 Main St", "Office Medical"),
    ("100 Main St Ste 200", ""),
    ("100 Main St #200", ""),
    ("100 Main St Bldg A Ste 200", ""),
    ("100 Main St, 3rd Fl", "Ste 300"),
    ("Suite 200", "100 Main St"),
    ("100 2nd St", ""),
    ("100 East Wing Rd", ""),
    ("100 North Building Ave", ""),
    ("100 Basement Ln", ""),
    ("100 Main St", "Ste 200 - Ste 205"),
    ("100 Main St", "Ste A-100 - A-200"),
    ("100 Main St", "Ste 100-A - 200-A"),
    ("100 Main St", "Ste 100A – 100B"),
    ("100 Main St", "100A-B"),
    ("100 Main St", "Ste 100A-B"),
    ("100 Main St", "Suites 100, 200"),
    ("100 Main St", "Rooms 10-12"),
    ("100 Main St", "First through Third Floor"),
    ("100 Main St", "Ste 100 thru. 110"),
    ("100 Main St", "Pavilion 3 Ste 105"),
    ("100 Main St", "Bldg 1-200"),
    ("100 Main St", "Ste 1-200"),
    ("100 Main St", "Ste B200"),
    ("100 Main St", "Ste 200 B"),
    ("100 Main St", "Ste 200 B Wing"),
    ("100 Main St", "Bldg No. 2 Ste 100"),
    ("100 Main St", "Fl:2a"),
    ("100 Main St", "Fl2"),
    ("100 Main St", "Fl. 2"),
    ("100 Main St", "Fl.2"),
    ("100 Main St", "Ste 100, South"),
    ("100 Main St", "Ste 100, Fl 2, East Wing, Bldg A"),
    ("100 Café Blvd", "Ste 100–102"),
    ("100 Main St", "Ste Number"),
)

_FUZZ_STREETS = (
    "100 Main St",
    "250 Oak Avenue",
    "12 34th St",
    "500 Medical Center Dr",
    "88 North Building Rd",
    "42 East Wing Blvd",
    "100 Main St Ste 200",
    "100 Main St #300",
    "100 Main St, 2nd Fl",
    "Suite 105",
)

_FUZZ_UNIT_FRAGMENTS = (
    "",
    "Suite 100",
    "Ste 0100",
    "Unit 100",
    "Rm 100",
    "Apt 100",
    "Ste 1-00",
    "Ste 100-102",
    "Ste 100–102",
    "Ste 100 to 104",
    "Ste A100",
    "Ste A-100",
    "Ste 100A-100C",
    "Ste 100/101",
    "Ste 100 & 101",
    "Bldg A",
    "Bldg II",
    "North Tower",
    "Pavilion 2",
    "Bldg 1-200",
    "2nd Floor",
    "Fl 2",
    "Fl 2-3",
    "Fl 2a",
    "Fl -1",
    "Fl mezz",
    "Ground Floor",
    "Basement",
    "East Wing",
    "Wing B",
    "PMB 55",
    "Suite Range",
    "Building 4, Building 4",
    "Suite Suite 100",
    "Ste No200",
    "Office 300",
    "Suites 100-200",
    "Annex B",
    "Suite 200",
    "Suite 300",
)

_FUZZ_SEPS = (", ", " ", " - ", " / ", " & ", "; ")


def _py_sig_to_dict(sig: UnitSignature) -> dict:
    return {
        "raw_unit": sig.raw_unit,
        "containers": list(sig.containers),
        "tenants": list(sig.tenants),
        "floors": list(sig.floors),
        "wings": list(sig.wings),
        "has_pmb": sig.has_pmb,
        "other_parts": list(sig.other_parts),
        "has_compound_sep": sig.has_compound_sep,
        "has_unparsed_multi_unit": sig.has_unparsed_multi_unit,
        "is_placeholder_unit": sig.is_placeholder_unit,
        "hygiene_penalty": sig.hygiene_penalty,
        "residue": list(sig.residue),
        "has_conflicting_residue": sig.has_conflicting_residue,
        "unparsed_tenants": list(sig.unparsed_tenants),
    }


def _synth_uuid(seed_num: int) -> str:
    return f"{seed_num:08x}-1111-4111-8111-111111111111"


def _build_fuzz_address(
    rng: random.Random,
    site_key: str,
    member_id: int,
    *,
    is_bare_key: bool,
) -> dict:
    address_key = site_key if is_bare_key else _synth_uuid(member_id)
    first_line = rng.choice(_FUZZ_STREETS[:6])
    second_line = "" if is_bare_key else rng.choice(_FUZZ_UNIT_FRAGMENTS)
    if not is_bare_key and rng.random() < 0.25:
        extra_frag = rng.choice(_FUZZ_UNIT_FRAGMENTS)
        if extra_frag:
            second_line = f"{second_line}{rng.choice(_FUZZ_SEPS)}{extra_frag}".strip()
    score = rng.choice([92, 92, 92, 75, None])
    status = rng.choice(["active", "active", "unknown", "inactive"])
    address_by_field: dict = {
        "npi": NPI_PARITY,
        "address_key": address_key,
        "address_site_key": site_key,
        "premise_key": site_key,
        "first_line": first_line,
        "second_line": second_line,
        "city_name": "Austin",
        "state_code": "TX",
        "postal_code": "78701",
        "formatted_address": f"{first_line}, {second_line}, Austin, TX 78701"
        if second_line
        else f"{first_line}, Austin, TX 78701",
        "address_precision": "street",
        "type": "practice",
        "address_score": score,
        "confidence_score": score,
        "confidence_tier": None if score is None else 4,
        "location_status": status,
        "address_sources": ["payer_fhir"],
        "source_record_ids": [f"provider_directory_fhir:location:payer{idx}:r:l" for idx in range(rng.randint(0, 3))],
        "source_count": rng.randint(1, 3),
        "independent_source_count": rng.randint(1, 3),
        "distinct_payer_count": rng.randint(0, 3),
        "multi_source_confirmed": False,
        "_base_row_identities": [f"location:{address_key}"],
    }
    if rng.random() < 0.15:
        address_by_field[DEDUPED_LINE_VARIANTS_FIELD] = [
            (first_line, rng.choice(_FUZZ_UNIT_FRAGMENTS)) for _ in range(rng.randint(1, 2))
        ]
    return address_by_field


def test_native_extension_reports_expected_site_collapse_version():
    assert ptg2_address_canon.address_site_collapse_version() == "address_site_collapse.v1"


def test_parse_unit_signature_rust_matches_python_on_curated_edge_cases():
    for first_line, second_line in _CURATED_LINE_PAIRS:
        py_dict = _py_sig_to_dict(parse_unit_signature(first_line, second_line))
        rs_dict = ptg2_address_canon.parse_unit_signature_v1(first_line, second_line)
        assert rs_dict == py_dict, f"Mismatch on ({first_line!r}, {second_line!r})"


def test_parse_unit_signature_rust_matches_python_on_seeded_fuzz_corpus():
    rng = random.Random(20261220)
    for _ in range(3000):
        first_line = rng.choice(_FUZZ_STREETS)
        part_count = rng.randint(0, 3)
        second_line = rng.choice(_FUZZ_SEPS).join(rng.choice(_FUZZ_UNIT_FRAGMENTS) for _ in range(part_count))
        py_dict = _py_sig_to_dict(parse_unit_signature(first_line, second_line))
        rs_dict = ptg2_address_canon.parse_unit_signature_v1(first_line, second_line)
        assert rs_dict == py_dict, f"Mismatch on ({first_line!r}, {second_line!r})"


def _build_ranked_site_fixture() -> list[dict]:
    rng = random.Random(20261222)
    address_entries: list[dict] = []
    for site_num in range(1, 241):
        site_key = _synth_uuid(50_000 + site_num)
        score = rng.randint(20, 99)
        address_entries.append(
            {
                "npi": NPI_PARITY,
                "address_key": site_key,
                "address_site_key": site_key,
                "premise_key": site_key,
                "first_line": f"{site_num} Maple Rd",
                "second_line": "",
                "city_name": "Austin",
                "state_code": "TX",
                "postal_code": "78701",
                "formatted_address": f"{site_num} Maple Rd, Austin, TX 78701",
                "address_precision": "street",
                "type": "practice",
                "address_score": score,
                "confidence_score": score,
                "confidence_tier": 4,
                "location_status": "active",
                "address_sources": ["nppes"],
                "source_record_ids": [],
                "source_count": 1,
                "independent_source_count": 1,
                "distinct_payer_count": 0,
                "multi_source_confirmed": False,
                "_base_row_identities": [f"location:{site_key}"],
            }
        )
    for dup_idx in range(5):
        base_entry = address_entries[dup_idx * 40]
        suite_key = _synth_uuid(90_000 + dup_idx)
        address_entries.append(
            {
                **copy.deepcopy(base_entry),
                "address_key": suite_key,
                "second_line": f"Suite {100 + dup_idx}",
                "formatted_address": f"{1 + dup_idx * 40} Maple Rd, Suite {100 + dup_idx}, Austin, TX 78701",
                "address_sources": ["payer_fhir"],
                "distinct_payer_count": 3,
                "source_count": 2,
                "independent_source_count": 2,
                "_base_row_identities": [f"location:{suite_key}"],
            }
        )
    return _rank_provider_locations(address_entries)


def test_seeded_multi_row_sites_match_between_rust_and_python(monkeypatch):
    """Verify Rust and Python produce identical collapsed winners and maps across seeded sites."""
    rng = random.Random(20261221)
    next_id = 100
    for case_idx in range(1200):
        site_key = _synth_uuid(10_000 + case_idx)
        visible_count = rng.randint(2, 6)
        visible_entries = []
        has_bare_candidate = False
        for _ in range(visible_count):
            is_bare_candidate = not has_bare_candidate and rng.random() < 0.25
            if is_bare_candidate:
                has_bare_candidate = True
            next_id += 1
            visible_entries.append(_build_fuzz_address(rng, site_key, next_id, is_bare_key=is_bare_candidate))
        extra_count = rng.randint(0, 3)
        ambiguity_entries = list(visible_entries)
        for _ in range(extra_count):
            next_id += 1
            ambiguity_entries.append(_build_fuzz_address(rng, site_key, next_id, is_bare_key=False))
        can_fold_specificity = case_idx % 2 == 0

        py_visible_rows = copy.deepcopy(visible_entries)
        py_ambiguity_rows = [
            *py_visible_rows,
            *(copy.deepcopy(entry) for entry in ambiguity_entries[len(visible_entries) :]),
        ]
        rs_visible_rows = copy.deepcopy(visible_entries)
        rs_ambiguity_rows = [
            *rs_visible_rows,
            *(copy.deepcopy(entry) for entry in ambiguity_entries[len(visible_entries) :]),
        ]

        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "python")
        py_locations, py_merged_by_office = collapse_same_site_addresses(
            py_visible_rows,
            npi=NPI_PARITY,
            allow_specificity_fold=can_fold_specificity,
            ambiguity_rows=py_ambiguity_rows,
        )
        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "rust")
        rs_locations, rs_merged_by_office = collapse_same_site_addresses(
            rs_visible_rows,
            npi=NPI_PARITY,
            allow_specificity_fold=can_fold_specificity,
            ambiguity_rows=rs_ambiguity_rows,
        )
        assert rs_merged_by_office == py_merged_by_office, f"Merged map mismatch on case {case_idx}"
        assert rs_locations == py_locations, f"Collapsed rows mismatch on case {case_idx}"


def test_is_ranked_incremental_merge_matches_full_rerank(monkeypatch):
    """Verify incremental binary-search merging matches full provider location re-ranking."""
    ranked_locations = _build_ranked_site_fixture()
    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "rust")
    full_locations, full_merged_by_office = collapse_same_site_addresses(
        copy.deepcopy(ranked_locations), npi=NPI_PARITY, is_ranked=False
    )
    fast_locations, fast_merged_by_office = collapse_same_site_addresses(
        copy.deepcopy(ranked_locations), npi=NPI_PARITY, is_ranked=True
    )
    assert fast_merged_by_office == full_merged_by_office
    assert len(fast_merged_by_office) == 5
    assert fast_locations == full_locations


def _build_uuid_variant_fixture(site_lower: str, ak_suite: str, ak_hidden: str) -> tuple[dict, dict, dict]:
    bare_by_field = {
        "npi": NPI_PARITY,
        "address_key": UUID(site_lower),
        "address_site_key": site_lower.upper(),
        "premise_key": f" {site_lower.upper()} ",
        "first_line": "100 Main St",
        "second_line": "",
        "city_name": "Austin",
        "state_code": "TX",
        "postal_code": "78701",
        "formatted_address": "100 Main St, Austin, TX 78701",
        "address_precision": "street",
        "type": "practice",
        "address_score": 92,
        "confidence_score": 92,
        "location_status": "active",
        "address_sources": ["nppes"],
        "source_record_ids": [],
        "source_count": 1,
        "independent_source_count": 1,
        "_base_row_identities": [f"location:{site_lower}"],
    }
    suite_by_field = {
        **copy.deepcopy(bare_by_field),
        "address_key": ak_suite.upper(),
        "address_site_key": UUID(site_lower),
        "premise_key": site_lower,
        "second_line": "Suite 200",
        "formatted_address": "100 Main St, Suite 200, Austin, TX 78701",
        "_base_row_identities": [f"location:{ak_suite}"],
    }
    hidden_by_field = {
        **copy.deepcopy(suite_by_field),
        "address_key": ak_hidden,
        "second_line": "Suite 300",
        "address_score": 20,
        "confidence_score": 20,
        "_base_row_identities": [f"location:{ak_hidden}"],
    }
    return bare_by_field, suite_by_field, hidden_by_field


def test_pre_bucketing_handles_uppercase_uuid_objects_and_ambiguity_variants(monkeypatch):
    """Verify fast site pre-bucketing handles mixed UUID casings, UUID objects, and hidden suites."""
    site_lower = "1111111a-1111-411b-811c-11111111111d"
    ak_suite = "2222222a-1111-411b-811c-11111111111e"
    ak_hidden = "3333333a-1111-411b-811c-11111111111f"
    bare_by_field, suite_by_field, hidden_by_field = _build_uuid_variant_fixture(site_lower, ak_suite, ak_hidden)
    for backend in ("python", "rust"):
        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", backend)
        free_locations, free_merged_by_office = collapse_same_site_addresses(
            [copy.deepcopy(bare_by_field), copy.deepcopy(suite_by_field)],
            npi=NPI_PARITY,
        )
        assert len(free_locations) == 1
        assert free_merged_by_office == {(NPI_PARITY, ak_suite): (ak_suite, site_lower)}

        blocked_locations, blocked_merged_by_office = collapse_same_site_addresses(
            [copy.deepcopy(bare_by_field), copy.deepcopy(suite_by_field)],
            npi=NPI_PARITY,
            ambiguity_rows=[
                copy.deepcopy(bare_by_field),
                copy.deepcopy(suite_by_field),
                copy.deepcopy(hidden_by_field),
            ],
        )
        assert len(blocked_locations) == 2
        assert blocked_merged_by_office == {}


def _build_canonical_address_row(
    first_line: str,
    second_line: str,
    *,
    score: int = 92,
    extra_variants: list[tuple[str, str]] | None = None,
) -> dict:
    canon_by_field = ptg2_address_canon.canonicalize_batch([(first_line, second_line, "Austin", "TX", "78701", "US")])[
        0
    ]
    formatted = f"{first_line}, {second_line}, Austin, TX 78701" if second_line else f"{first_line}, Austin, TX 78701"
    row_by_field = {
        "npi": NPI_PARITY,
        "address_key": canon_by_field["address_key"],
        "premise_key": canon_by_field["premise_key"],
        "address_site_key": canon_by_field["premise_key"],
        "_address_site_keys": [canon_by_field["premise_key"]],
        "first_line": first_line,
        "second_line": second_line,
        "city_name": "Austin",
        "state_code": "TX",
        "postal_code": "78701",
        "formatted_address": formatted,
        "address_precision": "street",
        "type": "practice",
        "address_score": score,
        "confidence_score": score,
        "location_status": "active",
        "address_sources": ["nppes"],
        "source_record_ids": [f"src:{second_line or first_line}"],
        "source_count": 2,
        "independent_source_count": 2,
        "distinct_payer_count": 2,
        "_base_row_identities": [f"location:{canon_by_field['address_key']}"],
    }
    if extra_variants:
        row_by_field[DEDUPED_LINE_VARIANTS_FIELD] = list(extra_variants)
    return row_by_field


def _assert_backends_match_expected(
    monkeypatch,
    visible_rows: list[dict],
    *,
    expected_count: int,
    extra_hidden_rows: list[dict] | None = None,
    allow_specificity_fold: bool = True,
) -> list[dict]:
    results_by_backend: dict[str, tuple[list[dict], dict]] = {}
    for backend in ("python", "rust", "auto"):
        monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", backend)
        vis_copy = copy.deepcopy(visible_rows)
        amb_rows = [*vis_copy, *(copy.deepcopy(extra_hidden_rows or []))] if extra_hidden_rows is not None else None
        out_rows, merged_by_office = collapse_same_site_addresses(
            vis_copy,
            npi=NPI_PARITY,
            allow_specificity_fold=allow_specificity_fold,
            ambiguity_rows=amb_rows,
        )
        assert len(out_rows) == expected_count, f"backend={backend}: expected {expected_count}, got {len(out_rows)}"
        results_by_backend[backend] = (out_rows, merged_by_office)
    assert results_by_backend["rust"] == results_by_backend["python"]
    assert results_by_backend["auto"] == results_by_backend["python"]
    return results_by_backend["rust"][0]


def test_exact_key_variant_container_residue_is_order_independent(monkeypatch):
    """Verify exact-key variant container residue blocks hyphen-join across all variant permutations."""
    suite5_variants = [
        ("100 Oak Road", "Suite 5"),
        ("100 Oak Road", "Suite 5 Rear 3"),
        ("100 Oak Road", "Suite 5 BldgA"),
    ]
    for permutation in itertools.permutations(suite5_variants):
        rows = [
            _build_canonical_address_row("100 Oak Road", "Bldg A Suite 3-21"),
            _build_canonical_address_row("100 Oak Road", "Bldg A Suite 321"),
            _build_canonical_address_row(permutation[0][0], permutation[0][1], extra_variants=list(permutation[1:])),
        ]
        _assert_backends_match_expected(monkeypatch, rows, expected_count=3)


@pytest.mark.parametrize(
    "hidden_second_line",
    [
        "Suite A-SuiteC",
        "Floor 2thru4 Suite 100",
        "FL2THRUFL4",
        "FL2toFL4",
        "Floor 2thruFL4 Suite 100",
        "Room 500 Basement101-103",
        "Suite 100 2nd Floor 3 Floor",
        "Bldg A-2nd Floor",
    ],
)
def test_hidden_range_and_qualifier_competitors_block_merge(monkeypatch, hidden_second_line):
    """Verify hidden competing ranges and qualifiers block Suite 3-21/321 collapse across permutations."""
    suite_hyphen = _build_canonical_address_row("100 Oak Road", "Suite 3-21", score=92)
    suite_plain = _build_canonical_address_row("100 Oak Road", "Suite 321", score=92)
    hidden_row = _build_canonical_address_row("100 Oak Road", hidden_second_line, score=34)
    for permutation in itertools.permutations((suite_hyphen, suite_plain, hidden_row)):
        visible_rows = [row for row in permutation if row["confidence_score"] >= 45]
        hidden_rows = [row for row in permutation if row["confidence_score"] < 45]
        _assert_backends_match_expected(monkeypatch, visible_rows, expected_count=2, extra_hidden_rows=hidden_rows)


def test_glued_placeholders_and_duplicate_phrase_hygiene(monkeypatch):
    """Verify glued placeholders prevent merges and glued duplicate phrases penalize winners."""
    for first_unit, second_unit in (
        ("Suite 100 FlTBD", "Unit 100 FlTBD"),
        ("Suite 100 RoomTBD", "Unit 100 RoomTBD"),
        ("Suite AptTBD", "Unit AptTBD"),
        ("", "Unit FloorNA"),
    ):
        rows = [
            _build_canonical_address_row("100 Oak Road", first_unit),
            _build_canonical_address_row("100 Oak Road", second_unit),
        ]
        for fold in (True, False):
            _assert_backends_match_expected(monkeypatch, rows, expected_count=2, allow_specificity_fold=fold)

    winner_rows = _assert_backends_match_expected(
        monkeypatch,
        [
            _build_canonical_address_row("100 Oak Road", "Unit 100"),
            _build_canonical_address_row("100 Oak Road", "Ste100 Ste100"),
        ],
        expected_count=1,
    )
    assert winner_rows[0]["second_line"] == "Unit 100"


def test_non_overlapping_three_part_suites_and_prefix_floor_guards(monkeypatch):
    """Verify three-part suites and letter-prefixed floors do not falsely trigger range or signed-floor vetoes."""
    for visible_rows, hidden_rows in (
        (
            [
                _build_canonical_address_row("100 Oak Road", ""),
                _build_canonical_address_row("100 Oak Road", "Suite 3-21-22"),
            ],
            None,
        ),
        (
            [
                _build_canonical_address_row("100 Oak Road", ""),
                _build_canonical_address_row("100 Oak Road", "Suite 2-104-105"),
            ],
            None,
        ),
        (
            [
                _build_canonical_address_row("100 Oak Road", "Suite 12-1-5"),
                _build_canonical_address_row("100 Oak Road", "Unit 12-1-5"),
            ],
            None,
        ),
        (
            [
                _build_canonical_address_row("100 Oak Road", "Suite 3-21"),
                _build_canonical_address_row("100 Oak Road", "Suite 321"),
            ],
            [_build_canonical_address_row("100 Oak Road", "C-2 Floor", score=34)],
        ),
        (
            [
                _build_canonical_address_row("100 Oak Road", "Suite 3-21"),
                _build_canonical_address_row("100 Oak Road", "Suite 321"),
            ],
            [_build_canonical_address_row("100 Oak Road", "A-2nd Floor", score=34)],
        ),
    ):
        _assert_backends_match_expected(monkeypatch, visible_rows, expected_count=1, extra_hidden_rows=hidden_rows)


def test_auto_mode_non_ascii_routing_and_native_fallback(monkeypatch):
    """Verify invalid backend values raise, non-ASCII sites route to Python, and native errors fall back in auto mode."""
    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "pythn")
    with pytest.raises(ValueError, match="address_site_collapse backend"):
        collapse_native.load_native_site_collapse_planner()

    non_ascii_rows = [
        _build_canonical_address_row("100 Oak Road", "Suite 100 \u0130stanbul"),
        _build_canonical_address_row("100 Oak Road", "Unit 100 \u0130stanbul"),
    ]
    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "python")
    py_rows, py_map = collapse_same_site_addresses(copy.deepcopy(non_ascii_rows), npi=NPI_PARITY)
    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "auto")
    real_native_planner = collapse_native.load_native_site_collapse_planner()
    assert real_native_planner is not None
    native_calls: list[int] = []

    def _counting_native_planner(groups, allow_fold):
        native_calls.append(1)
        return real_native_planner(groups, allow_fold)

    with monkeypatch.context() as routing_patch:
        routing_patch.setattr(collapse_native, "load_native_site_collapse_planner", lambda: _counting_native_planner)
        auto_rows, auto_map = collapse_same_site_addresses(copy.deepcopy(non_ascii_rows), npi=NPI_PARITY)
    assert native_calls == []
    assert auto_rows == py_rows
    assert auto_map == py_map

    def _raise_native_planner_error(_groups, _allow_fold):
        raise RuntimeError("synthetic native failure")

    ascii_rows = [
        _build_canonical_address_row("100 Oak Road", "Suite 200"),
        _build_canonical_address_row("100 Oak Road", "Unit 0200"),
    ]
    monkeypatch.setattr(collapse_native, "load_native_site_collapse_planner", lambda: _raise_native_planner_error)
    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "auto")
    fallback_rows, fallback_map = collapse_same_site_addresses(copy.deepcopy(ascii_rows), npi=NPI_PARITY)
    assert len(fallback_rows) == 1
    assert len(fallback_map) == 1

    monkeypatch.setattr(collapse_native, "DEFAULT_SITE_COLLAPSE_BACKEND", "rust")
    with pytest.raises(RuntimeError, match="synthetic native failure"):
        collapse_same_site_addresses(copy.deepcopy(ascii_rows), npi=NPI_PARITY)


def test_container_street_suffix_backtracking_blocks_merge(monkeypatch):
    """Verify container lookahead backtracks to shorter values before street suffixes like Road or St."""
    visible_rows = [
        _build_canonical_address_row("100 TowerA3 Road", "Tower A Suite 3-21", score=92),
        _build_canonical_address_row("100 TowerA3 Road", "Tower A Suite 321", score=92),
    ]
    hidden_rows = [_build_canonical_address_row("100 Tower A-3 Road", "", score=34)]
    _assert_backends_match_expected(monkeypatch, visible_rows, expected_count=2, extra_hidden_rows=hidden_rows)

    for first_line, expected_val in (
        ("100 Tower A-3 Road", ("twr", "a")),
        ("100 Bldg 2-104 St", ("bldg", "2")),
        ("100 Tower 863-23 St", ("twr", "863")),
    ):
        py_sig = parse_unit_signature(first_line, "")
        rs_sig = ptg2_address_canon.parse_unit_signature_v1(first_line, "")
        assert expected_val in py_sig.containers
        assert [tuple(entry) for entry in rs_sig["containers"]] == list(py_sig.containers)
        assert [tuple(entry) for entry in rs_sig["unparsed_tenants"]] == list(py_sig.unparsed_tenants)
