# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify shorthand abstention, qualifier-residue fail-closed vetoes, and container competitor guards."""

from __future__ import annotations

from api.npi_address_score_helpers import _dedupe_keyed_addresses
from api.npi_address_site_collapse import collapse_same_site_addresses
from tests.test_npi_address_site_collapse import AK_1A, AK_1B, AK_1C, AK_1D, NPI_SYNTH, SITE_1, _row


def test_shorthand_and_rewritten_qualifier_vetoes():
    """Enforce shorthand/literal abstention and rewritten-alias qualifier vetoes through dedupe."""
    noisy_cases = (
        ("Suite 3-21", "Suite 321", "Bldg 3 Suite 21", AK_1C, "Bldg 3 Suite 21 Front"),
        ("Suite 3-21", "Suite 321", "Bldg 3 Suite 21", AK_1B, "Suite 321 Front"),
        ("Suite C850", "Bldg C Suite 850", "Tower C Unit 850", AK_1C, "Tower C Unit 850 Rear"),
        ("Suite C850", "Bldg C Suite 850", "Tower C Unit 850", AK_1B, "Bldg C Suite 850 Rear"),
        ("Bldg C Suite 850", "Bldg C Room 850 Floor 2", "Unit C850 Floor 3", AK_1C, "Unit C850 Floor 3 Front"),
        ("Bldg A", "Bldg A Ste 100", "Ste 200", AK_1C, "Ste 200 East Tower"),
        ("Bldg C Suite 850", "Bldg C Room 850 Floor 2", "Unit 850 Floor 3", AK_1C, "Unit 850 Floor 3 East Tower"),
    )
    for unit_a, unit_b, unit_c, extra_ak, extra_unit in noisy_cases:
        deduped_rows, _ = _dedupe_keyed_addresses(
            [
                _row(AK_1A, SITE_1, "100 Oak Rd", unit_a, score=92, extra={"location_key": "loc-1"}),
                _row(AK_1B, SITE_1, "100 Oak Rd", unit_b, score=92, extra={"location_key": "loc-2"}),
                _row(AK_1C, SITE_1, "100 Oak Rd", unit_c, score=92, extra={"location_key": "loc-3"}),
                _row(extra_ak, SITE_1, "100 Oak Rd", extra_unit, score=34, extra={"location_key": "loc-4"}),
            ]
        )
        assert len(collapse_same_site_addresses(deduped_rows, npi=NPI_SYNTH)[0]) == 3

    for unit_a, unit_b, unit_c in (
        ("Suite 3-21", "Suite 321", "Suite 3 and Suite 21"),
        ("Suite C850", "Bldg C Suite C850", "Bldg C Suite 850"),
        ("Suite 3-21", "Bldg A Suite 3-21", "Suite 321"),
        ("Bldg 2-104", "Bldg 2-104 Suite 105", "Bldg 2 Suite 104"),
        ("Bldg 2-104", "Bldg 2 Suite 104", "Bldg 2-104 Tower A Suite 105"),
        ("Bldg C Suite 850", "Bldg C Room 850 Floor 2", "Unit 850 Floor 3"),
        ("Suite 100", "Room 100 Floor 2", "3rd Floor Unit 100 and Unit 101"),
        ("Bldg C Suite 850", "Bldg C Room 850 Floor 2", "3rd Floor Unit C850 and Unit C851"),
        ("Suite 10", "Room 10 Floor 2", "Office No 10, 3rd Floor"),
        ("Unit 200", "Ste 200 A Wing", "Room 200 East Wing"),
        ("Bldg B Unit B", "Bldg B Unit B E Wing", "Bldg B Ste B Wing 2"),
        ("Bldg 2-104", "Bldg 2 Suite 104", "Bldg 2-104 Tower A"),
        ("Bldg 2 Suite 104", "Bldg 2 Room 104 Floor 2", "3rd Floor Bldg 2-104 East Tower"),
    ):
        trio_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", unit_a, score=92),
            _row(AK_1B, SITE_1, "100 Oak Rd", unit_b, score=92),
            _row(AK_1C, SITE_1, "100 Oak Rd", unit_c, score=92),
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    swapped_shorthand_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 321", score=92),
        _row(AK_1C, SITE_1, "Bldg 3 Ste 21", "100 Oak Road", score=92),
    ]
    assert len(collapse_same_site_addresses(swapped_shorthand_rows, npi=NPI_SYNTH)[0]) == 3


def test_placeholders_ranges_and_route_floors():
    """Guard placeholders, unbounded mixed alphanumeric ranges, and route-number floors."""
    for l1_a, l2_a, l1_b, l2_b, expected_count in (
        ("100 Oak Rd -001 Floor Ste 100", "", "100 Oak Rd", "Floor 1 Unit 100", 2),
        ("100 Oak Rd", "Ste XXX", "100 Oak Rd", "Unit XXX", 2),
        ("100 Oak Rd", "Ste XXX", "100 Oak Rd", "Fl 002", 2),
        ("100 Route 66 Floor 2", "", "100 Route 66", "Ste 100", 1),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite 100A-101B", 2),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite A1-B3", 2),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite 100-102B", 2),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite 100A-102", 2),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite A1-B12", 2),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite 1A-15B", 2),
        ("100 Oak Rd", "", "100 Oak Rd", "Suite AA101-BB105", 2),
    ):
        ak_a = SITE_1 if l2_a == "" and l1_a == "100 Oak Rd" else AK_1A
        pair_rows = [_row(ak_a, SITE_1, l1_a, l2_a, score=92), _row(AK_1B, SITE_1, l1_b, l2_b, score=92)]
        assert len(collapse_same_site_addresses(pair_rows, npi=NPI_SYNTH)[0]) == expected_count


def test_mixed_exact_key_variants_pass1():
    """Reject mixed exact-key wing and container variants in Pass 1."""
    cases = (
        (
            "100 Oak Rd",
            (
                (AK_1A, "Ste 0100", 92, "active"),
                (AK_1A, "Ste 100 East Wing", 92, "unknown"),
                (AK_1B, "Unit 100 Wing E", 92, "active"),
                (AK_1C, "Room 100 West Wing", 85, "active"),
            ),
        ),
        (
            "100 Main St NW",
            (
                (AK_1D, "Bldg C Ste A", 92, "inactive"),
                (AK_1A, "Ste 100 East Wing", 92, "active"),
                (AK_1A, "Bldg II Ste 100", 92, "inactive"),
                (AK_1B, "Bldg 2 Unit 100", 92, "active"),
            ),
        ),
    )
    for street, specs in cases:
        deduped_rows, _ = _dedupe_keyed_addresses(
            [
                _row(ak, SITE_1, street, unit, score=score, status=status, extra={"location_key": f"l{idx}"})
                for idx, (ak, unit, score, status) in enumerate(specs, start=1)
            ]
        )
        assert len(collapse_same_site_addresses(deduped_rows, npi=NPI_SYNTH)[0]) == 3


def test_mixed_exact_key_variants_pass2():
    """Reject mixed exact-key floor variants during Pass-2 container folds."""
    pass2_mixed_floor_rows, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 100", score=92, extra={"location_key": "l1"}),
            _row(AK_1A, SITE_1, "100 Oak Rd", "Suite 100 Floor 2", score=34, extra={"location_key": "l2"}),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Bldg A Unit 100 Floor 2", score=92, extra={"location_key": "l3"}),
            _row(AK_1C, SITE_1, "100 Oak Rd", "Room 100 Floor 3", score=92, extra={"location_key": "l4"}),
        ]
    )
    assert len(collapse_same_site_addresses(pass2_mixed_floor_rows, npi=NPI_SYNTH)[0]) == 3


def test_fail_closed_qualifier_residue_and_container_competitors():
    """Fail closed on qualifier-bearing residue while preserving clean unrelated-residue merges."""
    for competitor, want in (
        ("Ste 200", 3),
        ("Ste A-200", 3),
        ("Bldg A-200", 3),
        ("Bldg A200", 3),
        ("Bldg B200", 2),
        ("Fl 3", 3),
        ("East Wing", 3),
        ("Rear", 3),
    ):
        comp_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Bldg A"),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Bldg A Ste 100"),
            _row(AK_1C, SITE_1, "100 Oak Rd", competitor),
        ]
        assert len(collapse_same_site_addresses(comp_rows, npi=NPI_SYNTH)[0]) == want

    for unit_a, unit_b, sib_l1, sib_l2, want in (
        ("Ste 100", "Bldg A Unit 100 Fl 2", "Fl 3 #100", "100 Oak Rd", 3),
        ("Ste 100", "Bldg A Unit 100 Fl 2", "3rd Floor #100", "100 Oak Rd", 3),
        ("Ste 100", "Bldg A Unit 100 Wing 2", "100 Oak Rd", "B Wing #100", 3),
        ("Ste 100AB", "Unit 100AB Fl 2", "Fl 3, Suite 100 AB", "100 Oak Rd", 3),
        ("Ste A100B", "Unit A100B Fl 2", "Fl 3, Suite A 100 B", "100 Oak Rd", 3),
        ("Ste A200", "Unit A200 Fl 2", "Fl 3, Bldg A Suite 200", "100 Oak Rd", 3),
        ("Unit 5", "Ste 5 Fl 2", "Floor -1 Ste 5", "100 Oak Rd", 3),
        ("Unit 5", "Bldg A Ste 5 Fl 2", "100 Oak Rd", "Ste 5 Floor -1", 3),
        ("Ste 100AB", "Unit 100AB West Wing", "East Wing, Suite 100 AB", "100 Oak Rd", 3),
        ("Ste 1204", "Unit 1204 Fl 2", "Fl 3, Suite 12-04", "100 Oak Rd", 3),
        ("Bldg A Ste 200", "Bldg A Unit 200 Fl 2", "Fl 3, Suite A200", "100 Oak Rd", 3),
        ("Ste 100A", "Unit 100A North Wing", "100 Oak Rd", "Pediatric Wing Room 100A", 3),
        ("Ste 100", "Unit 100 Fl 2", "100 Oak Rd", "Rm 7 Rear", 2),
    ):
        veto_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", unit_a),
            _row(AK_1B, SITE_1, "100 Oak Rd", unit_b),
            _row(AK_1C, SITE_1, sib_l1, sib_l2),
        ]
        assert len(collapse_same_site_addresses(veto_rows, npi=NPI_SYNTH)[0]) == want


def test_abbreviated_and_compact_qualifier_residue():
    """Fail closed on abbreviated and compact floor/wing tokens left in residue."""
    for token in ("Bsmt", "Mezz", "LL", "PH", "Gnd", "Ground", "Lower", "Upper", "Fl3", "LevelB", "3rdFl"):
        qualifier_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Fl 2"),
            _row(AK_1C, SITE_1, f"{token} Ste 5", "100 Oak Rd"),
        ]
        assert len(collapse_same_site_addresses(qualifier_rows, npi=NPI_SYNTH)[0]) == 3

    for token in ("WestWing", "Wing2"):
        wing_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 East Wing"),
            _row(AK_1C, SITE_1, "100 Oak Rd", f"Ste 5 {token}"),
        ]
        assert len(collapse_same_site_addresses(wing_rows, npi=NPI_SYNTH)[0]) == 3

    hidden_bsmt_rows = collapse_same_site_addresses(
        [_row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"), _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Fl 2")],
        npi=NPI_SYNTH,
        ambiguity_rows=[_row(AK_1C, SITE_1, "Bsmt Ste 5", "100 Oak Rd")],
    )[0]
    assert len(hidden_bsmt_rows) == 2


def test_unparsed_container_residue_vetoes():
    """Skip single-container folds on unparsed container residue while preserving clean controls."""
    for unparsed_bldg in ("Bldg AB", "Building Alpha", "Tower Alpha", "Building Two", "BldgB", "Building Main"):
        bldg_rows = [
            _row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"),
            _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Bldg A"),
            _row(AK_1C, SITE_1, "100 Oak Rd", f"Ste 5 {unparsed_bldg}"),
        ]
        assert len(collapse_same_site_addresses(bldg_rows, npi=NPI_SYNTH)[0]) == 3

    for control_rows, expected_count in (
        ([_row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"), _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Bldg A")], 1),
        (
            [
                _row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"),
                _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Bldg A"),
                _row(AK_1C, SITE_1, "100 Oak Rd", "Rm 7 Rear"),
            ],
            2,
        ),
        ([_row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"), _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Smith Tower")], 1),
        (
            [
                _row(AK_1A, SITE_1, "100 Oak Rd", "Unit 5"),
                _row(AK_1B, SITE_1, "100 Oak Rd", "Suite 5 Bldg A"),
                _row(AK_1C, SITE_1, "100 Oak Rd", "Rm 7 Pavement"),
            ],
            2,
        ),
    ):
        assert len(collapse_same_site_addresses(control_rows, npi=NPI_SYNTH)[0]) == expected_count


def test_narrowed_mixed_variants_ranges_and_compact_named_qualifiers():
    """Enforce narrowed mixed-variant isolation, range/nested vetoes, hash tenants, and asymmetric ranges."""
    narrowed_rows, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92, extra={"location_key": "l1"}),
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100 Floor 2", score=34, extra={"location_key": "l2"}),
            _row(AK_1B, SITE_1, "100 Oak Road", "Unit 100 Floor 2", score=92, extra={"location_key": "l3"}),
            _row(AK_1C, SITE_1, "100 Oak Road", "Room 100 Floor 3", score=92, extra={"location_key": "l4"}),
        ]
    )
    assert len(collapse_same_site_addresses(narrowed_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 3

    for trio_specs in (
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Bldg 3 #21", "100 Oak Road")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Bldg A Ste 3-21", "100 Oak Road")),
        (("100 Oak Road", "Suite C850"), ("100 Oak Road", "Bldg C Suite 850"), ("100 Oak Road", "TowerC Ste 850")),
        (
            ("100 Oak Road", "Suite 850"),
            ("100 Oak Road", "Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit 850-851"),
        ),
        (
            ("100 Oak Road", "Suite 850"),
            ("100 Oak Road", "Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit 849-851"),
        ),
        (
            ("100 Oak Road", "Suite 850"),
            ("100 Oak Road", "Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit 850/851"),
        ),
        (
            ("100 Oak Road", "Bldg A Suite 321"),
            ("100 Oak Road", "Bldg A Room 321 Floor 2"),
            ("100 Oak Road", "3rd Floor Bldg A Suite 3-21 East Tower"),
        ),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 GroundFloor")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 ThirdFloor")),
        (
            ("100 Oak Road", "Suite 100"),
            ("100 Oak Road", "Unit 100 East Wing"),
            ("100 Oak Road", "Room 100 PediatricWing"),
        ),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    for asymmetric_range in ("Suite A1-15B", "Suite A101-201B", "Suite 100-B200"):
        range_rows = [_row(SITE_1, SITE_1, "100 Oak Road", ""), _row(AK_1B, SITE_1, "100 Oak Road", asymmetric_range)]
        assert len(collapse_same_site_addresses(range_rows, npi=NPI_SYNTH)[0]) == 2


def test_symbolic_intervals_and_raw_separators():
    """Enforce cap-free symbolic intervals, raw separators, and integer-width safety."""
    for trio_specs in (
        (
            ("100 Oak Road", "Suite 850"),
            ("100 Oak Road", "Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit 851/850"),
        ),
        (
            ("100 Oak Road", "Suite 850"),
            ("100 Oak Road", "Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit 851&850"),
        ),
        (("100 Oak Road", "Suite 3"), ("100 Oak Road", "Room 3 Floor 2"), ("100 Oak Road", "3rd Floor Unit 01-12")),
        (("100 Oak Road", "Suite C850"), ("100 Oak Road", "Bldg C Suite 850"), ("100 Oak Road", "Tower C Ste 600-851")),
        (
            ("100 Oak Road", "Suite A700"),
            ("100 Oak Road", "Room A700 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit A600-A851"),
        ),
        (
            ("100 Oak Road", "Bldg C Suite 850"),
            ("100 Oak Road", "Bldg C Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit C849-C851"),
        ),
        (
            ("100 Oak Road", "Bldg C Suite 850"),
            ("100 Oak Road", "Bldg C Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit C850/C851"),
        ),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    huge_digits = "9" * 4500
    huge_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", f"Suite {huge_digits}-1"),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 100"),
    ]
    assert len(collapse_same_site_addresses(huge_rows, npi=NPI_SYNTH)[0]) == 2


def test_bidirectional_shorthand_and_symmetric_qualifiers():
    """Enforce bidirectional shorthand projections, container-residue numeric joins, and symmetric compact qualifiers."""
    for trio_specs in (
        (
            ("100 Oak Road", "Suite C850"),
            ("100 Oak Road", "Room C850 Floor 2"),
            ("100 Oak Road", "3rd Floor Bldg C Unit 850 East Tower"),
        ),
        (
            ("100 Oak Road", "Suite C850"),
            ("100 Oak Road", "Room C850 Floor 2"),
            ("100 Oak Road", "3rd Floor Bldg C Unit 849-851"),
        ),
        (
            ("100 Oak Road", "Bldg A Suite 321"),
            ("100 Oak Road", "Bldg A Room 321 Floor 2"),
            ("100 Oak Road", "3rd Floor Suite 3-21"),
        ),
        (("100 Oak Road", "Bldg A Suite 3-21"), ("100 Oak Road", "Bldg A Suite 321"), ("100 Oak Road", "BldgA Ste 3")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Bldg 3 No 21", "100 Oak Road")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 East Wing"), ("100 Oak Road", "Room 100 WingWest")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 FloorThree")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 EleventhFl")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 FlrB")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 FlrThree")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 FlrGround")),
        (("100 Oak Road", "Suite 100"), ("100 Oak Road", "Unit 100 Floor 2"), ("100 Oak Road", "Room 100 LvlThird")),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3


def test_container_pairs_spaced_compounds_and_ambiguous_unqualified_rows():
    """Guard both container-pair components, spaced compounds, wide ascending ranges, and explicit ambiguity."""
    for trio_specs in (
        (("100 Oak Road", "Bldg 2-104"), ("100 Oak Road", "Bldg 2 Suite 104"), ("100 Oak Road", "Suite 1-3")),
        (
            ("100 Oak Road", "Suite 850"),
            ("100 Oak Road", "Room 850 Floor 2"),
            ("100 Oak Road", "3rd Floor Unit 1-999999"),
        ),
        (
            ("100 Oak Road", "Suite C850"),
            ("100 Oak Road", "Bldg C Suite 850"),
            ("100 Oak Road", "Tower C Ste 851 / 850"),
        ),
        (("100 Oak Road", "Bldg A Suite 3-21"), ("100 Oak Road", "Bldg A Suite 321"), ("BldgA No 3", "100 Oak Road")),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    bare_wide_rows = [_row(SITE_1, SITE_1, "100 Oak Road", ""), _row(AK_1B, SITE_1, "100 Oak Road", "Suite 1-999999")]
    assert len(collapse_same_site_addresses(bare_wide_rows, npi=NPI_SYNTH)[0]) == 2

    quad_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Bldg 3 Suite 21", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Bldg 3 Room 21 Floor 2", score=92),
        _row(AK_1C, SITE_1, "100 Oak Road", "3rd Floor Suite 3-21", score=92),
        _row(AK_1D, SITE_1, "100 Oak Road", "West Wing Suite 3-21", score=92),
    ]
    assert len(collapse_same_site_addresses(quad_rows, npi=NPI_SYNTH)[0]) == 4


def test_ascending_endpoint_provenance_glued_numbers_and_narrowed_ambiguity():
    """Enforce endpoint provenance, designator-bounded compounds, glued number markers, and narrowed ambiguity."""
    for trio_specs in (
        (("100 Oak Road", "Bldg 2-104"), ("100 Oak Road", "Bldg 2 Suite 104"), ("100 Oak Road", "Suite 2-15")),
        (("100 Oak Road", "Suite C21"), ("100 Oak Road", "Bldg C Suite 21"), ("100 Oak Road", "Tower C Ste 1-21")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite 3-50")),
        (
            ("100 Oak Road", "Bldg A Suite 3-21"),
            ("100 Oak Road", "Bldg A Suite 321"),
            ("100 Oak Road", "BldgA Suite 3-50"),
        ),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Suite 5 & Suite 3", "100 Oak Road")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Suite 5 & Ste3", "100 Oak Road")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Suites 3 & 21", "100 Oak Road")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Suite 5 and 3", "100 Oak Road")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suites 3-50")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite Number3")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite No3")),
        (("100 Oak Road", "Bldg A Suite 3-21"), ("100 Oak Road", "Bldg A Suite 321"), ("BldgA No3", "100 Oak Road")),
        (("100 Oak Road", "Bldg A Suite 3-21"), ("100 Oak Road", "Bldg A Suite 321"), ("BldgA Num3", "100 Oak Road")),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    for pair_specs in (
        (("100 Oak Road", "Bldg 2-104"), ("100 Oak Road", "Bldg 2 Suite 104")),
        (("100 Oak Road", "Suite 2-104"), ("100 Oak Road", "Bldg 2 Suite 104")),
        (("100 Oak Road", "Suite C21"), ("100 Oak Road", "Bldg C Suite 21")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321")),
    ):
        pair_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B), pair_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(pair_rows, npi=NPI_SYNTH)[0]) == 1


def test_narrowed_read_explicit_and_rewritten_ambiguity_isolation():
    """Keep unqualified rows isolated on narrowed reads when either raw or rewritten aliases have conflicting qualifiers."""
    for narrowed_quad_specs in (
        (
            ("100 Oak Road", "Bldg 3 Suite 21"),
            ("100 Oak Road", "Bldg 3 Unit 21"),
            ("100 Oak Road", "Bldg 3 Room 21 Floor 2"),
            ("100 Oak Road", "3rd Floor Suite 3-21"),
        ),
        (
            ("100 Oak Road", "Suite 3-21"),
            ("100 Oak Road", "Unit 3-21"),
            ("100 Oak Road", "Room 321 Floor 2"),
            ("100 Oak Road", "3rd Floor Room 3-21"),
        ),
        (
            ("100 Oak Road", "Suite 3-21"),
            ("100 Oak Road", "Unit 3-21"),
            ("100 Oak Road", "Room 321 East Wing"),
            ("100 Oak Road", "West Wing Room 3-21"),
        ),
    ):
        narrowed_quad_rows = [
            _row(ak, SITE_1, l1, l2, score=92)
            for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C, AK_1D), narrowed_quad_specs, strict=True)
        ]
        assert (
            len(collapse_same_site_addresses(narrowed_quad_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 4
        )
    narrowed_clean_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Bldg 3 Suite 21", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Bldg 3 Unit 21", score=92),
    ]
    assert len(collapse_same_site_addresses(narrowed_clean_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 1


def test_multi_unit_site_guard_deglued_ranges_and_other_parts():
    """Disable speculative shorthands on multi-unit sites, deglue both range sides, and keep other-part vetoes."""
    for trio_specs in (
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite 2 through Suite 4")),
        (
            ("100 Oak Road", "Suite 3-21"),
            ("100 Oak Road", "Suite 321"),
            ("100 Oak Road", "Unit 3-21 and Unit 23-25"),
        ),
        (("100 Oak Road", "Suite C21"), ("100 Oak Road", "Bldg C Suite 21"), ("100 Oak Road", "Tower C Ste No1-No21")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite 500 Plaza 21")),
        (
            ("100 Oak Road", "Suite 3"),
            ("100 Oak Road", "Unit 3 Floor 2"),
            ("100 Oak Road", "3rd Floor Suite 2 through Suite 4"),
        ),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    deglued_quad_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite No3", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Unit No3", score=92),
        _row(AK_1C, SITE_1, "100 Oak Road", "Room 3 Floor 2", score=92),
        _row(AK_1D, SITE_1, "100 Oak Road", "3rd Floor Room No3", score=92),
    ]
    assert len(collapse_same_site_addresses(deglued_quad_rows, npi=NPI_SYNTH)[0]) == 4
    assert len(collapse_same_site_addresses(deglued_quad_rows, npi=NPI_SYNTH, allow_specificity_fold=False)[0]) == 4

    exact_with_multi_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Unit 100", score=92),
        _row(AK_1C, SITE_1, "100 Oak Road", "Suite 2 through Suite 4", score=92),
    ]
    assert len(collapse_same_site_addresses(exact_with_multi_rows, npi=NPI_SYNTH)[0]) == 2


def test_deglued_explicit_ranges_pass2_vetoes_and_placeholder_qualifiers():
    """Preserve negative evidence across glued explicit ranges, Pass-2 container promotions, and placeholder qualifiers."""
    for trio_specs in (
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("Suite No2 through No4", "100 Oak Road")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite two through four")),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Suite 2-thru-4")),
        (
            ("100 Oak Road", "Suite No3"),
            ("100 Oak Road", "Bldg A Unit No3 Floor 3"),
            ("100 Oak Road", "Room 3 Floor 2"),
        ),
        (
            ("100 Oak Road", "Suite No3"),
            ("100 Oak Road", "Bldg A Unit No3 East Wing"),
            ("100 Oak Road", "Room 3 West Wing"),
        ),
        (("100 Oak Road", "Suite 3-21"), ("100 Oak Road", "Suite 321"), ("100 Oak Road", "Unit 21 Floor TBD")),
        (
            ("100 Oak Road", "Suite C21"),
            ("100 Oak Road", "Bldg C Suite 21"),
            ("100 Oak Road", "Tower C Ste 21 Floor TBD"),
        ),
    ):
        trio_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B, AK_1C), trio_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    hidden_range_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 321", score=92),
    ]
    hidden_range_ambiguity_rows = [_row(AK_1C, SITE_1, "Suite No2 through No4", "100 Oak Road", score=34)]
    assert (
        len(
            collapse_same_site_addresses(hidden_range_rows, npi=NPI_SYNTH, ambiguity_rows=hidden_range_ambiguity_rows)[
                0
            ]
        )
        == 2
    )


def test_spaced_range_markers_and_mixed_placeholder_bare_guard():
    """Detect spaced/punctuated range markers and prevent bare rows from erasing mixed-placeholder units."""
    for range_line1 in (
        "Suite No. 2 through No. 4",
        "Suite #2 through #4",
        "Ste 2 - Ste 4",
        "Ste2 through 4",
        "Unit2 to 4",
        "Suite 2 - 25",
        "Suite 2 – 25",
    ):
        trio_rows = [
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21", score=92),
            _row(AK_1B, SITE_1, "100 Oak Road", "Suite 321", score=92),
            _row(AK_1C, SITE_1, range_line1, "100 Oak Road", score=92),
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    for mixed_placeholder_unit in ("Suite 100 Room TBD", "Bldg A Suite TBD", "Building 2 Suite 100 Room TBD"):
        mixed_rows = [
            _row(SITE_1, SITE_1, "100 Oak Road", "", score=92),
            _row(AK_1A, SITE_1, "100 Oak Road", mixed_placeholder_unit, score=92),
        ]
        assert len(collapse_same_site_addresses(mixed_rows, npi=NPI_SYNTH)[0]) == 2

    pure_placeholder_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road", "", score=92),
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite TBD", score=92),
    ]
    pure_collapsed_rows, _ = collapse_same_site_addresses(pure_placeholder_rows, npi=NPI_SYNTH)
    assert len(pure_collapsed_rows) == 1
    assert pure_collapsed_rows[0]["address_key"] == SITE_1


def test_unicode_dashes_and_letter_prefixed_verbal_ranges():
    """Keep unspaced Unicode dash ranges and letter-prefixed verbal ranges separate from shorthands."""
    for pair_specs in (
        (("100 Oak Road", "Suite 2—25"), ("100 Oak Road", "Suite 225")),
        (("100 Oak Road", "Suite 2–25"), ("100 Oak Road", "Suite 225")),
        (("100 Oak Road Office 2–25", ""), ("100 Oak Road", "Suite 225")),
        (("100 Oak Road Ofc 2—25", ""), ("100 Oak Road", "Suite 225")),
        (("100 Oak Road(Office 2–25)", ""), ("100 Oak Road", "Suite 225")),
        (("100 Oak Road-Office 2–25", ""), ("100 Oak Road", "Suite 225")),
        (("100 Oak Road", "Bldg 2–104"), ("100 Oak Road", "Bldg 2 Suite 104")),
        (("100 Oak Road", "Bldg 2—104"), ("100 Oak Road", "Bldg 2 Suite 104")),
    ):
        pair_rows = [
            _row(ak, SITE_1, l1, l2, score=92) for ak, (l1, l2) in zip((AK_1A, AK_1B), pair_specs, strict=True)
        ]
        assert len(collapse_same_site_addresses(pair_rows, npi=NPI_SYNTH)[0]) == 2

    for range_l1 in (
        "Suite A1 through A3",
        "Suite No. A1 – No. A3",
        "Suite A-1 – A-3",
        "Suite A-1 - A-3",
        "Suite A 1 – A 3",
        "Suite A 1- A 3",
        "Suite A 1 -A 3",
        "Suite A 1-A 3",
        "Suite A - 1 – A - 3",
        "Suite A–1 – A–3",
        "Suite 1-A – 3-A",
        "Suite 1 A – 3 A",
        "Suite 3-21 – 3-25",
    ):
        trio_rows = [
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite A2", score=92),
            _row(AK_1B, SITE_1, "100 Oak Road", "Bldg A Suite 2", score=92),
            _row(AK_1C, SITE_1, range_l1, "100 Oak Road", score=92),
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3


def test_facility_competing_evidence_and_excluded_network_guard():
    """Count facility rows as competing evidence only, never as positive targets, and guard exclusions."""
    from types import SimpleNamespace

    from api.npi_address_site_collapse import can_fold_site_specificity

    facility_by_field = {
        **_row(AK_1C, SITE_1, "100 Oak Road", "Suite 200", score=92),
        "type": "site",
        "entity_type": "facility_anchor",
    }
    bare_and_facility_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road", "", score=92),
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92),
        facility_by_field,
    ]
    assert len(collapse_same_site_addresses(bare_and_facility_rows, npi=NPI_SYNTH)[0]) == 3
    assert (
        len(
            collapse_same_site_addresses(bare_and_facility_rows[:2], npi=NPI_SYNTH, ambiguity_rows=[facility_by_field])[
                0
            ]
        )
        == 2
    )

    hidden_facility_by_field = {
        **_row(AK_1C, SITE_1, "100 Oak Road", "Bldg 2 Suite 104", score=34),
        "type": "site",
        "entity_type": "facility_anchor",
    }
    shorthand_pair_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Bldg 2-104", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 2-104", score=92),
    ]
    assert (
        len(
            collapse_same_site_addresses(shorthand_pair_rows, npi=NPI_SYNTH, ambiguity_rows=[hidden_facility_by_field])[
                0
            ]
        )
        == 2
    )

    assert can_fold_site_specificity(
        SimpleNamespace(network_ids=None, legacy_checksums=None, excluded_network_ids=None)
    )
    assert not can_fold_site_specificity(
        SimpleNamespace(network_ids=None, legacy_checksums=None, excluded_network_ids=(42,))
    )


def test_compound_building_evidence_and_compatible_shorthand_suppliers():
    """Require compatible family/qualifiers/score on positive shorthand targets and block multi-unit floor leaks."""
    for trio_units in (
        ("Suite 100", "Bldg B Suite 100", "Suite A100 & A102"),
        ("Suite 101", "Bldg B Suite 101", "Suite A100-A102"),
        ("Suite 3-21", "Suite 32-1", "Apt 321"),
        ("Suite 3-21 East Wing", "Suite 32-1 East Wing", "Suite 321 West Wing"),
    ):
        trio_rows = [
            _row(ak, SITE_1, "100 Oak Road", unit, score=92)
            for ak, unit in zip((AK_1A, AK_1B, AK_1C), trio_units, strict=True)
        ]
        assert len(collapse_same_site_addresses(trio_rows, npi=NPI_SYNTH)[0]) == 3

    score_bridge_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 32-1", score=92),
        _row(AK_1C, SITE_1, "100 Oak Road", "Suite 321", score=50),
    ]
    assert len(collapse_same_site_addresses(score_bridge_rows, npi=NPI_SYNTH)[0]) == 3

    multi_unit_floor_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Room 321 Floor 2", score=88, status="active"),
        _row(AK_1B, SITE_1, "100 Oak Road", "3rd Floor Room 3-21", score=88, status="active"),
        _row(AK_1C, SITE_1, "100 Oak Road", "Suite 3-21", score=88, status="unknown"),
        _row(AK_1D, SITE_1, "100 Oak Road", "Suite 100 Room TBD", score=88, status="active"),
    ]
    assert len(collapse_same_site_addresses(multi_unit_floor_rows, npi=NPI_SYNTH)[0]) == 4

    projected_floor_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Bldg A Room 321 Floor 2", score=92, status="active"),
        _row(AK_1B, SITE_1, "100 Oak Road", "3rd Floor Room 3-21", score=92, status="active"),
        _row(AK_1C, SITE_1, "100 Oak Road", "Suite 3-21", score=92, status="active"),
        _row(AK_1D, SITE_1, "100 Oak Road", "Suite 555-557", score=92, status="active"),
    ]
    assert len(collapse_same_site_addresses(projected_floor_rows, npi=NPI_SYNTH)[0]) == 4


def test_exact_key_variant_container_isolation():
    """Keep lower-scored exact-key container variants out of positive merges and block cross-tower folds."""
    supplier_hidden = _row(AK_1B, SITE_1, "100 Oak Road", "Suite 321 East Tower", score=34)
    supplier_visible_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21 East Tower", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 321", score=92),
    ]
    assert (
        len(collapse_same_site_addresses(supplier_visible_rows, npi=NPI_SYNTH, ambiguity_rows=[supplier_hidden])[0])
        == 2
    )
    source_hidden = _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21 East Tower", score=34)
    source_visible_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 3-21", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Suite 321 East Tower", score=92),
    ]
    assert len(collapse_same_site_addresses(source_visible_rows, npi=NPI_SYNTH, ambiguity_rows=[source_hidden])[0]) == 2

    tower_hidden = _row(SITE_1, SITE_1, "100 Oak Road", "East Tower", score=34)
    bare_vs_west_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road", "", score=92),
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100 West Tower", score=92),
    ]
    assert len(collapse_same_site_addresses(bare_vs_west_rows, npi=NPI_SYNTH, ambiguity_rows=[tower_hidden])[0]) == 2

    west_tower_hidden = _row(SITE_1, SITE_1, "100 Oak Road", "West Tower", score=34)
    bare_vs_plain_suite_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road", "", score=92),
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92),
    ]
    assert (
        len(
            collapse_same_site_addresses(
                bare_vs_plain_suite_rows, npi=NPI_SYNTH, ambiguity_rows=[tower_hidden, west_tower_hidden]
            )[0]
        )
        == 2
    )
    deduped_multi_tower_rows, _ = _dedupe_keyed_addresses(
        [
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100 East Tower", score=34, extra={"location_key": "loc-2"}),
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100 West Tower", score=34, extra={"location_key": "loc-3"}),
            _row(AK_1B, SITE_1, "100 Oak Road", "Floor 2", score=92, extra={"location_key": "loc-4"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_multi_tower_rows, npi=NPI_SYNTH)[0]) == 2

    clean_pair_rows = [
        _row(AK_1A, SITE_1, "100 Oak Road", "Building 2-104", score=92),
        _row(AK_1B, SITE_1, "100 Oak Road", "Building 2, Suite 104", score=92),
    ]
    assert len(collapse_same_site_addresses(clean_pair_rows, npi=NPI_SYNTH, ambiguity_rows=clean_pair_rows)[0]) == 1


def test_hidden_key_container_variants_and_target_base_requirement():
    """Keep hidden multi-variant keys symmetric and disallow hidden target variants from authorizing folds."""
    bare_with_hidden_tower_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road", "", score=92, extra={"location_key": "loc-1"}),
        _row(SITE_1, SITE_1, "100 Oak Road", "East Tower", score=34, extra={"location_key": "loc-2"}),
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92, extra={"location_key": "loc-3"}),
    ]
    deduped_plain_target, _ = _dedupe_keyed_addresses(bare_with_hidden_tower_rows)
    assert len(collapse_same_site_addresses(deduped_plain_target, npi=NPI_SYNTH)[0]) == 2
    deduped_hidden_target_variant, _ = _dedupe_keyed_addresses(
        [
            *bare_with_hidden_tower_rows,
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100 East Tower", score=34, extra={"location_key": "loc-4"}),
        ]
    )
    assert len(collapse_same_site_addresses(deduped_hidden_target_variant, npi=NPI_SYNTH)[0]) == 2

    visible_east_tower_rows = [
        _row(SITE_1, SITE_1, "100 Oak Road", "", score=92, extra={"location_key": "loc-5"}),
        _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100 East Tower", score=92, extra={"location_key": "loc-6"}),
    ]
    for hidden_variants in (
        (("Room 100 East Tower", 34), ("Room 100 West Tower", 33)),
        (("Room 100 East Tower", 34), ("Room 100", 33)),
        (("Room 100", 34), ("Room 100 East Tower", 33)),
        (("", 34), ("West Tower", 33)),
    ):
        hidden_key = AK_1C if hidden_variants[0][0] == "" else AK_1B
        hidden_deduped, _ = _dedupe_keyed_addresses(
            [
                _row(hidden_key, SITE_1, "100 Oak Road", unit_text, score=sc, extra={"location_key": f"loc-h{idx}"})
                for idx, (unit_text, sc) in enumerate(hidden_variants)
            ]
        )
        assert (
            len(
                collapse_same_site_addresses(
                    visible_east_tower_rows,
                    npi=NPI_SYNTH,
                    ambiguity_rows=[*visible_east_tower_rows, *hidden_deduped],
                )[0]
            )
            == 2
        )


def test_hidden_floor_and_wing_variant_symmetry():
    """Keep hidden floor/wing multi-variant keys symmetric and disallow hidden qualifiers from authorizing folds."""
    for qualifier in ("Floor 2", "East Wing"):
        visible_qualified_rows = [
            _row(SITE_1, SITE_1, "100 Oak Road", "", score=92, extra={"location_key": "loc-1"}),
            _row(AK_1A, SITE_1, "100 Oak Road", f"Suite 100 {qualifier}", score=92, extra={"location_key": "loc-2"}),
        ]
        hidden_mixed_rows, _ = _dedupe_keyed_addresses(
            [
                _row(AK_1B, SITE_1, "100 Oak Road", f"Room 100 {qualifier}", score=34, extra={"location_key": "loc-3"}),
                _row(AK_1B, SITE_1, "100 Oak Road", "Room 100", score=33, extra={"location_key": "loc-4"}),
            ]
        )
        assert (
            len(
                collapse_same_site_addresses(
                    visible_qualified_rows,
                    npi=NPI_SYNTH,
                    ambiguity_rows=[*visible_qualified_rows, *hidden_mixed_rows],
                )[0]
            )
            == 2
        )
        visible_plain_rows = [
            _row(SITE_1, SITE_1, "100 Oak Road", "", score=92, extra={"location_key": "loc-5"}),
            _row(AK_1A, SITE_1, "100 Oak Road", "Suite 100", score=92, extra={"location_key": "loc-6"}),
        ]
        pre_score_rows, _ = _dedupe_keyed_addresses(
            [
                *visible_plain_rows,
                _row(
                    AK_1A, SITE_1, "100 Oak Road", f"Suite 100 {qualifier}", score=33, extra={"location_key": "loc-7"}
                ),
                _row(AK_1B, SITE_1, "100 Oak Road", f"Room 100 {qualifier}", score=34, extra={"location_key": "loc-8"}),
            ]
        )
        assert (
            len(collapse_same_site_addresses(visible_plain_rows, npi=NPI_SYNTH, ambiguity_rows=pre_score_rows)[0]) == 2
        )
