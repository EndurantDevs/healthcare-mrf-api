# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for names on address line 2 and for name/street lines in swapped order."""

from __future__ import annotations

import pytest

from process.ext import address_canon as canon


def _keys(line1, line2):
    return (
        canon.identity_key_v1(line1, line2, "Austin", "TX", "78701"),
        canon.premise_identity_key_v1(line1, line2, "Austin", "TX", "78701"),
    )


@pytest.mark.parametrize(
    ("line1", "line2", "same_as_line1", "same_as_line2"),
    [
        ("500 Oak Ave SE", "Example Medical Group West", "500 Oak Ave SE", None),
        ("300 S Lake Hwy", "EMG Example Medical Group North", "300 S Lake Hwy", None),
        ("123 Main Street", "Example Tower, Suite 760", "123 Main St", "Ste 760"),
        ("123 Main Street", "Suite 310 Example Building", "123 Main St", "Ste 310"),
        ("700 East Campus Center Dr", "3rd Floor Example Ctr Recp B", "700 E Campus Center Dr", "Fl 3"),
        ("770 Pine St Ste 290", "Attn: Billing Department", "770 Pine St", "Ste 290"),
        ("206 S Main St", "Box 596", "206 S Main St", None),
        ("206 S Main St", "Suite 110, PMB 204", "206 S Main St", "Ste 110 PMB 204"),
        # The unit value keeps its suffix when a name shares the line.
        ("100 Main St", "Example Tower, Suite 200-A", "100 Main St", "Suite 200-A"),
        ("100 Main St", "Example Tower, Suite 200 A", "100 Main St", "Suite 200-A"),
        ("100 Main St", "Apt 4-B Example Clinic", "100 Main St", "Apt 4B"),
        ("519 S. Elm Rd.", "2ND FLOOR-RADIOLOGY", "519 S Elm Rd", "Fl 2"),
        # A hyphenated unit value is kept whole.
        ("100 Main St", "Example Tower, Suite 200-AB", "100 Main St", "Suite 200-AB"),
        ("100 Main St", "Example Tower, Suite A-200", "100 Main St", "Suite A-200"),
        ("100 Main St", "Example Tower, Suite 12-140", "100 Main St", "Suite 12-140"),
        # A hyphen joins a unit value only when it touches both parts.
        ("100 Main St", "Example Center, Suite 200 -Radiology", "100 Main St", "Suite 200"),
        ("100 Main St", "Example Center, Suite 200- Radiology", "100 Main St", "Suite 200"),
        # The digits of a hyphenated value may come second.
        ("100 Main St", "Example Clinic, Bldg AB-12", "100 Main St", "Bldg AB-12"),
        # A floor number after a unit is the floor, not a unit suffix.
        ("100 Main St", "Example Center, Suite 5 2 Floor", "100 Main St", "Example Center, Suite 5 2nd Floor"),
        # The number sign belongs to the label before it.
        ("100 Main St", "Example Clinic, Apt #5", "100 Main St", "Apt 5"),
        ("206 S Main St", "PMB #204", "206 S Main St", "PMB 204"),
        # A street type before a number names the street.
        ("100 Highway 6", "Example Clinic", "100 Highway 6", None),
        # A street named by a direction has its type (``North Court``).
        ("2453 North Court", "Example Clinic", "2453 North Court", None),
        # A bare number before a name stays an unlabelled inline unit, as on one line.
        ("500 Oak Ave SE", "200 Example Medical Group West", "500 Oak Ave SE 200", None),
        # Line 1 is only a name: line 2 is the address.
        ("EXAMPLE-MART INC", "609 N 18th St", "609 N 18th St", None),
        ("Example St Mark Physician Partners", "2270 Maple Crossing Dr Ste 110", "2270 Maple Crossing Dr", "Ste 110"),
        # Line 1 is only a unit: it stays the unit of the address on line 2.
        ("Suite 5", "123 Main St", "123 Main St", "Suite 5"),
        ("5th Floor", "123 Main St", "123 Main St", "Fl 5"),
    ],
)
def test_line2_name_does_not_change_address_identity(line1, line2, same_as_line1, same_as_line2):
    assert _keys(line1, line2) == _keys(same_as_line1, same_as_line2)


def test_bare_number_before_name_shares_the_labelled_premise():
    named = canon.premise_identity_key_v1("500 Oak Ave SE", "200 Example Medical Group West", "Austin", "TX", "78701")
    assert named == canon.premise_identity_key_v1("500 Oak Ave SE", "Ste 200", "Austin", "TX", "78701")


@pytest.mark.parametrize(
    ("line1", "line2", "expected_street", "expected_unit"),
    [
        ("1505 Winding Way", "Dr", "1505windingwaydr", ""),
        ("1 Medical", "Center Dr", "1medicalctrdr", ""),
        ("100 Ranch Rd", "2222 Suite 100", "100rnchrd2222", "ste100"),
        ("7202 E. Example Dr", "Bldg. 1 Suite B", "7202eexampledr", "bldg1~steb"),
        ("100 County Rd", "12", "100countyrd12", ""),
        ("250 E Example", "2304 Abcd Wmn Hosp", "250eexample2304abcdwmnhosp", ""),
        ("One Campus Center Blvd", "100 Main St", "onecampusctrblvd100mainst", ""),
        ("Urb Las Lomas", "123 Calle 5", "urblaslomas123calle5", ""),
        ("123 Main St", "A", "123mainsta", ""),
        ("550 E 1400 N", "B", "550e1400nb", ""),
        ("123 Main St Ste 200", "Suite", "123mainst", "ste200"),
        # Without a street type on line 1, the words may be the rest of the street name.
        ("123 Martin", "Luther King Jr", "123martinlutherkingjr", ""),
        # Unit text the rule cannot read is not a name: the line stays as written.
        ("100 Main St", "Studio 3", "100mainststudio3", ""),
        ("100 Main St", "Example Clinic Bldg C", "100mainst", "bldgc"),
        ("100 Main St", "Suite 12 140", "100mainstsuite12140", ""),
        # The first word of a street is its name, never its type.
        ("100 Lake", "Michigan Drive", "100lkmichigandr", ""),
        ("100 Lake", "Michigan Drive NW", "100lkmichigandrnw", ""),
        ("100 St Charles", "Rock Road", "100stcharlesrockrd", ""),
    ],
)
def test_line2_that_may_continue_the_street_stays_joined(line1, line2, expected_street, expected_unit):
    assert canon.street_norm(line1, line2) == expected_street
    assert canon.unit_norm(line1, line2) == expected_unit


def test_replay_address_canon_v6_migration_metadata_and_no_new_functions():
    import importlib.util
    from pathlib import Path

    versions = Path(__file__).resolve().parent.parent / "alembic" / "versions"
    migration_path = versions / "20261211090000_replay_address_canon_v6_functions.py"
    spec = importlib.util.spec_from_file_location("_replay_v6_canon", migration_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.revision == "20261211090000_replay_address_canon_v6_functions"
    assert module.down_revision == "20261210040000_catalog_writer_generation"
    assert "CREATE FUNCTION" not in migration_path.read_text(encoding="utf-8").upper()
    foundation_sql = (versions / "20260611100000_address_canonical_foundation.py").read_text(encoding="utf-8")
    assert foundation_sql.count("CREATE OR REPLACE FUNCTION") == 33


def test_replay_address_canon_v7_migration_metadata_and_no_new_functions():
    import importlib.util
    from pathlib import Path

    versions = Path(__file__).resolve().parent.parent / "alembic" / "versions"
    migration_path = versions / "20261213020000_replay_address_canon_v7_and_evidence_alias_rules.py"
    spec = importlib.util.spec_from_file_location("_replay_v7_canon", migration_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.revision == "20261213020000_replay_address_canon_v7_and_evidence_alias_rules"
    assert "CREATE FUNCTION" not in migration_path.read_text(encoding="utf-8").upper()
    foundation_sql = (versions / "20260611100000_address_canonical_foundation.py").read_text(encoding="utf-8")
    assert foundation_sql.count("CREATE OR REPLACE FUNCTION") == 33
