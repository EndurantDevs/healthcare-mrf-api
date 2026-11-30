# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Name-routed facility lookups preserve the original search identities and receipts."""

import json
import sqlite3
from contextlib import closing
from unittest.mock import AsyncMock

import pytest

from process import guardian_directory_normalization as normalization
from process import guardian_directory_sweep as sweep
from process.guardian_directory_reconcile import reconcile_retained_edition
from process.guardian_directory_store import GuardianCapture
from process.vsp_directory_contract import canonical_json


def _card(master="D1", practice="001", name="East & West + Café", **changes):
    return {
        "denMastId": master,
        "cardType": "F",
        "planType": "PPO",
        "practiceId": practice,
        "ddsPracticeName": name,
        "address1": "1 Example Rd",
        "suite": "",
        "address2": "",
        "city": "Example",
        "state": "PA",
        "zip": "00001",
        "latitude": 40,
        "longitude": -80,
        "distance": 0,
        **changes,
    }


def _observe(capture, *cards):
    return sweep._observe(capture, "scope", cards, (40, -80), 2)


def _response(card, **changes):
    return {**card, "practiceId": "", "networks": None, "providers": [], **changes}


def _project(capture, wire_map, reply):
    key = canonical_json(wire_map)
    resources = sweep._validated_detail(wire_map, reply, capture.facility_bindings(key))
    capture.reserve("detail", key)
    capture.retain("detail", key, canonical_json(reply).encode())
    capture.project(key, resources)
    return resources


@pytest.mark.parametrize("second_practice", ["001", "002"])
async def test_mismatched_facility_names_retain_both_lookups(second_practice):
    region = sweep.SearchRegion("PA", "00001", sweep.GeoTile(39.999, 40.001, -80.001, -79.999))
    rows = [_card(name="Example North"), _card(practice=second_practice, name="Example South")]
    request = AsyncMock(return_value={"redirect": False, "totalResults": 1, "providers": rows})
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 10, fresh=True)
        await sweep._sweep(capture, region, ("PPO", ""), region.tile, request, {})
        assert not capture.has_gaps()
        assert {json.loads(key)["practiceId"] for (key,) in capture.detail_batch("", 10)} == {
            "Example North",
            "Example South",
        }
        assert db.execute("SELECT count(*) FROM observation").fetchone()[0] >= 1
        assert db.execute("SELECT count(*) FROM circle").fetchone() == (1,)


@pytest.mark.parametrize("plan", ["PPO", "ELITE"])
def test_distinct_search_cards_can_share_one_facility_name_request(plan):
    """The named lookup posts the exact name and the unnamed lookup omits the field."""
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        named = _card(planType=plan)
        duplicate_card_map = {**named, "practiceId": "0"}
        unnamed_card_map = {**named, "ddsPracticeName": ""}
        wire_map = {"cardType": "F", "planType": plan, "denMastId": "D1"}
        counts, _ = _observe(capture, named, duplicate_card_map, unnamed_card_map)
        assert len(counts) == 2 and counts.total() == 3
        named_wire_map = {**wire_map, "practiceId": named["ddsPracticeName"]}
        assert {key for (key,) in capture.detail_batch("", 10)} == {
            canonical_json(wire_map),
            canonical_json(named_wire_map),
        }
        assert len(capture.facility_bindings(canonical_json(named_wire_map))) == 2
        _project(capture, wire_map, _response(unnamed_card_map))
        _project(capture, named_wire_map, _response(named, practiceId="001", networks="Example PPO"))
        resources = list(capture.iter_resources())
        office_map = next(resource for resource in resources if resource["id"].startswith("guardian-fac-office-"))
        assert all(len(resource["id"]) <= 64 for resource in resources)
        assert office_map["name"] == named["ddsPracticeName"]
        assert office_map["identifier"] == [
            {"system": "urn:guardian:directory:facility-master-id", "value": "D1"},
            {"system": "urn:guardian:directory:practice-id", "value": "001"},
        ]
        assert len([resource for resource in resources if resource["resourceType"] == "Location"]) == 1
        assert (
            len(
                [
                    resource
                    for resource in resources
                    if resource["resourceType"] == "OrganizationAffiliation" and resource.get("network")
                ]
            )
            == 1
        )


def test_matching_facility_master_name_and_address_are_required():
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        card = _card()
        other = _card(master="D2", address1="2 Example Rd")
        _observe(capture, card, other)
        offices = []
        for source in (card, other):
            wire_map = {**sweep._detail_key(source), "practiceId": source["ddsPracticeName"]}
            witnesses = capture.facility_bindings(canonical_json(wire_map))
            for change in (
                {"cardType": "P"},
                {"planType": "MDC"},
                {"denMastId": "wrong"},
                {"ddsPracticeName": "Elsewhere"},
                {"practiceId": "999"},
                {"address1": "9 Other Rd"},
                {"suite": "B"},
            ):
                with pytest.raises(ValueError, match="identity_changed"):
                    sweep._validated_detail(wire_map, _response(source, **change), witnesses)
            resources = _project(capture, wire_map, _response(source, practiceId="001"))
            offices.append(next(resource["id"] for resource in resources if resource["resourceType"] == "Organization"))
        assert len(set(offices)) == 2
        _observe(capture, {**card, "suite": "C"})
        assert capture.ambiguous_facility_count() == 1
        assert list(capture.iter_resources())
        with pytest.raises(ValueError, match="lookup_coverage_incomplete"):
            capture.summary(("Organization",))


def test_migration_retains_legacy_responses_and_never_issues_legacy_wires():
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        card = _card(practice="0", name="")
        positive_card_map = {**card, "practiceId": "001"}
        unchanged = _card(master="D2", planType="MDC")
        numeric_name = _card(master="D3", practice="123", name="123")
        source_cards = (card, positive_card_map, unchanged, numeric_name)
        capture.reserve("search", "search")
        capture.retain("search", "search", canonical_json({"providers": source_cards}).encode())
        capture.enqueue_details([sweep._detail_key(source_card) for source_card in source_cards])
        old_key = canonical_json(sweep._detail_key(card))
        identical_key = canonical_json(sweep._detail_key(numeric_name))
        for key in (old_key, identical_key):
            capture.reserve("detail", key)
            capture.retain("detail", key, b'{"retained":true}')
        before = db.execute("SELECT body FROM request WHERE payload=?", (old_key,)).fetchone()
        db.execute("PRAGMA user_version=1")
        for _ in range(2):
            reopened = GuardianCapture(db, "edition", 100, fresh=False)
            statuses_by_key = dict(db.execute("SELECT payload,status FROM request WHERE kind='detail'"))
            assert (
                statuses_by_key[old_key]
                == statuses_by_key[canonical_json(sweep._detail_key(positive_card_map))]
                == "superseded"
            )
            assert db.execute("SELECT body FROM request WHERE payload=?", (old_key,)).fetchone() == before
            assert reopened.lookup("detail", identical_key) == b'{"retained":true}'
            assert reopened.attempt_count() == 3
            assert [json.loads(key) for (key,) in reopened.detail_batch("", 10)] == sorted(
                [
                    {"cardType": "F", "planType": "PPO", "denMastId": "D1"},
                    sweep._detail_key(unchanged),
                    sweep._detail_key(numeric_name),
                ],
                key=canonical_json,
            )
            with pytest.raises(ValueError, match="outcome_unresolved"):
                reopened.reserve("detail", old_key)


def test_browser_parameter_stringification_and_optional_returned_practice():
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        card = _card(master=12, practice=14, name="")
        _observe(capture, card)
        wire_map = {"cardType": "F", "planType": "PPO", "denMastId": "12"}
        bindings = capture.facility_bindings(canonical_json(wire_map))
        omitted_map = _response(card)
        del omitted_map["practiceId"]
        for detail in (
            omitted_map,
            {**omitted_map, "practiceId": None},
            _response(card),
            _response(card, practiceId=14),
        ):
            resources = sweep._validated_detail(wire_map, detail, bindings)
            assert any(row["resourceType"] == "Location" for row in resources)
        for change in ({"denMastId": "012"}, {"practiceId": "014"}, {"practiceId": False}):
            with pytest.raises(ValueError, match="identity_changed"):
                sweep._validated_detail(wire_map, _response(card, **change), bindings)


def test_migration_rejects_an_already_projected_unchanged_lookup():
    """A previously projected office retains its original resource identities on rollback."""
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        card = _card(master="D3", practice="123", name="123")
        fields = sweep._detail_key(card)
        key = canonical_json(fields)
        reply = _response(card, practiceId="123", networks="Example PPO")
        body = canonical_json(reply).encode()
        capture.reserve("search", "search")
        capture.retain("search", "search", canonical_json({"providers": [card]}).encode())
        capture.reserve("detail", key)
        capture.retain("detail", key, body)
        capture.project(key, sweep._validated_detail(fields, reply))
        prior_resources = list(capture.iter_resources())
        db.execute("PRAGMA user_version=1")
        with pytest.raises(ValueError, match="legacy_outcome_unresolved"):
            GuardianCapture(db, "edition", 100, fresh=False)
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert not db.execute("SELECT 1 FROM facility_card").fetchone()
        assert capture.lookup("detail", key) == body and capture.projected_count() == 1
        assert capture.attempt_count() == 2 and list(capture.iter_resources()) == prior_resources


def test_facility_detail_may_omit_observed_address2_when_unambiguous():
    """A facility detail omitting address2 still binds when all other address parts match unambiguously."""
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        unnamed_card_map = _card(master="D10", practice="0", name="", address2="Unit 1")
        named_zero_card_map = _card(
            master="D11", practice="0", name="Example Clinic", address2="Building A", suite="Ste 10"
        )
        named_card_map = {**named_zero_card_map, "practiceId": "420"}
        _observe(capture, unnamed_card_map, named_zero_card_map, named_card_map)

        unnamed_wire_map = {"cardType": "F", "planType": "PPO", "denMastId": "D10"}
        named_wire_map = {"cardType": "F", "planType": "PPO", "denMastId": "D11", "practiceId": "Example Clinic"}

        unnamed_resources = _project(capture, unnamed_wire_map, _response(unnamed_card_map, address2=None))
        assert any(resource["resourceType"] == "Location" for resource in unnamed_resources)

        named_bindings = capture.facility_bindings(canonical_json(named_wire_map))
        for bad_change in ({"address2": "Unit 9"}, {"suite": ""}, {"address1": "9 Other Rd"}):
            with pytest.raises(ValueError, match="identity_changed"):
                sweep._validated_detail(named_wire_map, _response(named_card_map, **bad_change), named_bindings)

        named_resources = _project(
            capture, named_wire_map, _response(named_card_map, practiceId="420", address2=None, networks="Example PPO")
        )
        office = next(resource for resource in named_resources if resource["resourceType"] == "Organization")
        assert office["name"] == "Example Clinic"

        _observe(capture, {**unnamed_card_map, "address2": "Unit 2"})
        ambiguous_bindings = capture.facility_bindings(canonical_json(unnamed_wire_map))
        with pytest.raises(ValueError, match="identity_changed"):
            sweep._validated_detail(unnamed_wire_map, _response(unnamed_card_map, address2=None), ambiguous_bindings)


def test_resource_id_generator_enforces_fhir_max_length():
    """Generated Guardian logical IDs never exceed the 64-character FHIR limit."""
    short_id = normalization._id("fac-office", "site-1")
    assert short_id.startswith("guardian-fac-office-") and len(short_id) == 60
    with pytest.raises(ValueError, match="guardian_resource_id_too_long"):
        normalization._id("facility-office", "site-1")


def _populate_legacy_v4_capture(legacy_db, expected_resources):
    legacy_capture = GuardianCapture(legacy_db, "edition", 100, fresh=True)
    fresh_office = next(
        resource for resource in expected_resources if resource["id"].startswith("guardian-fac-office-")
    )
    legacy_org_id = fresh_office["id"].replace("guardian-fac-office-", "guardian-facility-office-", 1)
    assert len(legacy_org_id) == 65
    for resource in expected_resources:
        if resource["resourceType"] == "Organization" and resource["id"] == fresh_office["id"]:
            legacy_resource_map = {**resource, "id": legacy_org_id}
        elif (
            resource["resourceType"] == "OrganizationAffiliation"
            and resource["participatingOrganization"]["reference"] == "Organization/" + fresh_office["id"]
        ):
            site_id = resource["location"][0]["reference"].removeprefix("Location/")
            networks = resource.get("network")
            network_id = networks[0]["reference"].removeprefix("Organization/") if networks else None
            legacy_aff_id = normalization._id("aff", legacy_org_id, site_id, network_id)
            legacy_resource_map = {
                **resource,
                "id": legacy_aff_id,
                "participatingOrganization": {"reference": "Organization/" + legacy_org_id},
            }
        else:
            legacy_resource_map = resource
        legacy_db.execute(
            "INSERT INTO resource VALUES (?,?,?)",
            (legacy_resource_map["resourceType"], legacy_resource_map["id"], canonical_json(legacy_resource_map)),
        )
    legacy_db.execute("PRAGMA user_version=4")
    legacy_db.commit()
    return legacy_capture


def test_v5_reconcile_migrates_legacy_facility_office_ids_atomically():
    """Reconciling a v4 capture shortens 65-char facility-office IDs to match fresh projection."""
    with closing(sqlite3.connect(":memory:")) as fresh_db, closing(sqlite3.connect(":memory:")) as legacy_db:
        fresh_capture = GuardianCapture(fresh_db, "edition", 100, fresh=True)
        card = _card(master="D20", practice="001", name="Example Dental")
        named_wire_map = {"cardType": "F", "planType": "PPO", "denMastId": "D20", "practiceId": card["ddsPracticeName"]}
        unnamed_wire_map = {"cardType": "F", "planType": "PPO", "denMastId": "D20"}
        _observe(fresh_capture, card, {**card, "ddsPracticeName": ""})
        _project(fresh_capture, unnamed_wire_map, _response({**card, "ddsPracticeName": ""}))
        _project(fresh_capture, named_wire_map, _response(card, practiceId="001", networks="Example PPO"))
        expected_resources = list(fresh_capture.iter_resources())
        legacy_capture = _populate_legacy_v4_capture(legacy_db, expected_resources)

        reconcile_retained_edition(legacy_capture)
        assert legacy_db.execute("PRAGMA user_version").fetchone() == (5,)
        assert list(legacy_capture.iter_resources()) == expected_resources
        reconcile_retained_edition(legacy_capture)
        assert list(legacy_capture.iter_resources()) == expected_resources


def test_v5_reconcile_rolls_back_on_tampered_legacy_affiliation():
    """A legacy affiliation whose ID does not match the canonical hash rolls back cleanly."""
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        legacy_org_id = "guardian-facility-office-" + ("a" * 40)
        legacy_org_map = {"resourceType": "Organization", "id": legacy_org_id, "name": "Clinic"}
        tampered_aff_map = {
            "resourceType": "OrganizationAffiliation",
            "id": "guardian-aff-" + ("b" * 40),
            "participatingOrganization": {"reference": "Organization/" + legacy_org_id},
            "location": [{"reference": "Location/guardian-facility-site-" + ("c" * 40)}],
        }
        with db:
            db.execute(
                "INSERT INTO resource VALUES ('Organization',?,?)", (legacy_org_id, canonical_json(legacy_org_map))
            )
            db.execute(
                "INSERT INTO resource VALUES ('OrganizationAffiliation',?,?)",
                (tampered_aff_map["id"], canonical_json(tampered_aff_map)),
            )
            db.execute("PRAGMA user_version=4")
        with pytest.raises(ValueError, match="guardian_resource_payload_conflict"):
            reconcile_retained_edition(capture)
        assert db.execute("PRAGMA user_version").fetchone() == (4,)
        assert db.execute("SELECT id FROM resource WHERE family='Organization'").fetchall() == [(legacy_org_id,)]


def test_v5_reconcile_rolls_back_mid_savepoint_and_retries_cleanly(monkeypatch):
    """A failure after migration writes begin rolls back all rows and user_version before retry."""
    with closing(sqlite3.connect(":memory:")) as fresh_db, closing(sqlite3.connect(":memory:")) as legacy_db:
        fresh_capture = GuardianCapture(fresh_db, "edition", 100, fresh=True)
        card = _card(master="D21", practice="002", name="Rollback Clinic")
        named_wire_map = {"cardType": "F", "planType": "PPO", "denMastId": "D21", "practiceId": card["ddsPracticeName"]}
        _observe(fresh_capture, card)
        _project(fresh_capture, named_wire_map, _response(card, practiceId="002", networks="Example PPO"))
        expected_resources = list(fresh_capture.iter_resources())
        legacy_capture = _populate_legacy_v4_capture(legacy_db, expected_resources)
        prior_rows = legacy_db.execute("SELECT family,id,payload FROM resource ORDER BY family,id").fetchall()

        real_merge = legacy_capture._merge_resource
        merged_ids = []

        def failing_merge(resource):
            merged_ids.append(resource["id"])
            if len(merged_ids) == 2:
                raise RuntimeError("injected_merge_failure")
            real_merge(resource)

        monkeypatch.setattr(legacy_capture, "_merge_resource", failing_merge)
        with pytest.raises(RuntimeError, match="injected_merge_failure"):
            reconcile_retained_edition(legacy_capture)
        assert legacy_db.execute("PRAGMA user_version").fetchone() == (4,)
        assert legacy_db.execute("SELECT family,id,payload FROM resource ORDER BY family,id").fetchall() == prior_rows

        monkeypatch.setattr(legacy_capture, "_merge_resource", real_merge)
        reconcile_retained_edition(legacy_capture)
        assert legacy_db.execute("PRAGMA user_version").fetchone() == (5,)
        assert list(legacy_capture.iter_resources()) == expected_resources
