# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct practitioner identity requires two independently retained, compatible claims."""

import sqlite3
import zlib
from contextlib import closing
from unittest.mock import AsyncMock

import pytest

from process import guardian_directory_sweep as sweep
from process.guardian_directory_normalization import GuardianPractitionerConflict
from process.guardian_directory_store import GuardianCapture
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from tests.test_guardian_directory_normalization import detail, family


def store_reply(capture, doc, *, overrides=None):
    key_map = {field: doc[field] for field in ("denMastId", "practiceId", "planType", "cardType")}
    key = canonical_json(key_map | (overrides or {}))
    capture.reserve("detail", key)
    capture.retain("detail", key, canonical_json(doc).encode())
    return key


def project(capture, key):
    doc = strict_json(capture.lookup("detail", key))
    resources = sweep._validated_detail(strict_json(key), doc, direct_bindings=capture.direct_people)
    capture.project(key, resources)
    return resources


@pytest.fixture
def pair():
    return detail(), detail(practiceId="other", ddsLastName="Second", npi="1000000004", networks="Second Network")


def legacy(db):
    capture = GuardianCapture(db, "edition", 42, fresh=True)
    db.execute("DROP TABLE guardian_direct_person")
    db.execute("PRAGMA user_version=2")
    return capture


def seeded_capture(db, pair):
    capture = legacy(db)
    first, second = pair
    project(capture, store_reply(capture, first))
    store_reply(capture, second)
    return GuardianCapture(db, "edition", 42, fresh=False)


def resource_map(db):
    return {(family_name, key): raw for family_name, key, raw in db.execute("SELECT * FROM resource")}


def queue_for(capture):
    async def cached(kind, fields):
        return strict_json(capture.lookup(kind, canonical_json(fields)))

    return sweep._DetailQueue(capture, cached, AsyncMock(), AsyncMock())


async def test_exact_direct_pair_updates_only_the_received_detail_and_survives_reopen(pair):
    _, second = pair
    with closing(sqlite3.connect(":memory:")) as db:
        restored = seeded_capture(db, pair)
        prior_map = resource_map(db)
        queue = queue_for(restored)
        await queue.capture_pending()
        assert not queue.held_masters_by_key and restored.projected_count() == 2
        current_map = resource_map(db)
        assert all(current_map.get(key) == raw for key, raw in prior_map.items())
        second_id = "guardian-npi-" + second["npi"]
        new_person = strict_json(current_map["Practitioner", second_id])
        assert {entry["value"] for entry in new_person["identifier"]} == {second["denMastId"], second["npi"]}
        new_roles = [
            strict_json(raw)
            for key, raw in current_map.items()
            if key[0] == "PractitionerRole" and key not in prior_map
        ]
        network = next(resource for resource in restored.iter_resources() if resource.get("name") == "Second Network")
        assert len(new_roles) == 1 and new_roles[0]["practitioner"]["reference"] == "Practitioner/" + second_id
        assert new_roles[0]["extension"][0]["valueReference"]["reference"] == "Organization/" + network["id"]
        reopened = GuardianCapture(db, "edition", 42, fresh=False)
        await queue_for(reopened).capture_pending()
        assert current_map == resource_map(db)
        later_key = store_reply(reopened, {**second, "practiceId": "additional", "planType": "other"})
        assert family(project(reopened, later_key), "Practitioner")[0]["id"] == second_id
        assert reopened.projected_count() == 3


@pytest.mark.parametrize(
    "changes",
    [
        {"npi": "", "practiceId": "missing"},
        {"ddsLastName": "different", "practiceId": "other-name"},
        {"denMastId": "unrelated"},
        {"denMastId": "0"},
    ],
)
def test_incompatible_later_direct_replies_are_held(pair, changes):
    _, second = pair
    with closing(sqlite3.connect(":memory:")) as db:
        capture = seeded_capture(db, pair)
        key = store_reply(capture, second | changes)
        with pytest.raises(GuardianPractitionerConflict, match="binding_conflict"):
            project(capture, key)


def test_sparse_nested_claim_under_a_reused_master_holds_the_entire_facility(pair):
    first, _ = pair
    with closing(sqlite3.connect(":memory:")) as db:
        capture = seeded_capture(db, pair)
        prior_map = resource_map(db)
        facility = detail(
            cardType="F",
            practiceId="roster-office",
            denMastId="parent",
            planType="test",
            providers=[{"denMastId": first["denMastId"], "ddsFirstName": first["ddsFirstName"]}],
        )
        facility_key = store_reply(capture, facility)
        with pytest.raises(GuardianPractitionerConflict, match="binding_conflict"):
            project(capture, facility_key)
        assert db.execute("SELECT status FROM request WHERE payload=?", (facility_key,)).fetchone() == ("received",)
        assert resource_map(db) == prior_map


@pytest.mark.parametrize("reverse", [False, True])
async def test_fresh_ambiguous_direct_pair_stays_held_in_either_arrival_order(pair, reverse):
    first, second = reversed(pair) if reverse else pair
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 42, fresh=True)
        project(capture, store_reply(capture, first))
        prior_map = resource_map(db)
        second_key = store_reply(capture, second)
        for current in (capture, GuardianCapture(db, "edition", 42, fresh=False)):
            queue = queue_for(current)
            await queue.capture_pending()
            assert second_key in queue.held_masters_by_key and not current.direct_people.by_npi
            assert current.projected_count() == 1 and resource_map(db) == prior_map


@pytest.mark.parametrize(
    "scenario",
    [
        "same_npi",
        "same_name",
        "no_npi",
        "missing_name",
        "wrong_echo",
        "third",
        "already_claimed_npi",
        "occupied_id",
        "unprojected_other_master",
    ],
)
def test_no_ambiguous_pair_is_registered(pair, scenario):
    first, second_map = pair
    with closing(sqlite3.connect(":memory:")) as db:
        capture = legacy(db)
        project(capture, store_reply(capture, first))
        override_map = None
        if scenario == "same_npi":
            second_map = dict(second_map, npi=first["npi"])
        if scenario == "same_name":
            second_map = dict(second_map, ddsLastName=first["ddsLastName"])
        if scenario == "no_npi":
            second_map = dict(second_map, npi="")
        if scenario == "missing_name":
            second_map = dict(second_map, ddsFirstName="", ddsMiddleName="Middle")
        if scenario == "wrong_echo":
            override_map = {"practiceId": "unconfirmed"}
        if scenario == "third":
            store_reply(capture, {**second_map, "practiceId": "third", "npi": "1999999992"})
        if scenario in {"already_claimed_npi", "unprojected_other_master"}:
            other = store_reply(capture, {**second_map, "denMastId": "different-master"})
            if scenario == "already_claimed_npi":
                project(capture, other)
        if scenario == "occupied_id":
            person_map = {"resourceType": "Practitioner", "id": "guardian-npi-" + second_map["npi"], "identifier": []}
            capture._merge_resource(person_map)
        store_reply(capture, second_map, overrides=override_map)
        reopened = GuardianCapture(db, "edition", 42, fresh=False)
        assert not reopened.direct_people.by_npi


def test_malformed_unrelated_retained_json_does_not_hide_a_valid_pair(pair):
    first, second = pair
    with closing(sqlite3.connect(":memory:")) as db:
        capture = legacy(db)
        project(capture, store_reply(capture, first))
        store_reply(capture, second)
        key = store_reply(capture, {**first, "denMastId": "another-master"})
        db.execute("UPDATE request SET body=? WHERE payload=?", (zlib.compress(b"{"), key))
        db.commit()
        restored = GuardianCapture(db, "edition", 42, fresh=False)
        assert len(restored.direct_people.by_npi) == 2
        assert db.execute("SELECT status FROM request WHERE payload=?", (key,)).fetchone() == ("received",)


def test_invalid_compressed_bytes_abort_the_binding_migration(pair):
    first, _ = pair
    with closing(sqlite3.connect(":memory:")) as db:
        capture = legacy(db)
        key = store_reply(capture, first)
        db.execute("UPDATE request SET body=? WHERE payload=?", (b"invalid", key))
        db.commit()
        with pytest.raises(zlib.error):
            GuardianCapture(db, "edition", 42, fresh=False)
        assert db.execute("PRAGMA user_version").fetchone() == (2,)
