# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bind name-routed facility details to their original search cards."""

import zlib

from process.guardian_directory_normalization import _text
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json


def uses_facility_name(fields):
    """Return whether the finder routes this facility by its displayed practice name."""
    return fields.get("cardType") == "F" and fields.get("planType") in ("PPO", "ELITE")


def _address(fields):
    parts = tuple(_text(fields, field) for field in ("address1", "address2", "suite", "city", "state", "zip"))
    if not all((parts[0], *parts[3:])):
        raise ValueError("guardian_facility_address_missing")
    return canonical_json(parts)


def facility_observation(card, fields):
    """Keep the source card key separate from its exact publisher POST body."""
    name = card.get("ddsPracticeName")
    if not isinstance(name, str) or len(name) > 2048 or any(ord(char) < 32 for char in name):
        raise ValueError("guardian_facility_route_name_invalid")
    master = str(fields["denMastId"])
    if master in ("", "0", "-1"):
        raise ValueError("guardian_facility_master_missing")
    payload = {"cardType": "F", "planType": fields["planType"], "denMastId": master}
    if name:
        payload["practiceId"] = name
    return canonical_json(payload), canonical_json(fields), _address(card)


def register_facilities(db, observations):
    """Associate every observed address with the exact wire request."""
    for wire, card, address in observations:
        if db.execute("INSERT OR IGNORE INTO facility_card VALUES (?,?,?)", (wire, card, address)).rowcount:
            db.execute(
                "INSERT INTO request VALUES ('detail',?,'pending',NULL) ON CONFLICT(kind,payload) DO UPDATE "
                "SET status=CASE WHEN body IS NULL THEN 'pending' ELSE 'received' END WHERE status='superseded'",
                (wire,),
            )


def migrate_facilities(db):
    """Rebuild facility lookups from retained search bytes and preserve old request outcomes."""
    from process.guardian_directory_sweep import _detail_key

    db.execute(
        "CREATE TABLE IF NOT EXISTS facility_card(wire TEXT NOT NULL,card TEXT NOT NULL,address TEXT NOT NULL,"
        "PRIMARY KEY(wire,card,address)) WITHOUT ROWID"
    )
    db.execute("CREATE INDEX IF NOT EXISTS facility_source_card ON facility_card(card)")
    for (body,) in db.execute("SELECT body FROM request WHERE kind='search' AND body IS NOT NULL"):
        cards = strict_json(zlib.decompress(body)).get("providers") or ()
        register_facilities(
            db, (facility_observation(card, _detail_key(card)) for card in cards if uses_facility_name(card))
        )
    legacy = "kind='detail' AND payload IN (SELECT card FROM facility_card)"
    if db.execute("SELECT 1 FROM request WHERE " + legacy + " AND status IN ('projected','sent') LIMIT 1").fetchone():
        raise ValueError("guardian_facility_legacy_outcome_unresolved")
    db.execute(
        "UPDATE request SET status='superseded' WHERE "
        + legacy
        + " AND payload NOT IN (SELECT wire FROM facility_card) AND status IN ('received','pending')"
    )


def _matched_practices(bindings, returned_address):
    exact_practices = {
        str(strict_json(card)["practiceId"]) for card, address in bindings if address == returned_address
    }
    if exact_practices:
        return exact_practices
    returned_parts = strict_json(returned_address)
    if len(returned_parts) != 6 or returned_parts[1] != "":
        return set()
    matched_bindings = [
        (card, address)
        for card, address in bindings
        if len(parts := strict_json(address)) == 6 and parts[0] == returned_parts[0] and parts[2:] == returned_parts[2:]
    ]
    if len({address for _, address in matched_bindings}) != 1:
        return set()
    return {str(strict_json(card)["practiceId"]) for card, _ in matched_bindings}


def verify_facility(fields, detail, bindings):
    """Require the returned identity and full office address to match the observed lookup."""
    master = detail.get("denMastId")
    if (
        type(master) not in (int, str)
        or str(master) != fields["denMastId"]
        or any(detail.get(field) != fields[field] for field in ("cardType", "planType"))
    ):
        raise ValueError("guardian_detail_identity_changed")
    if fields.get("practiceId") and detail.get("ddsPracticeName") != fields["practiceId"]:
        raise ValueError("guardian_detail_identity_changed")
    returned_address = _address(detail)
    practices = _matched_practices(bindings, returned_address)
    practice = detail.get("practiceId")
    if not practices or (
        practice is not None and (type(practice) not in (int, str) or str(practice) not in {"", "0", *practices})
    ):
        raise ValueError("guardian_detail_identity_changed")
    return practices
