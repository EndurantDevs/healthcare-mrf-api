# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the Colorado DORA Socrata physician profile pipeline."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from api.provider_profile_states import COLORADO_SOURCE_KEY, _state_projection
from process import colorado_profile, socrata_profile_runner
from process.colorado_profile_rows import (
    AGENCY,
    COLORADO_SOCRATA_CONFIG,
    COVERAGE_SCOPE,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_colorado_provider,
    build_colorado_binding_context,
    normalize_co_bare_digits,
    normalize_co_typed_license,
    parse_co_degrees,
    parse_colorado_roster,
)
from process.colorado_profile_store import CATEGORIES
from process.colorado_profile_store import store as colorado_store
from process.massachusetts_profile import _hash
from process.provider_profile_source_store import _now

_EVIDENCE = {
    "run_id": "a" * 64,
    "artifact_id": "b" * 64,
    "source_url": ROSTER_URL,
    "downloaded_at": "2026-12-21T20:00:00+00:00",
    "content_sha256": "c" * 64,
    "page_count": 1,
    "page_hashes": ["d" * 64],
}


def _registry_row(npi: int, license_number: str, first_name: str, last_name: str, **overrides: Any) -> dict[str, Any]:
    taxonomy = str(overrides.pop("taxonomy", "207R00000X"))
    return {
        "npi": npi,
        "taxonomy_occurrence_checksum": int(overrides.pop("checksum", 1)),
        "license_number": license_number,
        "license_state": "CO",
        "taxonomy": taxonomy,
        "primary_taxonomy_switch": "Y",
        "joined_npi": npi,
        "entity_type_code": 1,
        "first_name": first_name,
        "middle_name": str(overrides.pop("middle_name", "")),
        "last_name": last_name,
        "suffix": str(overrides.pop("suffix", "")),
        "joined_taxonomy_code": taxonomy,
        "taxonomy_grouping": str(overrides.pop("grouping", "Allopathic & Osteopathic Physicians")),
    }


def _roster_row(**overrides: str) -> dict[str, str]:
    defaults_by_field = {
        "licensetype": "DR",
        "licensenumber": "41234",
        "licensestatusdescription": "Active",
        "firstname": "Jordan",
        "middlename": "A",
        "lastname": "Rivers",
        "suffix": "",
        "degrees": "~Medical Doctor",
        "specialty": "Internal Medicine",
        "licensefirstissuedate": "2010-05-01T00:00:00.000",
        "licenselastreneweddate": "2025-05-01T00:00:00.000",
        "licenseexpirationdate": "2027-04-30T00:00:00.000",
        "casenumber": "",
        "programaction": "",
        "disciplineeffectivedate": "",
        "disciplinecompletedate": "",
        "city": "Denver",
        "state": "CO",
        "mailzipcode": "80202",
    }
    return {**defaults_by_field, **overrides}


def test_normalize_colorado_licenses_and_degrees() -> None:
    """Normalize Colorado typed and bare-digit license strings and tilde-delimited degrees."""
    assert normalize_co_typed_license("DR.0068878") == "DR.0068878"
    assert normalize_co_typed_license("CDR.2146") == "CDR.0002146"
    assert normalize_co_typed_license("CO TL-1234") == "TL.0001234"
    assert normalize_co_typed_license("DRP 186") == "DRP.0000186"
    assert normalize_co_typed_license("RN.12345") is None
    assert normalize_co_bare_digits("43726") == "0043726"
    assert normalize_co_bare_digits("CO 43726") == "0043726"
    assert normalize_co_bare_digits("00000") is None
    assert parse_co_degrees("~Medical Doctor~Doctor of Osteopathy~Medical Doctor") == [
        "Medical Doctor",
        "Doctor of Osteopathy",
    ]


def test_parse_colorado_roster_filters_inactive_and_collapses_duplicate_cases() -> None:
    """Keep active physician types and collapse duplicate disciplinary case rows."""
    rows = [
        _roster_row(licensenumber="41234", casenumber="2019-101", programaction="Stipulation"),
        _roster_row(licensenumber="41234", casenumber="2021-202", programaction="Order"),
        _roster_row(licensenumber="55555", licensestatusdescription="Expired"),
        _roster_row(licensenumber="66666", licensestatusdescription="Transferred to Compact Physician"),
        _roster_row(licensetype="RN", licensenumber="77777"),
        _roster_row(licensetype="CDR", licensenumber="2146", licensestatusdescription="Active", specialty=""),
        _roster_row(licensetype="CDR", licensenumber="98", licensestatusdescription="Active", specialty=""),
    ]
    parsed = parse_colorado_roster(rows, evidence=_EVIDENCE)
    assert [entry["identity"]["license_number"] for entry in parsed] == [
        "CDR.0000098",
        "CDR.0002146",
        "DR.0041234",
    ]
    assert len(parsed[2]["originals"]) == 2
    assert COLORADO_SOCRATA_CONFIG.order_by.endswith(", :id")


def test_bind_colorado_typed_compact_and_training_licenses() -> None:
    """Bind compact DO and resident training licenses using typed license prefixes."""
    roster_rows = [
        _roster_row(
            licensetype="CDR",
            licensenumber="2146",
            firstname="Casey",
            lastname="Morgan",
            degrees="~Doctor of Osteopathy",
            specialty="Psychiatry",
        ),
        _roster_row(licensetype="TL", licensenumber="9876", firstname="Taylor", lastname="Reed", specialty=""),
    ]
    cohort = parse_colorado_roster(roster_rows, evidence=_EVIDENCE)
    snapshot_by_field = {
        "row_count": 2,
        "registry_rows": [
            _registry_row(1245319599, "CDR.0002146", "CASEY", "MORGAN"),
            _registry_row(
                1679576722, "TL.0009876", "TAYLOR", "REED", taxonomy="390200000X", grouping="Student, Health Care"
            ),
        ],
    }
    binding_context = build_colorado_binding_context(snapshot_by_field, cohort)
    snapshot_sha = _hash(snapshot_by_field)

    cdr_rec, cdr_facts = bind_colorado_provider(
        cohort[0],
        binding_context=binding_context,
        snapshot_sha256=snapshot_sha,
        roster_evidence=_EVIDENCE,
        row_number=1,
    )
    assert cdr_rec["matched_npi"] == 1245319599
    assert cdr_rec["profession_code"] == "DO"
    lic_fact = next(fact for fact in cdr_facts if fact["category"] == "licenses")
    spec_fact = next(fact for fact in cdr_facts if fact["category"] == "specialties")
    assert lic_fact["value_json"]["compact_license"] is True
    assert spec_fact["display"] == "Psychiatry"

    tl_rec, _ = bind_colorado_provider(
        cohort[1],
        binding_context=binding_context,
        snapshot_sha256=snapshot_sha,
        roster_evidence=_EVIDENCE,
        row_number=2,
    )
    assert tl_rec["matched_npi"] == 1679576722


def test_bind_colorado_bare_digit_fallback_and_withheld_actions() -> None:
    """Bind unique bare-digit DR licenses and keep conditional statuses out of public facts."""
    roster_rows = [
        _roster_row(
            licensetype="DR",
            licensenumber="41234",
            licensestatusdescription="Active - With Conditions",
            casenumber="2020-555",
            programaction="Monitoring Agreement",
            disciplineeffectivedate="03/06/2020",
        )
    ]
    cohort = parse_colorado_roster(roster_rows, evidence=_EVIDENCE)
    snapshot_by_field = {
        "row_count": 1,
        "registry_rows": [_registry_row(1234567893, "41234", "JORDAN", "RIVERS")],
    }
    binding_context = build_colorado_binding_context(snapshot_by_field, cohort)
    dr_rec, dr_facts = bind_colorado_provider(
        cohort[0],
        binding_context=binding_context,
        snapshot_sha256=_hash(snapshot_by_field),
        roster_evidence=_EVIDENCE,
        row_number=1,
    )
    assert dr_rec["matched_npi"] == 1234567893
    assert dr_rec["match_evidence"]["registry_binding"]["method"] == "co_bare_digit_unique_name"
    dr_lic = next(fact for fact in dr_facts if fact["category"] == "licenses")
    dr_act = next(fact for fact in dr_facts if fact["category"] == "regulatory_actions")
    assert dr_lic["value_json"]["status"] == "ACTIVE"
    assert "Conditions" not in dr_lic["display"]
    assert dr_act["sensitive"] is True and dr_act["public_default"] is False
    assert "Monitoring Agreement" in dr_act["display"]


def test_colorado_state_projection_hides_regulatory_actions_and_validates_public_facts() -> None:
    """Confirm state projection serves CO licenses and specialties while withholding actions."""
    roster_rows = [
        _roster_row(
            licensetype="DR",
            licensenumber="41234",
            licensestatusdescription="Active - Restricted",
            casenumber="2021-888",
            programaction="Restricted Practice",
        )
    ]
    cohort = parse_colorado_roster(roster_rows, evidence=_EVIDENCE)
    snapshot_by_field = {
        "row_count": 1,
        "registry_rows": [_registry_row(1234567893, "DR.41234", "JORDAN", "RIVERS")],
    }
    snapshot_sha = _hash(snapshot_by_field)
    binding_context = build_colorado_binding_context(snapshot_by_field, cohort)
    _, facts = bind_colorado_provider(
        cohort[0],
        binding_context=binding_context,
        snapshot_sha256=snapshot_sha,
        roster_evidence=_EVIDENCE,
        row_number=1,
    )
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": snapshot_sha,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "CO",
            "agency": AGENCY,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": snapshot_sha,
        },
    }
    fact_rows: list[Mapping[str, Any]] = [
        {
            **fact,
            "publication_source_key": COLORADO_SOURCE_KEY,
            "generation_id": _EVIDENCE["run_id"],
            "source_published_at": _now(),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "CO",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]
    projection = _state_projection(1234567893, fact_rows, source_key=COLORADO_SOURCE_KEY)
    assert projection is not None
    assert len(projection["categories"]["licenses"]["items"]) == 1
    assert len(projection["categories"]["specialties"]["items"]) == 1
    assert projection["categories"]["regulatory_actions"]["items"] == []


@pytest.mark.asyncio
async def test_colorado_runner_end_to_end_with_mocked_dependencies(monkeypatch, tmp_path) -> None:
    """Exercise the shared Socrata runner end-to-end for Colorado DORA."""
    persisted_records: list[dict[str, Any]] = []
    persisted_facts: list[dict[str, Any]] = []
    snapshot_by_field = {
        "row_count": 1,
        "registry_rows": [_registry_row(1234567893, "DR.41234", "JORDAN", "RIVERS")],
    }

    async def fake_capture(state_code, schema, progress):
        await progress(1, 1)
        return snapshot_by_field

    async def fake_acquire(directory, config, *, run_id, artifact_id, checkpoint):
        return [_roster_row()], {**_EVIDENCE, "run_id": run_id, "artifact_id": artifact_id}

    async def fake_upsert(model, rows, key):
        if model.__name__ == "ProviderProfileSourceRecord":
            persisted_records.extend(rows)
        elif model.__name__ == "ProviderProfileFact":
            persisted_facts.extend(rows)

    async def fake_noop(*args, **kwargs):
        return None

    async def fake_complete(ctx, task, run_row, metrics):
        return {"published": False, "run_id": run_row["run_id"], **metrics}

    monkeypatch.setenv("HLTHPRT_CO_DORA_ARTIFACT_ROOT", str(tmp_path / "co"))
    monkeypatch.setattr(socrata_profile_runner, "ensure_tables", fake_noop)
    monkeypatch.setattr(socrata_profile_runner, "capture_state_npi_snapshot", fake_capture)
    monkeypatch.setattr(socrata_profile_runner, "acquire_socrata_csv_pages", fake_acquire)
    monkeypatch.setattr(socrata_profile_runner, "_upsert_rows", fake_upsert)
    monkeypatch.setattr(socrata_profile_runner, "enqueue_live_progress", lambda **kw: None)
    monkeypatch.setattr(colorado_store, "read_publication", fake_noop)
    monkeypatch.setattr(colorado_store, "claim_run", fake_noop)
    monkeypatch.setattr(colorado_store, "update_run", fake_noop)
    monkeypatch.setattr(colorado_store, "retain_source_history", fake_noop)
    fake_completion = SimpleNamespace(reconcile_failed_control_runs=fake_noop, complete_run=fake_complete)
    monkeypatch.setattr(
        colorado_profile, "RUNNER_CONFIG", replace(colorado_profile.RUNNER_CONFIG, completion=fake_completion)
    )

    import_result = await colorado_profile.import_profiles({}, {"run_id": "ctrl-co-1", "max_providers": 5})
    assert import_result["responses"] == 1
    assert import_result["facts"] == 2
    assert len(persisted_records) == 1
    assert persisted_records[0]["matched_npi"] == 1234567893
    assert {fact["category"] for fact in persisted_facts} == {"licenses", "specialties"}
