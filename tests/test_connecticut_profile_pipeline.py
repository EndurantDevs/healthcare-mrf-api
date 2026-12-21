# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the Connecticut Socrata physician and resident profile importer."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import click
import pytest

import process
from api import control_imports, control_workers
from api.provider_profile import compose_provider_profile
from api.provider_profile_states import (
    CONNECTICUT_SOURCE_KEY,
    STATE_SOURCE_KEYS,
    _state_projection,
    merge_state_profile_projection,
)
from process import connecticut_profile as ct_profile
from process import control_lifecycle
from process import socrata_profile_runner as runner
from process import source_profile_result_archive as archive
from process.connecticut_profile_rows import (
    AGENCY,
    CONNECTICUT_SOCRATA_CONFIG,
    COVERAGE_SCOPE,
    SCHEMA_VERSION,
    SUSPENDED_STATUS_REASON,
    bind_connecticut_provider,
    build_connecticut_binding_context,
    normalize_ct_full_code,
    normalize_ct_license_parts,
    parse_connecticut_roster,
    parse_ct_full_name,
)
from process.connecticut_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_RES_NPI = 1000000012
SYNTHETIC_SNAPSHOT_SHA = "f" * 64


def _roster_evidence() -> dict[str, Any]:
    return {
        "run_id": "synthetic-ct-run",
        "artifact_id": "synthetic-ct-artifact",
        "source_url": "https://data.ct.gov/resource/ngch-56tr.csv?$limit=50000&$offset=0",
        "downloaded_at": "2026-12-21T00:00:00+00:00",
        "content_sha256": "b" * 64,
        "page_count": 1,
        "page_hashes": ["b" * 64],
    }


def _ct_row(**changes: Any) -> dict[str, str]:
    base_by_field = {
        "credentialid": "1000101",
        "name": "ALEX M EXAMPLE, MD",
        "type": "INDIVIDUAL",
        "businessname": "",
        "dba": "",
        "fullcredentialcode": "1.050192",
        "credentialtype": "1",
        "credentialnumber": "50192",
        "credentialsubcategory": "",
        "credential": "Physician/Surgeon",
        "status": "ACTIVE",
        "statusreason": "CURRENT",
        "active": "1",
        "issuedate": "2011-08-01T00:00:00.000",
        "effectivedate": "2026-09-01T00:00:00.000",
        "expirationdate": "2027-08-31T00:00:00.000",
        "address": "100 EXAMPLE AVE STE 200",
        "city": "HARTFORD",
        "state": "CT",
        "zip": "06106",
        "recordrefreshedon": "2026-08-26T00:00:00.000",
    }
    return {**base_by_field, **{key: str(val) for key, val in changes.items()}}


def _ct_candidate(**changes: Any) -> dict[str, Any]:
    return {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 301,
        "license_number": "050192",
        "license_state": "CT",
        "taxonomy": "207R00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": SYNTHETIC_NPI,
        "entity_type_code": 1,
        "first_name": "Alex",
        "middle_name": "Morgan",
        "last_name": "Example",
        "suffix": "",
        "joined_taxonomy_code": "207R00000X",
        "taxonomy_grouping": "Allopathic & Osteopathic Physicians",
        **changes,
    }


def _ct_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": CONNECTICUT_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "CT",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": CONNECTICUT_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 21, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "CT",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_normalize_ct_license_and_single_string_name_parsing():
    """Verify CT license zero-padding, subcategory parsing, and degree/suffix stripping."""
    assert normalize_ct_full_code("1.000529-do") == "1.000529-DO"
    assert normalize_ct_license_parts("1.050192") == ("050192", None)
    assert normalize_ct_license_parts("50192") == ("050192", None)
    assert normalize_ct_license_parts("CT050192") == ("050192", None)
    assert normalize_ct_license_parts("1.000529-DO") == ("000529", "DO")
    assert normalize_ct_license_parts("1.077476-RES") == ("077476", "RES")
    assert normalize_ct_license_parts("000000") is None

    assert parse_ct_full_name("ALEX M EXAMPLE, MD, FACOG") == (["alex", "m", "example"], "")
    assert parse_ct_full_name("CASEY JORDAN DO") == (["casey", "jordan"], "")
    assert parse_ct_full_name("RILEY DE LA CRUZ JR.") == (["riley", "de", "la", "cruz"], "JR")
    assert parse_ct_full_name("MORGAN TAYLOR,") == (["morgan", "taylor"], "")
    from process.socrata_license_roster import parse_iso_or_mdy_date

    assert parse_iso_or_mdy_date("2024-02-29T00:00:00.000") == "2024-02-29"
    assert parse_iso_or_mdy_date("2024-02-30T00:00:00.000") is None


def test_parse_connecticut_roster_excludes_retired_and_non_individual_rows():
    """Verify CT roster parser excludes RETIRED status and business entities even when active=1."""
    raw_rows = [
        _ct_row(fullcredentialcode="1.050192", status="ACTIVE"),
        _ct_row(
            fullcredentialcode="1.000529-DO",
            credentialnumber="529",
            credentialsubcategory="DO",
            status="ACTIVE IN RENEWAL",
        ),
        _ct_row(fullcredentialcode="1.000530-DO", credentialnumber="530", status="RETIRED"),
        _ct_row(fullcredentialcode="1.050999", type="BUSINESS", status="ACTIVE"),
    ]
    parsed = parse_connecticut_roster(raw_rows, evidence=_roster_evidence())
    assert [entry["identity"]["license_number"] for entry in parsed] == ["1.000529-DO", "1.050192"]


def test_bind_ct_multi_word_surname_prior_discipline_and_department_location():
    """Verify token-sequence surname matching, department location flag, and withheld statusreason."""
    evidence = _roster_evidence()
    parsed = parse_connecticut_roster(
        [
            _ct_row(
                name="RILEY A DE LA CRUZ JR., MD",
                statusreason="PRIOR DISCIPLINE",
                address="DIVISION OF INFECTIOUS DISEASES",
            )
        ],
        evidence=evidence,
    )
    candidate = _ct_candidate(
        license_number="50192",
        first_name="Riley",
        middle_name="Anne",
        last_name="De La Cruz",
        suffix="Jr.",
    )
    context = build_connecticut_binding_context({"registry_rows": [candidate]}, parsed)
    source_record, facts = bind_connecticut_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert source_record["match_status"] == "deterministic"
    assert source_record["matched_npi"] == SYNTHETIC_NPI
    assert {fact["category"] for fact in facts} == {"licenses", "locations", "regulatory_actions"}
    location_fact = next(fact for fact in facts if fact["category"] == "locations")
    assert location_fact["value_json"]["address_quality_flags"] == ["department_or_facility_prefix"]
    license_fact = next(fact for fact in facts if fact["category"] == "licenses")
    assert "statusreason" not in license_fact["source_json"]["raw_fields"]
    action_fact = next(fact for fact in facts if fact["category"] == "regulatory_actions")
    assert action_fact["sensitive"] is True
    assert action_fact["public_default"] is False

    projection = _state_projection(
        SYNTHETIC_NPI, _ct_projection_rows(evidence["run_id"], facts), source_key=CONNECTICUT_SOURCE_KEY
    )
    assert projection is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert len(composed["categories"]["licenses"]["items"]) == 1
    assert "prior discipline" not in str(composed).casefold()
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_bind_ct_suspended_reason_suppresses_public_active_license_and_resident_binding():
    """Verify SUSPENDED - MAY NOT PRACTICE emits only withheld action and residents match Student grouping."""
    evidence = _roster_evidence()
    parsed = parse_connecticut_roster(
        [
            _ct_row(fullcredentialcode="1.050192", statusreason=SUSPENDED_STATUS_REASON),
            _ct_row(
                credentialid="1000202",
                name="TAYLOR RESIDENT",
                fullcredentialcode="1.077476-RES",
                credentialnumber="77476",
                credentialsubcategory="RES",
                credential="Resident Physician",
                status="ACTIVE",
                statusreason="CURRENT",
            ),
        ],
        evidence=evidence,
    )
    res_candidate = _ct_candidate(
        npi=SYNTHETIC_RES_NPI,
        joined_npi=SYNTHETIC_RES_NPI,
        license_number="077476",
        first_name="Taylor",
        middle_name="",
        last_name="Resident",
        taxonomy="390200000X",
        joined_taxonomy_code="390200000X",
        taxonomy_grouping="Student, Health Care",
    )
    context = build_connecticut_binding_context({"registry_rows": [_ct_candidate(), res_candidate]}, parsed)

    suspended_rec, suspended_facts = bind_connecticut_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert suspended_rec["match_status"] == "deterministic"
    assert [fact["category"] for fact in suspended_facts] == ["regulatory_actions"]
    assert suspended_facts[0]["sensitive"] is True
    assert suspended_facts[0]["public_default"] is False
    assert (
        _state_projection(
            SYNTHETIC_NPI, _ct_projection_rows(evidence["run_id"], suspended_facts), source_key=CONNECTICUT_SOURCE_KEY
        )
        is None
    )

    res_rec, res_facts = bind_connecticut_provider(
        parsed[1],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert res_rec["match_status"] == "deterministic"
    assert res_rec["matched_npi"] == SYNTHETIC_RES_NPI
    assert {fact["category"] for fact in res_facts} == {"licenses", "locations"}


def test_bind_ct_reconciles_conflicting_duplicate_occurrences():
    """Verify duplicate CT occurrences suppress public facts whenever any occurrence is suspended."""
    evidence = _roster_evidence()
    parsed = parse_connecticut_roster(
        [
            _ct_row(fullcredentialcode="1.050192", statusreason="CURRENT"),
            _ct_row(fullcredentialcode="1.050192", statusreason=SUSPENDED_STATUS_REASON),
        ],
        evidence=evidence,
    )
    assert len(parsed) == 1
    context = build_connecticut_binding_context({"registry_rows": [_ct_candidate()]}, parsed)
    _, facts = bind_connecticut_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert [fact["category"] for fact in facts] == ["regulatory_actions"]
    assert facts[0]["sensitive"] is True
    assert facts[0]["public_default"] is False


def test_socrata_store_rejects_response_shortfall_against_requested_licenses():
    """Verify Socrata store completion fails when responses fall short of requested_licenses."""
    run_by_field = {
        "source_manifest": {
            "control_run_id": "run_ct_shortfall",
            "expected_current_run_id": None,
            "max_providers": None,
            "resume_from": None,
            "categories": list(CATEGORIES),
            "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
            "snapshot_row_count": 10,
            "cohort_sha256": "a" * 64,
            "full_cohort_licenses": 10,
            "requested_licenses": 10,
            "source": {
                "source_key": CONNECTICUT_SOURCE_KEY,
                "source_kind": "state_regulator",
                "jurisdiction": "CT",
                "agency": AGENCY,
                "source_url": CONNECTICUT_SOCRATA_CONFIG.dataset_url,
                "coverage_scope": COVERAGE_SCOPE,
                "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
            },
        }
    }
    counts_by_field = {
        "retained_source_records": 8,
        "retained_facts": 16,
        "invalid_source_records": 0,
        "invalid_facts": 0,
        "foreign_artifacts": 0,
        "invalid_bundle_artifacts": 0,
        "invalid_bundle_records": 0,
        "duplicate_licenses": 0,
    }
    with pytest.raises(RuntimeError, match="connecticut_profile_retained_count_mismatch"):
        ct_profile.store._completion_metrics(
            run_by_field,
            {"acquisition_complete": True, "responses": 8, "facts": 16},
            counts_by_field,
        )


def test_connecticut_control_worker_archive_and_cli_registration():
    """Verify CT control-plane, worker-spec, lifecycle, archive, serving, and CLI wiring."""
    assert "connecticut-dcp-profile" in control_imports._PROFILE_SOURCES
    assert "connecticut-dcp-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "connecticut-dcp-profile" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("connecticut-dcp-profile") == "provider"
    assert any(spec.queue == "arq:ConnecticutDCPProfile" for spec in control_workers._START_WORKERS)
    assert process.ConnecticutDCPProfile.max_jobs == 1
    assert (
        control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.connecticut_profile"]
        == "connecticut-dcp-profile"
    )
    assert archive.SOURCES["connecticut-dcp-profile"] == ("connecticut-dcp", SCHEMA_VERSION, "CT")
    assert CONNECTICUT_SOURCE_KEY in STATE_SOURCE_KEYS
    assert "Physician/Surgeon" in CONNECTICUT_SOCRATA_CONFIG.where_clause
    assert ct_profile.connecticut_dcp_profile.callback is not None
    with pytest.raises(click.UsageError):
        ct_profile.connecticut_dcp_profile.callback()


async def _noop_async(*_args, **_kwargs) -> None:
    return None


async def _return_none_async(*_args, **_kwargs) -> None:
    return None


@pytest.mark.asyncio
async def test_connecticut_import_profiles_orchestrates_end_to_end(tmp_path: Path, monkeypatch):
    """Verify Connecticut import_profiles stages records, facts, and manifest through shared runner."""
    monkeypatch.setenv("HLTHPRT_CT_DCP_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(runner, "ensure_tables", _noop_async)
    monkeypatch.setattr(ct_profile.store, "read_publication", _return_none_async)
    monkeypatch.setattr(ct_profile.store, "claim_run", _noop_async)
    monkeypatch.setattr(ct_profile.store, "update_run", _noop_async)
    monkeypatch.setattr(ct_profile.store, "retain_source_history", _noop_async)
    monkeypatch.setattr(runner, "_emit_progress", lambda *args, **kwargs: None)

    captured_batches: list[tuple[int, int]] = []

    async def _fake_snapshot(state_code: str, schema: str, progress) -> dict[str, Any]:
        assert state_code == "CT"
        await progress(1, 1)
        return {
            "schema_version": "ct-nppes-retained-snapshot/v1",
            "coverage_scope": "all_current_literal_ct_license_occurrences",
            "source_schema": schema,
            "source_state": "CT",
            "row_count": 1,
            "registry_rows": [_ct_candidate()],
        }

    async def _fake_acquire(directory: Path, config, *, run_id: str, artifact_id: str, checkpoint=None):
        del directory, config
        if checkpoint is not None:
            await checkpoint()
        return [_ct_row()], {**_roster_evidence(), "run_id": run_id, "artifact_id": artifact_id}

    async def _fake_persist(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
        captured_batches.append((len(source_records), len(retained_facts)))

    async def _fake_complete(ctx, task, run_by_field, metrics_by_name) -> dict[str, Any]:
        del ctx, task
        return {"run_id": run_by_field["run_id"], "status": "completed", "metrics": metrics_by_name}

    monkeypatch.setattr(runner, "capture_state_npi_snapshot", _fake_snapshot)
    monkeypatch.setattr(runner, "acquire_socrata_csv_pages", _fake_acquire)
    monkeypatch.setattr(runner, "_persist_batch", _fake_persist)
    monkeypatch.setattr(runner, "_upsert_rows", _noop_async)
    monkeypatch.setattr(
        ct_profile,
        "RUNNER_CONFIG",
        replace(
            ct_profile.RUNNER_CONFIG,
            completion=SimpleNamespace(reconcile_failed_control_runs=_noop_async, complete_run=_fake_complete),
        ),
    )

    completed = await ct_profile.import_profiles({}, {"run_id": "run_ct_test", "max_providers": 1})
    assert completed["status"] == "completed"
    assert completed["metrics"]["responses"] == 1
    assert completed["metrics"]["facts"] == 2
    assert captured_batches == [(1, 2)]
