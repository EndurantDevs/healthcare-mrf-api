# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the Washington State DOH Socrata physician profile importer."""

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
    STATE_SOURCE_KEYS,
    WASHINGTON_SOURCE_KEY,
    _state_projection,
    merge_state_profile_projection,
)
from process import control_lifecycle
from process import socrata_profile_runner as runner
from process import source_profile_result_archive as archive
from process import washington_profile as wa_profile
from process.washington_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    SCHEMA_VERSION,
    WASHINGTON_SOCRATA_CONFIG,
    bind_washington_provider,
    build_washington_binding_context,
    normalize_wa_bare_digits,
    normalize_wa_credential_key,
    normalize_wa_typed_license,
    parse_washington_roster,
)
from process.washington_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_ALT_NPI = 1000000012
SYNTHETIC_SNAPSHOT_SHA = "e" * 64


def _roster_evidence() -> dict[str, Any]:
    return {
        "run_id": "synthetic-wa-run",
        "artifact_id": "synthetic-wa-artifact",
        "source_url": "https://data.wa.gov/resource/qxh8-f4bd.csv?$limit=50000&$offset=0",
        "downloaded_at": "2026-12-21T00:00:00+00:00",
        "content_sha256": "a" * 64,
        "page_count": 1,
        "page_hashes": ["a" * 64],
    }


def _wa_row(**changes: Any) -> dict[str, str]:
    base_by_field = {
        "credentialnumber": "MD.MD.00013282",
        "lastname": "Example",
        "firstname": "Alex",
        "middlename": "Morgan",
        "credentialtype": "Physician And Surgeon License",
        "status": "Active",
        "birthyear": "1981",
        "ceduedate": "10/25/2027",
        "firstissuedate": "07/24/2018",
        "lastissuedate": "10/06/2025",
        "expirationdate": "10/25/2027",
        "actiontaken": "No",
    }
    return {**base_by_field, **{key: str(val) for key, val in changes.items()}}


def _wa_candidate(**changes: Any) -> dict[str, Any]:
    return {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 201,
        "license_number": "MD00013282",
        "license_state": "WA",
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


def _wa_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": WASHINGTON_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "WA",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": WASHINGTON_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 21, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "WA",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_normalize_wa_license_and_bare_digits():
    """Verify WA typed license normalization across IMLC, PORTABLE, DO/OP, and bare digits."""
    assert normalize_wa_credential_key("DO.OP.61591630-IMLC") == "DO.OP.61591630-IMLC"
    assert normalize_wa_credential_key("MD.MD.70059427.PORTABLE") == "MD.MD.70059427.PORTABLE"
    assert normalize_wa_typed_license("MD.MD.00013282") == "MD00013282"
    assert normalize_wa_typed_license("IMLC.MD.60820611") == "MD60820611"
    assert normalize_wa_typed_license("MD 13282") == "MD00013282"
    assert normalize_wa_typed_license("DO.OP.61591630-IMLC") == "OP61591630"
    assert normalize_wa_typed_license("DO 61591630") == "OP61591630"
    assert normalize_wa_typed_license("MDRE.ML.61663833") == "ML61663833"
    assert normalize_wa_typed_license("MD.MD.70059427.PORTABLE") == "MD70059427"
    assert normalize_wa_typed_license("MD00000000") is None
    assert normalize_wa_typed_license("0013874") is None
    assert normalize_wa_bare_digits("0013874") == "00013874"
    assert normalize_wa_bare_digits("60739164") == "60739164"
    assert normalize_wa_bare_digits("123") is None
    assert normalize_wa_bare_digits("00000000") is None


def test_parse_washington_roster_filters_active_physicians_and_preserves_suffix_keys():
    """Verify eligible WA physician/training filter and distinct .PORTABLE / -IMLC keys."""
    raw_rows = [
        _wa_row(credentialnumber="MD.MD.00013282"),
        _wa_row(
            credentialnumber="DO.OP.61591630-IMLC",
            credentialtype="Osteopathic Physician and Surgeon License Interstate Medical Licensure Compact",
        ),
        _wa_row(credentialnumber="MD.MD.70059427.PORTABLE"),
        _wa_row(credentialnumber="MD.MD.99999999", status="Expired"),
        _wa_row(credentialnumber="PA.PA.60000001", credentialtype="Physician Assistant License"),
    ]
    parsed = parse_washington_roster(raw_rows, evidence=_roster_evidence())
    assert [entry["identity"]["license_number"] for entry in parsed] == [
        "DO.OP.61591630-IMLC",
        "MD.MD.00013282",
        "MD.MD.70059427.PORTABLE",
    ]


def test_bind_wa_conditional_status_sanitizes_public_license_and_withholds_action():
    """Verify conditional status and actiontaken stay withheld while birthyear is never emitted."""
    evidence = _roster_evidence()
    parsed = parse_washington_roster(
        [_wa_row(status="Active On Probation", actiontaken="Yes", birthyear="1974")],
        evidence=evidence,
    )
    context = build_washington_binding_context({"registry_rows": [_wa_candidate()]}, parsed)
    source_record, facts = bind_washington_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert source_record["match_status"] == "deterministic"
    assert source_record["matched_npi"] == SYNTHETIC_NPI
    assert {fact["category"] for fact in facts} == {"licenses", "regulatory_actions"}
    license_fact = next(fact for fact in facts if fact["category"] == "licenses")
    assert license_fact["value_json"]["status"] == "ACTIVE"
    assert "probation" not in license_fact["display"].casefold()
    assert "birthyear" not in license_fact["source_json"]["raw_fields"]
    assert "actiontaken" not in license_fact["source_json"]["raw_fields"]
    action_fact = next(fact for fact in facts if fact["category"] == "regulatory_actions")
    assert action_fact["sensitive"] is True
    assert action_fact["public_default"] is False

    projection = _state_projection(
        SYNTHETIC_NPI, _wa_projection_rows(evidence["run_id"], facts), source_key=WASHINGTON_SOURCE_KEY
    )
    assert projection is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert len(composed["categories"]["licenses"]["items"]) == 1
    assert "probation" not in str(composed).casefold()
    assert "1974" not in str(composed)
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_bind_wa_bare_digit_tier2_fallback_and_residency_grouping():
    """Verify unique bare-digit Tier-2 fallback and Student, Health Care residency binding."""
    evidence = _roster_evidence()
    parsed = parse_washington_roster(
        [
            _wa_row(credentialnumber="MD.MD.00013874"),
            _wa_row(
                credentialnumber="MDRE.ML.61663833",
                credentialtype="Physician And Surgeon Residency Limited License",
                firstname="Taylor",
                middlename="",
                lastname="Resident",
            ),
        ],
        evidence=evidence,
    )
    bare_candidate = _wa_candidate(license_number="0013874")
    res_candidate = _wa_candidate(
        npi=SYNTHETIC_ALT_NPI,
        joined_npi=SYNTHETIC_ALT_NPI,
        license_number="ML 61663833",
        first_name="Taylor",
        middle_name="",
        last_name="Resident",
        taxonomy="390200000X",
        joined_taxonomy_code="390200000X",
        taxonomy_grouping="Student, Health Care",
    )
    context = build_washington_binding_context({"registry_rows": [bare_candidate, res_candidate]}, parsed)

    md_rec, _ = bind_washington_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert md_rec["match_status"] == "deterministic"
    assert md_rec["matched_npi"] == SYNTHETIC_NPI
    assert md_rec["match_evidence"]["registry_binding"]["method"] == "wa_bare_digit_unique_name"

    res_rec, _ = bind_washington_provider(
        parsed[1],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert res_rec["match_status"] == "deterministic"
    assert res_rec["matched_npi"] == SYNTHETIC_ALT_NPI


def test_washington_control_worker_archive_and_cli_registration():
    """Verify WA control-plane, worker-spec, lifecycle, archive, serving, and CLI wiring."""
    assert "washington-doh-profile" in control_imports._PROFILE_SOURCES
    assert "washington-doh-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "washington-doh-profile" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("washington-doh-profile") == "provider"
    assert any(spec.queue == "arq:WashingtonDOHProfile" for spec in control_workers._START_WORKERS)
    assert process.WashingtonDOHProfile.max_jobs == 1
    assert (
        control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.washington_profile"] == "washington-doh-profile"
    )
    assert archive.SOURCES["washington-doh-profile"] == ("washington-doh", SCHEMA_VERSION, "WA")
    assert WASHINGTON_SOURCE_KEY in STATE_SOURCE_KEYS
    assert "Physician And Surgeon License" in WASHINGTON_SOCRATA_CONFIG.where_clause
    assert wa_profile.washington_doh_profile.callback is not None
    with pytest.raises(click.UsageError):
        wa_profile.washington_doh_profile.callback()


async def _noop_async(*_args, **_kwargs) -> None:
    return None


async def _return_none_async(*_args, **_kwargs) -> None:
    return None


@pytest.mark.asyncio
async def test_washington_import_profiles_orchestrates_end_to_end(tmp_path: Path, monkeypatch):
    """Verify Washington import_profiles stages records, facts, and manifest through shared runner."""
    monkeypatch.setenv("HLTHPRT_WA_DOH_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(runner, "ensure_tables", _noop_async)
    monkeypatch.setattr(wa_profile.store, "read_publication", _return_none_async)
    monkeypatch.setattr(wa_profile.store, "claim_run", _noop_async)
    monkeypatch.setattr(wa_profile.store, "update_run", _noop_async)
    monkeypatch.setattr(wa_profile.store, "retain_source_history", _noop_async)
    monkeypatch.setattr(runner, "_emit_progress", lambda *args, **kwargs: None)

    captured_batches: list[tuple[int, int]] = []

    async def _fake_snapshot(state_code: str, schema: str, progress) -> dict[str, Any]:
        assert state_code == "WA"
        await progress(1, 1)
        return {
            "schema_version": "wa-nppes-retained-snapshot/v1",
            "coverage_scope": "all_current_literal_wa_license_occurrences",
            "source_schema": schema,
            "source_state": "WA",
            "row_count": 1,
            "registry_rows": [_wa_candidate()],
        }

    async def _fake_acquire(directory: Path, config, *, run_id: str, artifact_id: str, checkpoint=None):
        del directory, config
        if checkpoint is not None:
            await checkpoint()
        return [_wa_row()], {**_roster_evidence(), "run_id": run_id, "artifact_id": artifact_id}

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
        wa_profile,
        "RUNNER_CONFIG",
        replace(
            wa_profile.RUNNER_CONFIG,
            completion=SimpleNamespace(reconcile_failed_control_runs=_noop_async, complete_run=_fake_complete),
        ),
    )

    completed = await wa_profile.import_profiles({}, {"run_id": "run_wa_test", "max_providers": 1})
    assert completed["status"] == "completed"
    assert completed["metrics"]["responses"] == 1
    assert completed["metrics"]["facts"] == 1
    assert captured_batches == [(1, 1)]
