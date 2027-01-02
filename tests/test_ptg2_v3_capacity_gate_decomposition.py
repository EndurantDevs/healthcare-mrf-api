"""Focused unit tests for decomposed capacity gate helpers and edge branches."""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from scripts.validation import ptg2_v3_capacity_gate as gate
from tests.test_ptg2_v3_capacity_gate import (
    TEST_TRUST,
    _evaluate,
    _evaluation_error,
    _gate_map,
    _record,
    _signed_record,
)


def _postgres_section() -> dict[str, Any]:
    return _record()["postgresql"]


def test_validate_postgresql_preserves_rejection_order_and_bounds() -> None:
    postgres_payload = _postgres_section()
    postgres_payload["load"]["started_at"] = "not-a-timestamp"
    postgres_payload["connections"] = "not-an-object"
    with pytest.raises(gate.EvidenceError) as conn_exc:
        gate._validate_postgresql({"postgresql": postgres_payload})
    assert (conn_exc.value.code, conn_exc.value.field) == ("invalid_type", "postgresql.connections")

    reversed_window = _postgres_section()
    reversed_window["load"]["started_at"] = reversed_window["load"]["ended_at"]
    with pytest.raises(gate.EvidenceError) as window_exc:
        gate._validate_postgresql({"postgresql": reversed_window})
    assert (window_exc.value.code, window_exc.value.field) == ("invalid_window", "postgresql.load.ended_at")

    bad_duration = _postgres_section()
    bad_duration["load"]["sample_seconds"] = 1
    with pytest.raises(gate.EvidenceError) as duration_exc:
        gate._validate_postgresql({"postgresql": bad_duration})
    assert (duration_exc.value.code, duration_exc.value.field) == (
        "inconsistent_evidence",
        "postgresql.load.sample_seconds",
    )

    excess_workers = _postgres_section()
    excess_workers["autovacuum"]["peak_workers"] = excess_workers["autovacuum"]["max_workers"] + 1
    with pytest.raises(gate.EvidenceError) as worker_exc:
        gate._validate_postgresql({"postgresql": excess_workers})
    assert (worker_exc.value.code, worker_exc.value.field) == (
        "inconsistent_evidence",
        "postgresql.autovacuum.peak_workers",
    )


def test_evaluate_evidence_handles_zero_scratch_and_gc_backlog_branches() -> None:
    signed = _signed_record(_record())
    issued_at = datetime.fromisoformat(signed["receipt"]["issued_at"].replace("Z", "+00:00"))
    verified_receipt = gate.verify_receipt(signed, trust=TEST_TRUST, now=issued_at)
    evidence = gate.validate_measurement(signed, trust=TEST_TRUST, receipt=verified_receipt)
    zero_scratch = gate.ScratchEvidence(
        capacity_bytes=100,
        baseline_used_bytes=60,
        reserve_bytes=40,
        configured_concurrent_unique_builds=2,
        measured_concurrent_unique_builds=2,
        measured_peak_incremental_bytes=10,
        cleanup_cycles=30,
        cleanup_failures=0,
    )
    scratch_metrics = gate._compute_scratch_capacity(replace(evidence, scratch=zero_scratch))
    assert scratch_metrics.usable_bytes == 0
    assert scratch_metrics.capacity_per_build_bytes == 0
    assert scratch_metrics.headroom_fraction is None

    zero_backlog_gc = gate.GcEvidence(
        window_hours=Decimal("24"),
        cycles_observed=24,
        executed_cycles=24,
        overlap_count=0,
        reference_recheck_failures=0,
        starting_backlog_bytes=100,
        starting_backlog_layouts=10,
        eligible_layouts=30,
        deleted_layouts=30,
        newly_eligible_bytes=100,
        deleted_bytes=200,
        ending_backlog_bytes=0,
        ending_backlog_layouts=0,
        max_backlog_bytes=1_000,
        max_clearance_hours=Decimal("24"),
    )
    zero_gc_metrics = gate._compute_gc_capacity(replace(evidence, gc=zero_backlog_gc))
    assert zero_gc_metrics.clearance_hours == Decimal(0)

    growing_backlog_gc = replace(zero_backlog_gc, newly_eligible_bytes=200, deleted_bytes=100, ending_backlog_bytes=500)
    growing_gc_metrics = gate._compute_gc_capacity(replace(evidence, gc=growing_backlog_gc))
    assert growing_gc_metrics.clearance_hours is None
    assert growing_gc_metrics.projected_backlog > 500


def test_evaluate_evidence_report_structure_and_direct_cli_write_example() -> None:
    report = _evaluate(_record())
    assert report["status"] == "pass"
    assert report["release"] is True
    assert report["exit_code"] == gate.EXIT_PASS
    assert len(report["gates"]) == 54
    assert all(_gate_map(report).values())
    assert set(report["metrics"].keys()) == {
        "end_to_end",
        "unique_build",
        "reuse",
        "candidate_audit",
        "monthly_capacity",
        "peak_arrival",
        "scratch",
        "postgresql",
        "storage",
        "gc",
        "api",
    }
    assert _evaluation_error({"schema_version": 7}, signed=True).code == "missing_field"

    script_path = Path("scripts/validation/ptg2_v3_capacity_gate.py")
    completed = subprocess.run(
        [sys.executable, str(script_path), "--write-example", "-"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == gate.EXIT_GATE_FAILURE
    example_doc = json.loads(completed.stdout)
    assert example_doc["release_evidence"] is False
    assert example_doc["schema_version"] == gate.SCHEMA_VERSION
