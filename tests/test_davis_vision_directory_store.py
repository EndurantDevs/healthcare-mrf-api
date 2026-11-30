# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Davis Vision SQLite store state transitions, dedup, detail queue, and resource blocks."""

import sqlite3
from contextlib import closing

import pytest

from process.davis_vision_directory_store import DavisVisionCapture, is_initialized_capture, sanitize_search_row
from process.vsp_directory_contract import canonical_json
from tests.test_davis_vision_directory_normalization import make_synthetic_row


def test_store_dedup_interrupted_recovery_and_detail_queue(tmp_path):
    """Verify row dedup, interrupted send recovery, detail projection checks, and block streaming."""
    db_file = tmp_path / "capture.sqlite3"
    scope = canonical_json(
        ["davis-vision-directory-json-v1", '{"jurisdictions":["WY"],"off_plan_zip_sample_size":0,"version":1}']
    )
    dkey0 = canonical_json({"ProviderNumber": "50001", "ProviderAssociateNumber": "000"})
    dkey1 = canonical_json({"ProviderNumber": "50001", "ProviderAssociateNumber": "001"})
    families = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

    with closing(sqlite3.connect(db_file)) as conn:
        assert not is_initialized_capture(conn)
        cap = DavisVisionCapture(conn, scope, 100, is_fresh=True)
        row0 = sanitize_search_row(make_synthetic_row())
        row1 = sanitize_search_row(make_synthetic_row(ProviderAssociateNumber="001", FullName="JANE DOE", Title="OD"))
        cap.record_provider_rows([row0, row0, row1])
        assert cap.provider_row_count() == 2 and cap.detail_queue_counts()["pending"] == 2
        assert cap.has_provider_pair("50001", "000") and not cap.has_provider_pair("50001", "999")
        cap.reserve("detail", dkey0)
        cap.reserve("detail", dkey1)
        cap.store("detail", dkey0, b'{"ProviderNumber":"50001","ProviderAssociateNumber":"000"}')

    with closing(sqlite3.connect(db_file)) as conn:
        assert is_initialized_capture(conn)
        reopened = DavisVisionCapture(conn, scope, 100, is_fresh=False)
        counts = reopened.detail_queue_counts()
        assert counts["pending"] == 1 and counts["received"] == 1 and counts["sent"] == 0
        with pytest.raises(ValueError, match="request_outcome_unresolved"):
            reopened.summary(families)
        reopened.mark_detail_projected(dkey0)
        reopened.reserve("detail", dkey1)
        reopened.store("detail", dkey1, b'{"ProviderNumber":"50001","ProviderAssociateNumber":"001"}')
        with pytest.raises(ValueError, match="detail_unprojected"):
            reopened.summary(families)
        reopened.mark_detail_projected(dkey1)
        reopened.store_resource_blocks(
            [{"resourceType": "Organization", "id": "org-b"}, {"resourceType": "Location", "id": "loc-a"}]
        )
        summary = reopened.summary(families)
        assert summary["resource_counts"]["Location"] == 1 and summary["resource_counts"]["Organization"] == 1
        assert [resource_entry["resourceType"] for resource_entry in reopened.iter_resources()] == [
            "Location",
            "Organization",
        ]
