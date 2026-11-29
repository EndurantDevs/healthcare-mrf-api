# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify scoped, one-use recovery of an unresolved detail on the ordinary worker path."""

import gzip
import hashlib
import sqlite3
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import guardian_directory_capture as guardian
from process.guardian_directory_store import GuardianCapture
from process.guardian_directory_sweep import DetailRecovery, SearchPlan, _DetailQueue
from process.vsp_directory_contract import canonical_json


@pytest.fixture
def stopped_detail(tmp_path):
    """Prepare a charged detail and another untouched pending request."""
    root = "example-root"
    path = tmp_path / root / "capture.sqlite3"
    path.parent.mkdir()
    wire_map = {"cardType": "F", "planType": "EXAMPLE", "denMastId": "example-master", "practiceId": "example-site"}
    key = canonical_json(wire_map)
    scope = canonical_json([guardian.ADAPTER_ID, "example-edition"])
    with closing(sqlite3.connect(path)) as db:
        capture = GuardianCapture(db, scope, 10, fresh=True)
        capture.reserve("detail", key)
        capture.enqueue_details([{**wire_map, "practiceId": "second-site"}])
        capture.record_header_rejection("detail", key, "00000000-0000-4000-8000-000000000001", 200, "other", "absent")
    recovery = DetailRecovery(root, hashlib.sha256(key.encode()).hexdigest(), 1)
    plan = SearchPlan(tmp_path, (), 1, 10, "example-edition", (), 1, recovery)
    return plan, wire_map, key, path, scope


def _install_response(monkeypatch, wire_map, key, path, outcome):
    """Observe the committed charge at the point where the fixture returns a response."""
    detail_map = {
        **wire_map,
        "ddsPracticeName": "Example office",
        "address1": "1 Example St",
        "city": "Example",
        "state": "PA",
        "zip": "00000",
        "networks": "Example Network",
    }
    if outcome == "wrong-site":
        detail_map["practiceId"] = "different-site"
    raw = canonical_json(detail_map).encode()
    wire = gzip.compress(raw) if outcome == "gzip" else raw
    sent_ids = []

    async def chunks(_size):
        yield wire

    @asynccontextmanager
    async def reply(method, url, **options):
        assert method == "POST" and url == guardian._ENDPOINTS["detail"] and options["json"] == wire_map
        assert options["proxy"] == "https://proxy.test"
        assert options["headers"]["Accept-Encoding"] == "identity"
        sent_ids.append(options["headers"]["ga-request-id"])
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT attempts FROM edition").fetchone() == (2,)
            assert db.execute("SELECT status,body FROM request WHERE payload=?", (key,)).fetchone() == ("sent", None)
            assert db.execute("SELECT payload,charged_count FROM detail_recovery").fetchall() == [(key, 1)]
        media = "text/html" if outcome == "headers" else "application/json"
        header_map = {"Content-Type": media, "Retry-After": "30"}
        if outcome in ("gzip", "malformed-gzip"):
            header_map["Content-Encoding"] = "gzip"
        if outcome == "unknown-encoding":
            header_map["Content-Encoding"] = "br"
        yield SimpleNamespace(
            status=429 if outcome == "rate" else 200,
            content_type=media,
            headers=header_map,
            content_length=len(wire),
            content=SimpleNamespace(iter_chunked=chunks),
        )

    @asynccontextmanager
    async def client(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=reply)

    route = SimpleNamespace(proxy_id="example-route", request_options={"proxy": "https://proxy.test"})
    monkeypatch.setattr(guardian, "_selection", Mock(return_value=route))
    monkeypatch.setattr(guardian.aiohttp, "ClientSession", client)
    return raw, sent_ids


@pytest.mark.parametrize(
    ("outcome", "expected_error"),
    [
        ("valid", "guardian_detail_recovery_retained"),
        ("gzip", "guardian_detail_recovery_retained"),
        ("malformed-gzip", "provider_directory_response_gzip_invalid"),
        ("unknown-encoding", "guardian_response_content_invalid"),
        ("wrong-site", "guardian_detail_identity_changed"),
        ("headers", "guardian_response_content_invalid"),
        ("rate", None),
    ],
)
async def test_one_recovery_stops_before_other_work(stopped_detail, monkeypatch, outcome, expected_error):
    """Every admitted outcome consumes one charge, preserves the wire and fences a second run."""
    plan, wire_map, key, path, scope = stopped_detail
    raw, sent_ids = _install_response(monkeypatch, wire_map, key, path, outcome)
    binding = Mock()
    pause = AsyncMock()

    async def run(selected):
        """The isolated worker path must exit without yielding a publishable capture."""
        async with guardian.acquire_directory(
            selected,
            plan.recover_unresolved_detail.root_run_id,
            binding,
            require_retained=True,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=pause,
        ):
            pytest.fail("recovery entered publication")

    with pytest.raises(guardian.SourceProxyUnavailable if outcome == "rate" else ValueError, match=expected_error):
        await run(plan)
    with pytest.raises(ValueError, match="guardian_detail_recovery_unavailable"):
        await run(plan)

    with closing(sqlite3.connect(path)) as db:
        capture = GuardianCapture(db, scope, 10, fresh=False)
        assert len(sent_ids) == 1 and capture.attempt_count() == 2
        assert dict(db.execute("SELECT kind,amount FROM attempts")) == {"detail": 2}
        assert db.execute("SELECT count(*) FROM request WHERE status='pending'").fetchone() == (1,)
        assert capture.projected_count() == 0
        assert db.execute("SELECT count(*) FROM header_rejection").fetchone() == (
            1 + (expected_error == "guardian_response_content_invalid"),
        )
        if outcome == "rate":
            pause.assert_awaited_once()
        if outcome in ("rate", "headers", "malformed-gzip", "unknown-encoding"):
            assert db.execute("SELECT status,body FROM request WHERE payload=?", (key,)).fetchone() == ("sent", None)
        else:
            assert capture.lookup("detail", key) == raw
        if outcome in ("valid", "gzip"):
            ordinary = guardian.GuardianRequests(
                replace(plan, recover_unresolved_detail=None), capture, binding, AsyncMock(), AsyncMock(), None
            )
            queue = _DetailQueue(capture, ordinary, AsyncMock(), AsyncMock())
            await queue.run_batch(capture.received_detail_batch(1))
            assert capture.projected_count() == 1 and capture.attempt_count() == 2


async def test_stale_recovery_never_charges(stopped_detail):
    """Wrong roots, charges, digests and already-used requests cannot reserve an exchange."""
    plan, _, key, path, scope = stopped_detail
    recovery = plan.recover_unresolved_detail
    with pytest.raises(ValueError, match="guardian_detail_recovery_root_invalid"):
        async with guardian.acquire_directory(
            plan,
            "other-root",
            Mock(),
            require_retained=True,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
        ):
            pytest.fail("wrong root entered capture")
    with closing(sqlite3.connect(path)) as db:
        capture = GuardianCapture(db, scope, 1, fresh=False)
        for invalid in (replace(recovery, key_sha256="a" * 64), replace(recovery, charged_count=2)):
            with pytest.raises(ValueError, match="guardian_detail_recovery_unavailable"):
                capture.reserve_recovery("detail", key, invalid)
        with pytest.raises(ValueError, match="guardian_request_budget_exhausted"):
            capture.reserve_recovery("detail", key, recovery)
        assert capture.attempt_count() == 1 and not db.execute("SELECT 1 FROM detail_recovery").fetchall()
        capture.budget = 10
        capture.reserve_recovery("detail", key, recovery)
        with pytest.raises(ValueError, match="guardian_detail_recovery_unavailable"):
            capture.reserve_recovery("detail", key, replace(recovery, charged_count=2))
        assert capture.attempt_count() == 2
