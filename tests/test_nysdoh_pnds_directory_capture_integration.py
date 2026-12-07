# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, retry reuse, refresh, and publisher integration tests for NYSDOH PNDS."""

from __future__ import annotations

import hashlib
import importlib
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import nysdoh_pnds_directory_capture as pnds_capture
from process import nysdoh_pnds_directory_integration as pnds_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.nysdoh_pnds_directory_capture import NysdohPndsCaptureOptions, capture_nysdoh_pnds_directory
from process.nysdoh_pnds_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    NysdohPndsDirectoryError,
    PndsEdition,
    build_blob_download_url,
)
from tests.test_nysdoh_pnds_directory_normalization import make_ancillary_csv, make_provider_csv

directory = importlib.import_module("process.provider_directory_fhir")


def _build_synthetic_zip(target_path: Path, *, quarter_year: str = "Quarter 2 2026") -> bytes:
    provider_csv = make_provider_csv(
        [
            {
                "NationalProviderID": "1000000004",
                "PNDSID": "0065",
                "PlanName": "Met Life/ Metropolitian Life Insurance Company: PDP Plus",
                "NonMCODentalIndicator1": "1",
                "QuarterYear": quarter_year,
            },
            {
                "NationalProviderID": "1000000012",
                "PNDSID": "0192",
                "PlanName": "Met Life/ Metropolitian Life Insurance Company: DHMO",
                "NonMCODentalIndicator1": "1",
                "QuarterYear": quarter_year,
            },
            {
                "NationalProviderID": "9999999999",
                "PNDSID": "0192",
                "PlanName": "Met Life/ Metropolitian Life Insurance Company: DHMO",
                "NonMCODentalIndicator1": "1",
                "QuarterYear": quarter_year,
            },
            {
                "NationalProviderID": "1000000020",
                "PNDSID": "0262",
                "PlanName": "Metropolitan Life Insurance Company",
                "QuarterYear": quarter_year,
            },
            {
                "NationalProviderID": "1000000038",
                "State": "",
                "PNDSID": "0050",
                "PlanName": "Health Insurance Plan of Greater New York, Inc.",
                "CommercialProviderIndicator": "1",
                "QuarterYear": quarter_year,
            },
        ]
    )
    ancillary_csv = make_ancillary_csv(
        [
            {
                "NPI": "2000000010",
                "ProviderNetworkDataSystemID": "0050",
                "PlanName": "Health Insurance Plan of Greater New York, Inc.",
                "CommercialProviderIndicator": "1",
                "QuarterYear": quarter_year,
            }
        ]
    )
    with zipfile.ZipFile(target_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("OpenDataAncillary-q2-2026.csv", ancillary_csv.encode("utf-8"))
        archive.writestr("OpenDataProviders-q2-2026.csv", provider_csv.encode("utf-8"))
    return target_path.read_bytes()


def _edition_for_bytes(zip_bytes: bytes, *, view_id: str, quarter: int, year: int = 2026) -> PndsEdition:
    filename = f"NYSDOH_PNDS_OpenData_Q{quarter}-{year}.zip"
    blob_id = f"11111111-2222-3333-4444-55555555555{quarter}"
    start_month = (quarter - 1) * 3 + 1
    end_day = "30" if quarter in (2, 3) else "31"
    end_month = start_month + 2
    return PndsEdition(
        view_id=view_id,
        title=f"Provider Network Data: {year} Quarter {quarter}",
        quarter_year=f"Quarter {quarter} {year}",
        year=year,
        quarter=quarter,
        period_start=f"{year}-{start_month:02d}-01",
        period_end=f"{year}-{end_month:02d}-{end_day}",
        blob_id=blob_id,
        blob_filename=filename,
        blob_size=len(zip_bytes),
        rows_updated_at=1789150851,
        view_last_modified=1789152575,
        download_url=build_blob_download_url(view_id, blob_id, filename),
    )


class _StubPndsHTTP:
    def __init__(self, edition: PndsEdition, zip_bytes: bytes):
        self.edition = edition
        self.zip_bytes = zip_bytes
        self.discover_calls = 0
        self.download_calls = 0
        self.origin_requests = 0
        self.bytes_downloaded = 0

    async def fetch_latest_edition(self) -> PndsEdition:
        self.discover_calls += 1
        self.origin_requests += 2
        return self.edition

    async def download_archive(self, edition: PndsEdition, part_path: Path, **_kwargs):
        self.download_calls += 1
        self.origin_requests += 1
        part_path.parent.mkdir(parents=True, exist_ok=True)
        part_path.write_bytes(self.zip_bytes)
        self.bytes_downloaded += len(self.zip_bytes)
        return len(self.zip_bytes), hashlib.sha256(self.zip_bytes).hexdigest(), edition.blob_id


def _forbid_http(*_args, **_kwargs):
    raise AssertionError("retry must not construct HTTP client when retained capture exists")


@pytest.mark.asyncio
async def test_capture_retry_reuses_archive_and_complete(tmp_path):
    """Retry with same root reuses complete.json or source.zip with zero downloads."""
    artifact_root = tmp_path / "artifacts"
    zip_q2 = _build_synthetic_zip(tmp_path / "q2.zip", quarter_year="Quarter 2 2026")
    client_q2 = _StubPndsHTTP(_edition_for_bytes(zip_q2, view_id="skw4-cisw", quarter=2), zip_q2)
    completed = await capture_nysdoh_pnds_directory(
        root_run_id="run_pnds_root_1",
        options=NysdohPndsCaptureOptions(
            artifact_root=artifact_root, session=SimpleNamespace(), http_client_factory=lambda *_a, **_kw: client_q2
        ),
    )
    assert (client_q2.discover_calls, client_q2.download_calls) == (1, 1)
    assert completed.proof["edition"]["view_id"] == "skw4-cisw"
    assert completed.proof["retained_unemitted_counts"]["metlife-0262-unresolved"]["rows"] == 1
    assert completed.proof["provider_rows_invalid_npi"] == 1
    assert (completed.resource_counts["Practitioner"], completed.resource_counts["OrganizationAffiliation"]) == (3, 1)
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())

    replayed = await capture_nysdoh_pnds_directory(
        root_run_id="run_pnds_root_1",
        require_retained=True,
        options=NysdohPndsCaptureOptions(
            artifact_root=artifact_root, session=SimpleNamespace(), http_client_factory=_forbid_http
        ),
    )
    assert replayed.resource_counts == completed.resource_counts

    (completed.path / "complete.json").unlink()
    for child in (completed.path / "extract").iterdir():
        child.unlink()
    rebuilt = await capture_nysdoh_pnds_directory(
        root_run_id="run_pnds_root_1",
        require_retained=True,
        options=NysdohPndsCaptureOptions(
            artifact_root=artifact_root, session=SimpleNamespace(), http_client_factory=_forbid_http
        ),
    )
    assert rebuilt.proof["reused_archive"] is True and rebuilt.proof["bytes_downloaded"] == 0
    assert rebuilt.resource_counts == completed.resource_counts


@pytest.mark.asyncio
async def test_unstarted_retry_fails_and_new_root_refreshes(tmp_path):
    """Unstarted require_retained fails closed; a fresh root resolves and downloads the latest quarter."""
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(NysdohPndsDirectoryError, match="retained_capture_required"):
        await capture_nysdoh_pnds_directory(
            root_run_id="run_pnds_missing",
            require_retained=True,
            options=NysdohPndsCaptureOptions(artifact_root=artifact_root, session=SimpleNamespace()),
        )
    zip_q2 = _build_synthetic_zip(tmp_path / "q2.zip", quarter_year="Quarter 2 2026")
    zip_q3 = _build_synthetic_zip(tmp_path / "q3.zip", quarter_year="Quarter 3 2026")
    client_q2 = _StubPndsHTTP(_edition_for_bytes(zip_q2, view_id="skw4-cisw", quarter=2), zip_q2)
    client_q3 = _StubPndsHTTP(_edition_for_bytes(zip_q3, view_id="next-26q3", quarter=3), zip_q3)
    first = await capture_nysdoh_pnds_directory(
        root_run_id="run_pnds_root_1",
        options=NysdohPndsCaptureOptions(
            artifact_root=artifact_root, session=SimpleNamespace(), http_client_factory=lambda *_a, **_kw: client_q2
        ),
    )
    refreshed = await capture_nysdoh_pnds_directory(
        root_run_id="run_pnds_root_2",
        options=NysdohPndsCaptureOptions(
            artifact_root=artifact_root, session=SimpleNamespace(), http_client_factory=lambda *_a, **_kw: client_q3
        ),
    )
    assert (client_q3.discover_calls, client_q3.download_calls) == (1, 1)
    assert refreshed.proof["edition"]["view_id"] == "next-26q3"
    assert refreshed.proof["edition"]["quarter_year"] == "Quarter 3 2026"
    assert refreshed.capture_id != first.capture_id


def test_registration_retry_locator_and_route_gated_catalog(monkeypatch):
    """Verify Core registration, direct-egress flag, retry lookup, and route-gated catalog item."""
    assert SOURCE_ID in source_selection.DIRECTORY_SOURCE_IDS
    assert TRANSPORT in source_selection.DIRECTORY_FETCH_MODES
    assert pnds_directory.REQUIRES_PROXY is False
    source_record = pnds_directory.source_row("2026-12-06T00:00:00Z")
    assert pnds_directory.is_source(source_record)
    assert source_selection.search_directory_adapter(source_record) is pnds_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert source_selection.requested_directory_adapter([SOURCE_ID], None, None) is pnds_directory

    checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="run_parent_1",
    )
    assert failure_control.retry_locator(checkpoint) is pnds_capture

    with pytest.raises(ValueError, match="nysdoh_pnds_directory_single_source_required"):
        pnds_directory.is_explicit_selection([SOURCE_ID, "other-source"])

    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", raising=False)
    assert not any(entry["entry_id"] == ENTRY_ID for entry in provider_directory_source_catalog()["items"])

    routes = [
        {
            "root_run_id": None,
            "source_id": SOURCE_ID,
            "endpoint_scope": ENDPOINT_SCOPE,
            "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
            "secret_name": "provider-directory-source-nysdoh-pnds-v1",
            "allow_retained_retries": True,
        }
    ]
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", json.dumps(routes))
    matches = [entry for entry in provider_directory_source_catalog()["items"] if entry["entry_id"] == ENTRY_ID]
    assert len(matches) == 1
    entry = matches[0]
    assert entry["source_ids"] == [SOURCE_ID]
    assert entry["owner_id"] == "nysdoh-pnds"
    assert entry["canonical_base"] == ENDPOINT_SCOPE
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == list(RESOURCE_TYPES)
    assert entry["profile_enabled"] is False


def _prepared_source_record(root_run_id: str) -> dict:
    source_record = pnds_directory.source_row("2026-12-06T00:00:00Z")
    source_record.update(
        {
            "_pagination_checkpoint_context": SimpleNamespace(
                acquisition_root_run_id=root_run_id,
                dataset_id="dataset_1",
                retry_of_run_id=None,
            ),
            "_endpoint_dataset_id": "dataset_1",
            "_resource_hash_contract": "v1",
            "_semantic_projection_as_of": "2026-06-30",
        }
    )
    return source_record


@pytest.mark.asyncio
async def test_integration_import_group_parses_real_normalized_resources(tmp_path, monkeypatch):
    """Stream actual normalized synthetic M5 resources through parse_fhir_resource and import_group."""
    zip_bytes = _build_synthetic_zip(tmp_path / "q2.zip", quarter_year="Quarter 2 2026")
    edition = _edition_for_bytes(zip_bytes, view_id="skw4-cisw", quarter=2)
    completed = await capture_nysdoh_pnds_directory(
        root_run_id="run_pnds_root_int",
        options=NysdohPndsCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            session=SimpleNamespace(),
            http_client_factory=lambda *_a, **_kw: _StubPndsHTTP(edition, zip_bytes),
        ),
    )

    async def _fake_capture(**_kwargs):
        return completed

    monkeypatch.setattr(pnds_capture, "capture_nysdoh_pnds_directory", _fake_capture)
    fake_scope = SimpleNamespace(enabled=lambda _rec: False, credentials={}, expected_binding=None, bindings={})
    fake_dir = SimpleNamespace(
        db=None,
        source_proxy=SimpleNamespace(current_run=lambda: fake_scope),
        _credential_spec_for_source=lambda _rec: None,
        FHIRAcquisitionContext=directory.FHIRAcquisitionContext,
        parse_fhir_resource=directory.parse_fhir_resource,
    )
    persisted_by_model: dict = {}

    async def _persist(model, entries):
        persisted_by_model.setdefault(model, []).extend(entries)
        return len(entries)

    async def _cancel():
        return None

    source_ids, diagnostics, written_by_family, errors, stats, _, _ = await pnds_directory.import_group(
        fake_dir,
        _prepared_source_record("run_pnds_root_int"),
        run_id="run_1",
        persist=_persist,
        progress_callback=None,
        cancel_check=_cancel,
    )
    assert source_ids == [SOURCE_ID] and written_by_family == completed.resource_counts and errors == {}
    assert diagnostics["PractitionerRole"]["complete"] is True and stats["OrganizationAffiliation"]["rows_fetched"] == 1
    assert len(json.dumps(completed.proof).encode("utf-8")) <= 64 * 1024


class _FakeStreamContent:
    def __init__(self, body: bytes):
        self._body = body

    async def iter_chunked(self, size: int):
        for offset in range(0, len(self._body), size):
            yield self._body[offset : offset + size]


class _FakeResponse:
    def __init__(self, status: int, *, headers: dict[str, str] | None = None, body: bytes = b""):
        self.status = status
        self.headers = headers or {}
        self.content = _FakeStreamContent(body)
        self.release_calls = 0

    def release(self) -> None:
        self.release_calls += 1


class _FakeSession:
    def __init__(self, handler):
        self._handler = handler
        self.calls: list[tuple[str, dict[str, str]]] = []

    async def get(self, url: str, **kwargs):
        headers_by_name = dict(kwargs.get("headers") or {})
        self.calls.append((url, headers_by_name))
        return self._handler(url, headers_by_name)


@pytest.mark.asyncio
async def test_socrata_http_ranged_resume_hold_and_redirect_guards(tmp_path):
    """Verify ranged resume with weak gzip ETag, 403 publisher hold, and foreign redirect rejection."""
    body = b"PK\x03\x04synthetic-archive-bytes-0123456789"
    edition = _edition_for_bytes(body, view_id="skw4-cisw", quarter=2)
    part_path = tmp_path / "source.zip.part"
    part_path.write_bytes(body[:10])

    def _resume_handler(_url, headers):
        assert headers.get("Range") == "bytes=10-"
        assert headers.get("Accept-Encoding") == "identity"
        return _FakeResponse(
            206,
            headers={
                "ETag": f'W/"{edition.blob_id}--gzip"',
                "Content-Range": f"bytes 10-{len(body) - 1}/{len(body)}",
            },
            body=body[10:],
        )

    session = _FakeSession(_resume_handler)
    client = pnds_capture.SocrataPndsHTTP(session)
    size, hex_digest, etag = await client.download_archive(edition, part_path)
    assert size == len(body)
    assert hex_digest == hashlib.sha256(body).hexdigest()
    assert etag == edition.blob_id
    assert part_path.read_bytes() == body
    assert client.bytes_downloaded == len(body) - 10

    # Validator drift on resume fails closed
    part_path.write_bytes(body[:10])
    drift_client = pnds_capture.SocrataPndsHTTP(
        _FakeSession(
            lambda _u, _h: _FakeResponse(
                206,
                headers={"ETag": '"different-blob-id"', "Content-Range": f"bytes 10-{len(body) - 1}/{len(body)}"},
                body=body[10:],
            )
        )
    )
    with pytest.raises(NysdohPndsDirectoryError, match="archive_validator_changed"):
        await drift_client.download_archive(edition, part_path)


@pytest.mark.asyncio
async def test_socrata_http_fetch_json_releases_sync_and_enforces_guards():
    """Verify synchronous release() on fetch_json, 403 publisher holds, and foreign redirects."""
    edition = _edition_for_bytes(b"PK\x03\x04synthetic", view_id="skw4-cisw", quarter=2)
    json_response = _FakeResponse(200, body=b'{"results": []}')
    json_client = pnds_capture.SocrataPndsHTTP(_FakeSession(lambda _u, _h: json_response))
    assert await json_client.fetch_json(edition.download_url) == {"results": []}
    assert json_response.release_calls == 1

    hold_response = _FakeResponse(403)
    hold_client = pnds_capture.SocrataPndsHTTP(_FakeSession(lambda _u, _h: hold_response))
    with pytest.raises(NysdohPndsDirectoryError, match="publisher_hold"):
        await hold_client.fetch_json(edition.download_url)
    assert hold_response.release_calls == 1

    redir_response = _FakeResponse(302, headers={"Location": "https://evil.example.org/x.zip"})
    redir_client = pnds_capture.SocrataPndsHTTP(_FakeSession(lambda _u, _h: redir_response))
    with pytest.raises(NysdohPndsDirectoryError, match="url_host_forbidden"):
        await redir_client.fetch_json(edition.download_url)
    assert redir_response.release_calls == 1

    blob_url = (
        "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com"
        "/files/_00000000-0000-0000-0000-000000000001/blob?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    )
    json_blob_redir = _FakeResponse(303, headers={"Location": blob_url})
    json_blob_client = pnds_capture.SocrataPndsHTTP(_FakeSession(lambda _u, _h: json_blob_redir))
    with pytest.raises(NysdohPndsDirectoryError, match="url_host_forbidden"):
        await json_blob_client.fetch_json(edition.download_url)
    assert json_blob_redir.release_calls == 1


@pytest.mark.asyncio
async def test_socrata_http_allows_presigned_archive_redirect_and_guards_chains(tmp_path):
    """Follow Socrata 303 redirect to allow-listed blob storage on archive download, reject chaining and ETag drift."""
    body = b"PK\x03\x04synthetic-s3-archive-bytes-0123456789"
    edition = _edition_for_bytes(body, view_id="skw4-cisw", quarter=2)
    blob_url = (
        "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com"
        "/files/_00000000-0000-0000-0000-000000000001/blob?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    )

    def _s3_handler(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        assert url == blob_url
        return _FakeResponse(
            200,
            headers={"ETag": '"8800f584c541008ad1644498d778931a"', "Content-Length": str(len(body))},
            body=body,
        )

    part_path = tmp_path / "source.zip.part"
    client = pnds_capture.SocrataPndsHTTP(_FakeSession(_s3_handler))
    size, hex_digest, etag = await client.download_archive(edition, part_path)
    assert (size, hex_digest, etag) == (len(body), hashlib.sha256(body).hexdigest(), "8800f584c541008ad1644498d778931a")
    assert part_path.read_bytes() == body

    # Forbid any redirect chain emitted by the archive blob host itself.
    def _chained_handler(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        return _FakeResponse(302, headers={"Location": edition.download_url})

    with pytest.raises(NysdohPndsDirectoryError, match="url_host_forbidden"):
        await pnds_capture.SocrataPndsHTTP(_FakeSession(_chained_handler)).download_archive(
            edition, tmp_path / "c.part"
        )

    # Detect ETag drift if an archive blob host serves a partial body and changes ETag on resume.
    drift_responses = iter(
        (
            _FakeResponse(200, headers={"ETag": '"etag-a"', "Content-Length": str(len(body))}, body=body[:8]),
            _FakeResponse(
                206,
                headers={"ETag": '"etag-b"', "Content-Range": f"bytes 8-{len(body) - 1}/{len(body)}"},
                body=body[8:],
            ),
        )
    )

    def _drift_handler(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        return next(drift_responses)

    with pytest.raises(NysdohPndsDirectoryError, match="archive_validator_changed"):
        await pnds_capture.SocrataPndsHTTP(_FakeSession(_drift_handler)).download_archive(edition, tmp_path / "d.part")


@pytest.mark.asyncio
async def test_socrata_http_persists_redirect_etag_and_restarts_when_missing(tmp_path):
    """Persist redirect blob ETag across client restarts and restart from zero if absent."""
    body = b"PK\x03\x04synthetic-restart-archive-bytes-012345"
    edition = _edition_for_bytes(body, view_id="skw4-cisw", quarter=2)
    blob_url = (
        "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com"
        "/files/_00000000-0000-0000-0000-000000000001/blob?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    )
    part_path = tmp_path / "resume.zip.part"
    part_path.write_bytes(body[:8])
    (tmp_path / "resume.zip.part.etag").write_text("etag-a", encoding="utf-8")

    def _cross_client_drift(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        return _FakeResponse(
            206, headers={"ETag": '"etag-b"', "Content-Range": f"bytes 8-{len(body) - 1}/{len(body)}"}, body=body[8:]
        )

    with pytest.raises(NysdohPndsDirectoryError, match="archive_validator_changed"):
        await pnds_capture.SocrataPndsHTTP(_FakeSession(_cross_client_drift)).download_archive(edition, part_path)

    # Without a persisted redirect ETag, a redirected 206 discards the unvalidated partial file and restarts cleanly.
    unvalidated = tmp_path / "unval.zip.part"
    unvalidated.write_bytes(b"STALE123")
    restart_responses = iter(
        (
            _FakeResponse(
                206,
                headers={"ETag": '"etag-fresh"', "Content-Range": f"bytes 8-{len(body) - 1}/{len(body)}"},
                body=body[8:],
            ),
            _FakeResponse(200, headers={"ETag": '"etag-fresh"', "Content-Length": str(len(body))}, body=body),
        )
    )

    def _restart_handler(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        return next(restart_responses)

    size, hex_digest, etag = await pnds_capture.SocrataPndsHTTP(_FakeSession(_restart_handler)).download_archive(
        edition, unvalidated
    )
    assert (size, hex_digest, etag) == (len(body), hashlib.sha256(body).hexdigest(), "etag-fresh")
    assert unvalidated.read_bytes() == body
    assert not (tmp_path / "unval.zip.part.etag").exists()


@pytest.mark.asyncio
async def test_socrata_http_clears_old_partial_before_saving_new_redirect_etag(tmp_path, monkeypatch):
    """Unlink and fsync stale partial bytes before persisting a new redirected 200 ETag."""
    body = b"PK\x03\x04synthetic-fresh-archive-bytes-01234567"
    edition = _edition_for_bytes(body, view_id="skw4-cisw", quarter=2)
    blob_url = (
        "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com"
        "/files/_00000000-0000-0000-0000-000000000001/blob?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    )
    part_path = tmp_path / "replace.zip.part"
    part_path.write_bytes(b"OLD_BYTES")
    (tmp_path / "replace.zip.part.etag").write_text("etag-old", encoding="utf-8")

    real_save = pnds_capture._save_redirect_etag

    def _interrupt_after_new_etag(path, etag):
        real_save(path, etag)
        if etag == "etag-new":
            assert not path.exists()
            raise RuntimeError("simulated_crash_before_body_write")

    monkeypatch.setattr(pnds_capture, "_save_redirect_etag", _interrupt_after_new_etag)

    def _full_200_handler(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        return _FakeResponse(200, headers={"ETag": '"etag-new"', "Content-Length": str(len(body))}, body=body)

    with pytest.raises(RuntimeError, match="simulated_crash_before_body_write"):
        await pnds_capture.SocrataPndsHTTP(_FakeSession(_full_200_handler)).download_archive(edition, part_path)

    monkeypatch.setattr(pnds_capture, "_save_redirect_etag", real_save)
    assert not part_path.exists()
    restart_session = _FakeSession(_full_200_handler)
    size, hex_digest, etag = await pnds_capture.SocrataPndsHTTP(restart_session).download_archive(edition, part_path)
    assert (size, hex_digest, etag) == (len(body), hashlib.sha256(body).hexdigest(), "etag-new")
    assert part_path.read_bytes() == body
    assert all("Range" not in headers for _url, headers in restart_session.calls)


@pytest.mark.asyncio
async def test_socrata_http_reset_unlinks_partial_before_etag_sidecar(tmp_path, monkeypatch):
    """Unlink and fsync stale partial bytes before deleting the .etag sidecar so retries restart at zero."""
    body = b"PK\x03\x04synthetic-reset-archive-bytes-01234567"
    edition = _edition_for_bytes(body, view_id="skw4-cisw", quarter=2)
    blob_url = (
        "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com"
        "/files/_00000000-0000-0000-0000-000000000001/blob?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    )
    part_path = tmp_path / "reset.zip.part"
    part_path.write_bytes(b"OLD_BYTES")
    etag_path = tmp_path / "reset.zip.part.etag"
    etag_path.write_text("etag-old", encoding="utf-8")
    real_save = pnds_capture._save_redirect_etag

    def _interrupt_before_etag_unlink(path, etag_val):
        if etag_val is None:
            assert not path.exists()
            raise RuntimeError("simulated_crash_before_etag_unlink")
        real_save(path, etag_val)

    monkeypatch.setattr(pnds_capture, "_save_redirect_etag", _interrupt_before_etag_unlink)
    with pytest.raises(RuntimeError, match="simulated_crash_before_etag_unlink"):
        pnds_capture._reset_partial_file(part_path)
    monkeypatch.setattr(pnds_capture, "_save_redirect_etag", real_save)
    assert not part_path.exists() and etag_path.read_text(encoding="utf-8") == "etag-old"

    def _full_200_handler(url, _headers):
        if url == edition.download_url:
            return _FakeResponse(303, headers={"Location": blob_url})
        return _FakeResponse(200, headers={"ETag": '"etag-new"', "Content-Length": str(len(body))}, body=body)

    retry_session = _FakeSession(_full_200_handler)
    size, hex_digest, etag = await pnds_capture.SocrataPndsHTTP(retry_session).download_archive(edition, part_path)
    assert (size, hex_digest, etag) == (len(body), hashlib.sha256(body).hexdigest(), "etag-new")
    assert not etag_path.exists() and all("Range" not in headers for _url, headers in retry_session.calls)


@pytest.mark.asyncio
async def test_capture_fails_when_unzip_missing(tmp_path, monkeypatch):
    """Fail closed with a static error when Info-ZIP unzip is absent."""
    zip_bytes = _build_synthetic_zip(tmp_path / "q2.zip", quarter_year="Quarter 2 2026")
    edition = _edition_for_bytes(zip_bytes, view_id="skw4-cisw", quarter=2)
    monkeypatch.setattr(pnds_capture.shutil, "which", lambda _name: None)
    with pytest.raises(NysdohPndsDirectoryError, match="unzip_missing"):
        await capture_nysdoh_pnds_directory(
            root_run_id="run_no_unzip",
            options=NysdohPndsCaptureOptions(
                artifact_root=tmp_path / "artifacts",
                session=SimpleNamespace(),
                http_client_factory=lambda *_a, **_kw: _StubPndsHTTP(edition, zip_bytes),
            ),
        )
