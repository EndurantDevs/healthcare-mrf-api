# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Molina parallel Solr `cursorMark` range partitioning."""

from __future__ import annotations

import asyncio
import copy
import importlib
import unittest
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest import mock

from process import provider_directory_bcbs_mi as bcbs_mi
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_molina as molina
from process import provider_directory_molina_partition as molina_partition

directory = importlib.import_module("process.provider_directory_fhir")


class _FakeSolrServer:
    """In-memory Molina Sapphire365/Solr FHIR endpoint sorted strictly by UTF-8 `id`."""

    def __init__(
        self,
        resource_type: str,
        ids: list[str],
        *,
        total: int | None = None,
        fail_on_slice_call: int | None = None,
        fail_response: tuple[int | None, dict | None, str | None, int] | None = None,
        corrupt_init_cm: bool = False,
        non_monotonic_after_id: str | None = None,
    ) -> None:
        self.resource_type = resource_type
        self.ids = sorted(ids)
        self.total = len(self.ids) if total is None else total
        self.fail_on_slice_call = fail_on_slice_call
        self.fail_response = fail_response
        self.corrupt_init_cm = corrupt_init_cm
        self.non_monotonic_after_id = non_monotonic_after_id
        self.calls = 0
        self.slice_calls = 0
        self.cursor_keys: list[str | None] = []

    def respond_to_url(self, url: str) -> tuple[int | None, dict | None, str | None, int]:
        """Serve one simulated Solr `cursorMark` searchset page."""
        self.calls += 1
        self.cursor_keys.append(directory.source_proxy.PARTITION_CURSOR_KEY.get())
        is_slice_call = "_count=1&" not in url and not url.endswith("_count=1")
        if is_slice_call:
            self.slice_calls += 1
        if (
            self.fail_on_slice_call is not None
            and is_slice_call
            and self.slice_calls == self.fail_on_slice_call
            and self.fail_response is not None
        ):
            return self.fail_response
        cm = molina.extract_cursormark_from_url(url)
        start_id = molina.decode_solr_cursormark(cm, self.resource_type) if cm else None
        count = 50
        for part in url.split("?", 1)[-1].split("&"):
            if part.startswith("_count="):
                count = min(50, int(part.split("=", 1)[1]))
        matched_ids = [rid for rid in self.ids if start_id is None or rid > start_id][:count]
        if self.non_monotonic_after_id is not None and matched_ids and matched_ids[0] >= self.non_monotonic_after_id:
            matched_ids = [matched_ids[0], matched_ids[0]]
        entries = [
            {
                "fullUrl": f"{molina.API_BASE}/{self.resource_type}/{rid}",
                "resource": {"resourceType": self.resource_type, "id": rid},
            }
            for rid in matched_ids
        ]
        if matched_ids:
            next_cm = (
                "bad-cursor"
                if self.corrupt_init_cm
                else molina.encode_solr_cursormark(self.resource_type, matched_ids[-1])
            )
        else:
            next_cm = cm or molina.encode_solr_cursormark(self.resource_type, "0")
        next_href = f"https://{molina.PAGINATION_HOST}/fhir/{self.resource_type}?_count={count}&cursorMark={next_cm}&format=json"
        bundle_by_field = {
            "resourceType": "Bundle",
            "type": "searchset",
            "total": self.total,
            "entry": entries,
            "link": [{"relation": "next", "url": next_href}],
        }
        return 200, bundle_by_field, None, 12


class _FakeDirectory:
    SOURCE_QUOTA_EXHAUSTED_ERROR = directory.SOURCE_QUOTA_EXHAUSTED_ERROR
    MOLINA_PROVIDER_DIRECTORY_BASE = molina.API_BASE
    source_proxy = directory.source_proxy
    db = object()

    def __init__(self, server: _FakeSolrServer) -> None:
        self.server = server
        self.saved_checkpoints: list[dict] = []

    def _canonical_base(self, url: str | None) -> str | None:
        return directory._canonical_base(url)

    def _schema(self) -> str:
        return "provider_directory_source"

    @asynccontextmanager
    async def source_checkpoint_transaction(self, _db, *, schema: str):
        assert schema == "provider_directory_source"
        yield

    async def _fetch_source_json(self, _source_record, url: str, *, timeout: int):
        assert timeout > 0
        await asyncio.sleep(0)
        return self.server.respond_to_url(url)

    def _source_fetch_result_with_payload_error(self, source_record, _url, fetch_result):
        status_code, payload_by_field, fetch_error, elapsed_ms = fetch_result
        if directory._is_molina_quota_response(source_record, status_code, payload_by_field):
            return status_code, payload_by_field, self.SOURCE_QUOTA_EXHAUSTED_ERROR, elapsed_ms
        return status_code, payload_by_field, fetch_error, elapsed_ms

    def _source_retry_after_seconds(self, payload_by_field, *, max_delay_seconds=600.0):
        return directory._source_retry_after_seconds(payload_by_field, max_delay_seconds=max_delay_seconds)

    def _molina_quota_retry_not_before(self, source_record, status_code, payload_by_field):
        return directory._molina_quota_retry_not_before(source_record, status_code, payload_by_field)

    def _terminal_source_fetch_diagnostic(self, _source_record, _url):
        return None

    def _source_fetch_response_class(self, status_code, fetch_error):
        return f"{status_code}:{fetch_error}"

    def _bundle_entries(self, bundle_by_field):
        return list(bundle_by_field.get("entry") or [])

    def _clean_text(self, value):
        return value.strip() if isinstance(value, str) and value.strip() else None

    def _rest_bundle_acquisition(self, _entry, _url, _source_record):
        return {}

    def parse_fhir_resource(self, source_id, resource_by_field, **_kwargs):
        return ("MODEL", {"source_id": source_id, "id": resource_by_field["id"]})

    async def _save_pagination_checkpoint(
        self,
        _ctx,
        resource_type: str,
        *,
        next_url: str | None,
        pages_processed: int,
        rows_processed: int,
        recent_url_hashes: list[str],
        completeness: dict | None = None,
    ) -> None:
        self.saved_checkpoints.append(
            {
                "resource_type": resource_type,
                "next_url": next_url,
                "pages_processed": pages_processed,
                "rows_processed": rows_processed,
                "recent_url_hashes": list(recent_url_hashes),
                "completeness": copy.deepcopy(completeness),
            }
        )


def _build_molina_request(
    resource_type: str,
    *,
    resume_state: object | None = None,
    run_id: str = "run_test",
    row_batch_handler: object | None = None,
) -> molina_partition.MolinaPartitionRequest:
    source_record_by_field = {"source_id": "pdfhir_molina", "canonical_api_base": molina.API_BASE}
    return molina_partition.MolinaPartitionRequest(
        source_record=source_record_by_field,
        resource_type=resource_type,
        model="MODEL",
        checkpoint_context=object(),
        checkpoint_start_url=f"{molina.API_BASE}/{resource_type}?_count=100",
        resume_state=resume_state,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id=run_id,
        row_batch_handler=row_batch_handler,
    )


class MolinaCursorMarkHelpersTest(unittest.TestCase):
    def test_solr_cursormark_roundtrip_matches_live_molina_tokens(self) -> None:
        live_samples = [
            ("Location", "620000008", "AoE/DlBsYXRmb3JtU2VhcmNoOjpEb2N1bWVudHM6OkxvY2F0aW9uIDYyMDAwMDAwOA=="),
            ("Organization", "1000000021", "AoE/E1BsYXRmb3JtU2VhcmNoOjpEb2N1bWVudHM6Ok9yZ2FuaXphdGlvbiAxMDAwMDAwMDIx"),
            (
                "OrganizationAffiliation",
                "620000005",
                "AoE/HVBsYXRmb3JtU2VhcmNoOjpEb2N1bWVudHM6Ok9yZ2FuaXphdGlvbkFmZmlsaWF0aW9uIDYyMDAwMDAwNQ==",
            ),
            ("Practitioner", "1000000006", "AoE/E1BsYXRmb3JtU2VhcmNoOjpEb2N1bWVudHM6OlByYWN0aXRpb25lciAxMDAwMDAwMDA2"),
            (
                "PractitionerRole",
                "621175505",
                "AoE/FlBsYXRmb3JtU2VhcmNoOjpEb2N1bWVudHM6OlByYWN0aXRpb25lclJvbGUgNjIxMTc1NTA1",
            ),
            (
                "PractitionerRole",
                "768332764_group_771754620",
                "AoE/JlBsYXRmb3JtU2VhcmNoOjpEb2N1bWVudHM6OlByYWN0aXRpb25lclJvbGUgNzY4MzMyNzY0X2dyb3VwXzc3MTc1NDYyMA==",
            ),
        ]
        for resource_type, resource_id, expected_cm in live_samples:
            self.assertEqual(molina.encode_solr_cursormark(resource_type, resource_id), expected_cm)
            self.assertEqual(molina.decode_solr_cursormark(expected_cm, resource_type), resource_id)
            self.assertIsNone(molina.decode_solr_cursormark(expected_cm, "Endpoint"))

    def test_solr_cursormark_handles_long_multibyte_vint_and_rejects_malformed(self) -> None:
        long_id = "8" * 200
        encoded = molina.encode_solr_cursormark("PractitionerRole", long_id)
        self.assertEqual(molina.decode_solr_cursormark(encoded, "PractitionerRole"), long_id)
        self.assertIsNone(molina.decode_solr_cursormark("*", "PractitionerRole"))
        self.assertIsNone(molina.decode_solr_cursormark("not-base64!!!", "PractitionerRole"))
        self.assertIsNone(molina.decode_solr_cursormark(encoded + "AA==", "PractitionerRole"))

    def test_next_link_normalizes_sapphire_host_and_stops_on_empty_repeat(self) -> None:
        cm = molina.encode_solr_cursormark("PractitionerRole", "700000001")
        current_url = molina.slice_start_url("PractitionerRole", cm, 50)
        bundle_by_field = {
            "link": [
                {
                    "relation": "next",
                    "url": (
                        f"https://{molina.PAGINATION_HOST}/fhir/PractitionerRole?_count=50&cursorMark={cm}&format=json"
                    ),
                }
            ]
        }
        self.assertIsNone(molina.next_link(bundle_by_field, current_url, "PractitionerRole", entries_count=0))
        resolved = molina.next_link(bundle_by_field, current_url, "PractitionerRole", entries_count=1)
        assert resolved is not None
        self.assertTrue(resolved.startswith(f"{molina.API_BASE}/PractitionerRole?"))

        bad_resource_bundle_by_field = {
            "link": [{"relation": "next", "url": f"{molina.API_BASE}/Location?_count=50&cursorMark={cm}"}]
        }
        with self.assertRaises(ValueError):
            molina.next_link(bad_resource_bundle_by_field, current_url, "PractitionerRole", entries_count=1)

    def test_build_disjoint_slices_and_plan_validation(self) -> None:
        start_cm = molina.encode_solr_cursormark("PractitionerRole", "700000000")
        slices = molina.build_disjoint_slices(
            "PractitionerRole",
            start_cursor_mark=start_cm,
            start_id="700000000",
            boundary_ids=["699999999", "700000000", "750000000", "720000000", "750000000", "800000000"],
            target_slices=4,
        )
        self.assertEqual(
            [slice_def["lo_id"] for slice_def in slices], ["700000000", "720000000", "750000000", "800000000"]
        )
        self.assertEqual([slice_def["hi_id"] for slice_def in slices], ["720000000", "750000000", "800000000", None])
        self.assertEqual(slices[0]["lo_cm"], start_cm)

        plan_by_field: dict[str, Any] = {
            "version": 1,
            "resource": "PractitionerRole",
            "page_count": 50,
            "base_pages": 100,
            "base_rows": 5000,
            "slices": [
                {**slice_def, "s": "a", "p": 0, "r": 0, "l": slice_def["lo_id"], "u": None} for slice_def in slices
            ],
        }
        self.assertTrue(molina.is_valid_plan(plan_by_field, "PractitionerRole"))
        bad_plan_by_field = copy.deepcopy(plan_by_field)
        bad_plan_by_field["slices"][-1]["hi_id"] = "999999999"
        self.assertFalse(molina.is_valid_plan(bad_plan_by_field, "PractitionerRole"))

        bad_state_plan_by_field = copy.deepcopy(plan_by_field)
        bad_state_plan_by_field["slices"][0]["s"] = []
        self.assertFalse(molina.is_valid_plan(bad_state_plan_by_field, "PractitionerRole"))

        bad_cursor_plan_by_field = copy.deepcopy(plan_by_field)
        bad_cursor_plan_by_field["slices"][0]["lo_cm"] = "not-base64!!!"
        bad_cursor_plan_by_field["slices"][0]["lo_id"] = None
        self.assertFalse(molina.is_valid_plan(bad_cursor_plan_by_field, "PractitionerRole"))

        dup_url = f"{molina.API_BASE}/PractitionerRole?_count=50&cursorMark=&cursorMark={start_cm}"
        self.assertIsNone(molina.extract_cursormark_from_url(dup_url))

    def test_should_use_partition_scan_upgrades_legacy_cursor_and_excludes_service(self) -> None:
        source_record_by_field = {"source_id": "pdfhir_molina", "canonical_api_base": molina.API_BASE}
        cm = molina.encode_solr_cursormark("PractitionerRole", "768332764")
        legacy_resume = SimpleNamespace(
            resumed=True,
            pages_processed=240_000,
            rows_processed=12_000_000,
            next_url=molina.slice_start_url("PractitionerRole", cm, 50),
            completeness={},
        )
        with (
            mock.patch.object(directory.source_proxy, "selected_run", return_value=object()),
            mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: ""}, clear=False),
        ):
            self.assertTrue(
                molina.should_use_partition_scan(directory, source_record_by_field, "PractitionerRole", legacy_resume)
            )
            self.assertFalse(
                molina.should_use_partition_scan(directory, source_record_by_field, "HealthcareService", None)
            )
            self.assertFalse(molina.should_use_partition_scan(directory, source_record_by_field, "InsurancePlan", None))

            bad_legacy = SimpleNamespace(
                resumed=True,
                pages_processed=10,
                rows_processed=500,
                next_url=f"{molina.API_BASE}/PractitionerRole?_count=50",
                completeness={},
            )
            self.assertFalse(
                molina.should_use_partition_scan(directory, source_record_by_field, "PractitionerRole", bad_legacy)
            )

    def test_aimd_slots_and_request_concurrency_enabled_for_molina(self) -> None:
        source_record_by_field = {"source_id": "pdfhir_molina", "canonical_api_base": molina.API_BASE}
        slots_cls = fhir_response._request_slots_type(
            directory, source_record_by_field, f"{molina.API_BASE}/PractitionerRole?_count=50"
        )
        self.assertIs(slots_cls, fhir_response._ProxiedAimdRequestSlots)
        with mock.patch.dict("os.environ", {molina.PARTITION_CONCURRENCY_ENV: ""}, clear=False):
            self.assertGreaterEqual(molina.request_concurrency(directory, [source_record_by_field]), 40)
            self.assertGreaterEqual(bcbs_mi.request_concurrency(directory, [source_record_by_field]), 40)

    def test_filter_slice_entries_validates_full_page_after_upper_boundary(self) -> None:
        entries = [
            {"resource": {"resourceType": "PractitionerRole", "id": "700000060"}},
            {"resource": {"resourceType": "PractitionerRole", "id": "700000040"}},
        ]
        _kept_entries, _last_id, _has_crossed, is_monotonic = molina_partition._filter_slice_entries(
            entries, "PractitionerRole", previous_id="700000000", hi_id="700000050"
        )
        self.assertFalse(is_monotonic)


class MolinaPartitionScannerTest(unittest.IsolatedAsyncioTestCase):
    async def test_fresh_scan_covers_numeric_and_tail_ids(self) -> None:
        """Cover numeric, `_group_`, and non-numeric tail IDs without duplicates or gaps."""
        ids = (
            [f"{1_000_000_000 + idx * 1_000_000}" for idx in range(60)]
            + [f"{1_000_000_000 + idx * 1_000_000}_group_99" for idx in range(0, 60, 3)]
            + ["network-10", "network-11", "network-99"]
        )
        server = _FakeSolrServer("Organization", ids, total=5_000)
        fake_dir = _FakeDirectory(server)
        written_ids: list[str] = []

        async def _write_rows(_model, rows):
            written_ids.extend(row["id"] for row in rows)
            return len(rows)

        request = _build_molina_request("Organization", row_batch_handler=_write_rows)
        with (
            mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: "true", molina.PARTITION_SLICES_ENV: "6"}),
            mock.patch.object(directory.source_proxy, "selected_run", return_value=object()),
        ):
            fetch_result = await bcbs_mi.dispatch_partitioned(
                fake_dir,
                is_anthem_source=False,
                source_record=request.source_record,
                resource_type=request.resource_type,
                model=request.model,
                checkpoint_context=request.checkpoint_context,
                checkpoint_start_url=request.checkpoint_start_url,
                resume_state=request.resume_state,
                page_count=request.page_count,
                timeout=request.timeout,
                deadline_at=request.deadline_at,
                run_id=request.run_id,
                row_batch_handler=request.row_batch_handler,
            )

        assert fetch_result is not None
        self.assertTrue(fetch_result.complete)
        self.assertIsNone(fetch_result.error)
        self.assertEqual(sorted(written_ids), sorted(ids))
        self.assertEqual(len(written_ids), len(set(written_ids)))
        self.assertIsNone(fake_dir.saved_checkpoints[-1]["next_url"])
        plan_by_field = fake_dir.saved_checkpoints[-1]["completeness"][molina.PARTITION_PLAN_KEY]
        self.assertGreater(len(plan_by_field["slices"]), 1)
        self.assertTrue(any(key and ":molina:s00" in key for key in server.cursor_keys))

    async def test_legacy_checkpoint_upgrades_without_refetching_prior_rows(self) -> None:
        """Upgrade a single-stream Molina checkpoint in place from its exact `cursorMark`."""
        all_ids = [f"{700_000_000 + idx * 2_000_000}" for idx in range(70)]
        resume_after = all_ids[29]
        expected_remaining_ids = all_ids[30:]
        resume_cm = molina.encode_solr_cursormark("PractitionerRole", resume_after)
        legacy_resume = SimpleNamespace(
            resumed=True,
            pages_processed=200,
            rows_processed=10_000,
            next_url=molina.slice_start_url("PractitionerRole", resume_cm, 50),
            completeness={},
        )
        server = _FakeSolrServer("PractitionerRole", all_ids, total=16_000_000)
        fake_dir = _FakeDirectory(server)
        written_ids: list[str] = []

        async def _write_rows(_model, rows):
            written_ids.extend(row["id"] for row in rows)
            return len(rows)

        request = _build_molina_request("PractitionerRole", resume_state=legacy_resume, row_batch_handler=_write_rows)
        with (
            mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: "true", molina.PARTITION_SLICES_ENV: "5"}),
            mock.patch.object(directory.source_proxy, "selected_run", return_value=object()),
        ):
            fetch_result = await molina_partition.maybe_fetch_partitioned(fake_dir, request)

        assert fetch_result is not None
        self.assertTrue(fetch_result.complete)
        self.assertEqual(sorted(written_ids), sorted(expected_remaining_ids))
        self.assertEqual(fetch_result.rows_fetched, 10_000 + len(expected_remaining_ids))
        self.assertGreater(fetch_result.pages_fetched, 200)

    async def test_quota_exhausted_stops_and_resumes_from_plan(self) -> None:
        """Stop on Molina quota exhaustion with `retry_not_before` and resume cleanly."""
        all_ids = [f"{750_000_000 + idx * 1_000_000}" for idx in range(40)]
        quota_payload_by_field = {"message": "Out of call volume quota. Quota will be replenished in 00:05:00."}
        server = _FakeSolrServer(
            "PractitionerRole",
            all_ids,
            total=10_000,
            fail_on_slice_call=2,
            fail_response=(403, quota_payload_by_field, None, 15),
        )
        fake_dir = _FakeDirectory(server)
        written_ids: list[str] = []

        async def _write_rows(_model, rows):
            written_ids.extend(row["id"] for row in rows)
            return len(rows)

        request = _build_molina_request("PractitionerRole", run_id="run_1", row_batch_handler=_write_rows)
        with (
            mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: "true", molina.PARTITION_SLICES_ENV: "4"}),
            mock.patch.object(directory.source_proxy, "selected_run", return_value=object()),
        ):
            first_result = await molina_partition.maybe_fetch_partitioned(fake_dir, request)

        assert first_result is not None
        self.assertFalse(first_result.complete)
        self.assertEqual(first_result.error, directory.SOURCE_QUOTA_EXHAUSTED_ERROR)
        self.assertIsNotNone(first_result.retry_not_before)
        last_cp = fake_dir.saved_checkpoints[-1]
        self.assertIsNotNone(last_cp["next_url"])

        resume_state = SimpleNamespace(
            resumed=True,
            pages_processed=last_cp["pages_processed"],
            rows_processed=last_cp["rows_processed"],
            next_url=last_cp["next_url"],
            completeness=last_cp["completeness"],
        )
        resumed_dir = _FakeDirectory(_FakeSolrServer("PractitionerRole", all_ids, total=10_000))
        resumed_request = _build_molina_request(
            "PractitionerRole", resume_state=resume_state, run_id="run_2", row_batch_handler=_write_rows
        )
        with mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: "false"}):
            second_result = await molina_partition.maybe_fetch_partitioned(resumed_dir, resumed_request)

        assert second_result is not None
        self.assertTrue(second_result.complete)
        self.assertEqual(set(written_ids), set(all_ids))

    async def test_corrupt_initial_cursormark_falls_back_to_single_stream(self) -> None:
        server = _FakeSolrServer("Location", ["620000001", "620000002"], total=5000, corrupt_init_cm=True)
        fake_dir = _FakeDirectory(server)
        request = _build_molina_request("Location")
        with mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: "true"}):
            fetch_result = await molina_partition.maybe_fetch_partitioned(fake_dir, request)
        self.assertIsNone(fetch_result)

    async def test_non_monotonic_page_fails_loudly(self) -> None:
        ids = [f"{700_000_000 + idx}" for idx in range(10)]
        server = _FakeSolrServer("Location", ids, total=500, non_monotonic_after_id="700000000")
        fake_dir = _FakeDirectory(server)
        request = _build_molina_request("Location")
        with mock.patch.dict("os.environ", {molina.PARTITION_ENABLED_ENV: "true"}):
            fetch_result = await molina_partition.maybe_fetch_partitioned(fake_dir, request)
        assert fetch_result is not None
        self.assertFalse(fetch_result.complete)
        self.assertEqual(fetch_result.error, "molina_cursormark_non_monotonic_page")


if __name__ == "__main__":
    unittest.main()
