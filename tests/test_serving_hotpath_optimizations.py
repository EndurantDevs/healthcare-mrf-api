# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression and parity checks for native PTG/hospital decoders and API runtime paths."""

from __future__ import annotations

import datetime as dt
import math
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic import response
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

import main
from api import hospital_price_serving, ptg2_db_sidecars, ptg2_native_decode, ptg2_shared_blocks
from api.ptg2_shared_blocks import PTG2SharedBlockError
from api.request_lifecycle import RequestLifecycleSanic, encode_json_response
from db.connection import Database
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from tests.test_ptg2_db_sidecars_forward_guards import (
    _forward_fragment_row,
    _grouped_forward_payload,
)
from tests.test_request_reader_ownership import _request_callbacks


def test_ptg2_native_decoders_match_python_fallbacks_and_error_classes(monkeypatch):
    """Verify Rust PyO3 serving decoders match Python outputs and exact error types."""

    pytest.importorskip("ptg2_address_canon")
    assert ptg2_native_decode._NATIVE is not None
    fragment_bytes = _grouped_forward_payload(
        4,
        (
            (3, ((10, 0), (11, 2), (14, 3))),
            (9, ((4, 1), (19, 2))),
        ),
    )
    fragment_row = _forward_fragment_row(fragment_bytes, entry_count=2)

    native_rows, native_last_key, native_last_occ, native_sources = (
        ptg2_db_sidecars._decode_serving_binary_by_code_record(
            fragment_row,
            provider_filter={9},
            expected_source_count=4,
            previous_provider_set_key=None,
            previous_occurrence=None,
            price_item_count=64,
        )
    )
    monkeypatch.setattr(ptg2_native_decode, "_NATIVE", None)
    py_rows, py_last_key, py_last_occ, py_sources = ptg2_db_sidecars._decode_serving_binary_by_code_record(
        fragment_row,
        provider_filter={9},
        expected_source_count=4,
        previous_provider_set_key=None,
        previous_occurrence=None,
        price_item_count=64,
    )
    assert (native_rows, native_last_key, native_last_occ, native_sources) == (
        py_rows,
        py_last_key,
        py_last_occ,
        py_sources,
    )
    assert native_rows == [(9, 4, 1), (9, 19, 2)]


def test_ptg2_native_decoders_preserve_shared_and_manifest_exceptions():
    """Ensure truncated bytes raise PTG2SharedBlockError and bad invariants raise PTG2ManifestArtifactError."""

    assert ptg2_shared_blocks.read_strict_uvarint(b"\xac\x02", 0) == (300, 2)
    with pytest.raises(PTG2SharedBlockError, match="non-canonical"):
        ptg2_shared_blocks.read_strict_uvarint(b"\x80\x00", 0)
    with pytest.raises(PTG2SharedBlockError, match="non-zero padding"):
        ptg2_shared_blocks.decode_dense_source_vector(b"\x80", 0, entry_count=1, source_count=2, source_bits=1)
    with pytest.raises(PTG2ManifestArtifactError, match="occurrence count"):
        ptg2_db_sidecars._visit_forward_occurrences(b"\x00", 0, source_count=2, source_bits=1, occurrence_consumer=None)
    fragment_bytes = _grouped_forward_payload(2, ((5, ((8, 0),)),))
    with pytest.raises(PTG2ManifestArtifactError, match="outside its forward shard"):
        ptg2_db_sidecars._decode_serving_binary_by_code_record(
            _forward_fragment_row(fragment_bytes),
            provider_filter=None,
            expected_source_count=2,
            previous_provider_set_key=None,
            previous_occurrence=None,
            provider_key_min=10,
            provider_key_max=20,
        )


# Synthetic 2-service / 2-charge and 2-fact packed hospital blocks ("Synthetic service A/B", "Synthetic payer A/B").
_SYNTHETIC_SERVICE_BLOCK = bytes.fromhex(
    "4850545345525600010000000200000002000000170100008b000000239e5f15"
    "a313830be418c71a669fa13905347dfdb4cf5dbb7242dc96d575af27789c7d8e"
    "410ac23014445f1441dd7a811e218d41ed52bd80a017282162a044d1afd0db4b"
    "4c850ac5d90ccc67fe3cf8d50238b6512e5e822b1efefe0ace175b50c018d81f"
    "4e13a0aa4cb94c595f73e0fa945b2dc1475153e05cbbd00469d359a57ea9b51a"
    "019b6c6b9d53a33f0bdf8fc318bb410cdb2f26cd8010ff5218ddedae3ab7d98d"
    "cd1c6f530925c6"
)
_SYNTHETIC_FACT_BLOCK = bytes.fromhex(
    "4850544641435400040000000200000028010000a6000000c7d266af246e614c"
    "a1dfb95f7b9ff1868f3fadda3bb4696d0487140354e1a832789c6d8f3d0ac240"
    "1085bf2422161235f8db6d67ab45b04e2a4bc11384b8122104d158e41e1e4f3c"
    "8388a5b0b271b4109bf9e6f11ec39b0038034be002b8c01508809be8bbf001b4"
    "8027d00070c0077ca75ee908bbcedbef8b1e0887c291702c9cc89da968971eb0"
    "ae8a32d3e52e55fba4d207153581559e142a32c6987f91f81b896dc45e6b035b"
    "add531cdf4e6946b5b5baad7d3b38f2d420f9887b38f0bbfc60b65a52729"
)


def test_hospital_selective_native_block_decoders_filter_and_validate():
    """Verify selective service and fact block decoders match full decoders and reject bad bounds."""

    native = pytest.importorskip("ptg2_address_canon")

    full_services = native.hospital_price_decode_service_block(_SYNTHETIC_SERVICE_BLOCK)
    assert len(full_services) == 2
    selected_services = native.hospital_price_decode_selected_service_block(
        _SYNTHETIC_SERVICE_BLOCK,
        (0, 2, 0, 2),
        [1],
    )
    assert selected_services == [full_services[1]]
    with pytest.raises(ValueError):
        native.hospital_price_decode_selected_service_block(_SYNTHETIC_SERVICE_BLOCK, (0, 1, 0, 2), [1])
    with pytest.raises(ValueError):
        native.hospital_price_decode_selected_service_block(b"invalid", (0, 1, 0, 1), [0])

    full_facts = native.hospital_price_decode_fact_block(_SYNTHETIC_FACT_BLOCK)
    assert len(full_facts) == 2
    selected_facts = native.hospital_price_decode_selected_fact_block(_SYNTHETIC_FACT_BLOCK, 2, [1])
    assert selected_facts == [full_facts[1]]
    with pytest.raises(ValueError):
        native.hospital_price_decode_selected_fact_block(_SYNTHETIC_FACT_BLOCK, 1, [0])
    with pytest.raises(ValueError):
        native.hospital_price_decode_selected_fact_block(_SYNTHETIC_FACT_BLOCK, 2, [2])
    with pytest.raises(ValueError):
        native.hospital_price_decode_selected_fact_block(b"invalid", 1, [0])


@pytest.mark.asyncio
async def test_warm_hospital_group_lookup_inline_and_block_decodes_offloaded(monkeypatch):
    """Keep warm hospital registry lookups inline while offloading full-block decodes off the event loop."""

    thread_calls: list[object] = []

    async def record_to_thread(func, *args):
        thread_calls.append((func, args))
        return func(*args)

    monkeypatch.setattr(hospital_price_serving.asyncio, "to_thread", record_to_thread)
    resolved = await hospital_price_serving._resolve_hospital_group_ids(lambda identity: (identity,), "hospital-000001")
    assert resolved == ("hospital-000001",)
    assert thread_calls == []

    fake_native = SimpleNamespace(
        hospital_price_selector_sha256=lambda *_args: "ok",
        hospital_price_decode_selector_page=lambda *_args: {"entries": []},
        hospital_price_decode_service_block=lambda *_args: [],
        hospital_price_decode_fact_block=lambda *_args: [],
    )
    monkeypatch.setattr(hospital_price_serving, "_NATIVE", fake_native)
    decoded = await hospital_price_serving._native_call("hospital_price_decode_service_block", b"payload")
    assert decoded == []
    assert len(thread_calls) == 1


def test_encode_json_response_fast_path_and_stdlib_fallback():
    """Ensure orjson bytes keep Decimals numeric like ujson while handling datetime, int keys, and fallbacks."""

    import json

    from api.endpoint.npi import _provider_card_from_mapping

    timestamp = dt.datetime(2026, 6, 1, 12, 30, 0, tzinfo=dt.UTC)
    encoded = encode_json_response(
        {101: "alpha", "when": timestamp, "amount": Decimal("42.50")},
        default=str,
    )
    assert isinstance(encoded, bytes)
    assert b'"101":"alpha"' in encoded
    assert b'"2026-06-01 12:30:00+00:00"' in encoded
    assert json.loads(encoded)["amount"] == 42.5
    assert isinstance(json.loads(encoded)["amount"], float)

    card = _provider_card_from_mapping(
        {
            "npi": 1000000001,
            "entity_type_code": 1,
            "first_name": "Jane",
            "last_name": "Doe",
            "distance_miles": Decimal("1.25"),
        }
    )
    card_resp = response.json({"items": [card]}, default=str)
    assert card_resp.body is not None
    parsed_card = json.loads(card_resp.body)
    assert parsed_card["items"][0]["distance_miles"] == 1.25
    assert type(parsed_card["items"][0]["distance_miles"]) is float

    huge_or_nan = encode_json_response({"big": 1 << 80, "nan": Decimal("NaN")})
    assert "NaN" in (huge_or_nan.decode() if isinstance(huge_or_nan, bytes) else huge_or_nan)

    app = RequestLifecycleSanic("orjson-check-app")
    json_resp = response.json({"ok": True, 7: "seven"})
    assert app is not None
    assert json_resp.body == b'{"ok":true,"7":"seven"}'


@pytest.mark.asyncio
async def test_sessionless_probes_and_idle_async_session_skip_greenlet_close(monkeypatch):
    """Skip session allocation on /live and /metrics and close idle AsyncSessions synchronously."""

    monkeypatch.setenv("HLTHPRT_API_READER_ENABLED", "false")
    factory_call_markers: list[int] = []
    engine = create_async_engine("postgresql+asyncpg://tester@localhost/synthetic")
    try:

        def tracked_factory():
            factory_call_markers.append(1)
            return AsyncSession(bind=engine)

        database = Database(engine=engine, session_factory=tracked_factory)
        callbacks = _request_callbacks(database, monkeypatch)

        for probe_path in ("/api/v1/healthcheck/live", "/metrics"):
            probe_req = SimpleNamespace(path=probe_path, ctx=SimpleNamespace())
            await callbacks["request"](probe_req)
            assert probe_req.ctx.sa_session is None
            await callbacks["response"](probe_req, SimpleNamespace(status=200))
        assert factory_call_markers == []

        api_req = SimpleNamespace(path="/api/v1/geo/zip/10001", ctx=SimpleNamespace())
        await callbacks["request"](api_req)
        assert len(factory_call_markers) == 1
        bound_session = api_req.ctx.sa_session
        assert type(bound_session) is AsyncSession
        sync_close = AsyncMock()
        monkeypatch.setattr(AsyncSession, "close", sync_close)
        await callbacks["response"](api_req, SimpleNamespace(status=200))
        sync_close.assert_not_awaited()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_default_api_workers_supports_auto_and_signer_startup_listener(monkeypatch):
    """Scale workers automatically for readers while resolving 'auto' to 1 through signer startup."""

    import api.control_wave_routes as control_wave_routes
    import process.ptg_wave_receipt_process_authority as process_authority

    monkeypatch.setenv("HLTHPRT_API_WORKERS", "auto")
    monkeypatch.setenv("HLTHPRT_PTG_WAVE_RECEIPT_AUTHORITY_ROLE", "reader")
    monkeypatch.setattr(main.os, "process_cpu_count", lambda: 6, raising=False)
    assert main._default_api_workers() == 6

    monkeypatch.setenv("HLTHPRT_PTG_WAVE_RECEIPT_AUTHORITY_ROLE", "signer")
    monkeypatch.setenv("HLTHPRT_PTG_WAVE_RECEIPT_ACTIVE_KEY_ID", "test-key-v1")
    sentinel_keyring = object()
    coverage_calls: list[object] = []

    async def fake_assert_coverage(*, keyring):
        coverage_calls.append(keyring)

    monkeypatch.setattr(process_authority, "load_configured_receipt_keyring", lambda: sentinel_keyring)
    monkeypatch.setattr(control_wave_routes, "assert_nonterminal_receipt_key_coverage", fake_assert_coverage)
    assert main._default_api_workers() == 1
    fake_app = SimpleNamespace(ctx=SimpleNamespace())
    await control_wave_routes.control_initialize_ptg_wave_receipt_authority(fake_app, None)
    assert fake_app.ctx.ptg_wave_receipt_keyring is sentinel_keyring
    assert coverage_calls == [sentinel_keyring]


def test_ptg2_prefix_bound_and_copy_columns():
    """Bound native prefix decoding to the page limit and reject missing COPY columns."""

    from process.ext.utils import _iter_copy_records

    with pytest.raises(KeyError):
        list(_iter_copy_records([{"id": 1, "note": "ok"}, {"id": 2}], ["id", "note"]))
    assert list(_iter_copy_records([{"id": 1, "note": None}], ["id", "note"])) == [[1, None]]

    native_ext = pytest.importorskip("ptg2_address_canon")
    broad_fragment = _grouped_forward_payload(
        4,
        tuple((provider_idx, ((provider_idx * 3, 0), (provider_idx * 3 + 1, 2))) for provider_idx in range(1, 21)),
    )
    selected, _first, last_provider, _last_occ, source_count = native_ext.ptg2_decode_forward_fragment(
        broad_fragment,
        20,
        (4, 256, 0, 100),
        (None, None),
        (None, None),
        (1, True),
    )
    assert source_count == 4
    assert last_provider == 20
    assert len(selected) == 1
    assert selected == [(20, 61, 2)]

    block_key = ptg2_db_sidecars._forward_code_block_bounds(1)[0]
    collector = ptg2_db_sidecars._ForwardPrefixCollector(
        code_key=1,
        provider_filter=None,
        source_count=4,
        price_item_count=256,
        provider_shard_span=128,
        descending=True,
        limit=1,
        expected_block_keys={block_key},
    )
    collector.consume(SimpleNamespace(block_key=block_key, fragment_no=0, entry_count=20, payload=broad_fragment))
    assert collector.selected_keys() == [(20, 61, 2)]


def test_native_uhc_oserror_and_admission_budget(monkeypatch, tmp_path):
    """Preserve storage OSError on UHC streams and enforce aggregate 1 MiB admission budget in Rust."""

    import io
    import struct
    from pathlib import Path

    import process.formulary_fhir.uhc_drug_payload as uhc_payload
    from process.provider_directory_admission_seal import ADMISSION_METADATA_SUMMARY_MAX_BYTES

    native_ext = pytest.importorskip("ptg2_address_canon")
    assert uhc_payload._native_stream is not None
    drug_path = Path(tmp_path) / "uhc_drugs.json"
    drug_path.write_bytes(b'[{"rxnorm":"100","nested":{"tier":1}},{"emoji":"\\ud83d\\ude00","active":true}]')
    native_count = uhc_payload.uhc_drug_object_array_item_count(drug_path)
    monkeypatch.setattr(uhc_payload, "_native_stream", None)
    python_count = uhc_payload.uhc_drug_object_array_item_count(drug_path)
    assert native_count == python_count == 2
    monkeypatch.setattr(uhc_payload, "_native_stream", native_ext)

    class _FailingStream(io.BytesIO):
        def read(self, _size: int | None = -1) -> bytes:
            raise OSError("transient storage fault")

    with pytest.raises(OSError, match="transient storage fault"):
        uhc_payload.count_uhc_drug_stream_items(_FailingStream())

    class _CancelValueError(ValueError):
        pass

    cancel_checks = [0]

    def cancel_after_batch() -> None:
        cancel_checks[0] += 1
        if cancel_checks[0] >= 2:
            raise _CancelValueError("cancel sentinel")

    large_array = ("[" + ",".join('{"a":1}' for _ in range(400)) + "]").encode("utf-8")
    monkeypatch.setattr(uhc_payload, "_native_stream", None)
    with pytest.raises(_CancelValueError, match="cancel sentinel"):
        uhc_payload.count_uhc_drug_stream_items(io.BytesIO(large_array), cancel_check=cancel_after_batch)
    monkeypatch.setattr(uhc_payload, "_native_stream", native_ext)

    oversized_fields = ",".join(f'"k{i}":"{"x" * 200000}"' for i in range(6))
    oversized_json = ("{" + oversized_fields + "}").encode("utf-8")
    assert len(oversized_json) > ADMISSION_METADATA_SUMMARY_MAX_BYTES
    copy_path = Path(tmp_path) / "oversized_meta.copy"
    copy_path.write_bytes(
        b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
        + struct.pack("!hI", 1, len(oversized_json))
        + oversized_json
        + struct.pack("!h", -1)
    )
    with pytest.raises(ValueError, match="provider_directory_admission_metadata_summary_unbounded"):
        native_ext.parse_provider_directory_admission_copy(copy_path, "ds", "ep", "run", tmp_path)


def test_native_csv_npi_unicode_and_decimal_parity(tmp_path):
    """Match Python NBSP/Unicode-digit/decimal NPI parsing, UTF-8, OSError, and int syntax."""

    import importlib
    from pathlib import Path

    native_ext = pytest.importorskip("ptg2_address_canon")
    claims_pricing_mod = importlib.import_module("process.claims_pricing")
    long_decimal = "1000000004." + ("0" * 40)
    fullwidth_npi = "\uff11\uff10\uff10\uff10\uff10\uff10\uff10\uff10\uff10\uff16"
    csv_text = (
        "\ufeffRndrng_NPI,HCPCS_Cd\n"
        "1000000001,99213,EXTRA\n"
        "*,99214\n"
        "\u00a01000000003\u00a0,99215\n"
        f"{long_decimal},99216\n"
        f"{fullwidth_npi},99218\n"
        "1000000005.01,99217\n"
    )
    csv_path = Path(tmp_path) / "claims.csv"
    csv_path.write_bytes(csv_text.encode("utf-8"))
    chunks_dir = Path(tmp_path) / "buckets"
    chunks_dir.mkdir()

    bucket_counts, parsed_total, accepted_total = native_ext.csv_partition_by_npi(
        csv_path,
        chunks_dir,
        2,
        ["Rndrng_NPI"],
        None,
    )
    expected_npis = [
        claims_pricing_mod._to_npi(raw)
        for raw in ("1000000001", "*", "\u00a01000000003\u00a0", long_decimal, fullwidth_npi, "1000000005.01")
    ]
    assert [npi for npi in expected_npis if npi is not None] == [1000000001, 1000000003, 1000000004, 1000000006]
    assert parsed_total == 6
    assert accepted_total == 4
    assert dict(bucket_counts) == {0: 2, 1: 2}
    assert "99215" in (chunks_dir / "chunk_00001.csv").read_text(encoding="utf-8")
    assert "99216" in (chunks_dir / "chunk_00000.csv").read_text(encoding="utf-8")
    assert "99218" in (chunks_dir / "chunk_00000.csv").read_text(encoding="utf-8")

    bad_utf8_path = Path(tmp_path) / "bad_utf8.csv"
    bad_utf8_path.write_bytes(b"Rndrng_NPI,HCPCS_Cd\n1000000001,\xff\n")
    with pytest.raises(UnicodeDecodeError):
        native_ext.csv_partition_by_npi(bad_utf8_path, chunks_dir, 2, ["Rndrng_NPI"], None)
    with pytest.raises(FileNotFoundError):
        native_ext.csv_partition_by_npi(Path(tmp_path) / "missing.csv", chunks_dir, 2, ["Rndrng_NPI"], None)

    nppes_path = Path(tmp_path) / "nppes.csv"
    nppes_path.write_bytes(b"NPI,Entity Type Code\n1_000_000_001,1\n1000000001,1\n1000000002,2\n,3\n")
    scanned = native_ext.csv_scan_int_column(nppes_path, "NPI")
    assert len(scanned) == 2
    assert set(scanned) == {1000000001, 1000000002}

    ws_nppes_path = Path(tmp_path) / "ws_nppes.csv"
    ws_nppes_path.write_bytes(b"NPI,Entity Type Code\n   ,1\n")
    with pytest.raises(ValueError):
        native_ext.csv_scan_int_column(ws_nppes_path, "NPI")


@pytest.mark.asyncio
async def test_native_csv_partition_cancellation_stops_worker(tmp_path):
    """Ensure cancelling a native CSV partition signals the worker and waits for shutdown."""

    import asyncio
    import threading
    from pathlib import Path

    from process.csv_staging_native import run_native_csv_partition

    started = threading.Event()
    finished = threading.Event()
    observed_cancels = [False]

    class _FakeCancelFlag:
        def __init__(self) -> None:
            self.cancelled = threading.Event()

        def cancel(self) -> None:
            self.cancelled.set()

    def slow_partition(_src, _dst, _buckets, _cols, _limit, cancel_flag):
        started.set()
        observed_cancels[0] = cancel_flag.cancelled.wait(timeout=2.0)
        finished.set()
        return ([], 0, 0)

    fake_native = SimpleNamespace(CsvCancelFlag=_FakeCancelFlag)
    task = asyncio.create_task(
        run_native_csv_partition(
            fake_native,
            slow_partition,
            Path(tmp_path) / "in.csv",
            Path(tmp_path),
            2,
            ["Rndrng_NPI"],
            None,
        )
    )
    while not started.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert observed_cancels[0] is True
    assert finished.is_set() is True


def test_http_pool_pre_ping_and_specialty_suggestion_cache(monkeypatch):
    """Keep pool_pre_ping enabled by default while honoring env overrides and caching typo suggestions."""

    from api.provider_specialty_filters import SpecialtyResolutionCache
    from db.connection import _engine_connect_options

    monkeypatch.delenv("HLTHPRT_DB_POOL_PRE_PING", raising=False)
    api_opts = _engine_connect_options("postgresql+asyncpg", is_api_started=True, reader_login=None)
    cli_opts = _engine_connect_options("postgresql+asyncpg", is_api_started=False, reader_login=None)
    assert api_opts["pool_pre_ping"] is True
    assert cli_opts["pool_pre_ping"] is True

    monkeypatch.setenv("HLTHPRT_DB_POOL_PRE_PING", "false")
    disabled_opts = _engine_connect_options("postgresql+asyncpg", is_api_started=True, reader_login=None)
    assert disabled_opts["pool_pre_ping"] is False

    specialty_cache = SpecialtyResolutionCache()
    first_guess = specialty_cache.suggestions("cardiolgy")
    second_guess = specialty_cache.suggestions("cardiolgy")
    assert first_guess == second_guess
    assert ("cardiolgy", 3) in specialty_cache._suggestions_by_query
    specialty_cache._rebuild_from_static()
    assert specialty_cache._suggestions_by_query == {}
