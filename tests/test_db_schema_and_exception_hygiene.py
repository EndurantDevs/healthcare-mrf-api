# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for canonical db.schema resolution and silent-exception logging fixes."""

from __future__ import annotations

import asyncio
import builtins
import importlib
import logging
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner

import main as app_main
from db import maintenance, plan_release_storage, registry_schema
from db.schema import DEFAULT_TARGET_SCHEMA, resolve_target_schema, validate_schema_identifier
from process import mrf_source_discovery as discovery


def test_resolve_target_schema_handles_precedence_mismatch_and_whitespace(monkeypatch):
    """Canonical schema resolver preserves raw values, precedence, and mismatch checks."""
    monkeypatch.delenv("HLTHPRT_DB_SCHEMA", raising=False)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.delenv("HLTHPRT_CUSTOM_SCHEMA", raising=False)
    assert resolve_target_schema() == DEFAULT_TARGET_SCHEMA
    assert resolve_target_schema("fallback") == "fallback"

    monkeypatch.setenv("DB_SCHEMA", "legacy_schema")
    assert resolve_target_schema() == "legacy_schema"
    assert resolve_target_schema(use_legacy_env=False) == DEFAULT_TARGET_SCHEMA

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "runtime_schema")
    with pytest.raises(RuntimeError, match="DB_SCHEMA and HLTHPRT_DB_SCHEMA must match"):
        resolve_target_schema()
    assert resolve_target_schema(should_check_mismatch=False) == "runtime_schema"

    monkeypatch.setenv("HLTHPRT_CUSTOM_SCHEMA", "dedicated_schema")
    assert resolve_target_schema(env_var="HLTHPRT_CUSTOM_SCHEMA") == "dedicated_schema"
    monkeypatch.setenv("HLTHPRT_CUSTOM_SCHEMA", "schema\n")
    assert resolve_target_schema(env_var="HLTHPRT_CUSTOM_SCHEMA") == "schema\n"

    assert validate_schema_identifier("valid_schema_1") == "valid_schema_1"
    bad_value: Any = 123
    with pytest.raises(ValueError, match="custom invalid"):
        validate_schema_identifier(bad_value, error_message="custom invalid")
    with pytest.raises(ValueError, match="Schema identifier is invalid"):
        validate_schema_identifier("schema\n")


def test_migrated_db_helpers_preserve_schema_contracts(monkeypatch):
    """Migrated db helpers preserve whitespace trimming, mismatch text, and validation."""
    monkeypatch.delenv("HLTHPRT_MANAGED_SCHEMAS", raising=False)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "   ")
    assert maintenance._managed_schemas() == (DEFAULT_TARGET_SCHEMA,)

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "tenant_a")
    monkeypatch.setenv("DB_SCHEMA", "tenant_b")
    assert maintenance._managed_schemas() == ("tenant_a",)
    with pytest.raises(RuntimeError, match="must identify the same schema"):
        plan_release_storage.plan_release_schema()

    monkeypatch.setenv("HLTHPRT_NETWORK_REGISTRY_SCHEMA", "net_reg")
    assert registry_schema.registry_schema() == "net_reg"
    for unsafe_schema in ("bad-name", "schema\n", "   "):
        monkeypatch.setenv("HLTHPRT_NETWORK_REGISTRY_SCHEMA", unsafe_schema)
        with pytest.raises(ValueError, match="Registry schema identifier is invalid"):
            registry_schema.registry_schema()


def test_cli_relink_command_resolves_target_schema(monkeypatch):
    """The cms_star_ratings_relink_command resolves schema through db.schema."""
    import process
    from process.ext import utils as ext_utils
    from process.registry import cli_commands

    observed_schemas: list[str] = []

    async def fake_init_db(_database):
        return None

    async def fake_refresh(_database, schema: str):
        observed_schemas.append(schema)
        return {"linked": 1}

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "clinical_tenant")
    monkeypatch.setenv("DB_SCHEMA", "other_legacy")
    monkeypatch.setattr(ext_utils, "my_init_db", fake_init_db)
    monkeypatch.setattr(process, "refresh_hospital_price_care_compare_links", fake_refresh)
    monkeypatch.setattr(process, "_run", asyncio.run)

    cli_result = CliRunner().invoke(cli_commands.cms_star_ratings_relink_command, [])
    assert cli_result.exit_code == 0, cli_result.output
    assert observed_schemas == ["clinical_tenant"]


@pytest.mark.asyncio
async def test_ebms_client_targets_logs_redacted_client_and_nested_failures(monkeypatch, caplog):
    """EBMS client discovery logs redacted warnings without leaking URL query secrets."""
    caplog.set_level(logging.WARNING, logger="process.mrf_source_discovery")
    session: Any = object()

    async def fail_client(*_args, **_kwargs):
        raise RuntimeError("https://ebms.example/c1?X-Amz-Signature=supersecret")

    monkeypatch.setattr(discovery, "_ebms_page_targets", fail_client)
    assert (
        await discovery._ebms_client_targets({}, "https://ebms.example/c1?token=secret1", "Client 1", {}, 10, session)
        == []
    )
    assert "EBMS client page discovery failed (RuntimeError)" in caplog.text
    assert "supersecret" not in caplog.text
    assert "secret1" not in caplog.text

    caplog.clear()
    nested_calls: list[int] = []

    async def fail_nested(*_args, **_kwargs):
        nested_calls.append(1)
        if len(nested_calls) == 1:
            return [], '<a href="/nested-index.html">Nested</a>'
        raise ValueError("https://ebms.example/nested?token=secret2")

    monkeypatch.setattr(discovery, "_ebms_page_targets", fail_nested)
    monkeypatch.setattr(
        discovery, "_ebms_index_page_urls", lambda _html, *, base_url: [(f"{base_url}/nested?token=secret3", "Nested")]
    )
    assert await discovery._ebms_client_targets({}, "https://ebms.example/c1", "Client 1", {}, 10, session) == []
    assert "EBMS nested page discovery failed (ValueError)" in caplog.text
    assert "secret2" not in caplog.text
    assert "secret3" not in caplog.text


def test_ssl_context_and_canonical_url_log_redacted_fallbacks(monkeypatch, caplog):
    """SSL context and URL canonicalization fallbacks log exception types without leaking secrets."""
    caplog.set_level(logging.DEBUG, logger="process.mrf_source_discovery")

    discovery._default_ssl_context.cache_clear()
    original_import = builtins.__import__

    def fail_certifi(name, *args, **kwargs):
        if name == "certifi":
            raise ImportError("missing certifi")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fail_certifi)
    assert discovery._default_ssl_context() is not None
    discovery._default_ssl_context.cache_clear()
    monkeypatch.setattr(builtins, "__import__", original_import)
    assert "falling back to system SSL context (ImportError)" in caplog.text

    monkeypatch.setattr(discovery, "canonicalize_url", lambda _url: (_ for _ in ()).throw(ValueError("bad-token")))
    assert (
        discovery._canonical_or_none("https://example.test/x?token=secret-url")
        == "https://example.test/x?token=secret-url"
    )
    assert "URL canonicalization failed (ValueError)" in caplog.text
    assert "secret-url" not in caplog.text


@pytest.mark.asyncio
async def test_html_directory_frame_and_query_probe_log_redacted_fallbacks(monkeypatch, caplog):
    """HTML directory/iframe and Sapphire query probe fallbacks log exception types without secrets."""
    caplog.set_level(logging.WARNING, logger="process.mrf_source_discovery")
    session: Any = object()

    async def fail_fetch(*_args, **_kwargs):
        raise RuntimeError("upstream 503?token=hidden")

    monkeypatch.setattr(discovery, "_fetch_text", fail_fetch)
    monkeypatch.setattr(
        discovery, "_html_mrf_directory_urls", lambda *_args, **_kwargs: ["https://d.example/dir?token=h1"]
    )
    monkeypatch.setattr(
        discovery, "_html_mrf_frame_urls", lambda *_args, **_kwargs: ["https://f.example/frame?token=h2"]
    )
    assert (
        await discovery._nested_html_directory_targets(
            {}, "https://d.example", "<a/>", resolver={}, target_max_bytes=None, session=session
        )
        == []
    )
    assert (
        await discovery._html_directory_targets(
            {}, "<a/>", url="https://d.example", resolver={}, target_max_bytes=None, session=session
        )
        == []
    )
    assert (
        await discovery._html_frame_targets(
            {}, "<iframe/>", url="https://f.example", resolver={}, target_max_bytes=None, session=session
        )
        == []
    )

    monkeypatch.setattr(discovery, "_sapphire_query_probe_targets", fail_fetch)
    probe_ctx: Any = SimpleNamespace(session=session)
    assert await discovery._query_probe_targets({}, "https://s.example?token=h3", "plan", probe_ctx) == []
    assert "Nested HTML MRF directory fetch failed (RuntimeError)" in caplog.text
    assert "HTML MRF directory fetch failed (RuntimeError)" in caplog.text
    assert "HTML MRF iframe fetch failed (RuntimeError)" in caplog.text
    assert "Sapphire query probe failed (RuntimeError)" in caplog.text
    assert "hidden" not in caplog.text


@pytest.mark.asyncio
async def test_anthem_and_delegated_link_discovery_log_redacted_failures(monkeypatch, caplog):
    """Anthem script fetch and delegated HTML discovery log warnings without leaking query secrets."""
    caplog.set_level(logging.WARNING, logger="process.mrf_source_discovery")
    session: Any = object()

    async def fail_script_fetch(target_url: str, **_kwargs):
        if target_url == "https://anthem.example/landing":
            return '<script src="/app-script.js?token=s1"></script>'
        raise RuntimeError("script 500?token=s2")

    monkeypatch.setattr(discovery, "_fetch_text", fail_script_fetch)
    monkeypatch.setattr(discovery, "_anthem_s3_status_urls_from_script", lambda _text: [])
    monkeypatch.setattr(discovery, "_anthem_s3_toc_patterns_from_script", lambda *_args, **_kwargs: [])

    async def fake_anthem_context(*_args, **_kwargs):
        return []

    monkeypatch.setattr(discovery, "_resolve_anthem_s3_context_files", fake_anthem_context)
    assert await discovery._resolve_anthem_s3_mrf({}, "https://anthem.example/landing", {}, session) == []
    assert "Anthem S3 script fetch failed (RuntimeError)" in caplog.text

    async def fail_delegated(*_args, **_kwargs):
        raise RuntimeError("delegated timeout?token=s3")

    monkeypatch.setattr(discovery, "_fetch_text", lambda *_args, **_kwargs: asyncio.sleep(0, result="<html/>"))
    monkeypatch.setattr(
        discovery, "_delegated_mrf_source_urls_from_html", lambda *_args, **_kwargs: ["https://p.example/mrf?token=s4"]
    )
    monkeypatch.setattr(discovery, "_crawl_targets_for_source", fail_delegated)
    with pytest.raises(ValueError, match="no delegated MRF links found"):
        await discovery._resolve_html_delegated_mrf_links({}, "https://p.example", {}, session)
    assert "Delegated MRF link discovery failed (RuntimeError)" in caplog.text
    for leaked_secret in ("s1", "s2", "s3", "s4"):
        assert leaked_secret not in caplog.text


def test_main_redacted_cli_failure_logs_traceback_without_leaking_secrets(monkeypatch, caplog):
    """CLI rollback failure logs exception class and frames without leaking message secrets."""
    terminology_synonyms = importlib.import_module("process.terminology_synonyms")
    caplog.set_level(logging.ERROR, logger="main")

    async def explode():
        raise RuntimeError("postgresql://private.invalid?password=secret")

    monkeypatch.setattr(terminology_synonyms, "rollback_terminology_snapshot", explode)
    monkeypatch.setattr(app_main, "_run_async", asyncio.run)

    cli_result = CliRunner().invoke(app_main.manage, ["rollback-terminology-synonyms"])
    assert cli_result.exit_code == 1
    assert "terminology synonym rollback failed" in cli_result.output
    assert "private.invalid" not in cli_result.output
    assert "secret" not in cli_result.output
    assert "RuntimeError" in caplog.text
    assert "explode" in caplog.text
    assert "private.invalid" not in caplog.text
    assert "secret" not in caplog.text

    caplog.clear()
    app_main._log_redacted_cli_failure("synthetic no-tb failure", ValueError("hidden-secret"))
    assert "synthetic no-tb failure (ValueError)" in caplog.text
    assert "hidden-secret" not in caplog.text
