# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for SocrataProfileStore parameterized validation SQL."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import asyncpg as pg_asyncpg

from process import (
    alabama_profile_store,
    cms_open_payments_trials_store,
    cms_order_referring_store,
    colorado_profile_store,
    connecticut_profile_store,
    delaware_profile_store,
    kansas_profile_store,
    maryland_profile_store,
    new_jersey_profile_store,
    oregon_profile_store,
    texas_profile_store,
    virginia_profile_store,
    washington_profile_store,
)
from process import provider_profile_source_store as shared
from process.socrata_profile_store import (
    SocrataFactRule,
    SocrataProfileStore,
    SocrataStoreConfig,
    build_socrata_store_and_completion,
)

_DIALECTS = (postgresql.dialect(), pg_asyncpg.dialect())
_EXPECTED_BASE_BIND_KEYS = {"run_ids", "source_key", "schema_version"}
_EXPECTED_BUNDLE_BIND_KEYS = {"run_id", "license_pattern", "source_record_prefix"}
_SOCRATA_STORES: tuple[tuple[str, SocrataProfileStore], ...] = (
    ("alabama", alabama_profile_store.store),
    ("colorado", colorado_profile_store.store),
    ("connecticut", connecticut_profile_store.store),
    ("delaware", delaware_profile_store.store),
    ("kansas", kansas_profile_store.store),
    ("maryland", maryland_profile_store.store),
    ("new_jersey", new_jersey_profile_store.store),
    ("oregon", oregon_profile_store.store),
    ("texas", texas_profile_store.store),
    ("virginia", virginia_profile_store.store),
    ("washington", washington_profile_store.store),
)


def _compiled_bind_keys(statement: Any, dialect: Any) -> set[str]:
    compiled = statement.compile(dialect=dialect)
    return set(compiled.params.keys())


@pytest.mark.parametrize(("store_name", "store_instance"), _SOCRATA_STORES)
def test_store_sql_bind_params(store_name: str, store_instance: SocrataProfileStore) -> None:
    """Compile every Socrata store SQL query and verify strictly expected bind parameters."""
    base_statement = store_instance._retained_counts_statement("mrf")
    bundle_statement = store_instance._bundle_counts_statement()
    for dialect in _DIALECTS:
        assert _compiled_bind_keys(base_statement, dialect) == _EXPECTED_BASE_BIND_KEYS, store_name
        assert _compiled_bind_keys(bundle_statement, dialect) == _EXPECTED_BUNDLE_BIND_KEYS, store_name


def test_cms_order_referring_bind_params() -> None:
    """Compile CMS Order & Referring retained-counts SQL and verify strictly expected bind parameters."""
    statement = cms_order_referring_store.store._retained_counts_statement("mrf")
    for dialect in _DIALECTS:
        assert _compiled_bind_keys(statement, dialect) == _EXPECTED_BASE_BIND_KEYS


def test_cms_open_payments_trials_bind_params() -> None:
    """Compile CMS Open Payments Clinical Trials retained-counts SQL and verify strictly expected bind parameters."""
    statement = cms_open_payments_trials_store.store._retained_counts_statement("mrf")
    for dialect in _DIALECTS:
        assert _compiled_bind_keys(statement, dialect) == _EXPECTED_BASE_BIND_KEYS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("store_instance", "expected_pattern", "expected_prefix"),
    [
        (alabama_profile_store.store, r"^(?:MD|DO|L)\.[0-9]{1,6}[A-Z]{0,2}$", "alabama-albme:"),
        (delaware_profile_store.store, r"^(?:C12|C[127NVLT])-[0-9A-Z]{5,9}$", "delaware-dpr:"),
        (oregon_profile_store.store, r"^(?:MD|DO)[1-9][0-9]{0,7}$", "oregon-omb:"),
        (kansas_profile_store.store, r"^0[45]-[0-9]{5,7}$", "kansas-ksbha:"),
    ],
)
async def test_retained_counts_binds_regex(
    monkeypatch: pytest.MonkeyPatch,
    store_instance: SocrataProfileStore,
    expected_pattern: str,
    expected_prefix: str,
) -> None:
    """Verify retained_counts binds regex patterns and source prefixes without colon misparsing."""
    synthetic_run_id = "a" * 32
    captured_calls: list[dict[str, Any]] = []

    async def _fake_base_counts(_self: Any, _run_id: str) -> dict[str, int]:
        return {
            "retained_source_records": 25,
            "received_profiles": 25,
            "invalid_source_records": 0,
            "retained_facts": 50,
            "matched_public_providers": 20,
            "portfolio_only_public_providers": 0,
            "invalid_facts": 0,
            "foreign_artifacts": 0,
        }

    async def _fake_first(statement: Any, **bound_by_name: Any) -> Any:
        for dialect in _DIALECTS:
            compiled = statement.compile(dialect=dialect)
            assert set(compiled.params.keys()) == set(bound_by_name.keys())
        captured_calls.append(dict(bound_by_name))
        return SimpleNamespace(_mapping={"duplicate_licenses": 0, "invalid_bundle_records": 0})

    async def _fake_all(_statement: Any, **_bound_by_name: Any) -> list[Any]:
        return [SimpleNamespace(artifact_id="synthetic-artifact-1")]

    monkeypatch.setattr(shared.SourceProfileStore, "retained_counts", _fake_base_counts)
    monkeypatch.setattr(shared, "db", SimpleNamespace(first=_fake_first, all=_fake_all))

    counts_by_metric = await store_instance.retained_counts(synthetic_run_id)

    assert len(captured_calls) == 1
    assert captured_calls[0] == {
        "run_id": synthetic_run_id,
        "license_pattern": expected_pattern,
        "source_record_prefix": expected_prefix,
    }
    assert counts_by_metric["duplicate_licenses"] == 0
    assert counts_by_metric["invalid_bundle_records"] == 0
    assert counts_by_metric["invalid_bundle_artifacts"] == 0


def test_colon_agency_and_regex_safe() -> None:
    """Ensure colons in agency names and non-capturing regexes never create stray bind parameters."""
    synthetic_config = SocrataStoreConfig(
        importer="synthetic-colon-profile",
        source_key="synthetic-colon",
        schema_version="2026-12-22",
        jurisdiction="ZZ",
        agency="Synthetic Board: Medicine: Practice",
        roster_url="https://example.invalid/roster.csv",
        coverage_scope="state_physicians",
        error_prefix="synthetic_colon_profile",
        categories=("licenses",),
        fact_rules=(SocrataFactRule("licenses", "state_licensure_record", sensitive=False, public_default=True),),
        license_sql_pattern=r"^(?:MD|DO):[0-9]{4}$",
        min_first_publish_records=10,
    )
    synthetic_store, _ = build_socrata_store_and_completion(synthetic_config)
    base_statement = synthetic_store._retained_counts_statement("mrf")
    bundle_statement = synthetic_store._bundle_counts_statement()
    for dialect in _DIALECTS:
        assert _compiled_bind_keys(base_statement, dialect) == _EXPECTED_BASE_BIND_KEYS
        assert _compiled_bind_keys(bundle_statement, dialect) == _EXPECTED_BUNDLE_BIND_KEYS
    assert "chr(58)" in str(base_statement)
