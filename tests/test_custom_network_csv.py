# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for custom network CSV parsing, schema models, migration, and grants."""

from __future__ import annotations

import gzip
import importlib.util
import json
import pathlib
import uuid

import pytest

from db.models.custom_network import (
    CustomNetwork,
    CustomNetworkClientState,
    CustomNetworkImportJob,
    CustomNetworkLocation,
    CustomNetworkMember,
    CustomNetworkMemberPrivate,
    CustomNetworkVersion,
)
from db.models.network_registry import NetworkRegistryIdentity
from process import custom_network_csv_parser as parser_mod
from process.custom_network_csv_parser import (
    CustomNetworkCSVParseError,
    _parse_python_parity,
    deterministic_location_id,
    deterministic_location_key,
    parse_custom_network_csv,
)
from process.custom_network_schema import (
    ALL_CUSTOM_NETWORK_TABLES,
    CUSTOM_NETWORK_ADDRESS_SCORE,
    CUSTOM_NETWORK_EXAMPLE_CSV,
    CUSTOM_NETWORK_ID_MAX,
    CUSTOM_NETWORK_ID_MIN,
    CUSTOM_NETWORK_SCHEMA,
    MAX_CUSTOM_NETWORK_ROWS,
    READER_SAFE_TABLES,
    STANDARD_NETWORK_ID_MAX,
    WRITER_ONLY_TABLES,
    ensure_custom_networks_schema_sync,
)

_EXPECTED_INDEX_NAMES: tuple[str, ...] = (
    "custom_network_owner_archived_idx",
    "custom_network_member_npi_idx",
    "custom_network_location_geog_idx",
    "custom_network_location_net_ver_addr_idx",
    "custom_network_location_npi_net_ver_idx",
    "custom_network_location_net_ver_loc_key_idx",
    "custom_network_location_net_ver_lat_long_idx",
    "custom_network_import_job_net_idem_uidx",
    "custom_network_import_job_net_created_idx",
    "custom_network_import_job_status_idx",
)


def test_example_csv_is_synthetic_and_parses_cleanly() -> None:
    parsed = parse_custom_network_csv(CUSTOM_NETWORK_EXAMPLE_CSV.encode("utf-8"))
    assert parsed.total_rows == 5
    assert parsed.valid_rows == 5
    assert parsed.invalid_rows == 0
    assert len(parsed.members) == 4
    assert parsed.duplicate_member_rows == 1
    assert parsed.skipped_po_box_count == 1
    assert len(parsed.locations) == 3
    for loc in parsed.locations:
        assert len(loc.location_key) == 64
        assert all(ch in "0123456789abcdef" for ch in loc.location_key)
        parsed_uuid = uuid.UUID(loc.location_id)
        assert str(parsed_uuid) == loc.location_id
        assert parsed_uuid.int != 0


def test_csv_parser_handles_bom_aliases_luhn_pobox_city_zip_and_dedupe() -> None:
    csv_text = (
        "\ufeffEntity Name,Organization Name,Street Address,Suite,City Name,State Name,ZIP Code,Tax ID,NPI Number,Comments\n"
        "Alpha Health,Alpha Clinic,100 North Main Street,Suite 200,Austin,Texas,78701-1234,12-3456789, 1000000004 ,First site\n"
        "Alpha Health,Alpha Clinic,100 N Main St,Ste 200,Austin,TX,78701,12-3456789,1000000004,Duplicate site\n"
        "Beta Health,Beta Mail,PO Box 420,,Portland,ME,04101,,1000000012,PO Box kept as member only\n"
        "Gamma Health,Gamma PMB,250 Oak Ave,PMB 84,Austin,TX,78702,,1000000020,PMB skipped as office\n"
        "Delta Health,Delta CityOnly,,,Austin,TX,78701,,1000000038,City zip rejected\n"
        "Epsilon Health,Bad Checksum,300 Pine Rd,,Austin,TX,78701,,1000000005,Bad Luhn\n"
        "Zeta Health,Bad Length,300 Pine Rd,,Austin,TX,78701,,12345,Short NPI\n"
    )
    parsed = _parse_python_parity(csv_text.encode("utf-8"), 100_000)

    assert parsed.total_rows == 7
    assert parsed.valid_rows == 5
    assert parsed.invalid_rows == 2
    assert len(parsed.members) == 4
    assert [member.npi for member in parsed.members] == [1000000004, 1000000012, 1000000020, 1000000038]
    assert parsed.duplicate_member_rows == 1
    assert parsed.duplicate_location_rows == 1
    assert parsed.skipped_po_box_count == 2
    assert parsed.unparseable_address_count == 1
    assert len(parsed.locations) == 1

    loc = parsed.locations[0]
    assert loc.npi == 1000000004
    assert loc.state_code == "TX"
    assert loc.zip5 == "78701"
    assert loc.zip4 == "1234"
    assert loc.house_number == "100"
    assert loc.street_match_key == "nmainst"
    assert loc.location_key == deterministic_location_key(1000000004, loc.address_key)
    assert loc.location_id == deterministic_location_id(1000000004, loc.address_key)


def test_csv_parser_gzip_autodetect_and_corrupt_gzip_rejected() -> None:
    raw = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"
    compressed = gzip.compress(raw)
    plain_parsed = parse_custom_network_csv(raw)
    gz_parsed = parse_custom_network_csv(compressed)
    assert plain_parsed.roster_sha256 == gz_parsed.roster_sha256
    assert plain_parsed.address_keys_sha256 == gz_parsed.address_keys_sha256
    assert plain_parsed.content_sha256 == gz_parsed.content_sha256

    with pytest.raises(CustomNetworkCSVParseError) as exc_info:
        parse_custom_network_csv(b"\x1f\x8b\x08\x00corrupted-gzip-stream")
    assert exc_info.value.code == "invalid_gzip"


def test_csv_parser_enforces_row_limit_before_dedupe_and_private_digest_sensitivity() -> None:
    csv_over = b"NPI\n1000000004\n1000000004\n1000000004\n"
    with pytest.raises(CustomNetworkCSVParseError) as exc_info:
        parse_custom_network_csv(csv_over, max_rows=2)
    assert exc_info.value.code == "row_limit_exceeded"

    first_parse = parse_custom_network_csv(b"NPI,TIN,Notes\n1000000004,11-1111111,Note A\n")
    second_parse = parse_custom_network_csv(b"NPI,TIN,Notes\n1000000004,11-1111111,Note B\n")
    assert first_parse.roster_sha256 == second_parse.roster_sha256
    assert first_parse.address_keys_sha256 == second_parse.address_keys_sha256
    assert first_parse.content_sha256 != second_parse.content_sha256


def test_csv_parser_zip4_digest_city_cap_and_nul_sanitization() -> None:
    zip4_a = parse_custom_network_csv(b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701-1234\n")
    zip4_b = parse_custom_network_csv(b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701-5678\n")
    assert zip4_a.address_keys_sha256 == zip4_b.address_keys_sha256
    assert zip4_a.content_sha256 != zip4_b.content_sha256

    long_city = "A" * 200
    csv_bytes = (
        f"NPI,Address,City,State,Zip\n1000000004,100 Main St,{long_city},TX,78701\n1000\x00BAD,100 Main St,Austin,TX,78701\n"
    ).encode()
    parsed = parse_custom_network_csv(csv_bytes)
    assert parsed.locations[0].city_name == "A" * 128
    assert parsed.invalid_rows == 1
    assert parsed.diagnostics[0]["npi"] == "1000BAD"
    assert "\x00" not in parsed.diagnostics[0]["message"]


def test_csv_parser_missing_npi_column_and_invalid_utf8() -> None:
    with pytest.raises(CustomNetworkCSVParseError) as missing_exc:
        parse_custom_network_csv(b"Business Name,City\nAlpha Clinic,Austin\n")
    assert missing_exc.value.code == "missing_npi_column"

    with pytest.raises(CustomNetworkCSVParseError) as utf8_exc:
        parse_custom_network_csv(b"\xff\xfe\x00\x00")
    assert utf8_exc.value.code == "invalid_utf8"


def test_csv_parser_normalizes_non_positive_max_rows_for_rust_and_parity(monkeypatch) -> None:
    csv_bytes = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"
    monkeypatch.setattr(parser_mod, "_rust_parser_fn", lambda: None)
    parity_zero = parse_custom_network_csv(csv_bytes, max_rows=0)
    parity_neg = parse_custom_network_csv(csv_bytes, max_rows=-10)
    direct_zero = _parse_python_parity(csv_bytes, 0)
    assert parity_zero.valid_rows == 1 and parity_neg.valid_rows == 1 and direct_zero.valid_rows == 1

    seen_limits: list[int] = []

    def fake_rust(raw: bytes, max_rows: int) -> str:
        seen_limits.append(max_rows)
        parsed = _parse_python_parity(raw, max_rows)
        return json.dumps(
            {
                "total_rows": parsed.total_rows,
                "valid_rows": parsed.valid_rows,
                "invalid_rows": parsed.invalid_rows,
                "duplicate_member_rows": parsed.duplicate_member_rows,
                "duplicate_location_rows": parsed.duplicate_location_rows,
                "skipped_po_box_count": parsed.skipped_po_box_count,
                "unparseable_address_count": parsed.unparseable_address_count,
                "roster_sha256": parsed.roster_sha256,
                "address_keys_sha256": parsed.address_keys_sha256,
                "content_sha256": parsed.content_sha256,
                "canon_ruleset_version": parsed.canon_ruleset_version,
                "members": [{"npi": member.npi} for member in parsed.members],
                "locations": [],
                "diagnostics": [],
                "diagnostics_truncated": False,
            }
        )

    monkeypatch.setattr(parser_mod, "_rust_parser_fn", lambda: fake_rust)
    rust_zero = parse_custom_network_csv(csv_bytes, max_rows=0)
    rust_neg = parse_custom_network_csv(csv_bytes, max_rows=-5)
    rust_explicit = parse_custom_network_csv(csv_bytes, max_rows=50)
    assert rust_zero.valid_rows == 1 and rust_neg.valid_rows == 1 and rust_explicit.valid_rows == 1
    assert seen_limits == [MAX_CUSTOM_NETWORK_ROWS, MAX_CUSTOM_NETWORK_ROWS, 50]


def test_custom_network_models_have_zero_fks_and_opt_out_runtime_sync() -> None:
    models = (
        CustomNetworkClientState,
        CustomNetwork,
        CustomNetworkVersion,
        CustomNetworkMember,
        CustomNetworkMemberPrivate,
        CustomNetworkLocation,
        CustomNetworkImportJob,
    )
    assert len(models) == len(ALL_CUSTOM_NETWORK_TABLES)
    for model in models:
        assert getattr(model, "__runtime_schema_sync__") is False
        assert model.__table__.schema == CUSTOM_NETWORK_SCHEMA
        assert len(model.__table__.foreign_keys) == 0

    assert CustomNetworkMember.__table__.c.taxonomy_array.nullable is True
    assert CustomNetworkLocation.__table__.c.taxonomy_array.nullable is True
    assert NetworkRegistryIdentity.__table__.c.network_id.identity.maxvalue == STANDARD_NETWORK_ID_MAX
    assert STANDARD_NETWORK_ID_MAX == 1_500_000_000
    assert CUSTOM_NETWORK_ID_MIN == 1_500_000_001
    assert CUSTOM_NETWORK_ID_MAX == 2_147_483_647
    assert CUSTOM_NETWORK_ADDRESS_SCORE == 65


def test_alembic_migration_chains_from_latest_head() -> None:
    repo_root = pathlib.Path(__file__).resolve().parents[1]
    mig_path = repo_root / "alembic" / "versions" / "20261231010000_custom_client_networks.py"
    spec = importlib.util.spec_from_file_location("custom_client_networks_mig", mig_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.revision == "20261231010000_custom_client_networks"
    assert module.down_revision == "20261230120000_ptg2_v4_shared_lifecycle_lock"


class _FakeResult:
    def __init__(self, *, scalar_value=None, entries=None):
        self._scalar = scalar_value
        self._entries = list(entries or ())

    def scalar(self):
        return self._scalar

    def all(self):
        return list(self._entries)

    def first(self):
        return self._entries[0] if self._entries else None


class _FakeSyncBootstrapConn:
    def __init__(
        self,
        *,
        is_already_bootstrapped: bool,
        seqmax: int = 2_147_483_647,
        reader_role: str = "serving_reader",
        has_leaked_private_priv: bool = False,
        has_inherited_private_priv: bool = False,
    ):
        self.is_already_bootstrapped = is_already_bootstrapped
        self.seqmax = seqmax
        self.reader_role = reader_role
        self.has_leaked_private_priv = has_leaked_private_priv
        self.has_inherited_private_priv = has_inherited_private_priv
        self.revoked_private_rels: set[str] = set()
        self.executed_sql: list[str] = []

    def _dispatch_bootstrap_query(self, sql: str, params: dict) -> _FakeResult:
        if sql.startswith("REVOKE ALL ON TABLE ") and f' FROM "{self.reader_role}"' in sql:
            rel_name = sql.removeprefix("REVOKE ALL ON TABLE ").split(" FROM ", 1)[0].strip()
            self.revoked_private_rels.add(rel_name)
            return _FakeResult()
        if "FROM pg_catalog.pg_roles" in sql:
            return _FakeResult(entries=[(self.reader_role,)])
        if "FROM pg_catalog.pg_sequence" in sql:
            return _FakeResult(entries=[(self.seqmax, "mrf", "network_registry_identity_network_id_seq", True)])
        if "FROM pg_catalog.pg_attribute" in sql:
            col_entries = (
                [("custom_network_member", "taxonomy_array"), ("custom_network_location", "taxonomy_array")]
                if self.is_already_bootstrapped
                else []
            )
            return _FakeResult(entries=col_entries)
        if "FROM pg_catalog.pg_namespace" in sql or "to_regclass(:seq_rel)" in sql:
            return _FakeResult(scalar_value=self.is_already_bootstrapped)
        if "to_regclass(:rel)" in sql:
            return _FakeResult(scalar_value=True)
        if "pg_get_serial_sequence" in sql:
            return _FakeResult(scalar_value="mrf.network_registry_identity_network_id_seq")
        if "FROM pg_catalog.pg_class" in sql:
            table_entries = [(name,) for name in ALL_CUSTOM_NETWORK_TABLES] if self.is_already_bootstrapped else []
            return _FakeResult(entries=table_entries)
        if "FROM pg_catalog.pg_indexes" in sql:
            index_entries = [(name,) for name in _EXPECTED_INDEX_NAMES] if self.is_already_bootstrapped else []
            return _FakeResult(entries=index_entries)
        if "has_table_privilege('public'" in sql:
            return _FakeResult(scalar_value=False)
        if "has_table_privilege(:role" in sql and any(
            f".{priv}" in str(params.get("rel") or "") for priv in WRITER_ONLY_TABLES
        ):
            rel = str(params.get("rel") or "")
            is_still_leaked = self.has_inherited_private_priv or (
                self.has_leaked_private_priv and rel not in self.revoked_private_rels
            )
            return _FakeResult(scalar_value=is_still_leaked)
        if "has_schema_privilege" in sql or "has_table_privilege" in sql:
            return _FakeResult(scalar_value=self.is_already_bootstrapped)
        if "COALESCE(MAX(network_id), 0)" in sql:
            return _FakeResult(scalar_value=42)
        return _FakeResult()

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.executed_sql.append(sql)
        return self._dispatch_bootstrap_query(sql, dict(params or {}))


def test_ensure_schema_is_zero_lock_noop_when_already_present(monkeypatch) -> None:
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "serving_reader")
    conn = _FakeSyncBootstrapConn(is_already_bootstrapped=True, seqmax=STANDARD_NETWORK_ID_MAX)
    summary = ensure_custom_networks_schema_sync(conn, include_indexes=True)
    assert summary["tables"] == []
    assert summary["indexes"] == []
    assert not any("pg_advisory_xact_lock" in sql for sql in conn.executed_sql)
    assert not any("CREATE TABLE" in sql for sql in conn.executed_sql)
    assert not any("ALTER TABLE" in sql for sql in conn.executed_sql)
    # Reader auto-discovery excludes writer roles (INSERT/UPDATE/DELETE) without touching relacl/relowner.
    probe_queries = [sql for sql in conn.executed_sql if "has_table_privilege(r.oid" in sql]
    assert probe_queries
    assert all(
        "NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'INSERT')" in sql
        for sql in probe_queries
    )
    assert all(
        "NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'UPDATE')" in sql
        for sql in probe_queries
    )
    assert all(
        "NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'DELETE')" in sql
        for sql in probe_queries
    )


def test_ensure_schema_detects_and_revokes_leaked_reader_privileges_on_private_tables(monkeypatch) -> None:
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "serving_reader")
    conn = _FakeSyncBootstrapConn(
        is_already_bootstrapped=True,
        seqmax=STANDARD_NETWORK_ID_MAX,
        has_leaked_private_priv=True,
    )
    ensure_custom_networks_schema_sync(conn, include_indexes=True)
    assert any("pg_advisory_xact_lock" in sql for sql in conn.executed_sql)
    for private_table in WRITER_ONLY_TABLES:
        assert any(
            f'REVOKE ALL ON TABLE custom_networks.{private_table} FROM "serving_reader"' in sql
            for sql in conn.executed_sql
        )


def test_ensure_schema_fails_closed_when_reader_retains_inherited_private_privilege(monkeypatch) -> None:
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "serving_reader")
    conn = _FakeSyncBootstrapConn(
        is_already_bootstrapped=True,
        seqmax=STANDARD_NETWORK_ID_MAX,
        has_leaked_private_priv=True,
        has_inherited_private_priv=True,
    )
    with pytest.raises(
        RuntimeError,
        match=r"Reader role serving_reader still retains effective privileges on writer-only table custom_networks\.custom_network_member_private",
    ):
        ensure_custom_networks_schema_sync(conn, include_indexes=True)


def test_ensure_schema_creates_tables_caps_identity_and_isolates_private_grants(monkeypatch) -> None:
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "serving_reader")
    conn = _FakeSyncBootstrapConn(is_already_bootstrapped=False, seqmax=2_147_483_647)
    summary = ensure_custom_networks_schema_sync(conn, include_indexes=True)
    assert len(summary["tables"]) == len(ALL_CUSTOM_NETWORK_TABLES)
    assert len(summary["indexes"]) == 10
    assert any("pg_advisory_xact_lock" in sql for sql in conn.executed_sql)
    assert any("SET LOCAL lock_timeout = '250ms'" in sql for sql in conn.executed_sql)
    assert any(
        'ALTER SEQUENCE "mrf"."network_registry_identity_network_id_seq" MAXVALUE 1500000000' in sql
        for sql in conn.executed_sql
    )
    assert not any("ALTER TABLE" in sql and "network_registry_identity" in sql for sql in conn.executed_sql)

    for safe_table in READER_SAFE_TABLES:
        assert any(
            f'GRANT SELECT ON TABLE custom_networks.{safe_table} TO "serving_reader"' in sql
            for sql in conn.executed_sql
        )
    for private_table in WRITER_ONLY_TABLES:
        assert any(
            f"REVOKE ALL ON TABLE custom_networks.{private_table} FROM PUBLIC" in sql for sql in conn.executed_sql
        )
        assert not any(f"GRANT SELECT ON TABLE custom_networks.{private_table}" in sql for sql in conn.executed_sql)
