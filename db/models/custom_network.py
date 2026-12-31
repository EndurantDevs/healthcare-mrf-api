# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQLAlchemy models for client-managed custom networks (`custom_networks` schema)."""

from __future__ import annotations

from sqlalchemy import (
    ARRAY,
    SMALLINT,
    TEXT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Double,
    Index,
    Integer,
    PrimaryKeyConstraint,
    Sequence,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import BYTEA, JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.types import UserDefinedType

from db.connection import Base

__all__ = (
    "CUSTOM_NETWORK_SCHEMA",
    "CUSTOM_NETWORK_ID_MIN",
    "CUSTOM_NETWORK_ID_MAX",
    "CustomNetworkGeographyPoint",
    "CustomNetworkClientState",
    "CustomNetwork",
    "CustomNetworkVersion",
    "CustomNetworkMember",
    "CustomNetworkMemberPrivate",
    "CustomNetworkLocation",
    "CustomNetworkImportJob",
)

CUSTOM_NETWORK_SCHEMA = "custom_networks"
CUSTOM_NETWORK_ID_MIN = 1_500_000_001
CUSTOM_NETWORK_ID_MAX = 2_147_483_647


class CustomNetworkGeographyPoint(UserDefinedType):
    """PostGIS WGS84 point geography column for custom network offices."""

    cache_ok = True

    def get_col_spec(self, **_kwargs):
        return "public.geography(Point, 4326)"


custom_network_id_seq = Sequence(
    "custom_network_id_seq",
    schema=CUSTOM_NETWORK_SCHEMA,
    start=CUSTOM_NETWORK_ID_MIN,
    increment=1,
    minvalue=CUSTOM_NETWORK_ID_MIN,
    maxvalue=CUSTOM_NETWORK_ID_MAX,
    cycle=False,
    data_type=Integer,
)


class CustomNetworkClientState(Base):
    """Authoritative monotonic revision and active-network counter per client."""

    __tablename__ = "custom_network_client_state"
    __runtime_schema_sync__ = False
    __table_args__ = (
        CheckConstraint("length(owner_client_id) BETWEEN 1 AND 64", name="custom_network_client_state_owner_ck"),
        CheckConstraint("revision >= 1", name="custom_network_client_state_revision_ck"),
        CheckConstraint("active_count >= 0", name="custom_network_client_state_active_count_ck"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    owner_client_id = Column(TEXT, primary_key=True)
    revision = Column(BigInteger, nullable=False, server_default=text("1"))
    active_count = Column(Integer, nullable=False, server_default=text("0"))
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())


class CustomNetwork(Base):
    """Editable control head for one client-owned custom network (`network_id > 1.5B`)."""

    __tablename__ = "custom_network"
    __runtime_schema_sync__ = False
    __table_args__ = (
        CheckConstraint(
            f"network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}",
            name="custom_network_id_range_ck",
        ),
        CheckConstraint("length(owner_client_id) BETWEEN 1 AND 64", name="custom_network_owner_ck"),
        CheckConstraint("length(btrim(display_name)) BETWEEN 1 AND 255", name="custom_network_display_name_ck"),
        CheckConstraint("jsonb_typeof(aliases) = 'array'", name="custom_network_aliases_ck"),
        CheckConstraint("address_mode IN ('db_plus_csv', 'csv_only')", name="custom_network_address_mode_ck"),
        CheckConstraint("active_version IS NULL OR active_version > 0", name="custom_network_active_version_ck"),
        CheckConstraint("previous_version IS NULL OR previous_version > 0", name="custom_network_previous_version_ck"),
        CheckConstraint(
            "previous_address_mode IS NULL OR previous_address_mode IN ('db_plus_csv', 'csv_only')",
            name="custom_network_previous_address_mode_ck",
        ),
        CheckConstraint("next_version_seq >= 0", name="custom_network_next_version_seq_ck"),
        CheckConstraint("mutation_revision >= 1", name="custom_network_mutation_revision_ck"),
        Index("custom_network_owner_archived_idx", "owner_client_id", "archived", "network_id"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    network_id = Column(
        Integer,
        custom_network_id_seq,
        primary_key=True,
        server_default=custom_network_id_seq.next_value(),
    )
    owner_client_id = Column(TEXT, nullable=False)
    display_name = Column(TEXT, nullable=False)
    aliases = Column(JSONB, nullable=False, server_default=text("'[]'::jsonb"))
    address_mode = Column(TEXT, nullable=False, server_default=text("'db_plus_csv'"))
    active_version = Column(Integer, nullable=True)
    previous_version = Column(Integer, nullable=True)
    previous_address_mode = Column(TEXT, nullable=True)
    next_version_seq = Column(Integer, nullable=False, server_default=text("0"))
    mutation_revision = Column(BigInteger, nullable=False, server_default=text("1"))
    archived = Column(Boolean, nullable=False, server_default=text("false"))
    archived_at = Column(TIMESTAMP(timezone=True), nullable=True)
    created_by = Column(TEXT, nullable=True)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())


class CustomNetworkVersion(Base):
    """Immutable version summary for one published custom network snapshot."""

    __tablename__ = "custom_network_version"
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("network_id", "version"),
        CheckConstraint(
            f"network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}",
            name="custom_network_version_id_range_ck",
        ),
        CheckConstraint("version > 0", name="custom_network_version_positive_ck"),
        CheckConstraint(
            "address_mode_at_build IN ('db_plus_csv', 'csv_only')",
            name="custom_network_version_mode_ck",
        ),
        CheckConstraint("jsonb_typeof(diagnostics_json) = 'object'", name="custom_network_version_diag_ck"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    network_id = Column(Integer, nullable=False)
    version = Column(Integer, nullable=False)
    roster_sha256 = Column(TEXT, nullable=False)
    address_keys_sha256 = Column(TEXT, nullable=False)
    content_sha256 = Column(TEXT, nullable=False)
    address_mode_at_build = Column(TEXT, nullable=False)
    total_rows = Column(Integer, nullable=False, server_default=text("0"))
    valid_rows = Column(Integer, nullable=False, server_default=text("0"))
    invalid_rows = Column(Integer, nullable=False, server_default=text("0"))
    unknown_npi_count = Column(Integer, nullable=False, server_default=text("0"))
    member_count = Column(Integer, nullable=False, server_default=text("0"))
    type1_count = Column(Integer, nullable=False, server_default=text("0"))
    type2_count = Column(Integer, nullable=False, server_default=text("0"))
    location_count = Column(Integer, nullable=False, server_default=text("0"))
    geocoded_archive_count = Column(Integer, nullable=False, server_default=text("0"))
    geocoded_openaddresses_count = Column(Integer, nullable=False, server_default=text("0"))
    reused_coord_count = Column(Integer, nullable=False, server_default=text("0"))
    skipped_po_box_count = Column(Integer, nullable=False, server_default=text("0"))
    ungeocoded_count = Column(Integer, nullable=False, server_default=text("0"))
    diagnostics_json = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    actor_user_id = Column(TEXT, nullable=True)
    deactivated_at = Column(TIMESTAMP(timezone=True), nullable=True)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())


class CustomNetworkMember(Base):
    """Reader-safe NPI membership rows for an immutable custom network version."""

    __tablename__ = "custom_network_member"
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("network_id", "version", "npi"),
        CheckConstraint(
            f"network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}",
            name="custom_network_member_id_range_ck",
        ),
        CheckConstraint("version > 0", name="custom_network_member_version_ck"),
        CheckConstraint("npi BETWEEN 1000000000 AND 2999999999", name="custom_network_member_npi_ck"),
        Index("custom_network_member_npi_idx", "npi", "network_id", "version"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    network_id = Column(Integer, nullable=False)
    version = Column(Integer, nullable=False)
    npi = Column(BigInteger, nullable=False)
    entity_type_code = Column(SMALLINT, nullable=True)
    primary_taxonomy_array = Column(ARRAY(Integer), nullable=False, server_default=text("'{}'::integer[]"))
    taxonomy_array = Column(ARRAY(Integer), nullable=True)
    npi_exists = Column(Boolean, nullable=False, server_default=text("false"))


class CustomNetworkMemberPrivate(Base):
    """Writer-only private CSV member attributes; never granted to serving reader roles."""

    __tablename__ = "custom_network_member_private"
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("network_id", "version", "npi"),
        CheckConstraint(
            f"network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}",
            name="custom_network_member_private_id_range_ck",
        ),
        CheckConstraint("version > 0", name="custom_network_member_private_version_ck"),
        CheckConstraint("npi BETWEEN 1000000000 AND 2999999999", name="custom_network_member_private_npi_ck"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    network_id = Column(Integer, nullable=False)
    version = Column(Integer, nullable=False)
    npi = Column(BigInteger, nullable=False)
    csv_business_name = Column(TEXT, nullable=True)
    tin = Column(TEXT, nullable=True)
    notes = Column(TEXT, nullable=True)


class CustomNetworkLocation(Base):
    """Reader-safe geocoded CSV street locations for an immutable custom network version."""

    __tablename__ = "custom_network_location"
    __runtime_schema_sync__ = False
    __table_args__ = (
        PrimaryKeyConstraint("network_id", "version", "npi", "address_key"),
        CheckConstraint(
            f"network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}",
            name="custom_network_location_id_range_ck",
        ),
        CheckConstraint("version > 0", name="custom_network_location_version_ck"),
        CheckConstraint("npi BETWEEN 1000000000 AND 2999999999", name="custom_network_location_npi_ck"),
        CheckConstraint("origin IN ('csv_geocoded', 'csv_asserted_db')", name="custom_network_location_origin_ck"),
        CheckConstraint(
            "geo_source IN ('archive_v2', 'archive_v2_premise', 'openaddresses', 'carried_forward')",
            name="custom_network_location_geo_source_ck",
        ),
        CheckConstraint(
            "location_id <> '00000000-0000-0000-0000-000000000000'::uuid",
            name="custom_network_location_id_non_nil_ck",
        ),
        CheckConstraint("location_key ~ '^[0-9a-f]{64}$'", name="custom_network_location_key_hex_ck"),
        CheckConstraint(
            "lat BETWEEN -90.0 AND 90.0 AND long BETWEEN -180.0 AND 180.0", name="custom_network_location_coord_ck"
        ),
        CheckConstraint("address_score BETWEEN 0 AND 100", name="custom_network_location_score_ck"),
        Index("custom_network_location_geog_idx", "geog", postgresql_using="gist"),
        Index("custom_network_location_net_ver_addr_idx", "network_id", "version", "address_key"),
        Index("custom_network_location_npi_net_ver_idx", "npi", "network_id", "version"),
        Index("custom_network_location_net_ver_loc_key_idx", "network_id", "version", "location_key"),
        Index("custom_network_location_net_ver_lat_long_idx", "network_id", "version", "lat", "long"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    network_id = Column(Integer, nullable=False)
    version = Column(Integer, nullable=False)
    npi = Column(BigInteger, nullable=False)
    address_key = Column(PG_UUID(as_uuid=True), nullable=False)
    premise_key = Column(PG_UUID(as_uuid=True), nullable=True)
    location_key = Column(String(64), nullable=False)
    location_id = Column(PG_UUID(as_uuid=True), nullable=False)
    origin = Column(TEXT, nullable=False)
    first_line = Column(TEXT, nullable=True)
    second_line = Column(TEXT, nullable=True)
    city_name = Column(TEXT, nullable=True)
    city_norm = Column(TEXT, nullable=True)
    state_code = Column(String(2), nullable=True)
    zip5 = Column(String(5), nullable=True)
    zip4 = Column(String(4), nullable=True)
    zip5_valid = Column(Boolean, nullable=False, server_default=text("false"))
    country_code = Column(String(8), nullable=False, server_default=text("'US'"))
    formatted_address = Column(TEXT, nullable=True)
    lat = Column(Double, nullable=False)
    long = Column(Double, nullable=False)
    geog = Column(CustomNetworkGeographyPoint(), nullable=False)
    geo_source = Column(TEXT, nullable=False)
    address_score = Column(SMALLINT, nullable=False, server_default=text("65"))
    entity_type_code = Column(SMALLINT, nullable=True)
    primary_taxonomy_array = Column(ARRAY(Integer), nullable=False, server_default=text("'{}'::integer[]"))
    taxonomy_array = Column(ARRAY(Integer), nullable=True)


class CustomNetworkImportJob(Base):
    """Writer-only async CSV import staging and diagnostics ledger."""

    __tablename__ = "custom_network_import_job"
    __runtime_schema_sync__ = False
    __table_args__ = (
        CheckConstraint(
            f"network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}",
            name="custom_network_import_job_id_range_ck",
        ),
        CheckConstraint("length(owner_client_id) BETWEEN 1 AND 64", name="custom_network_import_job_owner_ck"),
        CheckConstraint("address_mode IN ('db_plus_csv', 'csv_only')", name="custom_network_import_job_mode_ck"),
        CheckConstraint(
            "status IN ('queued', 'running', 'published', 'noop_unchanged', 'failed')",
            name="custom_network_import_job_status_ck",
        ),
        CheckConstraint("csv_bytes >= 0", name="custom_network_import_job_bytes_ck"),
        CheckConstraint("result_version IS NULL OR result_version > 0", name="custom_network_import_job_version_ck"),
        CheckConstraint("jsonb_typeof(progress_json) = 'object'", name="custom_network_import_job_progress_ck"),
        CheckConstraint("jsonb_typeof(diagnostics_json) = 'object'", name="custom_network_import_job_diag_ck"),
        Index(
            "custom_network_import_job_net_idem_uidx",
            "network_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        Index("custom_network_import_job_net_created_idx", "network_id", text("created_at DESC")),
        Index(
            "custom_network_import_job_status_idx",
            "status",
            "lease_expires_at",
            postgresql_where=text("status IN ('queued', 'running')"),
        ),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    )

    job_id = Column(PG_UUID(as_uuid=True), primary_key=True)
    network_id = Column(Integer, nullable=False)
    owner_client_id = Column(TEXT, nullable=False)
    address_mode = Column(TEXT, nullable=False)
    status = Column(TEXT, nullable=False, server_default=text("'queued'"))
    csv_gzip = Column(BYTEA, nullable=True)
    csv_sha256 = Column(TEXT, nullable=False)
    csv_bytes = Column(Integer, nullable=False)
    idempotency_key = Column(TEXT, nullable=True)
    lease_id = Column(PG_UUID(as_uuid=True), nullable=True)
    lease_expires_at = Column(TIMESTAMP(timezone=True), nullable=True)
    result_version = Column(Integer, nullable=True)
    error_code = Column(TEXT, nullable=True)
    error_message = Column(TEXT, nullable=True)
    progress_json = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    diagnostics_json = Column(JSONB, nullable=False, server_default=text("'{}'::jsonb"))
    actor_user_id = Column(TEXT, nullable=True)
    created_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False, server_default=func.now())
