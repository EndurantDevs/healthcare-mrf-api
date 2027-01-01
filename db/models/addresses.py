# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ORM declarations for provider/MRF/facility addresses, geocoding, aliases, and unified address bridges."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    JSON,
    SMALLINT,
    TEXT,
    TIMESTAMP,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Identity,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import declared_attr

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import move_address_key_column_to_end

__all__ = (
    "AddressPrototype",
    "AddressArchive",
    "AddressAliasStateV1",
    "AddressAliasArtifactStateV1",
    "AddressAliasRunV1",
    "AddressAliasCandidateV1",
    "AddressAliasV1",
    "OpenAddressesGeocode",
    "OpenAddressesZipRecovery",
    "NPIAddress",
    "MRFAddress",
    "MRFAddressEvidence",
    "DoctorClinicianAddress",
    "FacilityAnchor",
    "FacilityAnchorNPIOverride",
    "FacilityAnchorNPICandidate",
    "EntityAddressEvidence",
    "EntityAddressPlanBridge",
    "EntityAddressNetworkBridge",
    "EntityAddressProcedureBridge",
    "EntityAddressMedicationBridge",
)


class AddressPrototype(Base, JSONOutputMixin):
    __abstract__ = True

    @declared_attr
    def __table_args__(cls):
        return {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True}

    checksum = Column(BigInteger, primary_key=True, autoincrement=False)
    first_line = Column(String)
    second_line = Column(String)
    city_name = Column(String)
    state_name = Column(String)
    postal_code = Column(String)
    country_code = Column(String)
    telephone_number = Column(String)
    fax_number = Column(String)
    formatted_address = Column(String)
    lat = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None))
    long = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None))
    date_added = Column(DATE)
    place_id = Column(String)


class AddressArchive(AddressPrototype):
    __tablename__ = "address_archive"
    __main_table__ = __tablename__
    __my_index_elements__ = ["checksum"]


class AddressAliasStateV1(Base, JSONOutputMixin):
    __tablename__ = "address_alias_state_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("singleton"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["singleton"]

    singleton = Column(Boolean, nullable=False)
    schema_version = Column(SMALLINT, nullable=False)
    active_ruleset_version = Column(SMALLINT, nullable=False)
    generation = Column(BigInteger, nullable=False)
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False)


class AddressAliasArtifactStateV1(Base, JSONOutputMixin):
    __runtime_schema_sync__ = False
    __tablename__ = "address_alias_artifact_state_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("artifact_name"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["artifact_name"]

    artifact_name = Column(String(128), nullable=False)
    generation = Column(BigInteger, nullable=False)
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False)


class AddressAliasRunV1(Base, JSONOutputMixin):
    __tablename__ = "address_alias_run_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("run_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["run_id"]

    run_id = Column(PG_UUID(as_uuid=True), nullable=False)
    alias_kind = Column(String(64), nullable=False)
    ruleset_version = Column(SMALLINT, nullable=False)
    mode = Column(String(16), nullable=False)
    status = Column(String(16), nullable=False)
    reviewed_shadow_run_id = Column(PG_UUID(as_uuid=True))
    reviewed_candidate_digest = Column(String(64))
    reviewed_by = Column(String(256))
    reviewed_at = Column(TIMESTAMP(timezone=True))
    candidate_digest = Column(String(64))
    evidence_digest = Column(String(64))
    scope_state_code = Column(String(2))
    scope_zip_prefix = Column(String(5))
    last_source_address_key = Column(PG_UUID(as_uuid=True))
    archive_row_count = Column(BigInteger, nullable=False)
    source_count = Column(BigInteger, nullable=False)
    candidate_source_count = Column(BigInteger, nullable=False)
    candidate_row_count = Column(BigInteger, nullable=False)
    no_candidate_count = Column(BigInteger, nullable=False)
    active_skipped_count = Column(BigInteger, nullable=False)
    eligible_count = Column(BigInteger, nullable=False)
    ambiguous_count = Column(BigInteger, nullable=False)
    insufficient_provenance_count = Column(BigInteger, nullable=False)
    backfill_target_count = Column(BigInteger, nullable=False)
    evidence_target_count = Column(BigInteger, nullable=False)
    evidence_pair_count = Column(BigInteger, nullable=False)
    provenance_update_count = Column(BigInteger, nullable=False)
    reason_buckets = Column(JSONB, nullable=False)
    sample_rows = Column(JSONB, nullable=False)
    error_text = Column(TEXT)
    started_at = Column(TIMESTAMP(timezone=True), nullable=False)
    completed_at = Column(TIMESTAMP(timezone=True))


class AddressAliasCandidateV1(Base, JSONOutputMixin):
    __tablename__ = "address_alias_candidate_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("run_id", "source_address_key", "target_address_key"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["run_id", "source_address_key", "target_address_key"]

    run_id = Column(PG_UUID(as_uuid=True), nullable=False)
    source_address_key = Column(PG_UUID(as_uuid=True), nullable=False)
    source_identity_key = Column(TEXT, nullable=False)
    target_address_key = Column(PG_UUID(as_uuid=True), nullable=False)
    target_identity_key = Column(TEXT, nullable=False)
    candidate_count = Column(Integer, nullable=False)
    target_strict_source_bits = Column(Integer, nullable=False)
    target_strict_source_count = Column(SMALLINT, nullable=False)
    decision = Column(String(32), nullable=False)
    match_rule = Column(String(64))
    match_classification = Column(String(16))
    evidence_npi = Column(BigInteger)
    evidence_npi_count = Column(Integer)
    review_status = Column(String(24), nullable=False)
    reviewed_by = Column(String(256))
    reviewed_at = Column(TIMESTAMP(timezone=True))
    review_reason = Column(TEXT)


class AddressAliasV1(Base, JSONOutputMixin):
    __tablename__ = "address_alias_v1"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("alias_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["alias_id"]

    alias_id = Column(BigInteger, Identity(always=True), nullable=False)
    source_address_key = Column(PG_UUID(as_uuid=True), nullable=False)
    source_identity_key = Column(TEXT, nullable=False)
    target_address_key = Column(PG_UUID(as_uuid=True), nullable=False)
    target_identity_key = Column(TEXT, nullable=False)
    alias_kind = Column(String(64), nullable=False)
    ruleset_version = Column(SMALLINT, nullable=False)
    target_strict_source_bits = Column(Integer, nullable=False)
    target_strict_source_count = Column(SMALLINT, nullable=False)
    candidate_count = Column(Integer, nullable=False)
    shadow_run_id = Column(PG_UUID(as_uuid=True), nullable=False)
    apply_run_id = Column(PG_UUID(as_uuid=True), nullable=False)
    reviewed_candidate_digest = Column(String(64), nullable=False)
    applied_at = Column(TIMESTAMP(timezone=True), nullable=False)
    revoked_at = Column(TIMESTAMP(timezone=True))
    revoked_reason = Column(TEXT)
    revoked_by = Column(String(256))
    revoke_run_id = Column(PG_UUID(as_uuid=True))
    created_at = Column(TIMESTAMP(timezone=True), nullable=False)
    updated_at = Column(TIMESTAMP(timezone=True), nullable=False)


class OpenAddressesGeocode(Base, JSONOutputMixin):
    __tablename__ = "openaddresses_geocode"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("row_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["row_hash"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("state_code", "zip5", "house_number", "street_match_key"),
            "name": "openaddresses_exact_idx",
        },
        {
            "index_elements": ("address_key",),
            "name": "openaddresses_address_key_idx",
            "where": "address_key IS NOT NULL",
        },
        {"index_elements": ("source",), "name": "openaddresses_source_idx"},
    ]

    row_hash = Column(String(64), nullable=False)
    address_key = Column(PG_UUID(as_uuid=True))
    identity_key = Column(TEXT)
    house_number = Column(TEXT, nullable=False)
    street_match_key = Column(TEXT, nullable=False)
    street_name = Column(TEXT)
    unit = Column(TEXT)
    city_name = Column(TEXT)
    state_code = Column(String(2), nullable=False)
    zip5 = Column(String(5), nullable=False)
    zip5_source = Column(TEXT)
    zip5_restored_at = Column(TIMESTAMP(timezone=True))
    formatted_address = Column(TEXT)
    lat = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None), nullable=False)
    long = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None), nullable=False)
    source = Column(TEXT)
    data_id = Column(Integer)
    job_id = Column(Integer)
    feature_id = Column(TEXT)
    accuracy = Column(TEXT)
    source_updated = Column(TIMESTAMP(timezone=True))
    imported_at = Column(TIMESTAMP(timezone=True), nullable=False)


class OpenAddressesZipRecovery(Base, JSONOutputMixin):
    __tablename__ = "openaddresses_zip_recovery"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("raw_hash"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["raw_hash"]

    raw_hash = Column(String(64), nullable=False)
    restore_bucket = Column(Integer, nullable=False)
    house_number = Column(TEXT, nullable=False)
    street_match_key = Column(TEXT, nullable=False)
    street_name = Column(TEXT, nullable=False)
    unit = Column(TEXT)
    city_name = Column(TEXT)
    state_code = Column(String(2), nullable=False)
    lat = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None), nullable=False)
    long = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None), nullable=False)
    source = Column(TEXT)
    data_id = Column(Integer)
    job_id = Column(Integer)
    feature_id = Column(TEXT)
    accuracy = Column(TEXT)
    source_updated = Column(TIMESTAMP(timezone=True))
    imported_at = Column(TIMESTAMP(timezone=True), nullable=False)


class NPIAddress(AddressPrototype):
    __tablename__ = "npi_address"
    __main_table__ = __tablename__
    __my_index_elements__ = ["npi", "type", "checksum"]
    __my_initial_indexes__ = [{"index_elements": ("checksum",)}]

    __my_additional_indexes__ = [
        {"index_elements": ("type", "npi"), "name": "type_npi"},
        {"index_elements": ("type", "state_name", "city_name", "npi"), "name": "type_state_city_npi"},
        {
            "index_elements": ("state_name", "city_name", "npi"),
            "name": "primary_state_city_npi",
            "where": "type='primary'",
        },
        {
            "index_elements": ("lat", "long", "npi"),
            "name": "primary_lat_long_npi",
            "where": "type='primary' AND lat IS NOT NULL AND long IS NOT NULL",
        },
        {
            "index_elements": ("LEFT(postal_code, 5)", "npi"),
            "name": "primary_postal_code_5_npi",
            "where": "type='primary'",
        },
        {
            "index_elements": (
                "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
                "npi",
            ),
            "name": "primary_phone_digits_npi",
            "where": "type='primary'",
        },
        {
            "index_elements": ("phone_number", "npi"),
            "name": "primary_phone_number_npi",
            "where": "type='primary' AND phone_number IS NOT NULL AND phone_number <> ''",
        },
        {
            "index_elements": ("npi",),
            "name": "primary_with_coverage_npi",
            "where": "type='primary' AND NOT (plans_network_array @@ '0'::query_int)",
        },
        {
            "index_elements": ("taxonomy_array gin__int_ops",),
            "using": "gin",
            "name": "taxonomy_array",
        },
        {
            "index_elements": ("plans_network_array gin__int_ops",),
            "using": "gin",
            "name": "plans_network_array",
        },
        {
            "index_elements": ("procedures_array gin__int_ops",),
            "using": "gin",
            "name": "procedures_array",
        },
        {
            "index_elements": ("medications_array gin__int_ops",),
            "using": "gin",
            "name": "medications_array",
        },
        {
            "index_elements": (
                "taxonomy_array gin__int_ops",
                "plans_network_array gin__int_ops",
            ),
            "using": "gin",
            "name": "taxonomy_plans_network",
        },
        {
            "index_elements": ("Geography(ST_MakePoint((long)::double precision, (lat)::double precision))",),
            "using": "gist",
            "name": "geo_idx",
            "where": "type='primary' OR type='secondary'",
        },
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    npi = Column(BigInteger, primary_key=True)
    type = Column(String, primary_key=True)
    taxonomy_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    plans_network_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    procedures_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    medications_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    address_key = Column(PG_UUID(as_uuid=True))
    phone_number = Column(String(15))
    phone_extension = Column(String(16))
    fax_number_digits = Column(String(15))
    fax_extension = Column(String(16))


class MRFAddress(AddressPrototype):
    __tablename__ = "mrf_address"
    __main_table__ = __tablename__
    __my_index_elements__ = ["npi", "type", "checksum"]
    __my_initial_indexes__ = [{"index_elements": ("checksum",)}]
    __my_additional_indexes__ = [
        {"index_elements": ("type", "npi"), "name": "type_npi"},
        {
            "index_elements": ("state_name", "city_name", "npi"),
            "name": "practice_state_city_npi",
            "where": "type='practice'",
        },
        {
            "index_elements": ("LEFT(postal_code, 5)", "npi"),
            "name": "practice_postal_code_5_npi",
            "where": "type='practice'",
        },
        {
            "index_elements": (
                "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
                "npi",
            ),
            "name": "practice_phone_digits_npi",
            "where": "type='practice'",
        },
        {
            "index_elements": ("phone_number", "npi"),
            "name": "practice_phone_number_npi",
            "where": "type='practice' AND phone_number IS NOT NULL AND phone_number <> ''",
        },
        {
            "index_elements": ("address_sources",),
            "using": "gin",
            "name": "address_sources",
        },
        {
            "index_elements": ("source_issuer_ids",),
            "using": "gin",
            "name": "source_issuer_ids",
        },
        {
            "index_elements": ("source_issuer_names",),
            "using": "gin",
            "name": "source_issuer_names",
        },
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    npi = Column(BigInteger, primary_key=True)
    type = Column(String, primary_key=True)
    source_count = Column(Integer, nullable=False, server_default="0")
    address_sources = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    source_record_ids = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    source_import_ids = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    source_import_dates = Column(ARRAY(DATE), nullable=False, server_default=text("'{}'::date[]"))
    source_issuer_ids = Column(ARRAY(Integer), nullable=False, server_default=text("'{}'::integer[]"))
    source_issuer_names = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    source_urls = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    address_key = Column(PG_UUID(as_uuid=True))
    phone_number = Column(String(15))
    phone_extension = Column(String(16))
    fax_number_digits = Column(String(15))
    fax_extension = Column(String(16))


class MRFAddressEvidence(Base, JSONOutputMixin):
    __tablename__ = "mrf_address_evidence"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("evidence_checksum"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["evidence_checksum"]
    __my_additional_indexes__ = [
        {
            "index_elements": ("npi", "type", "checksum"),
            "name": "npi_type_checksum",
        },
        {
            "index_elements": ("issuer_id", "year"),
            "name": "issuer_year",
        },
        {
            "index_elements": ("import_id",),
            "name": "import_id",
        },
        {
            "index_elements": ("checksum",),
            "name": "checksum",
        },
        {
            "index_elements": ("address_key",),
            "name": "address_key",
        },
    ]

    evidence_checksum = Column(BigInteger, nullable=False)
    npi = Column(BigInteger, nullable=False)
    type = Column(String, nullable=False)
    checksum = Column(BigInteger, nullable=False)
    issuer_id = Column(Integer)
    issuer_name = Column(String)
    year = Column(Integer)
    checksum_network = Column(BigInteger)
    network_tier = Column(String)
    import_id = Column(String, nullable=False)
    import_date = Column(DATE)
    address_source = Column(String, nullable=False, server_default="marketplace_provider")
    source_table = Column(String, nullable=False, server_default="plan_npi_raw")
    source_url = Column(String)
    source_record_id = Column(String, nullable=False)
    first_line = Column(String)
    second_line = Column(String)
    city_name = Column(String)
    state_name = Column(String)
    postal_code = Column(String)
    country_code = Column(String)
    telephone_number = Column(String)
    phone_number = Column(String(15))
    phone_extension = Column(String(16))
    fax_number_digits = Column(String(15))
    fax_extension = Column(String(16))
    observed_at = Column(TIMESTAMP)
    address_key = Column(PG_UUID(as_uuid=True))


class DoctorClinicianAddress(Base, JSONOutputMixin):
    __runtime_schema_sync__ = False
    __tablename__ = "doctor_clinician_address"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("npi", "address_checksum"),
        {
            "schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf",
            "extend_existing": True,
            "info": {"managed_immutable_storage": True},
        },
    )
    __my_index_elements__ = ["npi", "address_checksum"]
    __my_additional_indexes__ = [
        {"index_elements": ("zip_code", "provider_type"), "name": "zip_provider_type"},
        {"index_elements": ("zip_code",), "name": "zip"},
        {"index_elements": ("state", "city"), "name": "state_city"},
        {"index_elements": ("provider_type",), "name": "provider_type"},
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    npi = Column(BigInteger, nullable=False)
    address_checksum = Column(BigInteger, nullable=False)
    address_line1 = Column(String(256))
    address_line2 = Column(String(256))
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    provider_type = Column(String(128))
    latitude = Column(Float)
    longitude = Column(Float)
    updated_at = Column(DateTime)
    address_key = Column(PG_UUID(as_uuid=True))


class FacilityAnchor(Base, JSONOutputMixin):
    __tablename__ = "facility_anchor"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["id"]
    __my_additional_indexes__ = [
        {"index_elements": ("facility_type", "latitude", "longitude"), "name": "type_geo"},
        {"index_elements": ("state", "zip_code", "facility_type"), "name": "state_zip_type"},
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    id = Column(String(128), nullable=False)
    name = Column(String(256), nullable=False)
    facility_type = Column(String(64), nullable=False)
    address_line1 = Column(String(256))
    city = Column(String(128))
    state = Column(String(2))
    zip_code = Column(String(16))
    latitude = Column(Float)
    longitude = Column(Float)
    telephone_number = Column(String(32))
    npi = Column(BigInteger)
    medicare_ccn = Column(String(32))
    health_center_number = Column(String(64))
    health_center_organization_id = Column(String(64))
    bphc_assigned_number = Column(String(64))
    health_center_name = Column(String(256))
    health_center_organization_address_line1 = Column(String(256))
    health_center_organization_city = Column(String(128))
    health_center_organization_state = Column(String(2))
    health_center_organization_zip_code = Column(String(16))
    source_dataset = Column(String(64), nullable=False)
    updated_at = Column(DateTime)
    address_key = Column(PG_UUID(as_uuid=True))


class FacilityAnchorNPIOverride(Base, JSONOutputMixin):
    __tablename__ = "facility_anchor_npi_override"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("facility_anchor_id", "npi"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["facility_anchor_id", "npi"]
    __my_additional_indexes__ = [
        {"index_elements": ("status",), "name": "status"},
        {"index_elements": ("npi",), "name": "npi"},
        {"index_elements": ("updated_at",), "name": "updated_at"},
    ]

    facility_anchor_id = Column(String(128), nullable=False)
    npi = Column(BigInteger, nullable=False)
    status = Column(String(32), nullable=False, default="approved", server_default="approved")
    confidence = Column(Float)
    method = Column(String(64))
    source = Column(String(128))
    evidence = Column(JSON)
    reviewed_by = Column(String(128))
    reviewed_at = Column(DateTime)
    updated_at = Column(DateTime)


class FacilityAnchorNPICandidate(Base, JSONOutputMixin):
    __tablename__ = "facility_anchor_npi_candidate"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("candidate_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["candidate_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("facility_anchor_id",), "name": "facility_anchor"},
        {"index_elements": ("location_key",), "name": "location_key"},
        {"index_elements": ("candidate_npi",), "name": "candidate_npi", "where": "candidate_npi IS NOT NULL"},
        {"index_elements": ("candidate_status",), "name": "candidate_status"},
        {"index_elements": ("review_status",), "name": "review_status"},
        {"index_elements": ("source_run_id",), "name": "source_run_id"},
    ]

    candidate_id = Column(String(64), nullable=False)
    location_key = Column(String(64), nullable=False)
    address_key = Column(PG_UUID(as_uuid=True))
    facility_anchor_id = Column(String(128), nullable=False)
    facility_type = Column(String(64))
    entity_name = Column(String(256))
    first_line = Column(String(256))
    city_name = Column(String(128))
    state_name = Column(String(2))
    postal_code = Column(String(16))
    telephone_number = Column(String(32))
    candidate_npi = Column(BigInteger)
    candidate_method = Column(String(64))
    candidate_priority = Column(Integer)
    candidate_rank = Column(Integer, nullable=False, default=1, server_default="1")
    candidate_count = Column(Integer, nullable=False, default=0, server_default="0")
    candidate_status = Column(String(32), nullable=False, default="needs_review", server_default="needs_review")
    review_status = Column(String(32), nullable=False, default="needs_review", server_default="needs_review")
    match_confidence = Column(Float)
    evidence = Column(JSON)
    reviewed_by = Column(String(128))
    reviewed_at = Column(DateTime)
    source_run_id = Column(String(32), nullable=False)
    updated_at = Column(DateTime)


class EntityAddressEvidence(Base, JSONOutputMixin):
    __tablename__ = "entity_address_evidence"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("evidence_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["evidence_id"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "npi"},
        {"index_elements": ("location_key",), "name": "location_key"},
        {"index_elements": ("address_key",), "name": "address_key"},
        {"index_elements": ("entity_type", "entity_id"), "name": "entity"},
        {"index_elements": ("source_id",), "name": "source_id"},
        {"index_elements": ("source_run_id",), "name": "source_run_id"},
        {"index_elements": ("plan_id",), "name": "plan_id", "where": "plan_id IS NOT NULL"},
        {"index_elements": ("ptg_plan_id",), "name": "ptg_plan_id", "where": "ptg_plan_id IS NOT NULL"},
        {"index_elements": ("ptg_source_key",), "name": "ptg_source_key", "where": "ptg_source_key IS NOT NULL"},
        {"index_elements": ("ptg_snapshot_id",), "name": "ptg_snapshot_id", "where": "ptg_snapshot_id IS NOT NULL"},
    ]

    evidence_id = Column(BigInteger, nullable=False)
    location_key = Column(String(64), nullable=False)
    address_key = Column(PG_UUID(as_uuid=True))
    premise_key = Column(PG_UUID(as_uuid=True))
    archive_identity_version = Column(String(16))
    entity_type = Column(String(64), nullable=False)
    entity_id = Column(String(128), nullable=False)
    npi = Column(BigInteger)
    tin = Column(String)
    source_id = Column(SMALLINT, nullable=False)
    source_record_key = Column(String)
    source_run_id = Column(String, nullable=False)
    source_snapshot_id = Column(String)
    node_id = Column(String)
    plan_id = Column(String)
    network_id = Column(String)
    ptg_plan_id = Column(String)
    ptg_source_key = Column(String)
    ptg_snapshot_id = Column(String)
    market_type = Column(String)
    address_role_id = Column(SMALLINT)
    location_confidence_id = Column(SMALLINT, nullable=False, server_default="0")
    address_precision = Column(String(32))
    observed_at = Column(TIMESTAMP(timezone=True))
    last_seen_at = Column(TIMESTAMP(timezone=True))
    retired_at = Column(TIMESTAMP(timezone=True))


class EntityAddressPlanBridge(Base, JSONOutputMixin):
    __tablename__ = "entity_address_plan_bridge"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_key", "entity_type", "entity_id", "plan_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_key", "entity_type", "entity_id", "plan_id"]
    __my_additional_indexes__ = [{"index_elements": ("plan_id", "location_key"), "name": "plan_location"}]

    location_key = Column(String(64), nullable=False)
    entity_type = Column(String(64), nullable=False)
    entity_id = Column(String(128), nullable=False)
    plan_id = Column(String, nullable=False)
    market_type = Column(String)


class EntityAddressNetworkBridge(Base, JSONOutputMixin):
    __tablename__ = "entity_address_network_bridge"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_key", "entity_type", "entity_id", "network_id"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_key", "entity_type", "entity_id", "network_id"]
    __my_additional_indexes__ = [{"index_elements": ("network_id", "location_key"), "name": "network_location"}]

    location_key = Column(String(64), nullable=False)
    entity_type = Column(String(64), nullable=False)
    entity_id = Column(String(128), nullable=False)
    network_id = Column(String, nullable=False)


class EntityAddressProcedureBridge(Base, JSONOutputMixin):
    __tablename__ = "entity_address_procedure_bridge"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_key", "npi", "code_system", "code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_key", "npi", "code_system", "code"]
    __my_additional_indexes__ = [{"index_elements": ("code_system", "code", "location_key"), "name": "code_location"}]

    location_key = Column(String(64), nullable=False)
    npi = Column(BigInteger, nullable=False)
    code_system = Column(String, nullable=False)
    code = Column(String, nullable=False)


class EntityAddressMedicationBridge(Base, JSONOutputMixin):
    __tablename__ = "entity_address_medication_bridge"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_key", "npi", "code_system", "code"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_key", "npi", "code_system", "code"]
    __my_additional_indexes__ = [{"index_elements": ("code_system", "code", "location_key"), "name": "code_location"}]

    location_key = Column(String(64), nullable=False)
    npi = Column(BigInteger, nullable=False)
    code_system = Column(String, nullable=False)
    code = Column(String, nullable=False)


for _address_key_model in (
    NPIAddress,
    MRFAddress,
    MRFAddressEvidence,
    DoctorClinicianAddress,
    FacilityAnchor,
):
    move_address_key_column_to_end(_address_key_model)

del _address_key_model
