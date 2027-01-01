# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unified location addresses and their native serving index definitions."""

import os

from sqlalchemy import (
    ARRAY,
    DATE,
    SMALLINT,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID

from db.connection import Base
from db.json_mixin import JSONOutputMixin
from db.models.schema_helpers import move_address_key_column_to_end

ENTITY_ADDRESS_OFFICE_PAGE_INDEX = {
    "name": "serving_office_page",
    "index_elements": ("state_name", "location_key"),
    "include": ("type", "npi", "inferred_npi", "row_origin", "confidence_score"),
    "where": "row_origin <> 'network_custom' AND type IN ('primary', 'secondary', 'practice', 'site')",
}

ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX = "geo_primary_bbox"
ENTITY_ADDRESS_SERVING_ZIP5_NPI_INDEX = "serving_zip5_npi"

ENTITY_ADDRESS_UNIFIED_SERVING_STAGE_INDEXES = {
    "npi",
    "primary_npi",
    "coalesced_npi",
    "service_coalesced_npi",
    "service_scored_npi",
    "primary_state_city_npi",
    "primary_zip5_npi",
    ENTITY_ADDRESS_SERVING_ZIP5_NPI_INDEX,
    "serving_zip5_taxonomy",
    ENTITY_ADDRESS_OFFICE_PAGE_INDEX["name"],
    "primary_phone_npi",
    "service_phone_lookup_npi",
    "service_phone_digits_npi",
    "service_phone_number_npi",
    "service_address_key_npi",
    "service_premise_key_npi",
    "address_sources",
    "source_count",
    "confidence_score",
    # The phone fallback filters "address_key = ANY(..) OR premise_key = ANY(..)";
    # without a premise_key index the OR scans the serving table.
    "premise_key",
    "taxonomy_plans_network",
    "service_plans_network_array",
    "canonical_network_ids",
    "procedures_array",
    "medications_array",
    "geo_idx",
    "geo_taxonomy",
    "geo_bbox",
    ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX,
    "address_key",
}


def has_supported_address_storage_columns(names) -> bool:
    """A scored snapshot can carry build-only weights or the pre-modality storage layout."""
    columns = tuple(names)
    expected_columns = set(EntityAddressUnified.__table__.columns.keys())
    if "payer_positive_logits" in columns:
        expected_columns.add("payer_positive_logits")
    if "is_telehealth_only" not in columns:
        expected_columns.discard("is_telehealth_only")
    return len(columns) == len(expected_columns) and set(columns) == expected_columns


class EntityAddressUnified(Base, JSONOutputMixin):
    __tablename__ = "entity_address_unified"
    __main_table__ = __tablename__
    __table_args__ = (
        PrimaryKeyConstraint("location_key"),
        {"schema": os.getenv("HLTHPRT_DB_SCHEMA") or "mrf", "extend_existing": True},
    )
    __my_index_elements__ = ["location_key"]
    __my_additional_indexes__ = [
        {"index_elements": ("npi",), "name": "npi"},
        {"index_elements": ("npi",), "name": "primary_npi", "where": "type='primary'"},
        {"index_elements": ("inferred_npi",), "name": "inferred_npi", "where": "inferred_npi IS NOT NULL"},
        {"index_elements": ("coalesce(npi, inferred_npi)",), "name": "coalesced_npi"},
        {
            "index_elements": ("coalesce(npi, inferred_npi)", "type", "address_key", "location_key"),
            "name": "service_coalesced_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') AND COALESCE(npi, inferred_npi) IS NOT NULL"
            ),
        },
        # Counts of large specialties and state-filtered name lookups check every matched provider;
        # including state_name lets those probes finish via Index-Only Scan without reading the wide heap.
        {
            "index_elements": ("coalesce(npi, inferred_npi)",),
            "include": ("npi", "inferred_npi", "entity_type", "address_key", "state_name"),
            "name": "service_scored_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND (confidence_score IS NULL OR confidence_score >= 45)"
            ),
        },
        {"index_elements": ("entity_type", "coalesce(npi, inferred_npi)"), "name": "entity_type_coalesced_npi"},
        {
            "index_elements": ("state_name", "city_name", "npi"),
            "name": "primary_state_city_npi",
            "where": "type='primary'",
        },
        {"index_elements": ("zip5", "npi"), "name": "primary_zip5_npi", "where": "type='primary'"},
        # Serving-type plain (zip5, npi) lookup for ZIP and ZCTA-radius enumeration:
        # plain column keys preserve MCV join statistics and enable zero-heap Index-Only Scans.
        {
            "index_elements": (
                "zip5",
                "npi",
            ),
            "include": ("confidence_score",),
            "name": "serving_zip5_npi",
            "where": "type IN ('practice','site','primary','secondary')",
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
            "index_elements": ("telephone_number", "npi"),
            "name": "primary_phone_npi",
            "where": "type='primary' AND telephone_number IS NOT NULL AND telephone_number <> ''",
        },
        {
            "index_elements": ("phone_number", "npi"),
            "name": "primary_phone_number_npi",
            "where": "type='primary' AND phone_number IS NOT NULL AND phone_number <> ''",
        },
        {
            "index_elements": (
                "COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g'))",
                "npi",
            ),
            "name": "service_phone_lookup_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')) <> ''"
            ),
        },
        {
            "index_elements": (
                "regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g')",
                "npi",
            ),
            "name": "service_phone_digits_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g') <> ''"
            ),
        },
        {
            "index_elements": ("phone_number", "npi"),
            "name": "service_phone_number_npi",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND phone_number IS NOT NULL AND phone_number <> ''"
            ),
        },
        {
            "index_elements": ("address_key", "npi"),
            "name": "service_address_key_npi",
            "where": "type IN ('primary', 'secondary', 'practice', 'site') AND address_key IS NOT NULL",
        },
        {
            "index_elements": ("premise_key", "npi"),
            "name": "service_premise_key_npi",
            "where": "type IN ('primary', 'secondary', 'practice', 'site') AND premise_key IS NOT NULL",
        },
        {"index_elements": ("address_sources",), "using": "gin", "name": "address_sources"},
        {"index_elements": ("source_count",), "name": "source_count"},
        {"index_elements": ("confidence_score",), "name": "confidence_score"},
        {"index_elements": ("row_origin",), "name": "row_origin"},
        {"index_elements": ("address_precision",), "name": "address_precision"},
        {"index_elements": ("archive_identity_version",), "name": "archive_identity_version"},
        {"index_elements": ("premise_key",), "name": "premise_key"},
        {"index_elements": ("zip5",), "name": "zip5"},
        {"index_elements": ("state_code", "city_norm"), "name": "state_city_norm"},
        {"index_elements": ("ptg_plan_array",), "using": "gin", "name": "ptg_plan_array"},
        {"index_elements": ("ptg_source_array",), "using": "gin", "name": "ptg_source_array"},
        {"index_elements": ("group_plan_array",), "using": "gin", "name": "group_plan_array"},
        {
            "index_elements": ("canonical_network_ids public.gin__int_ops",),
            "using": "gin",
            "name": "canonical_network_ids",
        },
        {
            "index_elements": ("taxonomy_array public.gin__int_ops", "plans_network_array public.gin__int_ops"),
            "using": "gin",
            "name": "taxonomy_plans_network",
            "where": "type='primary'",
        },
        {
            "index_elements": ("plans_network_array public.gin__int_ops",),
            "using": "gin",
            "name": "service_plans_network_array",
            "where": "type IN ('primary', 'secondary', 'practice', 'site')",
        },
        # ZIP+taxonomy (btree_gin) keeps both predicates in one Index Cond; standalone taxonomy GIN scans broadly.
        {
            "index_elements": (
                "(COALESCE(zip5, LEFT(COALESCE(postal_code, ''), 5)))",
                "taxonomy_array public.gin__int_ops",
            ),
            "using": "gin",
            "name": "serving_zip5_taxonomy",
            "where": "type IN ('practice','site','primary','secondary')",
        },
        {
            "index_elements": ("procedures_array public.gin__int_ops",),
            "using": "gin",
            "name": "procedures_array",
            "where": "type='primary'",
        },
        {
            "index_elements": ("medications_array public.gin__int_ops",),
            "using": "gin",
            "name": "medications_array",
            "where": "type='primary'",
        },
        {
            # Geo GiST index over every geocoded SERVICE location, not just the
            # NPPES primary/secondary -- so a radius search finds providers at their
            # TiC/PTG and ACA practice/site locations too. city_zip-precision rows
            # have no exact point and are intentionally excluded. The query-side type
            # filter (api/endpoint/npi.py geo path) MUST match this predicate for the
            # index to be used; widening the geo query is gated on a rebuild that
            # recreates this partial index (CREATE INDEX IF NOT EXISTS on a fresh
            # stage table, _create_stage_indexes), so the index lands before the
            # query that depends on it is activated.
            "index_elements": (
                "public.Geography(public.ST_MakePoint((long)::double precision, (lat)::double precision))",
            ),
            "using": "gist",
            "name": "geo_idx",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND COALESCE(address_precision, '') <> 'city_zip' "
                "AND lat IS NOT NULL AND long IS NOT NULL"
            ),
        },
        {
            # Let radius+taxonomy searches apply both selective predicates in
            # one GiST scan instead of filtering every address in the radius.
            "index_elements": (
                "public.Geography(public.ST_MakePoint((long)::double precision, (lat)::double precision))",
                "taxonomy_array public.gist__intbig_ops(siglen=56)",
            ),
            "using": "gist",
            "with": ("buffering = off", "fillfactor = 100"),
            "name": "geo_taxonomy",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND COALESCE(address_precision, '') <> 'city_zip' "
                "AND lat IS NOT NULL AND long IS NOT NULL"
            ),
        },
        {
            # Cheaper serving index for /npi/near/. The query applies a lat/long
            # bounding box before exact ST_DWithin distance filtering, so this
            # preserves exact results while avoiding the full GiST build on each
            # serving-only refresh. The GiST geo_idx stays available in the full
            # index profile for workloads that need expression-index radius scans.
            "index_elements": ("lat", "long"),
            "include": ("npi", "address_key", "confidence_score"),
            "name": "geo_bbox",
            "where": (
                "type IN ('primary', 'secondary', 'practice', 'site') "
                "AND COALESCE(address_precision, '') <> 'city_zip' "
                "AND lat IS NOT NULL AND long IS NOT NULL"
            ),
        },
        {
            "index_elements": ("lat", "long"),
            "include": ("npi",),
            "name": ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX,
            "where": (
                "type = 'primary' AND COALESCE(address_precision, '') <> 'city_zip' "
                "AND npi IS NOT NULL AND lat IS NOT NULL AND long IS NOT NULL"
            ),
        },
        {"index_elements": ("address_key",), "name": "address_key"},
    ]

    entity_type = Column(String(64), nullable=False)
    entity_id = Column(String(128), nullable=False)
    npi = Column(BigInteger)
    inferred_npi = Column(BigInteger)
    inference_confidence = Column(Float)
    inference_method = Column(String(64))
    entity_name = Column(String(256))
    entity_subtype = Column(String(64))
    location_key = Column(String(64), nullable=False)
    row_origin = Column(String(32), nullable=False, server_default="base")
    archive_identity_version = Column(String(16), nullable=False, server_default="v2")
    address_precision = Column(String(32), nullable=False, server_default="unknown")
    premise_key = Column(PG_UUID(as_uuid=True))
    zip5 = Column(String(5))
    state_code = Column(String(2))
    city_norm = Column(String)
    county_fips = Column(String(5))
    source_mask = Column(BigInteger, nullable=False, server_default="0")
    address_source_mask = Column(BigInteger, nullable=False, server_default="0")
    geo_evidence_source_id = Column(SMALLINT)
    geo_identity_coherent = Column(Boolean)
    geo_point_coherent = Column(Boolean)
    geo_assurance_version = Column(SMALLINT)
    source_count = Column(Integer, nullable=False, server_default="0")
    independent_source_count = Column(Integer, nullable=False, server_default="0")
    multi_source_confirmed = Column(Boolean, nullable=False, server_default="false")
    building_key = Column(String(128))
    global_logit = Column(Float)
    distinct_payer_count = Column(Integer, nullable=False, server_default="0")
    distinct_fhir_payer_count = Column(Integer, nullable=False, server_default="0")
    distinct_mrf_only_payer_count = Column(Integer, nullable=False, server_default="0")
    fhir_payer_credit = Column(
        Numeric(precision=6, scale=2, asdecimal=False, decimal_return_scale=None),
        nullable=False,
        server_default="0",
    )
    mrf_only_payer_credit = Column(
        Numeric(precision=6, scale=2, asdecimal=False, decimal_return_scale=None),
        nullable=False,
        server_default="0",
    )
    is_hospital_facility = Column(Boolean, nullable=False, server_default="false")
    is_telehealth_only = Column(Boolean, nullable=False, server_default="false")
    min_payer_npi_location_count = Column(Integer)
    location_confidence_id = Column(SMALLINT, nullable=False, server_default="0")
    confidence_score = Column(SMALLINT)
    confidence_tier = Column(SMALLINT)
    freshness_score = Column(SMALLINT)
    address_sources = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    source_record_ids = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    aca_plan_array = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    aca_network_array = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    ptg_plan_array = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    ptg_source_array = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    group_plan_array = Column(ARRAY(String), nullable=False, server_default=text("'{}'::varchar[]"))
    base_address_version = Column(String(64))

    checksum = Column(BigInteger, nullable=False)
    type = Column(String(32), nullable=False)
    taxonomy_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    canonical_network_ids = Column(ARRAY(Integer), nullable=False, server_default=text("'{}'::integer[]"))
    plans_network_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    procedures_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")
    medications_array = Column(ARRAY(Integer), nullable=False, server_default="{0}")

    first_line = Column(String)
    second_line = Column(String)
    city_name = Column(String)
    state_name = Column(String)
    postal_code = Column(String)
    country_code = Column(String)
    telephone_number = Column(String)
    phone_number = Column(String(15))
    phone_extension = Column(String(16))
    fax_number = Column(String)
    fax_number_digits = Column(String(15))
    fax_extension = Column(String(16))
    formatted_address = Column(String)
    formatted_address_version = Column(SMALLINT)
    formatted_address_source = Column(String(32))
    lat = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None))
    long = Column(Numeric(scale=8, precision=11, asdecimal=False, decimal_return_scale=None))
    date_added = Column(DATE)
    place_id = Column(String)
    updated_at = Column(DateTime)
    last_seen_at = Column(DateTime)
    address_key = Column(PG_UUID(as_uuid=True))


move_address_key_column_to_end(EntityAddressUnified)
