# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read provider identities and exact offices from a pinned canonical network."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from uuid import UUID

import asyncpg

from api.address_source_filter import address_source_filter_sql
from api.network_address_scope import NetworkAddressReadScope
from process.network_address_projection import _identifier
from process.network_serving_read import (
    NetworkServingReadUnavailable,
    PinnedNetworkServingManifest,
    parse_canonical_network_ids,
    resolve_network_serving_manifest,
)
from process.provider_directory_projection_fhir_values import is_valid_npi

MAX_RESPONSE_BYTES = 1024 * 1024
MAX_LOCATIONS = 100
_PAGE_ADDRESS_COLUMNS = (
    "location_key",
    "entity_type",
    "entity_id",
    "source_count",
    "entity_name",
    "npi",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "postal_code",
    "country_code",
    "lat",
    "long",
)
_QUALIFYING_ADDRESS_COLUMNS = ("location_key", "entity_type", "entity_id", "source_count")
_PAGE_ADDRESS_TELEHEALTH_COLUMNS = (*_PAGE_ADDRESS_COLUMNS, "is_telehealth_only")
_QUALIFYING_ADDRESS_TELEHEALTH_COLUMNS = (*_QUALIFYING_ADDRESS_COLUMNS, "is_telehealth_only")
_DISPLAY_LIMITS = {
    "first_line": 512,
    "second_line": 512,
    "city_name": 128,
    "state_name": 64,
    "postal_code": 32,
    "country_code": 64,
}


class NetworkProviderReadError(ValueError):
    """The provider selector or caller transaction is invalid."""


class NetworkProviderReadUnavailable(RuntimeError):
    """The complete pinned provider result could not be verified."""


class NetworkProviderNotFound(LookupError):
    """This identity has no selected office in the pinned network."""


_PROVIDER_RESULT_SQL = """locations AS MATERIALIZED (
  SELECT selected.provider_system,selected.provider_id,selected.location_id,
    jsonb_build_object('location_id',selected.location_id::text,'location_key',selected.location_key,
      'first_line',first_line,'second_line',second_line,'city_name',city_name,'state_name',state_name,
      'postal_code',postal_code,'country_code',country_code,'lat',lat,'long',long) AS document
  FROM offices selected JOIN page USING(provider_system,provider_id) WHERE page.consistent AND page.location_count<=$6
), bounds AS (
  SELECT coalesce(bool_and(consistent AND location_count<=$6),true) AS valid,
    coalesce(sum(octet_length(provider_id)+octet_length(coalesce(display_name,''))+256),0)
      +coalesce((SELECT sum(octet_length(document::text)+2) FROM locations),0)<=$7-1024 AS bounded
  FROM page
), providers AS (
  SELECT page.provider_system,page.provider_id,jsonb_build_object(
    'provider_system',page.provider_system,'provider_id',page.provider_id,'display_name',page.display_name,
    'npi',page.npi,'locations',coalesce((SELECT jsonb_agg(document ORDER BY location_id)
      FROM locations WHERE locations.provider_system=page.provider_system
        AND locations.provider_id=page.provider_id),'[]'::jsonb)) AS document
  FROM page,bounds WHERE bounds.valid AND bounds.bounded
), totals AS MATERIALIZED (
  SELECT count(*)::bigint AS total_count FROM identities
), result AS (
  SELECT jsonb_build_object('generation_id',$8::bigint,'total_count',totals.total_count,
    'limit',$4::integer,'offset',$5::integer,'has_more',totals.total_count>$5+$4,
    'providers',coalesce((SELECT jsonb_agg(document ORDER BY provider_system COLLATE "C",provider_id COLLATE "C")
      FROM providers),'[]'::jsonb))::text AS document
  FROM totals
)
SELECT integrity.valid AND bounds.valid AS valid,bounds.bounded AND octet_length(result.document)<=$7 AS bounded,
  CASE WHEN integrity.valid AND bounds.valid AND bounds.bounded AND octet_length(result.document)<=$7
    THEN result.document END AS result FROM integrity,bounds,result"""

_SLIM_PROVIDER_RESULT_SQL = _PROVIDER_RESULT_SQL.replace(
    """  SELECT selected.provider_system,selected.provider_id,selected.location_id,
    jsonb_build_object('location_id',selected.location_id::text,'location_key',selected.location_key,
      'first_line',first_line,'second_line',second_line,'city_name',city_name,'state_name',state_name,
      'postal_code',postal_code,'country_code',country_code,'lat',lat,'long',long) AS document
  FROM offices selected JOIN page USING(provider_system,provider_id) WHERE page.consistent AND page.location_count<=$6""",
    """  SELECT selected.provider_system,selected.provider_id,selected.location_id,
    jsonb_build_object('location_id',selected.location_id::text,'location_key',selected.location_key,
      'first_line',addr.first_line,'second_line',addr.second_line,'city_name',addr.city_name,
      'state_name',addr.state_name,'postal_code',addr.postal_code,'country_code',addr.country_code,
      'lat',selected.lat,'long',selected.long) AS document
  FROM offices selected JOIN page USING(provider_system,provider_id)
  LEFT JOIN LATERAL (SELECT first_line,second_line,city_name,state_name,postal_code,country_code
    FROM selected_addresses addr
    WHERE (addr.location_key,addr.entity_type,addr.entity_id)
      =(selected.location_key,selected.entity_type,selected.entity_id) OFFSET 0) addr ON true
  WHERE page.consistent AND page.location_count<=$6""",
    1,
)

_SELECTED_ADDRESS_JOIN = """  LEFT JOIN selected_addresses address ON (address.location_key,address.entity_type,address.entity_id)
    =(binding.location_key,binding.entity_type,binding.entity_id)
"""
_SELECTED_BINDINGS = """  SELECT binding.* FROM selected_addresses address JOIN ONLY {namespace}.provider_location_binding binding
    ON address.location_key=binding.location_key
  WHERE $2::text IS NULL OR (binding.provider_system,binding.provider_id)=($2,$3)
    OR EXISTS(SELECT 1 FROM selected WHERE selected.location_key=address.location_key)
"""

_UNMATERIALIZED_PROVIDERS_SQL = (
    """WITH selected_addresses AS NOT MATERIALIZED (
  SELECT location_key,entity_type,entity_id,entity_name,npi,first_line,second_line,city_name,state_name,
    postal_code,country_code,lat,long,source_count FROM {addresses}
  WHERE {address_membership}
), selected_memberships AS MATERIALIZED (
  SELECT DISTINCT provider_system,provider_id,location_id FROM ONLY {namespace}.network_membership
  WHERE network_id=ANY($1::text::integer[])
    AND ($2::text IS NULL OR (provider_system,provider_id)=($2,$3))
), selected AS MATERIALIZED (
  SELECT member.*,binding.location_key,binding.entity_type,binding.entity_id,
    address.location_key AS matched_key,address.entity_name,address.npi,
    address.lat,address.long,address.source_count
  FROM selected_memberships member LEFT JOIN ONLY {namespace}.provider_location_binding binding
    ON (binding.provider_system,binding.provider_id,binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
"""
    + _SELECTED_ADDRESS_JOIN
    + """), selected_bindings AS MATERIALIZED (
"""
    + _SELECTED_BINDINGS
    + """), integrity AS (
  SELECT count(*)=count(DISTINCT (provider_system,provider_id,location_id))
    AND coalesce(bool_and(matched_key IS NOT NULL AND provider_system IN ('npi','manual','provider_directory')
      AND location_id<>'00000000-0000-0000-0000-000000000000'::uuid
      AND location_key ~ '^[0-9a-f]{{64}}$'),true)
    AND (SELECT count(*)=count(DISTINCT (provider_system,provider_id,location_id)) FROM selected_bindings)
    AND NOT EXISTS(SELECT FROM selected_bindings GROUP BY location_key
      HAVING count(DISTINCT (provider_system,provider_id,entity_type,entity_id))>1
        OR (bool_or(provider_system='manual') AND count(*)>1))
    AND ($2::text IS NOT NULL OR NOT EXISTS(
      SELECT location_key,entity_type,entity_id FROM selected_addresses
      EXCEPT SELECT location_key,provider_system,provider_id FROM selected
      WHERE matched_key IS NOT NULL)) AS valid
  FROM selected
), eligible AS MATERIALIZED (
  SELECT * FROM selected
  WHERE ($9::uuid IS NULL OR location_id=$9)
    AND ($10::double precision IS NULL OR CASE
      WHEN lat BETWEEN -90 AND 90 AND long BETWEEN -180 AND 180 THEN
        ST_DWithin(Geography(ST_MakePoint(long::double precision,lat::double precision)),
          Geography(ST_MakePoint($11::double precision,$10::double precision)),$12::double precision*1609.34)
      ELSE false END)
), offices AS MATERIALIZED (
  SELECT DISTINCT ON(provider_system,provider_id,location_key) * FROM eligible
  ORDER BY provider_system,provider_id,location_key,location_id
), identities AS MATERIALIZED (
  SELECT provider_system,provider_id,min(entity_name) AS display_name,min(npi) AS npi,
    count(*) AS location_count,count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent
  FROM offices GROUP BY provider_system,provider_id
), page AS MATERIALIZED (
  SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5
), """
    + _SLIM_PROVIDER_RESULT_SQL
)

# Only this provider's bindings and bindings sharing its selected locations affect detail integrity.
# OFFSET 0 keeps each lateral address lookup driven by its outer location key.
_PROVIDER_DETAIL_SQL = _UNMATERIALIZED_PROVIDERS_SQL.replace(
    _SELECTED_ADDRESS_JOIN,
    """  LEFT JOIN LATERAL (SELECT * FROM selected_addresses address
    WHERE (address.location_key,address.entity_type,address.entity_id)
      =(binding.location_key,binding.entity_type,binding.entity_id) OFFSET 0) address ON true
""",
    1,
).replace(
    _SELECTED_BINDINGS,
    """  SELECT binding.* FROM (
    SELECT location_key FROM ONLY {namespace}.provider_location_binding
    WHERE (provider_system,provider_id)=($2,$3)
    UNION SELECT location_key FROM selected
  ) candidate JOIN ONLY {namespace}.provider_location_binding binding
    ON binding.location_key=candidate.location_key
  JOIN LATERAL (SELECT location_key FROM selected_addresses address
    WHERE address.location_key=candidate.location_key OFFSET 0) address ON true
  WHERE (binding.provider_system,binding.provider_id)=($2,$3)
    OR EXISTS(SELECT 1 FROM selected WHERE selected.location_key=address.location_key)
""",
    1,
)

# Materialize selected_addresses once for network-wide/filtered pages so entity_address_unified
# is never re-scanned across selected, selected_bindings, integrity, and locations.
_PROVIDERS_SQL = """WITH selected_addresses AS NOT MATERIALIZED (
  SELECT location_key,entity_type,entity_id,entity_name,npi,first_line,second_line,city_name,state_name,
    postal_code,country_code,lat,long,source_count FROM {addresses}
  WHERE {address_membership}
), materialized_addresses AS MATERIALIZED (
  SELECT * FROM selected_addresses
), selected_memberships AS MATERIALIZED (
  SELECT DISTINCT provider_system,provider_id,location_id FROM ONLY {namespace}.network_membership
  WHERE network_id=ANY($1::text::integer[])
    AND ($2::text IS NULL OR (provider_system,provider_id)=($2,$3))
), selected AS MATERIALIZED (
  SELECT member.*,binding.location_key,binding.entity_type,binding.entity_id,
    address.location_key AS matched_key,address.entity_name,address.npi,
    address.lat,address.long,address.source_count
  FROM selected_memberships member LEFT JOIN ONLY {namespace}.provider_location_binding binding
    ON (binding.provider_system,binding.provider_id,binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
  LEFT JOIN materialized_addresses address
    ON address.location_key=binding.location_key
      AND address.entity_type=binding.entity_type
      AND address.entity_id=binding.entity_id
), selected_bindings AS MATERIALIZED (
  SELECT binding.* FROM materialized_addresses address JOIN ONLY {namespace}.provider_location_binding binding
    ON address.location_key=binding.location_key
  WHERE $2::text IS NULL OR (binding.provider_system,binding.provider_id)=($2,$3)
    OR EXISTS(SELECT 1 FROM selected WHERE selected.location_key=address.location_key)
), integrity AS (
  SELECT NOT EXISTS(SELECT 1 FROM selected GROUP BY provider_system,provider_id,location_id HAVING count(*)>1)
    AND coalesce(bool_and(matched_key IS NOT NULL AND provider_id IS NOT NULL
      AND provider_system IN ('npi','manual','provider_directory')
      AND location_id<>'00000000-0000-0000-0000-000000000000'::uuid
      AND location_key ~ '^[0-9a-f]{{64}}$'),true)
    AND NOT EXISTS(SELECT 1 FROM selected_bindings
      WHERE provider_system IS NULL OR provider_id IS NULL OR location_id IS NULL)
    AND NOT EXISTS(SELECT 1 FROM selected_bindings GROUP BY provider_system,provider_id,location_id HAVING count(*)>1)
    AND NOT EXISTS(SELECT FROM selected_bindings GROUP BY location_key
      HAVING count(DISTINCT (provider_system,provider_id,entity_type,entity_id))>1
        OR (bool_or(provider_system='manual') AND count(*)>1))
    AND ($2::text IS NOT NULL OR NOT EXISTS(
      SELECT location_key,entity_type,entity_id FROM materialized_addresses
      EXCEPT SELECT location_key,provider_system,provider_id FROM selected
      WHERE matched_key IS NOT NULL)) AS valid
  FROM selected
), eligible AS MATERIALIZED (
  SELECT * FROM selected
  WHERE ($9::uuid IS NULL OR location_id=$9)
    AND ($10::double precision IS NULL OR CASE
      WHEN lat BETWEEN -90 AND 90 AND long BETWEEN -180 AND 180 THEN
        ST_DWithin(Geography(ST_MakePoint(long::double precision,lat::double precision)),
          Geography(ST_MakePoint($11::double precision,$10::double precision)),$12::double precision*1609.34)
      ELSE false END)
), offices AS MATERIALIZED (
  SELECT DISTINCT ON(provider_system,provider_id,location_key) * FROM eligible
  ORDER BY provider_system,provider_id,location_key,location_id
), identities AS MATERIALIZED (
  SELECT provider_system,provider_id,min(entity_name) AS display_name,min(npi) AS npi,
    count(*) AS location_count,count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent
  FROM offices GROUP BY provider_system,provider_id
), page AS MATERIALIZED (
  SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5
), """ + _SLIM_PROVIDER_RESULT_SQL.replace(
    "FROM selected_addresses addr\n    WHERE (addr.location_key,addr.entity_type,addr.entity_id)\n      =(selected.location_key,selected.entity_type,selected.entity_id) OFFSET 0",
    "FROM materialized_addresses addr\n    WHERE addr.location_key=selected.location_key\n      AND addr.entity_type=selected.entity_type\n      AND addr.entity_id=selected.entity_id",
    1,
)

_MEMBERSHIP_IDENTITIES_SQL = """WITH identities AS MATERIALIZED (
  SELECT DISTINCT provider_system,provider_id FROM ONLY {namespace}.network_membership
  WHERE network_id=ANY($1::text::integer[])
), """

_MEMBERSHIP_PROVIDERS_SQL = (
    _MEMBERSHIP_IDENTITIES_SQL
    + """page_identities AS MATERIALIZED (
  SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5
), selected_memberships AS MATERIALIZED (
  SELECT DISTINCT member.provider_system,member.provider_id,member.location_id
  FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)
  WHERE member.network_id=ANY($1::text::integer[])
), selected AS MATERIALIZED (
  SELECT member.*,binding.location_key,address.location_key AS matched_key,address.entity_name,address.npi,
    address.first_line,address.second_line,address.city_name,address.state_name,address.postal_code,
    address.country_code,address.lat,address.long
  FROM selected_memberships member LEFT JOIN ONLY {namespace}.provider_location_binding binding
    ON (binding.provider_system,binding.provider_id,binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
  LEFT JOIN LATERAL (SELECT * FROM {addresses} address
    WHERE (address.location_key,address.entity_type,address.entity_id)
      =(binding.location_key,binding.entity_type,binding.entity_id) OFFSET 0) address ON true
), integrity AS (
  SELECT count(*)=count(DISTINCT (provider_system,provider_id,location_id))
    AND coalesce(bool_and(matched_key IS NOT NULL AND provider_system IN ('npi','manual','provider_directory')
      AND location_id<>'00000000-0000-0000-0000-000000000000'::uuid
      AND location_key ~ '^[0-9a-f]{{64}}$'),true)
    AND ($2::text,$3::text,$9::uuid,$10::double precision,$11::double precision,$12::double precision) IS NULL
    AS valid FROM selected
), offices AS MATERIALIZED (
  SELECT DISTINCT ON(provider_system,provider_id,location_key) * FROM selected
  ORDER BY provider_system,provider_id,location_key,location_id
), page AS MATERIALIZED (
  SELECT provider_system,provider_id,min(entity_name) AS display_name,min(npi) AS npi,
    count(*) AS location_count,count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent
  FROM offices GROUP BY provider_system,provider_id
), """
    + _PROVIDER_RESULT_SQL
)

# Keep the entity match residual so join planning can use location-key cardinality.
_SOURCE_MEMBERSHIP_IDENTITIES_SQL = """WITH page_addresses AS NOT MATERIALIZED (
  SELECT * FROM {addresses}
), qualifying_addresses AS MATERIALIZED (
  SELECT address.location_key,address.entity_type,address.entity_id
  FROM {qualifying_addresses} address WHERE {source_predicate}
), identities AS MATERIALIZED (
  SELECT DISTINCT binding.provider_system,binding.provider_id
  FROM qualifying_addresses address JOIN ONLY {namespace}.provider_location_binding binding
    ON binding.location_key=address.location_key
      AND CASE WHEN binding.entity_type=address.entity_type THEN binding.entity_id=address.entity_id ELSE FALSE END
  WHERE EXISTS(SELECT 1 FROM ONLY {namespace}.network_membership member
    WHERE (member.provider_system,member.provider_id,member.location_id)
      =(binding.provider_system,binding.provider_id,binding.location_id)
      AND member.network_id=ANY({selected_network_ids}))
), """

_SOURCE_MEMBERSHIP_PROVIDERS_SQL = (
    _MEMBERSHIP_PROVIDERS_SQL.replace(_MEMBERSHIP_IDENTITIES_SQL, _SOURCE_MEMBERSHIP_IDENTITIES_SQL, 1)
    .replace(
        "FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)\n"
        "  WHERE member.network_id=ANY($1::text::integer[])",
        """FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)
  JOIN ONLY {namespace}.provider_location_binding qualifying_binding
    ON (qualifying_binding.provider_system,qualifying_binding.provider_id,qualifying_binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
  JOIN qualifying_addresses qualified_address
    ON (qualified_address.location_key,qualified_address.entity_type,qualified_address.entity_id)
      =(qualifying_binding.location_key,qualifying_binding.entity_type,qualifying_binding.entity_id)
  WHERE member.network_id=ANY($1::text::integer[])""",
        1,
    )
    .replace("FROM {addresses} address", "FROM page_addresses address", 1)
)

_LOCATION_MEMBERSHIP_PROVIDERS_SQL = (
    """WITH selected_memberships AS MATERIALIZED (
  SELECT DISTINCT provider_system,provider_id,location_id FROM ONLY {namespace}.network_membership
  WHERE network_id=ANY($1::text::integer[]) AND location_id=$9
), selected AS MATERIALIZED (
  SELECT member.*,binding.location_key,address.location_key AS matched_key,address.entity_name,address.npi,
    address.first_line,address.second_line,address.city_name,address.state_name,address.postal_code,
    address.country_code,address.lat,address.long
  FROM selected_memberships member LEFT JOIN ONLY {namespace}.provider_location_binding binding
    ON (binding.provider_system,binding.provider_id,binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
  LEFT JOIN LATERAL (SELECT * FROM {addresses} address
    WHERE (address.location_key,address.entity_type,address.entity_id)
      =(binding.location_key,binding.entity_type,binding.entity_id) OFFSET 0) address ON true
), integrity AS (
  SELECT count(*)=count(DISTINCT (provider_system,provider_id,location_id))
    AND coalesce(bool_and(matched_key IS NOT NULL AND provider_system IN ('npi','manual','provider_directory')
      AND location_id<>'00000000-0000-0000-0000-000000000000'::uuid
      AND location_key ~ '^[0-9a-f]{{64}}$'),true)
    AND ($2::text,$3::text) IS NULL
    AS valid FROM selected
), eligible AS MATERIALIZED (
  SELECT * FROM selected
  WHERE ($10::double precision IS NULL OR CASE
      WHEN lat BETWEEN -90 AND 90 AND long BETWEEN -180 AND 180 THEN
        ST_DWithin(Geography(ST_MakePoint(long::double precision,lat::double precision)),
          Geography(ST_MakePoint($11::double precision,$10::double precision)),$12::double precision*1609.34)
      ELSE false END)
), offices AS MATERIALIZED (
  SELECT DISTINCT ON(provider_system,provider_id,location_key) * FROM eligible
  ORDER BY provider_system,provider_id,location_key,location_id
), identities AS MATERIALIZED (
  SELECT provider_system,provider_id,min(entity_name) AS display_name,min(npi) AS npi,
    count(*) AS location_count,count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent
  FROM offices GROUP BY provider_system,provider_id
), page AS MATERIALIZED (
  SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5
), """
    + _PROVIDER_RESULT_SQL
)

_GEO_MEMBERSHIP_PROVIDERS_SQL = (
    """WITH qualifying_location_keys AS MATERIALIZED (
  SELECT g.location_key FROM ONLY {network_search} g
  WHERE g.type IN ('primary','secondary','practice','site')
    AND COALESCE(g.address_precision,'')<>'city_zip'
    AND g.lat IS NOT NULL AND g.long IS NOT NULL
    AND g.canonical_network_ids OPERATOR(public.&&) $1::text::integer[]
    AND g.lat BETWEEN -90 AND 90 AND g.long BETWEEN -180 AND 180
    AND ST_DWithin(g.geo,Geography(ST_MakePoint($11::double precision,$10::double precision)),$12::double precision*1609.34)
  UNION
  SELECT g.location_key FROM ONLY {network_search} g
  WHERE NOT (g.type IN ('primary','secondary','practice','site')
    AND COALESCE(g.address_precision,'')<>'city_zip'
    AND g.lat IS NOT NULL AND g.long IS NOT NULL)
    AND g.canonical_network_ids OPERATOR(public.&&) $1::text::integer[]
    AND g.lat BETWEEN -90 AND 90 AND g.long BETWEEN -180 AND 180
    AND g.lat BETWEEN ($10::double precision - ($12::double precision / 69.0) - 0.05)
      AND ($10::double precision + ($12::double precision / 69.0) + 0.05)
    AND ST_DWithin(Geography(ST_MakePoint(g.long::double precision,g.lat::double precision)),
      Geography(ST_MakePoint($11::double precision,$10::double precision)),$12::double precision*1609.34)
), identities AS MATERIALIZED (
  SELECT DISTINCT binding.provider_system,binding.provider_id
  FROM qualifying_location_keys qk JOIN ONLY {namespace}.provider_location_binding binding
    ON binding.location_key=qk.location_key
  WHERE EXISTS(SELECT 1 FROM ONLY {namespace}.network_membership member
    WHERE (member.provider_system,member.provider_id,member.location_id)
      =(binding.provider_system,binding.provider_id,binding.location_id)
      AND member.network_id=ANY($1::text::integer[]))
), page_identities AS MATERIALIZED (
  SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5
), selected_memberships AS MATERIALIZED (
  SELECT DISTINCT member.provider_system,member.provider_id,member.location_id
  FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)
  JOIN ONLY {namespace}.provider_location_binding qualifying_binding
    ON (qualifying_binding.provider_system,qualifying_binding.provider_id,qualifying_binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
  JOIN qualifying_location_keys qk ON qk.location_key=qualifying_binding.location_key
  WHERE member.network_id=ANY($1::text::integer[])
), selected AS MATERIALIZED (
  SELECT member.*,binding.location_key,address.location_key AS matched_key,address.entity_name,address.npi,
    address.first_line,address.second_line,address.city_name,address.state_name,address.postal_code,
    address.country_code,address.lat,address.long
  FROM selected_memberships member LEFT JOIN ONLY {namespace}.provider_location_binding binding
    ON (binding.provider_system,binding.provider_id,binding.location_id)
      =(member.provider_system,member.provider_id,member.location_id)
  LEFT JOIN LATERAL (SELECT * FROM {addresses} address
    WHERE (address.location_key,address.entity_type,address.entity_id)
      =(binding.location_key,binding.entity_type,binding.entity_id) OFFSET 0) address ON true
), integrity AS (
  SELECT count(*)=count(DISTINCT (provider_system,provider_id,location_id))
    AND coalesce(bool_and(matched_key IS NOT NULL AND provider_system IN ('npi','manual','provider_directory')
      AND location_id<>'00000000-0000-0000-0000-000000000000'::uuid
      AND location_key ~ '^[0-9a-f]{{64}}$'),true)
    AND ($2::text,$3::text,$9::uuid) IS NULL
    AS valid FROM selected
), offices AS MATERIALIZED (
  SELECT DISTINCT ON(provider_system,provider_id,location_key) * FROM selected
  ORDER BY provider_system,provider_id,location_key,location_id
), page AS MATERIALIZED (
  SELECT provider_system,provider_id,min(entity_name) AS display_name,min(npi) AS npi,
    count(*) AS location_count,count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent
  FROM offices GROUP BY provider_system,provider_id
), """
    + _PROVIDER_RESULT_SQL
)


_FACTORED_MATCHING_SETS_SQL = (
    "ARRAY(SELECT nset.network_set_id FROM ONLY {namespace}.network_set_dict nset "
    "WHERE nset.network_ids && $1::text::integer[])"
)

_FACTORED_SELECTED_MEMBERSHIPS_SQL = (
    "  SELECT DISTINCT m.provider_system,m.provider_id,m.location_id\n"
    "  FROM ONLY {namespace}.network_office_membership m\n"
    "  JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=m.network_set_id\n"
    "  WHERE $2::text IS NOT NULL AND (m.provider_system,m.provider_id)=($2,$3)\n"
    "    AND nset.network_ids && $1::text::integer[]\n"
    "  UNION\n"
    "  SELECT DISTINCT m.provider_system,m.provider_id,m.location_id\n"
    "  FROM ONLY {namespace}.network_office_membership m\n"
    "  WHERE $2::text IS NULL AND m.network_set_id=ANY(" + _FACTORED_MATCHING_SETS_SQL + ")"
)


_FACTORED_QUERY_REPLACEMENTS = (
    (
        "  SELECT DISTINCT provider_system,provider_id,location_id FROM ONLY {namespace}.network_membership\n"
        "  WHERE network_id=ANY($1::text::integer[])\n"
        "    AND ($2::text IS NULL OR (provider_system,provider_id)=($2,$3))",
        _FACTORED_SELECTED_MEMBERSHIPS_SQL,
    ),
    (
        "  SELECT DISTINCT provider_system,provider_id FROM ONLY {namespace}.network_membership\n"
        "  WHERE network_id=ANY($1::text::integer[])",
        "  SELECT DISTINCT m.provider_system,m.provider_id\n"
        "  FROM ONLY {namespace}.network_office_membership m\n"
        "  WHERE m.network_set_id=ANY(" + _FACTORED_MATCHING_SETS_SQL + ")",
    ),
    (
        "  WHERE EXISTS(SELECT 1 FROM ONLY {namespace}.network_membership member\n"
        "    WHERE (member.provider_system,member.provider_id,member.location_id)\n"
        "      =(binding.provider_system,binding.provider_id,binding.location_id)\n"
        "      AND member.network_id=ANY({selected_network_ids}))",
        "  WHERE EXISTS(SELECT 1 FROM ONLY {namespace}.network_office_membership member\n"
        "    JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=member.network_set_id\n"
        "    WHERE (member.provider_system,member.provider_id,member.location_id)\n"
        "      =(binding.provider_system,binding.provider_id,binding.location_id)\n"
        "      AND nset.network_ids && {selected_network_ids})",
    ),
    (
        "  FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)\n"
        "  WHERE member.network_id=ANY($1::text::integer[])",
        "  FROM page_identities page JOIN ONLY {namespace}.network_office_membership member USING(provider_system,provider_id)\n"
        "  JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=member.network_set_id\n"
        "  WHERE nset.network_ids && $1::text::integer[]",
    ),
    (
        "  FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)\n"
        "  JOIN ONLY {namespace}.provider_location_binding qualifying_binding\n"
        "    ON (qualifying_binding.provider_system,qualifying_binding.provider_id,qualifying_binding.location_id)\n"
        "      =(member.provider_system,member.provider_id,member.location_id)\n"
        "  JOIN qualifying_addresses qualified_address\n"
        "    ON (qualified_address.location_key,qualified_address.entity_type,qualified_address.entity_id)\n"
        "      =(qualifying_binding.location_key,qualifying_binding.entity_type,qualifying_binding.entity_id)\n"
        "  WHERE member.network_id=ANY($1::text::integer[])",
        "  FROM page_identities page JOIN ONLY {namespace}.network_office_membership member USING(provider_system,provider_id)\n"
        "  JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=member.network_set_id\n"
        "  JOIN ONLY {namespace}.provider_location_binding qualifying_binding\n"
        "    ON (qualifying_binding.provider_system,qualifying_binding.provider_id,qualifying_binding.location_id)\n"
        "      =(member.provider_system,member.provider_id,member.location_id)\n"
        "  JOIN qualifying_addresses qualified_address\n"
        "    ON (qualified_address.location_key,qualified_address.entity_type,qualified_address.entity_id)\n"
        "      =(qualifying_binding.location_key,qualifying_binding.entity_type,qualifying_binding.entity_id)\n"
        "  WHERE nset.network_ids && $1::text::integer[]",
    ),
    (
        "  SELECT DISTINCT provider_system,provider_id,location_id FROM ONLY {namespace}.network_membership\n"
        "  WHERE network_id=ANY($1::text::integer[]) AND location_id=$9",
        "  SELECT DISTINCT m.provider_system,m.provider_id,m.location_id\n"
        "  FROM ONLY {namespace}.network_office_membership m\n"
        "  JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=m.network_set_id\n"
        "  WHERE m.location_id=$9 AND nset.network_ids && $1::text::integer[]",
    ),
    (
        "  WHERE EXISTS(SELECT 1 FROM ONLY {namespace}.network_membership member\n"
        "    WHERE (member.provider_system,member.provider_id,member.location_id)\n"
        "      =(binding.provider_system,binding.provider_id,binding.location_id)\n"
        "      AND member.network_id=ANY($1::text::integer[]))",
        "  WHERE EXISTS(SELECT 1 FROM ONLY {namespace}.network_office_membership member\n"
        "    JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=member.network_set_id\n"
        "    WHERE (member.provider_system,member.provider_id,member.location_id)\n"
        "      =(binding.provider_system,binding.provider_id,binding.location_id)\n"
        "      AND nset.network_ids && $1::text::integer[])",
    ),
    (
        "  FROM page_identities page JOIN ONLY {namespace}.network_membership member USING(provider_system,provider_id)\n"
        "  JOIN ONLY {namespace}.provider_location_binding qualifying_binding\n"
        "    ON (qualifying_binding.provider_system,qualifying_binding.provider_id,qualifying_binding.location_id)\n"
        "      =(member.provider_system,member.provider_id,member.location_id)\n"
        "  JOIN qualifying_location_keys qk ON qk.location_key=qualifying_binding.location_key\n"
        "  WHERE member.network_id=ANY($1::text::integer[])",
        "  FROM page_identities page JOIN ONLY {namespace}.network_office_membership member USING(provider_system,provider_id)\n"
        "  JOIN ONLY {namespace}.network_set_dict nset ON nset.network_set_id=member.network_set_id\n"
        "  JOIN ONLY {namespace}.provider_location_binding qualifying_binding\n"
        "    ON (qualifying_binding.provider_system,qualifying_binding.provider_id,qualifying_binding.location_id)\n"
        "      =(member.provider_system,member.provider_id,member.location_id)\n"
        "  JOIN qualifying_location_keys qk ON qk.location_key=qualifying_binding.location_key\n"
        "  WHERE nset.network_ids && $1::text::integer[]",
    ),
)


_FACTORED_PROVIDER_C_INDEX = "network_office_membership_provider_c_set_idx"
_LARGE_PROVIDER_STATS_THRESHOLD = 50_000
_LARGE_PREFIX_PAGE_END = 500
_LARGE_PREFIX_SCAN_ROWS = 32_768

_FACTORED_LARGE_PAGE_PREFIX_SQL = (
    """WITH stats_row AS MATERIALIZED (
  SELECT s.office_npi_count::bigint AS office_npi_count
  FROM ONLY {stats_namespace}.network_stats_summary s
  WHERE cardinality($1::text::integer[])=1 AND s.network_id=($1::text::integer[])[1]
), fast_gate AS MATERIALIZED (
  SELECT coalesce((SELECT office_npi_count>={large_threshold} FROM stats_row),false)
    AND ($4::integer+$5::integer)<={max_page_end} AND $4::integer>0
    AND NOT EXISTS(
      SELECT 1 FROM ONLY {namespace}.network_office_membership
      WHERE provider_system COLLATE "C"<'npi' OR provider_system COLLATE "C">'npi' LIMIT 1
    ) AS can_use_prefix
), prefix_page AS MATERIALIZED (
  SELECT DISTINCT ON(p.provider_system COLLATE "C",p.provider_id COLLATE "C")
    p.provider_system,p.provider_id
  FROM (
    SELECT m.provider_system,m.provider_id,m.network_set_id
    FROM ONLY {namespace}.network_office_membership m
    WHERE (SELECT can_use_prefix FROM fast_gate)
    ORDER BY m.provider_system COLLATE "C",m.provider_id COLLATE "C",m.network_set_id
    LIMIT {scan_rows}
  ) p
  WHERE EXISTS(
    SELECT 1 FROM ONLY {namespace}.network_set_dict nset
    WHERE nset.network_set_id=p.network_set_id AND nset.network_ids && $1::text::integer[]
  )
  ORDER BY p.provider_system COLLATE "C",p.provider_id COLLATE "C"
  LIMIT $4 OFFSET $5
), fast_ok AS MATERIALIZED (
  SELECT (SELECT can_use_prefix FROM fast_gate) AND (SELECT count(*)=$4::integer FROM prefix_page) AS ok
), identities AS MATERIALIZED (
  SELECT DISTINCT m.provider_system,m.provider_id
  FROM ONLY {namespace}.network_office_membership m
  WHERE NOT (SELECT ok FROM fast_ok) AND m.network_set_id=ANY("""
    + _FACTORED_MATCHING_SETS_SQL
    + """)
), page_identities AS MATERIALIZED (
  SELECT provider_system,provider_id FROM prefix_page WHERE (SELECT ok FROM fast_ok)
  UNION ALL
  (SELECT provider_system,provider_id FROM identities
   WHERE NOT (SELECT ok FROM fast_ok)
   ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5)
), """
)


_FACTORED_LARGE_PAGE_DEFAULT_PREFIX_SQL = (
    """WITH stats_row AS MATERIALIZED (
  SELECT s.office_npi_count::bigint AS office_npi_count
  FROM ONLY {stats_namespace}.network_stats_summary s
  WHERE cardinality($1::text::integer[])=1 AND s.network_id=($1::text::integer[])[1]
), fast_gate AS MATERIALIZED (
  SELECT coalesce((SELECT office_npi_count>={large_threshold} FROM stats_row),false)
    AND ($4::integer+$5::integer)<={max_page_end} AND $4::integer>0
    AND NOT EXISTS(
      SELECT 1 FROM ONLY {namespace}.network_office_membership
      WHERE provider_system<'npi' OR provider_system>'npi' LIMIT 1
    ) AS can_use_prefix
), prefix_page AS MATERIALIZED (
  SELECT DISTINCT ON(p.provider_system,p.provider_id)
    p.provider_system,p.provider_id
  FROM (
    SELECT m.provider_system,m.provider_id,m.network_set_id
    FROM ONLY {namespace}.network_office_membership m
    WHERE (SELECT can_use_prefix FROM fast_gate)
    ORDER BY m.provider_system,m.provider_id,m.location_id,m.network_set_id
    LIMIT {scan_rows}
  ) p
  WHERE EXISTS(
    SELECT 1 FROM ONLY {namespace}.network_set_dict nset
    WHERE nset.network_set_id=p.network_set_id AND nset.network_ids && $1::text::integer[]
  )
  ORDER BY p.provider_system,p.provider_id
  LIMIT $4 OFFSET $5
), fast_ok AS MATERIALIZED (
  SELECT (SELECT can_use_prefix FROM fast_gate) AND (SELECT count(*)=$4::integer FROM prefix_page) AS ok
), identities AS MATERIALIZED (
  SELECT DISTINCT m.provider_system,m.provider_id
  FROM ONLY {namespace}.network_office_membership m
  WHERE NOT (SELECT ok FROM fast_ok) AND m.network_set_id=ANY("""
    + _FACTORED_MATCHING_SETS_SQL
    + """)
), page_identities AS MATERIALIZED (
  SELECT provider_system,provider_id FROM prefix_page WHERE (SELECT ok FROM fast_ok)
  UNION ALL
  (SELECT provider_system,provider_id FROM identities
   WHERE NOT (SELECT ok FROM fast_ok)
   ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5)
), """
)


def _factored_query(query):
    """Rewrite flat `network_membership` references to factored v2 office tables."""
    for old, new in _FACTORED_QUERY_REPLACEMENTS:
        query = query.replace(old, new, 1)
    return query


def _factored_large_page_query(query, stats_schema, *, prefix_mode: str = "c_index"):
    """Accelerate early single-network factored pages with stats counts and a C-ordered prefix scan."""
    old_prefix = (
        "WITH identities AS MATERIALIZED (\n"
        "  SELECT DISTINCT m.provider_system,m.provider_id\n"
        "  FROM ONLY {namespace}.network_office_membership m\n"
        "  WHERE m.network_set_id=ANY(" + _FACTORED_MATCHING_SETS_SQL + ")\n"
        "), page_identities AS MATERIALIZED (\n"
        '  SELECT * FROM identities ORDER BY provider_system COLLATE "C",provider_id COLLATE "C" LIMIT $4 OFFSET $5\n'
        "), "
    )
    old_totals = "totals AS MATERIALIZED (\n  SELECT count(*)::bigint AS total_count FROM identities\n)"
    if old_prefix not in query or old_totals not in query:
        return query
    template = (
        _FACTORED_LARGE_PAGE_DEFAULT_PREFIX_SQL if prefix_mode == "default_c_db" else _FACTORED_LARGE_PAGE_PREFIX_SQL
    )
    new_prefix = template.replace("{stats_namespace}", _identifier(stats_schema))
    new_prefix = (
        new_prefix.replace("{large_threshold}", str(_LARGE_PROVIDER_STATS_THRESHOLD))
        .replace("{max_page_end}", str(_LARGE_PREFIX_PAGE_END))
        .replace("{scan_rows}", str(_LARGE_PREFIX_SCAN_ROWS))
    )
    new_totals = (
        "totals AS MATERIALIZED (\n"
        "  SELECT CASE WHEN (SELECT ok FROM fast_ok) THEN (SELECT office_npi_count FROM stats_row)\n"
        "  ELSE (SELECT count(*)::bigint FROM identities) END AS total_count\n"
        ")"
    )
    return query.replace(old_prefix, new_prefix, 1).replace(old_totals, new_totals, 1)


_FACTORED_PREFIX_MODE_SQL = """SELECT CASE
  WHEN EXISTS (
    SELECT 1
    FROM pg_catalog.pg_class t
    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_catalog.pg_index i ON i.indrelid = t.oid
    JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = ic.relam
    JOIN pg_catalog.pg_attribute a1 ON a1.attrelid = t.oid AND a1.attnum = i.indkey[0]
    JOIN pg_catalog.pg_attribute a2 ON a2.attrelid = t.oid AND a2.attnum = i.indkey[1]
    JOIN pg_catalog.pg_attribute a3 ON a3.attrelid = t.oid AND a3.attnum = i.indkey[2]
    JOIN pg_catalog.pg_opclass o1 ON o1.oid = i.indclass[0] AND o1.opcdefault
    JOIN pg_catalog.pg_opclass o2 ON o2.oid = i.indclass[1] AND o2.opcdefault
    JOIN pg_catalog.pg_opclass o3 ON o3.oid = i.indclass[2] AND o3.opcdefault
    WHERE n.nspname = $1
      AND t.relname = 'network_office_membership'
      AND am.amname = 'btree'
      AND i.indisvalid AND i.indisready AND i.indislive
      AND i.indpred IS NULL AND i.indexprs IS NULL
      AND i.indnkeyatts >= 3
      AND a1.attname = 'provider_system' AND a2.attname = 'provider_id' AND a3.attname = 'network_set_id'
      AND i.indoption[0] = 0 AND i.indoption[1] = 0 AND i.indoption[2] = 0
      AND i.indcollation[0] = 'pg_catalog."C"'::regcollation
      AND i.indcollation[1] = 'pg_catalog."C"'::regcollation
  ) THEN 'c_index'
  WHEN EXISTS (
    SELECT 1 FROM pg_catalog.pg_database
    WHERE datname = current_database()
      AND (
        (datlocprovider = 'c' AND datcollate IN ('C', 'POSIX'))
        OR (datlocprovider = 'b' AND datlocale = 'C')
      )
  ) AND EXISTS (
    SELECT 1
    FROM pg_catalog.pg_class t
    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_catalog.pg_index i ON i.indrelid = t.oid
    JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = ic.relam
    JOIN pg_catalog.pg_attribute a1 ON a1.attrelid = t.oid AND a1.attnum = i.indkey[0]
    JOIN pg_catalog.pg_attribute a2 ON a2.attrelid = t.oid AND a2.attnum = i.indkey[1]
    JOIN pg_catalog.pg_attribute a3 ON a3.attrelid = t.oid AND a3.attnum = i.indkey[2]
    JOIN pg_catalog.pg_attribute a4 ON a4.attrelid = t.oid AND a4.attnum = i.indkey[3]
    JOIN pg_catalog.pg_opclass o1 ON o1.oid = i.indclass[0] AND o1.opcdefault
    JOIN pg_catalog.pg_opclass o2 ON o2.oid = i.indclass[1] AND o2.opcdefault
    JOIN pg_catalog.pg_opclass o3 ON o3.oid = i.indclass[2] AND o3.opcdefault
    JOIN pg_catalog.pg_opclass o4 ON o4.oid = i.indclass[3] AND o4.opcdefault
    WHERE n.nspname = $1
      AND t.relname = 'network_office_membership'
      AND am.amname = 'btree'
      AND i.indisvalid AND i.indisready AND i.indislive
      AND i.indpred IS NULL AND i.indexprs IS NULL
      AND i.indnkeyatts >= 4
      AND a1.attname = 'provider_system' AND a2.attname = 'provider_id'
      AND a3.attname = 'location_id' AND a4.attname = 'network_set_id'
      AND i.indoption[0] = 0 AND i.indoption[1] = 0 AND i.indoption[2] = 0 AND i.indoption[3] = 0
      AND a1.attcollation = 'pg_catalog."default"'::regcollation
      AND a2.attcollation = 'pg_catalog."default"'::regcollation
      AND i.indcollation[0] = a1.attcollation
      AND i.indcollation[1] = a2.attcollation
  ) THEN 'default_c_db'
  ELSE NULL
END"""


async def _factored_large_page_prefix_mode(connection, manifest, *, can_use_fast_page: bool) -> str | None:
    """Return 'c_index', 'default_c_db', or None for early large-network prefix paging."""
    if not can_use_fast_page:
        return None
    mode = await connection.fetchval(_FACTORED_PREFIX_MODE_SQL, manifest.schema_name)
    return mode if mode in ("c_index", "default_c_db") else None


async def _has_factored_provider_c_index(connection, manifest, *, can_use_fast_page: bool) -> bool:
    """Return True when a valid C-ordered prefix scan index is available for large factored pages."""
    return await _factored_large_page_prefix_mode(connection, manifest, can_use_fast_page=can_use_fast_page) is not None


def _selector(provider_system, provider_id):
    if (
        type(provider_system) is not str
        or provider_system not in ("npi", "manual", "provider_directory")
        or type(provider_id) is not str
        or not 1 <= len(provider_id) <= 128
        or provider_id.strip() != provider_id
        or not provider_id.isprintable()
        or (provider_system == "npi" and not is_valid_npi(provider_id))
    ):
        raise NetworkProviderReadError("Provider identity is invalid")
    if provider_system == "manual":
        try:
            if str(UUID(provider_id)) != provider_id or UUID(provider_id).int == 0:
                raise ValueError
        except ValueError:
            raise NetworkProviderReadError("Provider identity is invalid") from None


def _arguments(scope, limit, offset):
    if (
        type(scope) is not NetworkAddressReadScope
        or type(scope.manifest) is not PinnedNetworkServingManifest
        or type(scope.network_ids) is not tuple
        or not 1 <= len(scope.network_ids) <= 100
        or any(type(value) is not int or not 1 <= value <= 2147483647 for value in scope.network_ids)
        or scope.network_ids != tuple(sorted(set(scope.network_ids)))
        or type(limit) is not int
        or not 1 <= limit <= 100
        or type(offset) is not int
        or not 0 <= offset <= 1_000_000
    ):
        raise NetworkProviderReadError("Canonical provider selection is invalid")


def _location(location):
    if (
        set(location) != {"location_id", "location_key", "lat", "long", *_DISPLAY_LIMITS}
        or type(location["location_id"]) is not str
        or str(UUID(location["location_id"])) != location["location_id"]
        or UUID(location["location_id"]).int == 0
        or type(location["location_key"]) is not str
        or len(location["location_key"]) != 64
        or any(value not in "0123456789abcdef" for value in location["location_key"])
        or any(
            value is not None and (type(value) is not str or len(value) > _DISPLAY_LIMITS[field] or "\x00" in value)
            for field, value in location.items()
            if field in _DISPLAY_LIMITS
        )
    ):
        raise NetworkProviderReadUnavailable("Pinned office display is unavailable")
    latitude, longitude = location["lat"], location["long"]
    if (latitude is None) != (longitude is None) or any(
        value is not None and (type(value) not in (int, float) or not math.isfinite(value) or abs(value) > bound)
        for value, bound in ((latitude, 90), (longitude, 180))
    ):
        raise NetworkProviderReadUnavailable("Pinned office coordinates are unavailable")


def _result(receipt):
    if receipt["valid"] is not True or receipt["bounded"] is not True:
        raise NetworkProviderReadUnavailable("Pinned providers are inconsistent or exceed the response bound")
    result = json.loads(receipt["result"])
    for provider in result["providers"]:
        try:
            _selector(provider["provider_system"], provider["provider_id"])
        except NetworkProviderReadError:
            raise NetworkProviderReadUnavailable("Pinned provider identity is unavailable") from None
        name, npi = provider["display_name"], provider["npi"]
        if name is not None and (type(name) is not str or len(name) > 512 or "\x00" in name):
            raise NetworkProviderReadUnavailable("Pinned provider display is unavailable")
        if npi is not None and (type(npi) is not int or not is_valid_npi(str(npi))):
            raise NetworkProviderReadUnavailable("Pinned provider NPI is unavailable")
        if provider["provider_system"] == "npi" and str(npi) != provider["provider_id"]:
            raise NetworkProviderReadUnavailable("Pinned provider NPI differs from its identity")
        for location in provider["locations"]:
            _location(location)
    return result


@dataclass(frozen=True)
class NetworkOfficeSelection:
    """Exact office and complete bounded spatial selection on the retained heap."""

    location_id: str | None = None
    lat: float | None = None
    long: float | None = None
    radius_miles: float | None = None
    min_address_sources: int = 0
    min_address_score: int = 0
    include_telehealth: bool = False

    def arguments(self):
        """Validate typed callers before converting UUID and spatial SQL parameters."""
        return office_selection(
            self.location_id,
            self.lat,
            self.long,
            self.radius_miles,
            self.min_address_sources,
            self.min_address_score,
            self.include_telehealth,
        )


def office_selection(
    location_id=None,
    lat=None,
    long=None,
    radius_miles=None,
    min_address_sources=0,
    min_address_score=0,
    include_telehealth=False,
):
    """Validate exact office and bounded spatial selectors before any database read."""
    if type(min_address_sources) is not int or not 0 <= min_address_sources <= 2147483647:
        raise NetworkProviderReadError("Office source threshold is invalid")
    if type(min_address_score) is not int or not 0 <= min_address_score <= 100:
        raise NetworkProviderReadError("Office score threshold is invalid")
    if type(include_telehealth) is not bool:
        raise NetworkProviderReadError("Office telehealth selector is invalid")
    if location_id is not None:
        try:
            if type(location_id) is not str or str(UUID(location_id)) != location_id or UUID(location_id).int == 0:
                raise ValueError
        except ValueError, TypeError, AttributeError:
            raise NetworkProviderReadError("Office identity is invalid") from None
    coordinates = (lat, long, radius_miles)
    if any(value is not None for value in coordinates) and (
        not all(type(value) in (int, float) and math.isfinite(value) for value in coordinates)
        or not -90 <= lat <= 90
        or not -180 <= long <= 180
        or not 0.01 <= radius_miles <= 100
    ):
        raise NetworkProviderReadError("Office spatial selection is invalid")
    if include_telehealth and any(value is not None for value in coordinates):
        raise NetworkProviderReadError("Office telehealth selector cannot be combined with spatial selection")
    return (UUID(location_id) if location_id is not None else None, *coordinates)


def _office_arguments(office_filters):
    if office_filters is None:
        office_filters = NetworkOfficeSelection()
    if type(office_filters) is not NetworkOfficeSelection:
        raise NetworkProviderReadError("Office selection is invalid")
    return office_filters.arguments()


async def _require_provider_read_transaction(connection):
    if not connection.is_in_transaction() or await connection.fetchval(
        "SELECT current_setting('transaction_isolation')"
    ) not in ("repeatable read", "serializable"):
        raise NetworkProviderReadError("Canonical providers require a caller-owned repeatable transaction")


def _has_manifest_telehealth_only(manifest) -> bool:
    """Return True when the pinned manifest exposes ``is_telehealth_only``."""
    compact_layout = getattr(manifest, "compact_layout", None)
    if compact_layout is not None and getattr(compact_layout, "has_geo_search_telehealth_only", False):
        return True
    address_columns = getattr(manifest, "address_columns", None)
    return bool(address_columns and "is_telehealth_only" in address_columns)


def _can_use_factored_fast_page(current, scope, selector, office_filters, office_options, page_end) -> bool:
    min_address_sources, include_telehealth = office_options
    is_excluding_telehealth = _has_manifest_telehealth_only(current) and not include_telehealth
    return (
        current.is_factored_membership
        and current.supports_membership_pages
        and getattr(current.compact_layout, "network_stats_schema", None) is not None
        and len(scope.network_ids) == 1
        and selector == (None, None)
        and all(filter_value is None for filter_value in office_filters)
        and not min_address_sources
        and not is_excluding_telehealth
        and page_end <= _LARGE_PREFIX_PAGE_END
    )


async def _read(
    connection, scope, selector, limit, offset, control_schema, office_filters, *, office_options=(0, False)
):
    """Read one exact provider page before shaping its bounded public response."""
    _arguments(scope, limit, offset)
    min_address_sources, include_telehealth = office_options
    try:
        await _require_provider_read_transaction(connection)
        from process.network_published_api_pin import active_published_api_pin

        current = active_published_api_pin(connection, scope.manifest, control_schema=control_schema)
        if current is None:
            current = await resolve_network_serving_manifest(
                connection, generation_id=scope.manifest.generation_id, control_schema=control_schema, api_read=True
            )
        if current != scope.manifest:
            raise NetworkProviderReadUnavailable("Canonical provider generation differs from the pinned scope")
        can_use_fast_page = _can_use_factored_fast_page(
            current, scope, selector, office_filters, office_options, limit + offset
        )
        prefix_mode = await _factored_large_page_prefix_mode(connection, current, can_use_fast_page=can_use_fast_page)
        query, address_arguments = _provider_query(
            current,
            scope.network_ids,
            selector,
            office_filters,
            min_address_sources,
            use_large_prefix=prefix_mode,
            include_telehealth=include_telehealth,
        )
        receipt = await connection.fetchrow(
            query,
            "{" + ",".join(str(network_id) for network_id in scope.network_ids) + "}",
            *selector,
            limit,
            offset,
            MAX_LOCATIONS,
            MAX_RESPONSE_BYTES,
            current.generation_id,
            *office_filters,
            *address_arguments,
        )
        return _result(receipt)
    except NetworkProviderReadError:
        raise
    except NetworkServingReadUnavailable, asyncpg.PostgresError, ValueError, TypeError, KeyError:
        raise NetworkProviderReadUnavailable("Canonical providers are unavailable") from None


def _resolve_provider_query_mode(manifest, selector, office_filters, minimum):
    """Select the tightest bounded query template compatible with manifest capabilities."""
    is_membership_page = (
        manifest.supports_membership_pages
        and selector == (None, None)
        and all(filter_value is None for filter_value in office_filters)
    )
    is_location_page = (
        manifest.supports_membership_pages
        and manifest.supports_location_lookup
        and selector == (None, None)
        and not minimum
        and office_filters[0] is not None
    )
    network_search = getattr(manifest.compact_layout, "network_search", None)
    has_telehealth = _has_manifest_telehealth_only(manifest)
    has_geo_telehealth = bool(getattr(manifest.compact_layout, "has_geo_search_telehealth_only", False))
    is_geo_page = (
        manifest.supports_membership_pages
        and manifest.supports_location_lookup
        and selector == (None, None)
        and not minimum
        and office_filters[0] is None
        and office_filters[1] is not None
        and network_search is not None
        and (not has_telehealth or has_geo_telehealth)
    )
    is_detail_lookup = (
        manifest.compact_layout is not None and manifest.supports_location_lookup and selector != (None, None)
    )
    return is_membership_page, is_location_page, is_geo_page, is_detail_lookup, network_search


def _inject_telehealth_projection_column(query: str) -> str:
    """Expose ``is_telehealth_only`` through provider-read CTEs when the manifest carries it."""
    updated = query.replace(
        "postal_code,country_code,lat,long,source_count FROM {addresses}",
        "postal_code,country_code,lat,long,source_count,is_telehealth_only FROM {addresses}",
        1,
    ).replace(
        "address.lat,address.long,address.source_count",
        "address.lat,address.long,address.source_count,address.is_telehealth_only",
        1,
    )
    if "address.is_telehealth_only" not in updated:
        updated = updated.replace(
            "address.country_code,address.lat,address.long\n",
            "address.country_code,address.lat,address.long,address.is_telehealth_only\n",
            1,
        )
    return updated


def _validated_selected_network_ids(network_ids) -> tuple[int, ...]:
    if type(network_ids) is not tuple or any(type(network_id) is not int for network_id in network_ids):
        raise NetworkProviderReadError("Canonical provider selection is invalid")
    selected_network_ids = parse_canonical_network_ids(",".join(str(network_id) for network_id in network_ids))
    if selected_network_ids != network_ids:
        raise NetworkProviderReadError("Canonical provider selection is invalid")
    return selected_network_ids


def _apply_membership_qualification(
    manifest,
    network_ids,
    arguments,
    sql_fields_by_name,
    *,
    minimum: int,
    exclude_telehealth: bool,
):
    selected_network_ids = _validated_selected_network_ids(network_ids)
    qualifying_cols = _QUALIFYING_ADDRESS_TELEHEALTH_COLUMNS if exclude_telehealth else _QUALIFYING_ADDRESS_COLUMNS
    qualifying, qualification_arguments = _provider_addresses(
        manifest,
        None,
        first_parameter=13 + len(arguments),
        visible_membership_sql="TRUE",
        columns=qualifying_cols,
    )
    predicates: list[str] = []
    if minimum:
        predicates.append(address_source_filter_sql("address", minimum))
    if exclude_telehealth:
        predicates.append("NOT COALESCE(address.is_telehealth_only, false)")
    sql_fields_by_name.update(
        qualifying_addresses=qualifying,
        source_predicate=" AND ".join(predicates),
        selected_network_ids="ARRAY[" + ",".join(map(str, selected_network_ids)) + "]::integer[]",
    )
    return _SOURCE_MEMBERSHIP_PROVIDERS_SQL, arguments + qualification_arguments


def _select_provider_template(is_membership_page, is_location_page, is_geo_page, is_detail_lookup):
    if is_membership_page:
        return _MEMBERSHIP_PROVIDERS_SQL
    if is_location_page:
        return _LOCATION_MEMBERSHIP_PROVIDERS_SQL
    if is_geo_page:
        return _GEO_MEMBERSHIP_PROVIDERS_SQL
    if is_detail_lookup:
        return _PROVIDER_DETAIL_SQL
    return _PROVIDERS_SQL


def _apply_geo_telehealth_filter(query: str, manifest) -> str:
    if not getattr(manifest.compact_layout, "has_geo_search_telehealth_only", False):
        return query
    return query.replace(
        "AND g.canonical_network_ids OPERATOR(public.&&) $1::text::integer[]",
        "AND g.canonical_network_ids OPERATOR(public.&&) $1::text::integer[]\n"
        "    AND NOT COALESCE(g.is_telehealth_only, false)",
    )


def _apply_factored_provider_query(query: str, manifest, use_large_prefix) -> str:
    if not manifest.is_factored_membership:
        return query
    query = _factored_query(query)
    stats_schema = getattr(manifest.compact_layout, "network_stats_schema", None)
    if use_large_prefix and stats_schema is not None:
        resolved_mode = use_large_prefix if isinstance(use_large_prefix, str) else "c_index"
        query = _factored_large_page_query(query, stats_schema, prefix_mode=resolved_mode)
    return query


def _provider_query(
    manifest,
    network_ids,
    selector,
    office_filters,
    minimum,
    *,
    use_large_prefix=False,
    include_telehealth=False,
):
    """Compile independently bound discovery and page projections under the published capability."""
    is_membership_page, is_location_page, is_geo_page, is_detail_lookup, network_search = _resolve_provider_query_mode(
        manifest, selector, office_filters, minimum
    )
    has_telehealth = _has_manifest_telehealth_only(manifest)
    is_excluding_telehealth = has_telehealth and not include_telehealth
    needs_membership_qual = is_membership_page and (bool(minimum) or is_excluding_telehealth)
    if needs_membership_qual:
        _validated_selected_network_ids(network_ids)
    uses_bounded_lookup = is_membership_page or is_location_page or is_geo_page or is_detail_lookup
    uses_page_columns = (
        is_detail_lookup or is_location_page or is_geo_page or needs_membership_qual or is_excluding_telehealth
    )
    page_columns = (
        (_PAGE_ADDRESS_TELEHEALTH_COLUMNS if has_telehealth else _PAGE_ADDRESS_COLUMNS) if uses_page_columns else None
    )
    addresses, arguments = _provider_addresses(
        manifest, network_ids, location_lookup=uses_bounded_lookup, columns=page_columns
    )
    query = _select_provider_template(is_membership_page, is_location_page, is_geo_page, is_detail_lookup)
    sql_fields_by_name = {"namespace": _identifier(manifest.schema_name), "addresses": addresses}
    if is_geo_page:
        sql_fields_by_name["network_search"] = (
            _identifier(network_search.schema_name) + "." + _identifier(network_search.table_name)
        )
        query = _apply_geo_telehealth_filter(query, manifest)
    if needs_membership_qual:
        query, arguments = _apply_membership_qualification(
            manifest,
            network_ids,
            arguments,
            sql_fields_by_name,
            minimum=minimum,
            exclude_telehealth=is_excluding_telehealth,
        )
    elif minimum or (is_excluding_telehealth and not is_geo_page):
        if is_excluding_telehealth:
            query = _inject_telehealth_projection_column(query)
        query = _source_filtered_provider_sql(
            query, minimum, selector != (None, None), exclude_telehealth=is_excluding_telehealth
        )
    sql_fields_by_name["address_membership"] = (
        "TRUE" if manifest.compact_layout is not None else "canonical_network_ids && $1::text::integer[]"
    )
    query = _apply_factored_provider_query(query, manifest, use_large_prefix)
    return query.format(**sql_fields_by_name), arguments


def _inject_eligible_where_predicate(query: str, predicate: str) -> str:
    if "WHERE ($9::uuid" in query:
        return query.replace("WHERE ($9::uuid", f"WHERE {predicate} AND ($9::uuid", 1)
    return query.replace("WHERE ($10::double precision", f"WHERE {predicate} AND ($10::double precision", 1)


def _source_filtered_provider_sql(query, minimum, detail, *, exclude_telehealth=False):
    """Keep integrity and authorized detail identity independent of address eligibility."""
    if exclude_telehealth:
        query = _inject_eligible_where_predicate(query, "NOT COALESCE(selected.is_telehealth_only, false)")
    if not minimum:
        return query
    predicate = address_source_filter_sql("eligible" if detail else "selected", minimum)
    if detail:
        query = query.replace("* FROM eligible\n", f"* FROM eligible WHERE {predicate}\n", 1)
        query = query.replace(
            "count(*) AS location_count,count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent\n"
            "  FROM offices GROUP BY provider_system,provider_id",
            "(SELECT count(*) FROM offices office WHERE office.provider_system=eligible.provider_system "
            "AND office.provider_id=eligible.provider_id) AS location_count,"
            "count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent\n"
            "  FROM eligible GROUP BY provider_system,provider_id",
            1,
        )
    else:
        query = _inject_eligible_where_predicate(query, predicate)
    return query


def _provider_addresses(
    manifest, network_ids, *, location_lookup=False, first_parameter=13, visible_membership_sql=None, columns=None
):
    if manifest.compact_layout is None:
        return "ONLY " + _identifier(manifest.schema_name) + ".entity_address_unified", ()
    from api.network_compact_address import compact_address_native_sql

    use_key_scope = network_ids is not None and not location_lookup
    default_cols = (
        _PAGE_ADDRESS_TELEHEALTH_COLUMNS if _has_manifest_telehealth_only(manifest) else _PAGE_ADDRESS_COLUMNS
    )
    effective_columns = default_cols if (columns is None and use_key_scope) else columns
    return compact_address_native_sql(
        manifest.compact_layout,
        first_parameter=first_parameter,
        network_ids=network_ids,
        visible_membership_sql=visible_membership_sql,
        location_lookup=location_lookup,
        columns=effective_columns,
        use_key_scope=use_key_scope,
    )


async def read_network_provider_page(
    connection,
    scope,
    *,
    limit=50,
    offset=0,
    control_schema=None,
    office_filters=None,
) -> dict:
    """Count and page exact provider identities with bounded bulk reads and no live-head fallback.

    The caller owns a repeatable-read or serializable transaction. Every returned
    office belongs to the selected network in the exact eligible closed manifest.
    More than 100 selected offices for one returned provider fails the whole page;
    offices are never silently truncated, inferred, enriched or merged by NPI.
    """
    filters = _office_arguments(office_filters)
    office_options = (
        (office_filters.min_address_sources, office_filters.include_telehealth)
        if office_filters is not None
        else (0, False)
    )
    return await _read(
        connection,
        scope,
        (None, None),
        limit,
        offset,
        control_schema,
        filters,
        office_options=office_options,
    )


async def read_network_provider_detail(
    connection,
    scope,
    *,
    provider_system,
    provider_id,
    control_schema=None,
    office_filters=None,
) -> dict:
    """Retain an authorized identity when its offices fail the optional source minimum."""
    _selector(provider_system, provider_id)
    filters = _office_arguments(office_filters)
    office_options = (
        (office_filters.min_address_sources, office_filters.include_telehealth)
        if office_filters is not None
        else (0, False)
    )
    detail_payload = await _read(
        connection,
        scope,
        (provider_system, provider_id),
        1,
        0,
        control_schema,
        filters,
        office_options=office_options,
    )
    if not detail_payload["providers"]:
        raise NetworkProviderNotFound("Provider has no office in this canonical network")
    return {"generation_id": detail_payload["generation_id"], "provider": detail_payload["providers"][0]}
