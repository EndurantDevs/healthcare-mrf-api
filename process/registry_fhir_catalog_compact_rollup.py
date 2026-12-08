# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Set-based compact-v2 network reference rollup without SQL view JSONB reconstruction."""

import json

from process.provider_directory_compact_edition import compact_edition_tables
from process.uhc_flex_practitioner_async_safety import drain_operation

_VALID_RESOURCE_ID_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-"
_VALID_HEX_CHARS = "0123456789abcdef"

_COMPACT_V2_ROLLUP_SQL = (
    """WITH grouped AS MATERIALIZED (
 SELECT resource_type,network_field_state,network_set_id,
  count(*)::bigint AS group_rows,
  coalesce(sum(read_bytes+128),0)::bigint AS group_bytes,
  min(resource_id COLLATE "C") AS first_id,
  count(*) FILTER(
   WHERE resource_id IS NULL OR length(resource_id) NOT BETWEEN 1 AND 256
    OR ltrim(resource_id,'"""
    + _VALID_RESOURCE_ID_CHARS
    + """')<>''
    OR payload_hash IS NULL OR length(payload_hash)<>64
    OR ltrim(payload_hash,'"""
    + _VALID_HEX_CHARS
    + """')<>''
  )::bigint AS invalid_rows,
  bool_or(
   network_field_state NOT IN (0,1,2)
   OR read_bytes IS NULL OR read_bytes<=0 OR (read_bytes+128)>$3
  ) AS needs_row_fallback
 FROM {aliases}
 WHERE dataset_id=$1 AND resource_type=ANY($2::text[])
 GROUP BY resource_type,network_field_state,network_set_id
), with_sets AS MATERIALIZED (
 SELECT grouped.*,ns.set_id AS matched_set_id,ns.token_ids
 FROM grouped
 LEFT JOIN {reference_sets} ns
  ON grouped.network_field_state=2 AND ns.dataset_id=$1 AND ns.set_id=grouped.network_set_id
), expanded AS (
 SELECT ws.resource_type,ws.first_id,ws.group_rows,u.token_id,(u.ordinal-1)::integer AS ref_ordinal
 FROM with_sets ws
 CROSS JOIN LATERAL unnest(ws.token_ids) WITH ORDINALITY AS u(token_id,ordinal)
 WHERE ws.network_field_state=2 AND ws.matched_set_id IS NOT NULL AND array_position(ws.token_ids,NULL) IS NULL
), by_token AS (
 SELECT resource_type,token_id,
  sum(group_rows)::bigint AS reference_rows,
  (array_agg(first_id ORDER BY first_id COLLATE "C",ref_ordinal))[1] AS resource_id,
  (array_agg(ref_ordinal ORDER BY first_id COLLATE "C",ref_ordinal))[1] AS reference_ordinal
 FROM expanded
 GROUP BY resource_type,token_id
), resolved AS MATERIALIZED (
 SELECT bt.resource_type,bt.token_id,bt.reference_rows,bt.resource_id,bt.reference_ordinal,
  tok.token_id AS matched_token_id,tok.reference_text,oa.payload_hash
 FROM by_token bt
 LEFT JOIN {reference_tokens} tok ON tok.dataset_id=$1 AND tok.token_id=bt.token_id
 LEFT JOIN {aliases} oa
  ON oa.dataset_id=$1 AND oa.resource_type=bt.resource_type AND oa.resource_id=bt.resource_id
), type_counts AS (
 SELECT resource_type,sum(group_rows)::bigint AS source_rows
 FROM with_sets GROUP BY resource_type
), summary AS MATERIALIZED (
 SELECT
  coalesce(sum(group_rows),0)::bigint AS source_rows,
  coalesce(sum(group_bytes),0)::bigint AS source_bytes,
  coalesce(sum(CASE WHEN network_field_state=0 THEN group_rows ELSE 0 END),0)::bigint AS state_zero_rows,
  coalesce(sum(CASE WHEN network_field_state IN (0,1)
   OR (network_field_state=2 AND coalesce(cardinality(token_ids),0)=0)
   THEN group_rows ELSE 0 END),0)::bigint AS without_refs,
  coalesce(sum(CASE WHEN network_field_state=2
   THEN group_rows*coalesce(cardinality(token_ids),0) ELSE 0 END),0)::bigint AS reference_rows,
  coalesce(sum(invalid_rows),0)::bigint AS invalid_rows,
  coalesce(bool_or(needs_row_fallback OR (network_field_state=2 AND (
   matched_set_id IS NULL OR array_position(token_ids,NULL) IS NOT NULL
   OR coalesce(cardinality(token_ids),0)>$4
  ))),false) AS needs_fallback,
  (SELECT count(*)::bigint FROM resolved WHERE matched_token_id IS NULL OR payload_hash IS NULL) AS missing_join,
  (SELECT count(*)::bigint FROM resolved
   WHERE matched_token_id IS NOT NULL
    AND (octet_length(reference_text)>2048 OR reference_text ~ '[[:cntrl:]]')) AS invalid_refs,
  coalesce((SELECT jsonb_object_agg(resource_type,source_rows) FROM type_counts),'{{}}'::jsonb)::text AS resource_counts
 FROM with_sets
), inserted AS (
 INSERT INTO {staging}
 (resource_type,reference_key,network_ref,resource_id,payload_hash,reference_ordinal,reference_rows)
 SELECT r.resource_type,to_jsonb(r.reference_text)::text,r.reference_text,
  r.resource_id,r.payload_hash,r.reference_ordinal,r.reference_rows
 FROM resolved r,summary s
 WHERE NOT s.needs_fallback AND s.invalid_rows=0 AND s.invalid_refs=0 AND s.missing_join=0
 RETURNING 1
)
SELECT s.*,(SELECT count(*)::bigint FROM inserted) AS distinct_references FROM summary s"""
)

_STATE_ZERO_BODY_FALLBACK_SQL = """SELECT EXISTS(
 SELECT 1 FROM (
  SELECT DISTINCT shared_block_ordinal,shared_body_ordinal
  FROM {aliases}
  WHERE dataset_id=$1 AND resource_type=ANY($2::text[]) AND network_field_state=0
 ) used
 LEFT JOIN {shared_bodies} sb
  ON sb.dataset_id=$1 AND sb.shared_block_ordinal=used.shared_block_ordinal
 WHERE sb.shared_block_ordinal IS NULL
  OR sb.bodies[used.shared_body_ordinal+1] IS NULL
  OR left(btrim(sb.bodies[used.shared_body_ordinal+1]),1)<>'{{'
  OR (sb.bodies[used.shared_body_ordinal+1])::jsonb ? 'network_refs'
)"""


async def _needs_state_zero_fallback(connection, tables, dataset_id, resource_types):
    query = _STATE_ZERO_BODY_FALLBACK_SQL.format(
        aliases=tables.relation("aliases"),
        shared_bodies=tables.relation("shared_bodies"),
    )
    return bool(
        await drain_operation(connection.fetchval(query, dataset_id, resource_types), preserve_cancellation=True)
    )


async def try_fill_compact_v2_stage(connection, compact_schema, staging_relation, dataset_id, *, page_bytes):
    """Aggregate compact-v2 network references directly from aliases/sets/tokens, or return None to fall back."""
    from process.registry_fhir_catalog_reference_rollup import (
        MAX_PAGE_REFERENCES,
        RESOURCE_TYPES,
        FHIRCatalogReferenceAccounting,
        _fail,
    )

    tables = await drain_operation(compact_edition_tables(connection, compact_schema), preserve_cancellation=True)
    if tables is None or not tables.is_v2:
        return None
    query = _COMPACT_V2_ROLLUP_SQL.format(
        aliases=tables.relation("aliases"),
        reference_sets=tables.relation("reference_sets"),
        reference_tokens=tables.relation("reference_tokens"),
        staging=staging_relation,
    )
    summary = await drain_operation(
        connection.fetchrow(query, dataset_id, RESOURCE_TYPES, page_bytes, MAX_PAGE_REFERENCES),
        preserve_cancellation=True,
    )
    if summary["state_zero_rows"] > 0 and await _needs_state_zero_fallback(
        connection, tables, dataset_id, RESOURCE_TYPES
    ):
        await drain_operation(connection.execute(f"DELETE FROM {staging_relation}"), preserve_cancellation=True)
        return None
    if summary["needs_fallback"] or summary["missing_join"]:
        return None
    if summary["invalid_rows"] or summary["invalid_refs"]:
        _fail("source_page_invalid")
    counts_by_type = dict.fromkeys(RESOURCE_TYPES, 0)
    for kind, count in json.loads(summary["resource_counts"]).items():
        counts_by_type[kind] = count
    return FHIRCatalogReferenceAccounting(
        summary["source_rows"],
        summary["reference_rows"],
        summary["distinct_references"],
        summary["without_refs"],
        summary["source_bytes"],
        counts_by_type,
    )
