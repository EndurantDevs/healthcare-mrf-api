# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Dataset-fenced Provider Directory resources and readiness capabilities."""

from datetime import datetime

from sqlalchemy import text

from db.provider_directory_readiness import dataset_relation_ready_predicate
from process.provider_directory_address_overlay_collapse import member_array_sql, member_resource_id_sql
from process.provider_directory_named_edition import HEADER, source_registration_sql, source_relation_sql

_SOURCE_COLUMNS = {
    HEADER: (
        "endpoint_id",
        "dataset_id",
        "acquisition_root_run_id",
        "import_run_id",
        "status",
        "is_current",
        "published_at",
        "superseded_at",
        "publication_metadata_json",
    ),
    "provider_directory_dataset_resource": ("dataset_id", "resource_type", "resource_id", "payload_json"),
    "provider_directory_dataset_insurance_plan": ("dataset_id", "resource_id", "payload_json"),
    "provider_directory_dataset_network_plan": ("dataset_id", "network_resource_id", "insurance_plan_resource_id"),
    "provider_directory_dataset_affiliation_organization": (
        "dataset_id",
        "participating_organization_resource_id",
        "affiliation_resource_id",
    ),
}


def named_source_data_sql(query, schema, editions=(), *, plan_scalars=False, parse_payload=False):
    """Bind the closed data-relation operands in an existing generated query.

    parse_payload parses each payload once inside its arm, for readers that project many payload fields.
    """
    if not editions:
        return query
    import re

    for table, columns in _SOURCE_COLUMNS.items():
        pattern = r"\b(FROM|JOIN)\s+" + re.escape(schema + "." + table) + r"(?=\s)"
        if re.search(pattern, query) is None:
            continue
        if table == "provider_directory_dataset_insurance_plan" and plan_scalars:
            columns = (*columns, "plan_active", "plan_identifier")
        relation = source_relation_sql(
            schema, table, editions, columns=columns, use_summary=True, parse_payload=parse_payload
        )
        query = re.sub(pattern, lambda match: match[1] + " " + relation, query)
    pattern = r"\b(FROM|JOIN)\s+" + re.escape(schema + ".provider_directory_source") + r"(?=\s)"
    registration = source_registration_sql(schema, editions)
    query = re.sub(pattern, lambda match: match[1] + " " + registration, query)
    return query


PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE = "provider_directory_dataset_insurance_plan"
PROVIDER_DIRECTORY_DATASET_RELATION_VERSION = "1"

PROVIDER_DIRECTORY_EVIDENCE_CAPABILITY_SQL = """
    WITH requested_columns AS (
        SELECT column_table_name, column_name
          FROM unnest(
               CAST(:column_table_names AS varchar[]),
               CAST(:column_names AS varchar[])
          ) AS requested(column_table_name, column_name)
    )
    SELECT requested.table_name,
           to_regclass(:schema || '.' || requested.table_name)
               IS NOT NULL AS is_available
      FROM unnest(CAST(:table_names AS varchar[]))
           AS requested(table_name)
    UNION ALL
    SELECT requested.column_table_name || '.' || requested.column_name,
           EXISTS (
               SELECT 1
                 FROM pg_attribute
                WHERE attrelid = to_regclass(
                      :schema || '.' || requested.column_table_name
                )
                  AND attname = requested.column_name
                  AND attnum > 0
                  AND NOT attisdropped
           ) AS is_available
      FROM requested_columns AS requested
    UNION ALL
    SELECT requested.index_name,
           EXISTS (
               SELECT 1
                 FROM pg_catalog.pg_index AS index_record
                WHERE index_record.indexrelid = to_regclass(:schema || '.' || requested.index_name)
                  AND index_record.indrelid = to_regclass(:schema || '.provider_directory_endpoint_dataset')
                  AND index_record.indisvalid AND index_record.indisready AND index_record.indislive
           ) AS is_available
      FROM unnest(CAST(:readiness_index_names AS varchar[])) AS requested(index_name)
"""


def _dataset_relation_ready_sql(metadata_key: str) -> str:
    return f"""
        COALESCE(dataset.{metadata_key}_metadata ->> 'complete', 'false') = 'true'
        AND COALESCE(dataset.{metadata_key}_metadata ->> 'version', '') = '{PROVIDER_DIRECTORY_DATASET_RELATION_VERSION}'
        AND COALESCE(dataset.{metadata_key}_metadata ->> 'dataset_id', '') = dataset.dataset_id"""


def _indexed_dataset_relation_ready_sql(schema: str, metadata_key: str) -> str:
    predicate = dataset_relation_ready_predicate(
        metadata_key, alias="ready", version=PROVIDER_DIRECTORY_DATASET_RELATION_VERSION
    )
    return (
        f"EXISTS (SELECT 1 FROM {schema}.provider_directory_endpoint_dataset AS ready "
        f"WHERE ready.dataset_id = dataset.dataset_id AND {predicate})"
    )


def _provider_directory_current_plan_resources_sql(
    schema: str,
    has_dataset_insurance_plan: bool,
) -> str:
    """Read immutable plan payloads from the compact projection when available."""
    if not has_dataset_insurance_plan:
        return """
    current_plan_resources AS NOT MATERIALIZED (
        SELECT resource.*
          FROM current_resources AS resource
         WHERE resource.resource_type = 'InsurancePlan'
    )
        """
    return f"""
    current_plan_resources AS NOT MATERIALIZED (
        SELECT source.source_id, source.canonical_api_base,
               dataset.dataset_id, dataset.run_id,
               dataset.published_at AS dataset_published_at,
               dataset.dataset_network_plan_complete,
               dataset.dataset_affiliation_organization_complete,
               'InsurancePlan'::varchar AS resource_type,
               resource.resource_id,
               resource.payload_json::jsonb AS payload_json
          FROM {schema}.provider_directory_source AS source
          JOIN current_datasets AS dataset
            ON dataset.endpoint_id = source.endpoint_id
          JOIN {schema}.{PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE} AS resource
            ON resource.dataset_id = dataset.dataset_id
    )
    """


_CURRENT_RESOURCE_CTES_SQL = """
    current_endpoint_counts AS MATERIALIZED (
        SELECT dataset.endpoint_id
          FROM {schema}.provider_directory_endpoint_dataset AS dataset
         WHERE dataset.is_current IS TRUE
      GROUP BY dataset.endpoint_id
        HAVING COUNT(*) = 1
    ), current_dataset_metadata AS MATERIALIZED (
        SELECT dataset.endpoint_id, dataset.dataset_id,
               COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)::varchar AS run_id,
               dataset.published_at{metadata_projection_sql}
          FROM {schema}.provider_directory_endpoint_dataset AS dataset
          JOIN current_endpoint_counts AS current_endpoint
            ON current_endpoint.endpoint_id = dataset.endpoint_id
         WHERE dataset.is_current IS TRUE
           AND dataset.endpoint_id IN (
               SELECT requested_source.endpoint_id
                 FROM {schema}.provider_directory_source AS requested_source
                WHERE requested_source.source_id = ANY(:source_ids)
           )
           AND dataset.status = 'published'
           AND dataset.published_at IS NOT NULL
           AND dataset.superseded_at IS NULL
           AND COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id) IS NOT NULL
    ), current_datasets AS MATERIALIZED (
        SELECT dataset.endpoint_id, dataset.dataset_id, dataset.run_id,
               dataset.published_at,
               ({network_plan_ready_sql}) AS dataset_network_plan_complete,
               ({affiliation_ready_sql})
                   AS dataset_affiliation_organization_complete
          FROM current_dataset_metadata AS dataset
    ), current_resources AS NOT MATERIALIZED (
        SELECT source.source_id, source.canonical_api_base,
               dataset.dataset_id, dataset.run_id,
               dataset.published_at AS dataset_published_at,
               dataset.dataset_network_plan_complete,
               dataset.dataset_affiliation_organization_complete,
               resource.resource_type, resource.resource_id,
               resource.payload_json::jsonb AS payload_json
          FROM {schema}.provider_directory_source AS source
          JOIN current_datasets AS dataset
            ON dataset.endpoint_id = source.endpoint_id
          JOIN {schema}.provider_directory_dataset_resource AS resource
            ON resource.dataset_id = dataset.dataset_id
    ), {current_plan_resources_sql}
"""


def _provider_directory_current_resource_ctes_sql(
    schema: str,
    has_dataset_insurance_plan: bool = False,
    has_dataset_readiness_indexes: bool = False,
) -> str:
    """Resolve resources through the one current, fully published endpoint dataset."""
    network_plan_ready_sql = _dataset_relation_ready_sql("dataset_network_plan")
    affiliation_ready_sql = _dataset_relation_ready_sql("dataset_affiliation_organization")
    metadata_projection_sql = """,
               dataset.publication_metadata_json::jsonb
                   -> 'dataset_network_plan' AS dataset_network_plan_metadata,
               dataset.publication_metadata_json::jsonb
                   -> 'dataset_affiliation_organization' AS dataset_affiliation_organization_metadata"""
    if has_dataset_readiness_indexes:
        metadata_projection_sql = ""
        network_plan_ready_sql = _indexed_dataset_relation_ready_sql(schema, "dataset_network_plan")
        affiliation_ready_sql = _indexed_dataset_relation_ready_sql(schema, "dataset_affiliation_organization")
    return _CURRENT_RESOURCE_CTES_SQL.format(
        schema=schema,
        metadata_projection_sql=metadata_projection_sql,
        network_plan_ready_sql=network_plan_ready_sql,
        affiliation_ready_sql=affiliation_ready_sql,
        current_plan_resources_sql=_provider_directory_current_plan_resources_sql(schema, has_dataset_insurance_plan),
    )


def provider_directory_current_resource_join_sql(
    resource_alias: str,
    resource_type: str,
    current_alias: str,
) -> str:
    """Join current resources by source, resource type, ID and last-seen run."""
    return f"""
          JOIN current_resources AS {current_alias}
            ON {current_alias}.source_id = {resource_alias}.source_id
           AND {current_alias}.resource_type = '{resource_type}'
           AND {current_alias}.resource_id = {resource_alias}.resource_id
           AND {resource_alias}.last_seen_run_id = {current_alias}.run_id
    """


def current_resource_lookup_sql(relation: str, alias: str, owner: str, resource_id: str = "") -> str:
    """Probe one current resource by key for each owner row.

    Every arm of a named-edition union filters its own dataset, so the planner cannot pass a plain
    join's keys into the arms and reads the whole resource type. OFFSET 0 keeps the probe keyed.
    """
    return (
        f"LATERAL (SELECT * FROM {relation} AS {alias} WHERE {alias}.dataset_id = {owner}.dataset_id "
        f"AND {alias}.source_id = {owner}.source_id "
        f"AND {alias}.resource_id = {resource_id or f'{owner}.resource_id'} OFFSET 0) AS {alias}"
    )


def provider_directory_network_resolution_sql(schema: str, has_catalog: bool) -> tuple[str, str, str]:
    """Build network-name joins and provenance for catalog-aware and legacy readers."""
    organization_join = (
        f"LEFT JOIN {current_resource_lookup_sql('current_organizations', 'network_organization', 'network')} "
        "ON network_organization.active IS DISTINCT FROM false"
    )
    if not has_catalog:
        return organization_join, "network_organization.name", "'provider_directory_organization'::varchar"
    catalog_join = (
        f"LEFT JOIN {schema}.provider_directory_network_catalog AS network_catalog "
        "ON network_catalog.source_id = network.source_id "
        "AND network_catalog.network_resource_id = network.resource_id"
    )
    network_name = "COALESCE(network_catalog.provider_directory_network_name, network_organization.name)"
    provenance = (
        "CASE WHEN network_catalog.provider_directory_network_name IS NOT NULL "
        "THEN 'provider_directory_network_catalog'::varchar "
        "ELSE 'provider_directory_organization'::varchar END"
    )
    return f"{catalog_join} {organization_join}", network_name, provenance


def legacy_affiliation_candidates_sql(
    has_affiliations: bool,
    has_dataset_affiliation_organization: bool,
) -> str:
    """Keep legacy affiliation candidates where dataset relations do not cover them."""
    if not has_affiliations:
        return """
    affiliation_organization_candidates AS MATERIALIZED (
        SELECT role_organization.dataset_id, role_organization.source_id,
               role_organization.role_id,
               role_organization.dataset_network_plan_complete,
               NULL::varchar AS reference
          FROM role_organizations AS role_organization
         WHERE false
    )
        """
    relation_fallback_filter = (
        "AND NOT role_organization.dataset_affiliation_organization_complete"
        if has_dataset_affiliation_organization
        else ""
    )
    return f"""
    affiliation_organization_candidates AS MATERIALIZED (
        SELECT DISTINCT role_organization.dataset_id,
               role_organization.source_id, role_organization.role_id,
               role_organization.dataset_network_plan_complete,
               organization_candidate.reference
          FROM role_organizations AS role_organization
         CROSS JOIN LATERAL (
               VALUES
                   (role_organization.organization_ref::varchar),
                   (role_organization.organization_resource_id::varchar),
                   (('Organization/' || role_organization.organization_resource_id)::varchar)
         ) AS organization_candidate(reference)
         WHERE NULLIF(BTRIM(organization_candidate.reference), '') IS NOT NULL
           {relation_fallback_filter}
    )
    """


def directory_current_dataset_ctes_sql(schema: str) -> str:
    """Select one completely published endpoint dataset for each catalog source."""
    # Read the edition union once. Count all current rows before checking publication
    # so a second, incomplete header still disqualifies an ambiguous endpoint.
    return f"""
    current_headers AS MATERIALIZED (
        SELECT endpoint_id, dataset_id, published_at, status, superseded_at, acquisition_root_run_id, import_run_id
          FROM {schema}.provider_directory_endpoint_dataset AS dataset
         WHERE dataset.is_current IS TRUE
    ), current_endpoint_counts AS MATERIALIZED (
        SELECT dataset.endpoint_id
          FROM current_headers AS dataset
      GROUP BY dataset.endpoint_id
        HAVING COUNT(*) = 1
    ), current_datasets AS MATERIALIZED (
        SELECT dataset.endpoint_id, dataset.dataset_id, dataset.published_at,
               COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id)::varchar AS run_id
          FROM current_headers AS dataset
          JOIN current_endpoint_counts AS current_endpoint
            ON current_endpoint.endpoint_id = dataset.endpoint_id
         WHERE dataset.status = 'published'
           AND dataset.published_at IS NOT NULL
           AND dataset.superseded_at IS NULL
           AND COALESCE(dataset.acquisition_root_run_id, dataset.import_run_id) IS NOT NULL
    )
    """


def directory_location_status_sql(
    payload_sql: str,
    *,
    resource_type_sql: str,
) -> str:
    """Classify role activity conservatively from valid effective dates."""
    role_start = f"{payload_sql} -> 'period' ->> 'start'"
    role_end = f"{payload_sql} -> 'period' ->> 'end'"
    role_start_date = f"""
        CASE
            WHEN pg_input_is_valid(LEFT(COALESCE({role_start}, ''), 10), 'date')
            THEN LEFT({role_start}, 10)::date
            ELSE NULL::date
        END
    """
    role_end_date = f"""
        CASE
            WHEN pg_input_is_valid(LEFT(COALESCE({role_end}, ''), 10), 'date')
            THEN LEFT({role_end}, 10)::date
            ELSE NULL::date
        END
    """
    role_active = f"""
        LOWER(COALESCE({payload_sql} ->> 'active', '')) = 'true'
        AND (
            COALESCE({role_start}, '') = ''
            OR ({role_start_date}) <= CURRENT_DATE
        )
        AND (
            COALESCE({role_end}, '') = ''
            OR ({role_end_date}) >= CURRENT_DATE
        )
    """
    role_inactive = f"""
        LOWER(COALESCE({payload_sql} ->> 'active', '')) = 'false'
        OR ({role_start_date}) > CURRENT_DATE
        OR ({role_end_date}) < CURRENT_DATE
    """
    return f"""
        CASE
            WHEN BOOL_OR(
                {resource_type_sql} = 'PractitionerRole'
                AND ({role_active})
            ) THEN 'active'
            WHEN COUNT(*) FILTER (
                WHERE {resource_type_sql} = 'PractitionerRole'
            ) > 0
            AND BOOL_AND(COALESCE(({role_inactive}), FALSE)) FILTER (
                WHERE {resource_type_sql} = 'PractitionerRole'
            ) THEN 'inactive'
            ELSE 'unknown'
        END::varchar
    """


# OFFSET 0 keeps the fallback keyed to each matched office across the named dataset union.
_LOCATION_STATUS_SQL = """
        WITH {current_dataset_ctes_sql}, representative_matches AS MATERIALIZED (
            SELECT overlay.source_record_id AS representative_record_id,
                   {matched_record_id_expr} AS source_record_id,
                   overlay.source_id,
                   {matched_resource_id_expr} AS resource_id,
                   NULL::varchar AS location_resource_id,
                   overlay.last_seen_run_id,
                   TRUE AS is_overlay_match
              FROM {overlay_table_sql} AS overlay{member_unnest_join}
             WHERE overlay.source_record_id = ANY(:source_record_ids)
               AND overlay.resource_type = 'PractitionerRole'{source_prune_sql}
        ), matched_overlays AS MATERIALIZED (
            SELECT representative_record_id, source_record_id, source_id, resource_id,
                   location_resource_id, last_seen_run_id, is_overlay_match
              FROM representative_matches{member_direct_union_sql}
        ), visible_roles AS NOT MATERIALIZED (
            SELECT overlay.representative_record_id,
                   overlay.source_record_id,
                   CASE
                       WHEN role.resource_id IS NOT NULL THEN jsonb_build_object(
                           'active', role.active,
                           'period', jsonb_build_object(
                               'start', role.period_start,
                               'end', role.period_end
                           )
                       )
                       ELSE resource.payload_json
                   END AS payload_json
              FROM matched_overlays AS overlay
              JOIN {schema}.provider_directory_source AS source
                ON source.source_id = overlay.source_id
              JOIN current_datasets AS dataset
                ON dataset.endpoint_id = source.endpoint_id
               AND (overlay.last_seen_run_id IS NULL OR dataset.run_id = overlay.last_seen_run_id)
         LEFT JOIN {role_table_sql} AS role
                ON role.source_id = overlay.source_id
               AND role.resource_id = overlay.resource_id
               AND role.last_seen_run_id = dataset.run_id
         LEFT JOIN LATERAL (
                   SELECT resource.resource_id, resource.payload_json::jsonb AS payload_json
                     FROM {resource_table_sql} AS resource
                    WHERE role.resource_id IS NULL
                      AND resource.dataset_id = dataset.dataset_id
                      AND resource.resource_type = 'PractitionerRole'
                      AND resource.resource_id = overlay.resource_id
                   OFFSET 0
               ) AS resource ON TRUE
             WHERE (
                   role.resource_id IS NOT NULL
                   AND (
                       overlay.is_overlay_match
                       OR EXISTS (
                           SELECT 1
                             FROM jsonb_array_elements_text(
                                      CASE
                                          WHEN jsonb_typeof(role.location_refs::jsonb) = 'array'
                                              THEN role.location_refs::jsonb
                                          ELSE '[]'::jsonb
                                      END
                                  ) AS loc_ref(value)
                            WHERE BTRIM(loc_ref.value) = overlay.location_resource_id
                               OR substring(
                                      BTRIM(loc_ref.value)
                                      FROM '(?i)(?:^|/)Location/([^/?#]+)(?:/_history/[^/?#]+)?/?(?:[?#].*)?$'
                                  ) = overlay.location_resource_id
                       )
                   )
               )
                OR (
                   role.resource_id IS NULL
                   AND resource.resource_id IS NOT NULL
                   AND (
                       overlay.is_overlay_match
                       OR EXISTS (
                           SELECT 1
                             FROM jsonb_array_elements(
                                      CASE
                                          WHEN jsonb_typeof(resource.payload_json -> 'location') = 'array'
                                              THEN resource.payload_json -> 'location'
                                          ELSE '[]'::jsonb
                                      END
                                  ) AS loc_item(value)
                            WHERE BTRIM(COALESCE(loc_item.value ->> 'reference', '')) = overlay.location_resource_id
                               OR substring(
                                      BTRIM(COALESCE(loc_item.value ->> 'reference', ''))
                                      FROM '(?i)(?:^|/)Location/([^/?#]+)(?:/_history/[^/?#]+)?/?(?:[?#].*)?$'
                                  ) = overlay.location_resource_id
                       )
                   )
               )
        )
        SELECT matched.source_record_id,
               matched.representative_record_id,
               CASE
                   WHEN COUNT(visible_role.source_record_id) > 0
                       THEN {location_status_sql}
                   ELSE 'unknown'::varchar
               END AS location_status,
               (COUNT(visible_role.source_record_id) > 0) AS is_visible
          FROM matched_overlays AS matched
     LEFT JOIN visible_roles AS visible_role
            ON visible_role.source_record_id = matched.source_record_id
           AND visible_role.representative_record_id = matched.representative_record_id
      GROUP BY matched.source_record_id, matched.representative_record_id
        HAVING BOOL_OR(matched.is_overlay_match) OR COUNT(visible_role.source_record_id) > 0;
        """

_DIRECT_LOCATION_ID_SQL = (
    "NULLIF("
    "substr("
    "requested.source_record_id, "
    "length('provider_directory_fhir:practitioner_role:' "
    "|| split_part(requested.source_record_id, ':', 3) || ':' "
    "|| split_part(requested.source_record_id, ':', 4) || ':') + 1"
    "), ''"
    ")::varchar"
)

_MEMBER_DIRECT_STATUS_UNION_SQL = f"""
            UNION ALL
            SELECT requested.source_record_id AS representative_record_id,
                   requested.source_record_id,
                   split_part(requested.source_record_id, ':', 3)::varchar AS source_id,
                   split_part(requested.source_record_id, ':', 4)::varchar AS resource_id,
                   {_DIRECT_LOCATION_ID_SQL} AS location_resource_id,
                   NULL::varchar AS last_seen_run_id,
                   FALSE AS is_overlay_match
              FROM unnest(CAST(:source_record_ids AS varchar[])) AS requested(source_record_id)
             WHERE requested.source_record_id LIKE 'provider_directory_fhir:practitioner_role:%'
               AND NULLIF(split_part(requested.source_record_id, ':', 3), '') IS NOT NULL
               AND NULLIF(split_part(requested.source_record_id, ':', 4), '') IS NOT NULL
               AND {_DIRECT_LOCATION_ID_SQL} IS NOT NULL
               AND NOT EXISTS (
                   SELECT 1 FROM representative_matches AS rep
                    WHERE rep.source_record_id = requested.source_record_id
               )"""


def location_status_query(
    schema: str,
    overlay_table_sql: str,
    editions=(),
    *,
    has_member_record_ids: bool = True,
    prune_source_ids: bool = False,
):
    """Resolve office status from the selected immutable directory resources."""
    if has_member_record_ids:
        matched_record_id_expr = "member.source_record_id::varchar"
        matched_resource_id_expr = member_resource_id_sql("overlay", "member.source_record_id")
        member_unnest_join = (
            f"\n             CROSS JOIN LATERAL unnest({member_array_sql('overlay')}) AS member(source_record_id)"
        )
        member_direct_union_sql = _MEMBER_DIRECT_STATUS_UNION_SQL
    else:
        matched_record_id_expr = "overlay.source_record_id"
        matched_resource_id_expr = "overlay.resource_id"
        member_unnest_join = ""
        member_direct_union_sql = ""
    source_prune_sql = "\n               AND overlay.source_id = ANY(:overlay_source_ids)" if prune_source_ids else ""
    query = _LOCATION_STATUS_SQL.format(
        current_dataset_ctes_sql=directory_current_dataset_ctes_sql(schema),
        overlay_table_sql=overlay_table_sql,
        matched_record_id_expr=matched_record_id_expr,
        matched_resource_id_expr=matched_resource_id_expr,
        member_unnest_join=member_unnest_join,
        member_direct_union_sql=member_direct_union_sql,
        source_prune_sql=source_prune_sql,
        schema=schema,
        role_table_sql=f"{schema}.provider_directory_practitioner_role",
        resource_table_sql=f"{schema}.provider_directory_dataset_resource",
        location_status_sql=directory_location_status_sql(
            "visible_role.payload_json", resource_type_sql="'PractitionerRole'"
        ),
    )
    return text(named_source_data_sql(query, schema, editions, plan_scalars=False))


# A keyed membership probe keeps named dataset unions from scanning history.
_CURRENT_GEO_EVIDENCE_SQL = """
        WITH requested_candidates AS MATERIALIZED (
            SELECT requested.npi, requested.address_key
              FROM unnest(
                       CAST(:candidate_npis AS bigint[]),
                       CAST(:candidate_address_keys AS uuid[])
                   ) AS requested(npi, address_key)
        ), current_endpoint_counts AS MATERIALIZED (
            SELECT dataset.endpoint_id
              FROM {dataset_table} AS dataset
             WHERE dataset.is_current IS TRUE
          GROUP BY dataset.endpoint_id
            HAVING COUNT(*) = 1
        ), current_datasets AS MATERIALIZED (
            SELECT dataset.endpoint_id, dataset.dataset_id,
                   COALESCE(
                       dataset.acquisition_root_run_id, dataset.import_run_id
                   )::varchar AS run_id
              FROM {dataset_table} AS dataset
              JOIN current_endpoint_counts AS current_endpoint
                ON current_endpoint.endpoint_id = dataset.endpoint_id
             WHERE dataset.is_current IS TRUE
               AND dataset.status = 'published'
               AND dataset.published_at IS NOT NULL
               AND dataset.superseded_at IS NULL
               AND COALESCE(
                       dataset.acquisition_root_run_id, dataset.import_run_id
                   ) IS NOT NULL
        ), current_provider_directory_runs AS MATERIALIZED (
            SELECT source.source_id, dataset.dataset_id, dataset.run_id
              FROM {source_table} AS source
              JOIN current_datasets AS dataset
                ON dataset.endpoint_id = source.endpoint_id
        )
        SELECT requested.npi, requested.address_key::text AS address_key,
               ARRAY_AGG(
                   DISTINCT {geo_record_id_expr}
                   ORDER BY {geo_record_id_expr}
               ) AS source_record_ids, COUNT(DISTINCT current_run.dataset_id)::integer AS provider_directory_source_count
          FROM requested_candidates AS requested
          JOIN {overlay_table} AS overlay
            ON overlay.npi = requested.npi
           AND overlay.address_key = requested.address_key
          JOIN current_provider_directory_runs AS current_run
            ON current_run.source_id = overlay.source_id
           AND current_run.run_id = overlay.last_seen_run_id{geo_member_unnest_join}
          JOIN LATERAL (
              SELECT 1 FROM {dataset_resource_table} AS dataset_resource
               WHERE dataset_resource.dataset_id = current_run.dataset_id
                 AND dataset_resource.resource_type = overlay.resource_type
                 AND dataset_resource.resource_id = {geo_member_resource_id_expr}
               LIMIT 1
          ) AS membership ON true
         WHERE overlay.source_record_id IS NOT NULL
      GROUP BY requested.npi, requested.address_key;
    """


def current_geo_evidence_sql(
    source_table,
    dataset_table,
    dataset_resource_table,
    overlay_table,
    *,
    has_member_record_ids: bool = True,
):
    """Build bounded current-dataset provenance using the caller's scoped relations."""
    if has_member_record_ids:
        geo_record_id_expr = "member.source_record_id"
        geo_member_resource_id_expr = member_resource_id_sql("overlay", "member.source_record_id")
        geo_member_unnest_join = (
            f"\n          CROSS JOIN LATERAL unnest({member_array_sql('overlay')}) AS member(source_record_id)"
        )
    else:
        geo_record_id_expr = "overlay.source_record_id"
        geo_member_resource_id_expr = "overlay.resource_id"
        geo_member_unnest_join = ""
    return _CURRENT_GEO_EVIDENCE_SQL.format(
        source_table=source_table,
        dataset_table=dataset_table,
        dataset_resource_table=dataset_resource_table,
        overlay_table=overlay_table,
        geo_record_id_expr=geo_record_id_expr,
        geo_member_resource_id_expr=geo_member_resource_id_expr,
        geo_member_unnest_join=geo_member_unnest_join,
    )


def prune_editions_for_record_ids(editions, record_ids):
    """Restrict named directory editions to source_ids referenced by PractitionerRole record IDs."""
    edition_list = tuple(editions or ())
    if len(edition_list) <= 1:
        return edition_list
    source_id_set = set()
    for raw_record_id in record_ids:
        parts = str(raw_record_id or "").strip().split(":")
        if len(parts) >= 4 and parts[0] == "provider_directory_fhir" and parts[1] == "practitioner_role" and parts[2]:
            source_id_set.add(parts[2])
    if not source_id_set:
        return edition_list
    return tuple(
        edition
        for edition in edition_list
        if any(source_id in source_id_set for source_id in getattr(edition, "source_ids", ()))
    )


def prune_editions_for_fhir_ids(editions, record_ids):
    """Restrict named directory editions to source_ids referenced by any FHIR record ID."""
    edition_list = tuple(editions or ())
    if len(edition_list) <= 1:
        return edition_list
    source_id_set = set()
    for raw_record_id in record_ids:
        parts = str(raw_record_id or "").strip().split(":")
        if len(parts) >= 4 and parts[0] == "provider_directory_fhir" and parts[2]:
            source_id_set.add(parts[2])
    if not source_id_set:
        return edition_list
    return tuple(
        edition
        for edition in edition_list
        if any(source_id in source_id_set for source_id in getattr(edition, "source_ids", ()))
    )


def _overlay_source_ids_from_probe(probe_result) -> set[str]:
    """Collect distinct non-empty source_id strings from an overlay probe result."""
    present_sources: set[str] = set()
    for probe_row in probe_result.all():
        row_by_column = getattr(probe_row, "_mapping", probe_row)
        raw_source_id = (
            row_by_column["source_id"]
            if isinstance(row_by_column, dict) or hasattr(row_by_column, "__getitem__")
            else probe_row[0]
        )
        if raw_source_id:
            present_sources.add(str(raw_source_id).strip())
    return present_sources


def _covered_overlay_filter(schema, editions, params):
    """Skip the probe only when the unified generation covers every possible dataset."""
    publication_times = [edition.header.get("published_at") for edition in editions]
    if not all(isinstance(value, datetime) and value.tzinfo is None for value in publication_times):
        return ""
    # Header timestamps are UTC without a zone. Include even superseded legacy
    # registrations here. A false positive just keeps the normal dataset checks.
    params["latest_named"] = max(publication_times)
    return f"""
        AND NOT EXISTS (
            SELECT 1 FROM {schema}.entity_address_result_generation AS unified_gen
             WHERE unified_gen.singleton IS TRUE
               AND unified_gen.published_at IS NOT NULL
               AND (CAST(:latest_named AS timestamp) AT TIME ZONE 'UTC') <= unified_gen.published_at
               AND NOT EXISTS (
                   SELECT 1 FROM {schema}.provider_directory_endpoint_dataset AS legacy
                    WHERE legacy.is_current IS TRUE
                      AND (legacy.published_at AT TIME ZONE 'UTC') > unified_gen.published_at
               )
        )"""


async def prune_editions_for_overlay_npis(
    execute_stmt,
    overlay_table_sql: str,
    editions,
    npis,
    *,
    session=None,
    address_keys=None,
    unified_schema=None,
):
    """Probe overlay source_ids for requested NPIs before planning multi-edition UNION ALL queries."""
    edition_list = tuple(editions or ())
    if len(edition_list) <= 1 or session is None:
        return edition_list
    params_by_name = {"npis": list(npis)}
    if address_keys is not None:
        query_sql = (
            f"SELECT DISTINCT overlay.source_id FROM unnest(CAST(:npis AS bigint[]), CAST(:address_keys AS uuid[])) "
            f"AS requested(npi, address_key) JOIN {overlay_table_sql} AS overlay "
            "ON overlay.npi = requested.npi AND overlay.address_key = requested.address_key "
            "WHERE overlay.source_id IS NOT NULL"
        )
        params_by_name["address_keys"] = list(address_keys)
    else:
        query_sql = (
            f"SELECT DISTINCT source_id FROM {overlay_table_sql} WHERE npi = ANY(:npis) AND source_id IS NOT NULL"
        )
    if unified_schema:
        query_sql += _covered_overlay_filter(unified_schema, edition_list, params_by_name)
    probe_result = await execute_stmt(text(query_sql), session=session, params=params_by_name)
    present_sources = _overlay_source_ids_from_probe(probe_result)
    if not present_sources:
        return None
    return tuple(
        edition
        for edition in edition_list
        if any(source_id in present_sources for source_id in getattr(edition, "source_ids", ()))
    )


def extract_overlay_rows_by_npi(
    overlay_result,
    unique_npis,
    *,
    uhc_source_id: str,
    uhc_address_status: str,
    extract_source_ids,
) -> dict[int, list[dict[str, object]]]:
    """Group overlay address rows by integer NPI and normalize UHC provider-file status."""
    overlay_addresses_by_npi: dict[int, list[dict[str, object]]] = {}
    for overlay_row in overlay_result.all():
        overlay_address_by_field = dict(getattr(overlay_row, "_mapping", overlay_row))
        if uhc_source_id in extract_source_ids(overlay_address_by_field.get("source_record_ids")):
            overlay_address_by_field["address_status"] = uhc_address_status
        overlay_npi = overlay_address_by_field.get("npi")
        if overlay_npi is None and len(unique_npis) == 1:
            overlay_npi = unique_npis[0]
        if overlay_npi is not None:
            overlay_addresses_by_npi.setdefault(int(overlay_npi), []).append(overlay_address_by_field)
    return overlay_addresses_by_npi


def geo_evidence_by_candidate(evidence_result) -> dict[tuple[int, str], tuple[object, int]]:
    """Index geo corroboration rows by (npi, address_key)."""
    return {
        (int(mapping["npi"]), str(mapping["address_key"])): (
            mapping["source_record_ids"],
            int(mapping.get("provider_directory_source_count") or 0),
        )
        for evidence_row in evidence_result.all()
        for mapping in [getattr(evidence_row, "_mapping", evidence_row)]
    }
