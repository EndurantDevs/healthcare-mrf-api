# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Dataset network-plan, insurance-plan projection, and affiliation serving relations."""

from __future__ import annotations

from typing import Any

from db.models import ProviderDirectoryDatasetResource, ProviderDirectoryEndpointDataset
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount

__all__ = (
    "AFFILIATION_ORGANIZATION_PROOF_COUNT_FIELDS",
    "DATASET_NETWORK_PLAN_COUNT_FIELDS",
    "_DATASET_SERVING_RELATION_ROOT_UNSET",
    "_affiliation_org_edge_ctes",
    "_affiliation_org_proof_select",
    "_affiliation_org_source_ctes",
    "_assert_serving_relation_complete",
    "_build_provider_directory_dataset_affiliation_organization",
    "_build_provider_directory_dataset_network_plan",
    "_dataset_affiliation_organization_edge_insert_sql",
    "_dataset_affiliation_organization_proof_sql",
    "_dataset_insurance_plan_projection_insert_sql",
    "_dataset_insurance_plan_projection_proof_select",
    "_dataset_insurance_plan_projection_proof_sql",
    "_dataset_insurance_plan_projection_source_ctes",
    "_dataset_network_plan_count",
    "_dataset_network_plan_edge_insert_sql",
    "_dataset_network_plan_proof_sql",
    "_dataset_serving_relation_query_options",
    "_network_plan_edge_ctes",
    "_network_plan_proof_select",
    "_network_plan_source_ctes",
    "_plan_projection_proof_counts",
    "_replace_dataset_insurance_plan_projection",
    "_replace_dataset_serving_relation_edges",
    "_validate_dataset_serving_relation_preflight",
    "_validated_dataset_affiliation_organization_proof",
    "_validated_dataset_insurance_plan_projection_proof",
    "_validated_dataset_network_plan_proof",
    "_validated_serving_relation_root",
    "build_provider_directory_dataset_serving_relations",
)


_DATASET_SERVING_RELATION_ROOT_UNSET = object()


def _network_plan_source_ctes(
    dataset_ref: str,
    resource_ref: str,
    root_filter: str,
) -> str:
    from process.provider_directory_compact_reader import (
        compact_serving_identity_relation,
        network_plan_reference_source,
    )

    org_ref = compact_serving_identity_relation(resource_ref)
    return f"""
        WITH target_dataset AS MATERIALIZED (
            SELECT dataset_id, COALESCE(acquisition_root_run_id, import_run_id) AS acquisition_root_run_id
              FROM {dataset_ref} WHERE dataset_id = :dataset_id {root_filter}
        ), insurance_plans AS MATERIALIZED (
            SELECT insurance_plan_resource_id,
                   CASE WHEN jsonb_typeof(refs) = 'array' THEN refs ELSE '[]'::jsonb END AS network_refs,
                   COALESCE(jsonb_typeof(refs) NOT IN ('array', 'null'), false) AS malformed_network_refs
              FROM ({network_plan_reference_source(resource_ref)}) plan_fields
        ), organization_ids AS MATERIALIZED (
            SELECT resource.resource_id FROM {org_ref} AS resource
              JOIN target_dataset AS dataset ON dataset.dataset_id = resource.dataset_id
             WHERE resource.resource_type = 'Organization'
        ), network_references AS MATERIALIZED (
            SELECT plan.insurance_plan_resource_id, reference.ordinality,
                   CASE WHEN jsonb_typeof(reference.value) = 'string'
                        THEN reference.value #>> '{{}}' ELSE NULL END AS reference_text
              FROM insurance_plans AS plan
             CROSS JOIN LATERAL jsonb_array_elements(plan.network_refs)
                  WITH ORDINALITY AS reference(value, ordinality)
        )
    """


def _network_plan_edge_ctes(
    organization_reference_pattern: str,
) -> str:
    return f"""
        , normalized_references AS MATERIALIZED (
            SELECT insurance_plan_resource_id,
                   reference_text,
                   CASE
                       WHEN BTRIM(reference_text)
                            ~ '^[A-Za-z0-9.-]{{1,64}}$'
                       THEN BTRIM(reference_text)
                       ELSE substring(
                           BTRIM(reference_text)
                           FROM '{organization_reference_pattern}'
                       )
                   END AS network_resource_id
              FROM network_references
        ), expected_edges AS MATERIALIZED (
            SELECT DISTINCT insurance_plan_resource_id, network_resource_id
              FROM normalized_references
             WHERE network_resource_id IS NOT NULL
        )
    """


def _network_plan_proof_select() -> str:
    return """
        SELECT
            (SELECT COUNT(*) FROM target_dataset)::bigint
                AS target_dataset_count,
            (SELECT acquisition_root_run_id FROM target_dataset LIMIT 1)
                AS acquisition_root_run_id,
            (SELECT COUNT(*) FROM insurance_plans)::bigint
                AS insurance_plan_resource_count,
            (SELECT COUNT(*) FROM insurance_plans
              WHERE jsonb_array_length(network_refs) > 0)::bigint
                AS insurance_plan_with_network_refs_count,
            (SELECT COUNT(*) FROM insurance_plans
              WHERE jsonb_array_length(network_refs) = 0)::bigint
                AS zero_network_reference_plan_count,
            (SELECT COUNT(*) FROM insurance_plans
              WHERE malformed_network_refs)::bigint
                AS malformed_network_refs_payload_count,
            (SELECT COUNT(*) FROM network_references)::bigint
                AS network_reference_value_count,
            (SELECT COUNT(*) FROM normalized_references
              WHERE network_resource_id IS NOT NULL)::bigint
                AS valid_network_reference_count,
            (SELECT COUNT(*) FROM normalized_references
              WHERE network_resource_id IS NULL)::bigint
                AS invalid_network_reference_count,
            (SELECT COUNT(*) FROM expected_edges)::bigint
                AS expected_edge_count,
            (SELECT COUNT(*)
               FROM expected_edges AS edge
               LEFT JOIN organization_ids AS organization
                 ON organization.resource_id = edge.network_resource_id
              WHERE organization.resource_id IS NULL)::bigint
                AS unresolved_reference_count;
    """


def _dataset_network_plan_proof_sql(
    *,
    should_verify_acquisition_root: bool,
) -> str:
    """Count and validate normalized InsurancePlan network edges."""
    schema = monolith_attr("_schema")()
    root_filter = (
        "AND COALESCE(acquisition_root_run_id, import_run_id) IS NOT DISTINCT FROM :acquisition_root_run_id"
        if should_verify_acquisition_root
        else ""
    )
    organization_reference_pattern = (
        r"(?i)(?:^|/)Organization/([A-Za-z0-9.-]{1,64})"
        r"(?:/_history/[A-Za-z0-9.-]{1,64})?/?(?:[?#].*)?$"
    )
    return "\n".join(
        (
            monolith_override("_network_plan_source_ctes", _network_plan_source_ctes)(
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset
                    ).__tablename__,
                ),
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource
                    ).__tablename__,
                ),
                root_filter,
            ),
            monolith_override("_network_plan_edge_ctes", _network_plan_edge_ctes)(
                organization_reference_pattern,
            ),
            monolith_override("_network_plan_proof_select", _network_plan_proof_select)(),
        )
    )


def _dataset_network_plan_edge_insert_sql(
    *,
    should_verify_acquisition_root: bool,
) -> str:
    schema = monolith_attr("_schema")()
    root_filter = (
        "AND COALESCE(acquisition_root_run_id, import_run_id) IS NOT DISTINCT FROM :acquisition_root_run_id"
        if should_verify_acquisition_root
        else ""
    )
    organization_reference_pattern = (
        r"(?i)(?:^|/)Organization/([A-Za-z0-9.-]{1,64})"
        r"(?:/_history/[A-Za-z0-9.-]{1,64})?/?(?:[?#].*)?$"
    )
    edge_ref = monolith_attr("_qt")(schema, monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE"))
    return "\n".join(
        (
            monolith_override("_network_plan_source_ctes", _network_plan_source_ctes)(
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset
                    ).__tablename__,
                ),
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource
                    ).__tablename__,
                ),
                root_filter,
            ),
            monolith_override("_network_plan_edge_ctes", _network_plan_edge_ctes)(organization_reference_pattern),
            f"""
            INSERT INTO {edge_ref} (
                dataset_id,
                network_resource_id,
                insurance_plan_resource_id
            )
            SELECT dataset.dataset_id,
                   edge.network_resource_id,
                   edge.insurance_plan_resource_id
              FROM expected_edges AS edge
             CROSS JOIN target_dataset AS dataset;
            """,
        )
    )


def _dataset_insurance_plan_projection_insert_sql(
    *,
    should_verify_acquisition_root: bool,
) -> str:
    schema = monolith_attr("_schema")()
    root_filter = (
        "AND COALESCE(acquisition_root_run_id, import_run_id) IS NOT DISTINCT FROM :acquisition_root_run_id"
        if should_verify_acquisition_root
        else ""
    )
    dataset_ref = monolith_attr("_qt")(
        schema, monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__
    )
    resource_ref = monolith_attr("_qt")(
        schema, monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__
    )
    projection_ref = monolith_attr("_qt")(
        schema,
        monolith_attr("PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE"),
    )
    return f"""
        WITH target_dataset AS MATERIALIZED (
            SELECT dataset_id
              FROM {dataset_ref}
             WHERE dataset_id = :dataset_id
               {root_filter}
        )
        INSERT INTO {projection_ref} (
            dataset_id,
            resource_id,
            payload_hash,
            payload_json
        )
        SELECT dataset.dataset_id,
               resource.resource_id,
               resource.payload_hash,
               resource.payload_json
          FROM {resource_ref} AS resource
          JOIN target_dataset AS dataset
            ON dataset.dataset_id = resource.dataset_id
         WHERE resource.resource_type = 'InsurancePlan';
    """


def _dataset_insurance_plan_projection_proof_sql(
    *,
    should_verify_acquisition_root: bool,
) -> str:
    """Build exactness proof SQL for the compact InsurancePlan projection."""
    schema = monolith_attr("_schema")()
    root_filter = (
        "AND COALESCE(acquisition_root_run_id, import_run_id) IS NOT DISTINCT FROM :acquisition_root_run_id"
        if should_verify_acquisition_root
        else ""
    )
    dataset_ref = monolith_attr("_qt")(
        schema, monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__
    )
    resource_ref = monolith_attr("_qt")(
        schema, monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__
    )
    projection_ref = monolith_attr("_qt")(
        schema,
        monolith_attr("PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE"),
    )
    return (
        monolith_override(
            "_dataset_insurance_plan_projection_source_ctes", _dataset_insurance_plan_projection_source_ctes
        )(
            dataset_ref,
            resource_ref,
            projection_ref,
            root_filter,
        )
        + monolith_override(
            "_dataset_insurance_plan_projection_proof_select", _dataset_insurance_plan_projection_proof_select
        )()
    )


def _dataset_insurance_plan_projection_source_ctes(
    dataset_ref: str,
    resource_ref: str,
    projection_ref: str,
    root_filter: str,
) -> str:
    return f"""
        WITH target_dataset AS MATERIALIZED (
            SELECT dataset_id,
                   COALESCE(acquisition_root_run_id, import_run_id)
                       AS acquisition_root_run_id
              FROM {dataset_ref}
             WHERE dataset_id = :dataset_id
               {root_filter}
        ), source_plans AS MATERIALIZED (
            SELECT resource.resource_id,
                   resource.payload_hash,
                   resource.payload_json
              FROM {resource_ref} AS resource
              JOIN target_dataset AS dataset
                ON dataset.dataset_id = resource.dataset_id
             WHERE resource.resource_type = 'InsurancePlan'
        ), projected_plans AS MATERIALIZED (
            SELECT projection.resource_id,
                   projection.payload_hash,
                   projection.payload_json
              FROM {projection_ref} AS projection
              JOIN target_dataset AS dataset
                ON dataset.dataset_id = projection.dataset_id
        )
    """


def _dataset_insurance_plan_projection_proof_select() -> str:
    return """
        SELECT
            (SELECT COUNT(*) FROM target_dataset)::bigint
                AS target_dataset_count,
            (SELECT acquisition_root_run_id FROM target_dataset LIMIT 1)
                AS acquisition_root_run_id,
            (SELECT COUNT(*) FROM source_plans)::bigint
                AS insurance_plan_resource_count,
            (SELECT COUNT(*) FROM projected_plans)::bigint
                AS plan_projection_count,
            (SELECT COUNT(*)
               FROM source_plans AS source
               LEFT JOIN projected_plans AS projection
                 ON projection.resource_id = source.resource_id
              WHERE projection.resource_id IS NULL
                 OR projection.payload_hash IS DISTINCT FROM source.payload_hash
                 OR projection.payload_json::jsonb
                    IS DISTINCT FROM source.payload_json::jsonb)::bigint
                AS missing_or_mismatched_plan_projection_count,
            (SELECT COUNT(*)
               FROM projected_plans AS projection
               LEFT JOIN source_plans AS source
                 ON source.resource_id = projection.resource_id
              WHERE source.resource_id IS NULL)::bigint
                AS unexpected_plan_projection_count;
    """


def _validated_dataset_insurance_plan_projection_proof(
    proof_by_field: dict[str, Any],
    *,
    dataset_id: str,
    expected_acquisition_root_run_id: str | None | object,
    replaced_plan_projection_count: int,
    inserted_plan_projection_count: int,
) -> dict[str, int | str | None | bool]:
    error_prefix = "provider_directory_dataset_insurance_plan"
    root_run_id = monolith_override("_validated_serving_relation_root", _validated_serving_relation_root)(
        proof_by_field,
        dataset_id,
        expected_acquisition_root_run_id,
        error_prefix,
    )
    source_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        "insurance_plan_resource_count",
    )
    projection_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        "plan_projection_count",
    )
    missing_or_mismatched_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        "missing_or_mismatched_plan_projection_count",
    )
    unexpected_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        "unexpected_plan_projection_count",
    )
    if (
        projection_count != source_count
        or inserted_plan_projection_count != source_count
        or missing_or_mismatched_count
        or unexpected_count
    ):
        raise RuntimeError(
            "provider_directory_dataset_insurance_plan_incomplete:"
            f"{dataset_id}:source={source_count}:projection={projection_count}:"
            f"inserted={inserted_plan_projection_count}:"
            f"missing_or_mismatched={missing_or_mismatched_count}:"
            f"unexpected={unexpected_count}"
        )
    return {
        "complete": True,
        "dataset_id": dataset_id,
        "acquisition_root_run_id": root_run_id,
        "insurance_plan_resource_count": source_count,
        "plan_projection_count": projection_count,
        "replaced_plan_projection_count": replaced_plan_projection_count,
        "inserted_plan_projection_count": inserted_plan_projection_count,
    }


def _dataset_network_plan_count(
    proof_row: dict[str, Any],
    field_name: str,
) -> int:
    return int(proof_row.get(field_name) or 0)


def _validated_serving_relation_root(
    proof_by_field: dict[str, Any],
    dataset_id: str,
    expected_root_run_id: str | None | object,
    error_prefix: str,
) -> str | None:
    if (
        monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
            proof_by_field,
            "target_dataset_count",
        )
        != 1
    ):
        raise RuntimeError(f"{error_prefix}_dataset_missing:{dataset_id}")
    root_run_id = monolith_attr("_clean_text")(proof_by_field.get("acquisition_root_run_id"))
    if (
        expected_root_run_id
        is not monolith_override("_DATASET_SERVING_RELATION_ROOT_UNSET", _DATASET_SERVING_RELATION_ROOT_UNSET)
        and root_run_id != expected_root_run_id
    ):
        raise RuntimeError(f"{error_prefix}_root_mismatch:{dataset_id}")
    return root_run_id


def _assert_serving_relation_complete(
    proof_by_field: dict[str, Any],
    dataset_id: str,
    malformed_field: str,
    invalid_field: str,
    error_prefix: str,
    *,
    actual_edge_count: int | None = None,
) -> int:
    """Reject malformed or incomplete serving relations."""
    malformed_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        malformed_field,
    )
    invalid_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field, invalid_field
    )
    if malformed_count or invalid_count:
        raise RuntimeError(
            f"{error_prefix}_invalid_references:{dataset_id}:malformed={malformed_count}:invalid={invalid_count}"
        )
    expected_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        "expected_edge_count",
    )
    if actual_edge_count is not None and actual_edge_count != expected_count:
        raise RuntimeError(
            f"{error_prefix}_incomplete:{dataset_id}:expected={expected_count}:actual={actual_edge_count}"
        )
    return expected_count


DATASET_NETWORK_PLAN_COUNT_FIELDS = (
    "insurance_plan_resource_count",
    "insurance_plan_with_network_refs_count",
    "zero_network_reference_plan_count",
    "malformed_network_refs_payload_count",
    "network_reference_value_count",
    "valid_network_reference_count",
    "invalid_network_reference_count",
    "expected_edge_count",
    "unresolved_reference_count",
)


def _plan_projection_proof_counts(
    proof_by_field: dict[str, Any],
    plan_projection_proof_map: dict[str, Any] | None,
) -> dict[str, int]:
    if plan_projection_proof_map is None:
        source_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
            proof_by_field,
            "insurance_plan_resource_count",
        )
        return {
            "plan_projection_count": source_count,
            "replaced_plan_projection_count": 0,
            "inserted_plan_projection_count": source_count,
        }
    return {
        field_name: int(plan_projection_proof_map[field_name])
        for field_name in (
            "plan_projection_count",
            "replaced_plan_projection_count",
            "inserted_plan_projection_count",
        )
    }


def _validated_dataset_network_plan_proof(
    proof_by_field: dict[str, Any],
    *,
    dataset_id: str,
    build_run_id: str | None,
    replaced_edge_count: int,
    inserted_edge_count: int,
    expected_acquisition_root_run_id: str | None | object,
    plan_projection_proof_map: dict[str, int | str | None | bool] | None = None,
) -> dict[str, Any]:
    """Validate dataset-scoped network edges and projection replacement counts."""
    error_prefix = "provider_directory_dataset_network_plan"
    root_run_id = monolith_override("_validated_serving_relation_root", _validated_serving_relation_root)(
        proof_by_field,
        dataset_id,
        expected_acquisition_root_run_id,
        error_prefix,
    )
    expected_edge_count = monolith_override("_assert_serving_relation_complete", _assert_serving_relation_complete)(
        proof_by_field,
        dataset_id,
        "malformed_network_refs_payload_count",
        "invalid_network_reference_count",
        error_prefix,
        actual_edge_count=inserted_edge_count,
    )
    valid_reference_count = monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
        proof_by_field,
        "valid_network_reference_count",
    )
    projection_counts_by_field = monolith_override("_plan_projection_proof_counts", _plan_projection_proof_counts)(
        proof_by_field,
        plan_projection_proof_map,
    )
    return {
        "complete": True,
        "version": monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_VERSION"),
        "dataset_id": dataset_id,
        "acquisition_root_run_id": root_run_id,
        "build_run_id": build_run_id,
        **{
            field_name: monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
                proof_by_field, field_name
            )
            for field_name in monolith_override("DATASET_NETWORK_PLAN_COUNT_FIELDS", DATASET_NETWORK_PLAN_COUNT_FIELDS)
        },
        "edge_count": inserted_edge_count,
        "duplicate_network_reference_count": (valid_reference_count - expected_edge_count),
        "replaced_edge_count": replaced_edge_count,
        **projection_counts_by_field,
    }


def _dataset_serving_relation_query_options(
    dataset_id: str,
    expected_acquisition_root_run_id: str | None | object,
) -> tuple[bool, dict[str, Any]]:
    should_verify_root = expected_acquisition_root_run_id is not monolith_override(
        "_DATASET_SERVING_RELATION_ROOT_UNSET", _DATASET_SERVING_RELATION_ROOT_UNSET
    )
    query_params_by_name: dict[str, Any] = {"dataset_id": dataset_id}
    if should_verify_root:
        query_params_by_name["acquisition_root_run_id"] = expected_acquisition_root_run_id
    return should_verify_root, query_params_by_name


def _validate_dataset_serving_relation_preflight(
    proof_by_field: dict[str, Any],
    *,
    dataset_id: str,
    expected_acquisition_root_run_id: str | None | object,
    malformed_field: str,
    invalid_field: str,
    error_prefix: str,
) -> None:
    monolith_override("_validated_serving_relation_root", _validated_serving_relation_root)(
        proof_by_field,
        dataset_id,
        expected_acquisition_root_run_id,
        error_prefix,
    )
    monolith_override("_assert_serving_relation_complete", _assert_serving_relation_complete)(
        proof_by_field,
        dataset_id,
        malformed_field,
        invalid_field,
        error_prefix,
    )


async def _replace_dataset_serving_relation_edges(
    executor: Any,
    *,
    dataset_id: str,
    edge_ref: str,
    insert_sql: str,
    query_params_by_name: dict[str, Any],
) -> tuple[int, int]:
    replaced_edge_count = monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await executor.status(
            f"DELETE FROM {edge_ref} WHERE dataset_id = :dataset_id;",
            dataset_id=dataset_id,
        )
    )
    inserted_edge_count = monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await executor.status(insert_sql, **query_params_by_name)
    )
    return replaced_edge_count, inserted_edge_count


async def _replace_dataset_insurance_plan_projection(
    executor: Any,
    *,
    dataset_id: str,
    should_verify_root: bool,
    query_params_by_name: dict[str, Any],
    expected_acquisition_root_run_id: str | None | object,
) -> dict[str, int | str | None | bool]:
    replaced_count, inserted_count = await monolith_override(
        "_replace_dataset_serving_relation_edges", _replace_dataset_serving_relation_edges
    )(
        executor,
        dataset_id=dataset_id,
        edge_ref=monolith_attr("_qt")(
            monolith_attr("_schema")(),
            monolith_attr("PROVIDER_DIRECTORY_DATASET_INSURANCE_PLAN_TABLE"),
        ),
        insert_sql=monolith_override(
            "_dataset_insurance_plan_projection_insert_sql", _dataset_insurance_plan_projection_insert_sql
        )(should_verify_acquisition_root=should_verify_root),
        query_params_by_name=query_params_by_name,
    )
    projection_record = await executor.first(
        monolith_override("_dataset_insurance_plan_projection_proof_sql", _dataset_insurance_plan_projection_proof_sql)(
            should_verify_acquisition_root=should_verify_root,
        ),
        **query_params_by_name,
    )
    return monolith_override(
        "_validated_dataset_insurance_plan_projection_proof", _validated_dataset_insurance_plan_projection_proof
    )(
        monolith_attr("_pagination_checkpoint_row_mapping")(projection_record),
        dataset_id=dataset_id,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
        replaced_plan_projection_count=replaced_count,
        inserted_plan_projection_count=inserted_count,
    )


async def _build_provider_directory_dataset_network_plan(
    executor: Any,
    dataset_id: str,
    *,
    build_run_id: str | None,
    expected_acquisition_root_run_id: str | None | object = _DATASET_SERVING_RELATION_ROOT_UNSET,
) -> dict[str, Any]:
    """Replace one dataset's edges inside the caller's transaction."""
    query_opts = monolith_override("_dataset_serving_relation_query_options", _dataset_serving_relation_query_options)
    should_verify_root, query_params_by_name = query_opts(dataset_id, expected_acquisition_root_run_id)
    proof_sql = monolith_override("_dataset_network_plan_proof_sql", _dataset_network_plan_proof_sql)(
        should_verify_acquisition_root=should_verify_root
    )
    proof_row = monolith_attr("_pagination_checkpoint_row_mapping")(
        await executor.first(proof_sql, **query_params_by_name)
    )
    monolith_override("_validate_dataset_serving_relation_preflight", _validate_dataset_serving_relation_preflight)(
        proof_row,
        dataset_id=dataset_id,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
        malformed_field="malformed_network_refs_payload_count",
        invalid_field="invalid_network_reference_count",
        error_prefix="provider_directory_dataset_network_plan",
    )
    replace_plan = monolith_override(
        "_replace_dataset_insurance_plan_projection", _replace_dataset_insurance_plan_projection
    )
    plan_projection_proof_map = await replace_plan(
        executor,
        dataset_id=dataset_id,
        should_verify_root=should_verify_root,
        query_params_by_name=query_params_by_name,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
    )
    replace_edges = monolith_override(
        "_replace_dataset_serving_relation_edges", _replace_dataset_serving_relation_edges
    )
    edge_insert_sql = monolith_override("_dataset_network_plan_edge_insert_sql", _dataset_network_plan_edge_insert_sql)
    replaced_edge_count, inserted_edge_count = await replace_edges(
        executor,
        dataset_id=dataset_id,
        edge_ref=monolith_attr("_qt")(
            monolith_attr("_schema")(), monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_TABLE")
        ),
        insert_sql=edge_insert_sql(should_verify_acquisition_root=should_verify_root),
        query_params_by_name=query_params_by_name,
    )
    return monolith_override("_validated_dataset_network_plan_proof", _validated_dataset_network_plan_proof)(
        proof_row,
        dataset_id=dataset_id,
        build_run_id=build_run_id,
        replaced_edge_count=replaced_edge_count,
        inserted_edge_count=inserted_edge_count,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
        plan_projection_proof_map=plan_projection_proof_map,
    )


def _affiliation_org_source_ctes(
    dataset_ref: str,
    resource_ref: str,
    root_filter: str,
) -> str:
    from process.provider_directory_compact_reader import compact_affiliation_org_source_ctes

    compact_ctes = compact_affiliation_org_source_ctes(dataset_ref, resource_ref, root_filter)
    if compact_ctes is not None:
        return compact_ctes
    return f"""
        WITH target_dataset AS MATERIALIZED (
            SELECT dataset_id, COALESCE(acquisition_root_run_id, import_run_id) AS acquisition_root_run_id
              FROM {dataset_ref} WHERE dataset_id = :dataset_id {root_filter}
        ), affiliations AS MATERIALIZED (
            SELECT resource.resource_id AS affiliation_resource_id,
                   resource.payload_json::jsonb -> 'participating_organization_ref' AS reference_json
              FROM {resource_ref} AS resource
              JOIN target_dataset AS dataset ON dataset.dataset_id = resource.dataset_id
             WHERE resource.resource_type = 'OrganizationAffiliation'
        ), organization_ids AS MATERIALIZED (
            SELECT resource.resource_id FROM {resource_ref} AS resource
              JOIN target_dataset AS dataset ON dataset.dataset_id = resource.dataset_id
             WHERE resource.resource_type = 'Organization'
        ), normalized_affiliations AS MATERIALIZED (
            SELECT affiliation_resource_id,
                   CASE WHEN jsonb_typeof(reference_json) = 'string'
                        THEN NULLIF(BTRIM(reference_json #>> '{{}}'), '') ELSE NULL END AS reference_text,
                   CASE WHEN reference_json IS NULL OR reference_json = 'null'::jsonb
                          OR (jsonb_typeof(reference_json) = 'string'
                              AND NULLIF(BTRIM(reference_json #>> '{{}}'), '') IS NULL)
                        THEN true ELSE false END AS empty_reference,
                   CASE WHEN reference_json IS NOT NULL AND reference_json <> 'null'::jsonb
                         AND jsonb_typeof(reference_json) <> 'string'
                        THEN true ELSE false END AS malformed_reference
              FROM affiliations
        )
    """


def _affiliation_org_edge_ctes(organization_reference_pattern: str) -> str:
    from process.provider_directory_profile_reference_sql import affiliation_organization_reference_sql

    resolved_id_sql = affiliation_organization_reference_sql(organization_reference_pattern)
    return f"""
        , resolved_affiliations AS MATERIALIZED (
            SELECT affiliation_resource_id,
                   NULLIF(reference_text, substring(reference_text FROM '(?i)^Organization/$')) AS reference_text,
                   empty_reference OR COALESCE(reference_text ~* '^Organization/$', false) AS empty_reference,
                   malformed_reference,
                   {resolved_id_sql} AS participating_organization_resource_id
              FROM normalized_affiliations
        ), expected_edges AS MATERIALIZED (
            SELECT DISTINCT affiliation_resource_id,
                   participating_organization_resource_id
              FROM resolved_affiliations
             WHERE participating_organization_resource_id IS NOT NULL
        )
    """


def _affiliation_org_proof_select() -> str:
    return """
        SELECT
            (SELECT COUNT(*) FROM target_dataset)::bigint
                AS target_dataset_count,
            (SELECT acquisition_root_run_id FROM target_dataset LIMIT 1)
                AS acquisition_root_run_id,
            (SELECT COUNT(*) FROM affiliations)::bigint
                AS affiliation_resource_count,
            (SELECT COUNT(*) FROM resolved_affiliations
              WHERE reference_text IS NOT NULL)::bigint
                AS affiliation_with_participating_organization_count,
            (SELECT COUNT(*) FROM resolved_affiliations
              WHERE empty_reference)::bigint
                AS empty_participating_organization_reference_count,
            (SELECT COUNT(*) FROM resolved_affiliations
              WHERE malformed_reference)::bigint
                AS malformed_reference_payload_count,
            (SELECT COUNT(*) FROM resolved_affiliations
              WHERE participating_organization_resource_id IS NOT NULL)::bigint
                AS valid_reference_count,
            (SELECT COUNT(*) FROM resolved_affiliations
              WHERE reference_text IS NOT NULL
                AND participating_organization_resource_id IS NULL)::bigint
                AS invalid_reference_count,
            (SELECT COUNT(*) FROM expected_edges)::bigint
                AS expected_edge_count,
            (SELECT COUNT(*)
               FROM expected_edges AS edge
               LEFT JOIN organization_ids AS organization
                 ON organization.resource_id =
                    edge.participating_organization_resource_id
              WHERE organization.resource_id IS NULL)::bigint
                AS unresolved_reference_count;
    """


def _dataset_affiliation_organization_proof_sql(
    *,
    should_verify_acquisition_root: bool,
) -> str:
    """Count and validate normalized OrganizationAffiliation locator edges."""
    schema = monolith_attr("_schema")()
    root_filter = (
        "AND COALESCE(acquisition_root_run_id, import_run_id) IS NOT DISTINCT FROM :acquisition_root_run_id"
        if should_verify_acquisition_root
        else ""
    )
    organization_reference_pattern = (
        r"(?i)(?:^|/)Organization/([A-Za-z0-9.-]{1,64})"
        r"(?:/_history/[A-Za-z0-9.-]{1,64})?/?(?:[?#].*)?$"
    )
    return "\n".join(
        (
            monolith_override("_affiliation_org_source_ctes", _affiliation_org_source_ctes)(
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset
                    ).__tablename__,
                ),
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource
                    ).__tablename__,
                ),
                root_filter,
            ),
            monolith_override("_affiliation_org_edge_ctes", _affiliation_org_edge_ctes)(
                organization_reference_pattern,
            ),
            monolith_override("_affiliation_org_proof_select", _affiliation_org_proof_select)(),
        )
    )


def _dataset_affiliation_organization_edge_insert_sql(
    *,
    should_verify_acquisition_root: bool,
) -> str:
    schema = monolith_attr("_schema")()
    root_filter = (
        "AND COALESCE(acquisition_root_run_id, import_run_id) IS NOT DISTINCT FROM :acquisition_root_run_id"
        if should_verify_acquisition_root
        else ""
    )
    organization_reference_pattern = (
        r"(?i)(?:^|/)Organization/([A-Za-z0-9.-]{1,64})"
        r"(?:/_history/[A-Za-z0-9.-]{1,64})?/?(?:[?#].*)?$"
    )
    edge_ref = monolith_attr("_qt")(
        schema,
        monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE"),
    )
    return "\n".join(
        (
            monolith_override("_affiliation_org_source_ctes", _affiliation_org_source_ctes)(
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset
                    ).__tablename__,
                ),
                monolith_attr("_qt")(
                    schema,
                    monolith_override(
                        "ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource
                    ).__tablename__,
                ),
                root_filter,
            ),
            monolith_override("_affiliation_org_edge_ctes", _affiliation_org_edge_ctes)(organization_reference_pattern),
            f"""
            INSERT INTO {edge_ref} (
                dataset_id,
                participating_organization_resource_id,
                affiliation_resource_id
            )
            SELECT dataset.dataset_id,
                   edge.participating_organization_resource_id,
                   edge.affiliation_resource_id
              FROM expected_edges AS edge
             CROSS JOIN target_dataset AS dataset;
            """,
        )
    )


AFFILIATION_ORGANIZATION_PROOF_COUNT_FIELDS = (
    "affiliation_resource_count",
    "affiliation_with_participating_organization_count",
    "empty_participating_organization_reference_count",
    "malformed_reference_payload_count",
    "valid_reference_count",
    "invalid_reference_count",
    "expected_edge_count",
    "unresolved_reference_count",
)


def _validated_dataset_affiliation_organization_proof(
    proof_by_field: dict[str, Any],
    *,
    dataset_id: str,
    build_run_id: str | None,
    replaced_edge_count: int,
    inserted_edge_count: int,
    expected_acquisition_root_run_id: str | None | object,
) -> dict[str, Any]:
    """Validate and serialize one dataset affiliation relation proof."""
    error_prefix = "provider_directory_dataset_affiliation_organization"
    root_run_id = monolith_override("_validated_serving_relation_root", _validated_serving_relation_root)(
        proof_by_field,
        dataset_id,
        expected_acquisition_root_run_id,
        error_prefix,
    )
    monolith_override("_assert_serving_relation_complete", _assert_serving_relation_complete)(
        proof_by_field,
        dataset_id,
        "malformed_reference_payload_count",
        "invalid_reference_count",
        error_prefix,
        actual_edge_count=inserted_edge_count,
    )
    return {
        "complete": True,
        "version": (monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_VERSION")),
        "dataset_id": dataset_id,
        "acquisition_root_run_id": root_run_id,
        "build_run_id": build_run_id,
        **{
            field_name: monolith_override("_dataset_network_plan_count", _dataset_network_plan_count)(
                proof_by_field, field_name
            )
            for field_name in monolith_override(
                "AFFILIATION_ORGANIZATION_PROOF_COUNT_FIELDS", AFFILIATION_ORGANIZATION_PROOF_COUNT_FIELDS
            )
        },
        "edge_count": inserted_edge_count,
        "replaced_edge_count": replaced_edge_count,
    }


async def _build_provider_directory_dataset_affiliation_organization(
    executor: Any,
    dataset_id: str,
    *,
    build_run_id: str | None,
    expected_acquisition_root_run_id: str | None | object = (_DATASET_SERVING_RELATION_ROOT_UNSET),
) -> dict[str, Any]:
    """Replace one dataset's affiliation locators in the caller transaction."""
    should_verify_root, query_params_by_name = monolith_override(
        "_dataset_serving_relation_query_options", _dataset_serving_relation_query_options
    )(
        dataset_id,
        expected_acquisition_root_run_id,
    )
    proof_record = await executor.first(
        monolith_override("_dataset_affiliation_organization_proof_sql", _dataset_affiliation_organization_proof_sql)(
            should_verify_acquisition_root=should_verify_root,
        ),
        **query_params_by_name,
    )
    proof_row = monolith_attr("_pagination_checkpoint_row_mapping")(proof_record)
    monolith_override("_validate_dataset_serving_relation_preflight", _validate_dataset_serving_relation_preflight)(
        proof_row,
        dataset_id=dataset_id,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
        malformed_field="malformed_reference_payload_count",
        invalid_field="invalid_reference_count",
        error_prefix="provider_directory_dataset_affiliation_organization",
    )
    replaced_edge_count, inserted_edge_count = await monolith_override(
        "_replace_dataset_serving_relation_edges", _replace_dataset_serving_relation_edges
    )(
        executor,
        dataset_id=dataset_id,
        edge_ref=monolith_attr("_qt")(
            monolith_attr("_schema")(),
            monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_TABLE"),
        ),
        insert_sql=monolith_override(
            "_dataset_affiliation_organization_edge_insert_sql", _dataset_affiliation_organization_edge_insert_sql
        )(should_verify_acquisition_root=should_verify_root),
        query_params_by_name=query_params_by_name,
    )
    return monolith_override(
        "_validated_dataset_affiliation_organization_proof", _validated_dataset_affiliation_organization_proof
    )(
        proof_row,
        dataset_id=dataset_id,
        build_run_id=build_run_id,
        replaced_edge_count=replaced_edge_count,
        inserted_edge_count=inserted_edge_count,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
    )


async def build_provider_directory_dataset_serving_relations(
    executor: Any,
    dataset_id: str,
    *,
    build_run_id: str | None,
    expected_acquisition_root_run_id: str,
) -> dict[str, dict[str, Any]]:
    """Build and prove all generic dataset-scoped serving relations."""

    network_plan = await monolith_override(
        "_build_provider_directory_dataset_network_plan", _build_provider_directory_dataset_network_plan
    )(
        executor,
        dataset_id,
        build_run_id=build_run_id,
        expected_acquisition_root_run_id=expected_acquisition_root_run_id,
    )
    affiliation_organization = await monolith_override(
        "_build_provider_directory_dataset_affiliation_organization",
        _build_provider_directory_dataset_affiliation_organization,
    )(
        executor,
        dataset_id,
        build_run_id=build_run_id,
        expected_acquisition_root_run_id=(expected_acquisition_root_run_id),
    )
    if network_plan.get("complete") is not True or affiliation_organization.get("complete") is not True:
        raise RuntimeError("provider_directory_dataset_serving_relations_incomplete")
    return {
        "network_plan": network_plan,
        "affiliation_organization": affiliation_organization,
    }
