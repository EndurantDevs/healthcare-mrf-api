# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validate exact reuse of retained slices and complete new slice references."""

from uuid import UUID

from process.network_address_projection import _identifier
from process.network_compact_readiness import _require


async def _verify_v2_slice_contents(connection, namespace, copy_target, layout):
    """Verify v2 self-contained dictionary ordering, slice array bounds, and full office coverage."""
    current = UUID(copy_target.candidate_id)
    _require(all(artifact.candidate_id == copy_target.candidate_id for artifact in layout.artifacts))
    _require(
        await connection.fetchval(
            f"""WITH slice_check AS (
              SELECT EXISTS(
                SELECT 1 FROM {namespace}.network_slice_ref
                WHERE artifact_candidate_id<>$1
                  OR cardinality(office_ids)<>row_count
                  OR array_position(office_ids,NULL) IS NOT NULL
              ) AS bad_refs
            ), ordered_elems AS (
              SELECT r.network_id,r.office_bucket,e.office_id,e.ord,
                lag(e.office_id) OVER (PARTITION BY r.network_id,r.office_bucket ORDER BY e.ord) AS prev_id
              FROM {namespace}.network_slice_ref r
              CROSS JOIN LATERAL unnest(r.office_ids) WITH ORDINALITY AS e(office_id,ord)
            ), dict_order AS (
              SELECT office_id,location_key,
                lag(location_key) OVER (ORDER BY office_id) AS prev_key
              FROM {namespace}.network_office_dict
            )
            SELECT NOT (SELECT bad_refs FROM slice_check)
              AND NOT EXISTS(SELECT 1 FROM ordered_elems WHERE prev_id IS NOT NULL AND office_id<=prev_id)
              AND NOT EXISTS(
                SELECT 1 FROM ordered_elems oe
                LEFT JOIN {namespace}.network_office_dict d ON d.office_id=oe.office_id
                WHERE d.office_id IS NULL
              )
              AND NOT EXISTS(
                SELECT 1 FROM dict_order WHERE prev_key IS NOT NULL AND location_key COLLATE "C" <= prev_key COLLATE "C"
              )""",
            current,
        )
    )


async def verify_compact_slice_contents(connection, copy_target, layout):
    """Check exact reference reuse, one owning reference per new edge and each new slice's edge count."""
    namespace = _identifier(copy_target.schema_name)
    if layout.slice_contract_version == 2:
        await _verify_v2_slice_contents(connection, namespace, copy_target, layout)
        return
    current = UUID(copy_target.candidate_id)
    for artifact in layout.artifacts:
        if artifact.candidate_id == copy_target.candidate_id:
            continue
        retained = _identifier(artifact.schema_name) + ".network_slice_ref"
        mismatch = await connection.fetchval(
            f"""SELECT EXISTS(SELECT 1 FROM {namespace}.network_slice_ref next
            LEFT JOIN {retained} prior USING(network_id,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256)
            WHERE next.artifact_candidate_id=$1 AND prior.network_id IS NULL)""",
            UUID(artifact.candidate_id),
        )
        _require(mismatch is False)
    _require(
        await connection.fetchval(
            f"""WITH owned AS (
              SELECT slice_id,count(*) AS owners,min(row_count) AS expected_rows
              FROM {namespace}.network_slice_ref WHERE artifact_candidate_id=$1 GROUP BY slice_id
            ), counted AS (
              SELECT slice_id,count(*) AS actual_rows FROM {namespace}.network_office_edge GROUP BY slice_id
            ) SELECT NOT EXISTS(
              SELECT FROM owned FULL JOIN counted USING(slice_id)
              WHERE owners IS DISTINCT FROM 1 OR actual_rows IS DISTINCT FROM expected_rows)""",
            current,
        )
    )
