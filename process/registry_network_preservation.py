# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fast set-based per-network carry-forward for disappeared, blank, or collapsed networks."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from dataclasses import dataclass, replace
from uuid import UUID, uuid4

from db.plan_release_storage import storage_identifier
from process.network_address_projection import _identifier
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_SET_DICT_TABLE,
    factored_stage_membership_relation,
    factored_stage_sets_relation,
    fold_flat_rows_into_factored_stage,
    is_factored_source_stage,
)
from process.network_fhir_typed_mapping import BINDING_COLUMNS, MEMBER_COLUMNS
from process.network_phase_transactions import optional_build_settings_scope, phase_source_sql
from process.network_provider_only_projection import COLUMNS as PO_COLUMNS
from process.network_provider_only_projection import TABLE_NAME as PO_TABLE
from process.network_stats_contract import SUMMARY_TABLE as STATS_SUMMARY_TABLE
from process.registry_network_preservation_addresses import (
    fill_network_preservation_addresses as fill_network_preservation_addresses,
)
from process.registry_network_preservation_policy import (
    SUMMARY_KEY,
    CarriedNetworkDecision,
    NetworkBaselineCounts,
    NetworkCandidateCounts,
    NetworkPreservationCounters,
    NetworkPreservationPolicy,
    build_network_preservation_receipt,
    classify_network_preservation,
    is_coarse_suspect_network,
    load_network_preservation_policy,
    network_preservation_sha256,
    verify_network_preservation_receipt,
)

LOGGER = logging.getLogger(__name__)
_CARRY_PO_PREFIX = "network_carry_po_"
_CARRY_PO_PATTERN = re.compile(r'^pg_temp\."network_carry_po_[0-9a-f]{32}"$')


@dataclass(frozen=True)
class NetworkGenerationPreservation:
    """Session-local carry artifacts and bounded audit receipt for one candidate build."""

    predecessor_generation: int
    predecessor_schema: str
    carried_network_ids: tuple[int, ...]
    broken_network_ids: tuple[int, ...]
    removed_office_rows: int
    carried_office_rows: int
    carried_binding_rows: int
    removed_provider_only_rows: int
    carried_provider_only_rows: int
    carried_address_rows: int
    provider_only_table: str | None
    decisions: tuple[CarriedNetworkDecision, ...]
    receipt: dict


def _is_valid_carry_po_relation(relation_name: str | None) -> bool:
    return type(relation_name) is str and _CARRY_PO_PATTERN.fullmatch(relation_name) is not None


async def _has_relation(connection, qualified_relation: str) -> bool:
    return bool(await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", qualified_relation))


def _baseline_table_ctes(prev_ns: str, has_factored: bool, has_flat: bool, has_po: bool) -> tuple[str, str]:
    if has_factored:
        office_cte = (
            "SELECT DISTINCT u.network_id, m.provider_system, m.provider_id, m.location_id "
            f"FROM ONLY {prev_ns}.{FACTORED_MEMBERSHIP_TABLE} m "
            f"JOIN ONLY {prev_ns}.{FACTORED_SET_DICT_TABLE} s ON s.network_set_id = m.network_set_id "
            "CROSS JOIN LATERAL unnest(s.network_ids) AS u(network_id)"
        )
    elif has_flat:
        office_cte = f"SELECT DISTINCT network_id, provider_system, provider_id, location_id FROM ONLY {prev_ns}.network_membership"
    else:
        office_cte = (
            "SELECT NULL::integer AS network_id, NULL::text AS provider_system, "
            "NULL::text AS provider_id, NULL::uuid AS location_id WHERE FALSE"
        )
    po_cte = (
        f'SELECT DISTINCT network_id, provider_system COLLATE "default" AS provider_system, '
        f'provider_id COLLATE "default" AS provider_id FROM ONLY {prev_ns}.{PO_TABLE}'
        if has_po
        else "SELECT NULL::integer AS network_id, NULL::text AS provider_system, NULL::text AS provider_id WHERE FALSE"
    )
    return office_cte, po_cte


async def _load_baseline_from_tables(connection, prev_ns: str) -> dict[int, NetworkBaselineCounts]:
    """Fallback baseline computation when a predecessor lacks network_stats_summary."""
    has_factored = await _has_relation(connection, f"{prev_ns}.{FACTORED_MEMBERSHIP_TABLE}") and await _has_relation(
        connection, f"{prev_ns}.{FACTORED_SET_DICT_TABLE}"
    )
    has_flat = not has_factored and await _has_relation(connection, f"{prev_ns}.network_membership")
    has_po = await _has_relation(connection, f"{prev_ns}.{PO_TABLE}")
    if not has_factored and not has_flat and not has_po:
        return {}
    office_cte, po_cte = _baseline_table_ctes(prev_ns, has_factored, has_flat, has_po)
    fetched_entries = await connection.fetch(
        f"""WITH office_base AS ({office_cte}),
          office_provs AS (SELECT DISTINCT network_id, provider_system, provider_id FROM office_base),
          po_provs AS ({po_cte}),
          all_provs AS (
            SELECT network_id, provider_system, provider_id FROM office_provs
            UNION
            SELECT network_id, provider_system, provider_id FROM po_provs
          ),
          office_agg AS (
            SELECT network_id,
              count(DISTINCT (provider_system, provider_id))::integer AS office_npi_count,
              count(*)::integer AS unique_location_count
            FROM office_base GROUP BY network_id
          ),
          po_agg AS (SELECT network_id, count(*)::integer AS po_npi_count FROM po_provs GROUP BY network_id),
          total_agg AS (SELECT network_id, count(*)::integer AS total_npi_count FROM all_provs GROUP BY network_id)
        SELECT t.network_id, t.total_npi_count,
          coalesce(o.office_npi_count, 0)::integer AS office_npi_count,
          coalesce(p.po_npi_count, 0)::integer AS provider_only_npi_count,
          coalesce(o.unique_location_count, 0)::integer AS unique_location_count
        FROM total_agg t
        LEFT JOIN office_agg o USING (network_id)
        LEFT JOIN po_agg p USING (network_id)
        WHERE t.total_npi_count > 0 OR coalesce(o.unique_location_count, 0) > 0"""
    )
    return {
        entry["network_id"]: NetworkBaselineCounts(
            network_id=entry["network_id"],
            total_npi_count=entry["total_npi_count"],
            office_npi_count=entry["office_npi_count"],
            provider_only_npi_count=entry["provider_only_npi_count"],
            unique_location_count=entry["unique_location_count"],
        )
        for entry in fetched_entries
    }


async def _load_predecessor_baseline(connection, prev_schema: str) -> dict[int, NetworkBaselineCounts]:
    """Read per-network baseline counts from predecessor network_stats_summary (~3 ms) with table fallback."""
    prev_ns = _identifier(prev_schema)
    stats_relation = f"{prev_ns}.{STATS_SUMMARY_TABLE}"
    if not await _has_relation(connection, stats_relation):
        return await _load_baseline_from_tables(connection, prev_ns)
    fetched_entries = await connection.fetch(
        f"""SELECT network_id, total_npi_count, office_npi_count, provider_only_npi_count, unique_location_count
        FROM ONLY {stats_relation}
        WHERE total_npi_count > 0 OR unique_location_count > 0"""
    )
    return {
        entry["network_id"]: NetworkBaselineCounts(
            network_id=entry["network_id"],
            total_npi_count=entry["total_npi_count"],
            office_npi_count=entry["office_npi_count"],
            provider_only_npi_count=entry["provider_only_npi_count"],
            unique_location_count=entry["unique_location_count"],
        )
        for entry in fetched_entries
    }


async def _load_prior_carry_map(connection, source_manifest, control_schema: str) -> dict[int, dict]:
    """Read carry provenance from the predecessor candidate so consecutive generations stay tracked."""
    control_ns = _identifier(control_schema)
    raw_validation = await connection.fetchval(
        f"SELECT validation_json FROM {control_ns}.network_membership_candidate WHERE candidate_id = $1",
        UUID(source_manifest.candidate_id),
    )
    if raw_validation is None:
        return {}
    report_map = json.loads(raw_validation) if type(raw_validation) is str else raw_validation
    if type(report_map) is not dict or SUMMARY_KEY not in report_map:
        return {}
    prior_doc = report_map.get(SUMMARY_KEY)
    if type(prior_doc) is not dict or type(prior_doc.get("decisions")) is not list:
        return {}
    return {
        entry["network_id"]: entry
        for entry in prior_doc["decisions"]
        if type(entry) is dict and type(entry.get("network_id")) is int
    }


async def _load_archived_network_ids(connection, approved_revision: int, control_schema: str) -> set[int]:
    control_ns = _identifier(control_schema)
    fetched_ids = await connection.fetch(
        f"""SELECT record_key::integer AS network_id
        FROM ONLY {control_ns}.registry_approved_record
        WHERE approved_revision = $1
          AND record_kind = 'network'
          AND record_json->'archived' = 'true'::jsonb
          AND record_key ~ '^[0-9]+$'""",
        approved_revision,
    )
    return {entry["network_id"] for entry in fetched_ids}


async def _load_current_catalog_scope(
    connection, catalog_bindings, control_schema: str, accept_drop_source_ids: frozenset[str]
) -> tuple[set[int] | None, set[int]]:
    """Return (current-binding network_ids or None, networks excluded by accept_drop_source_ids)."""
    if catalog_bindings is None:
        return None, set()
    control_ns = _identifier(control_schema)
    cat_schema = await connection.fetchval(
        f"SELECT schema_name FROM {control_ns}.registry_fhir_catalog_snapshot WHERE metadata_generation = $1",
        catalog_bindings.metadata_generation,
    )
    if cat_schema is None:
        return None, set()
    cat_ns = storage_identifier(cat_schema)
    current_entries = await connection.fetch(
        f"""SELECT DISTINCT network_id
        FROM ONLY {cat_ns}.registry_fhir_catalog_binding
        WHERE metadata_generation = $1
          AND document_json->>'status' = 'current'""",
        catalog_bindings.metadata_generation,
    )
    current_network_ids = {entry["network_id"] for entry in current_entries}
    accepted_source_excluded_ids: set[int] = set()
    if accept_drop_source_ids:
        excluded_entries = await connection.fetch(
            f"""SELECT network_id
            FROM ONLY {cat_ns}.registry_fhir_catalog_binding
            WHERE metadata_generation = $1
            GROUP BY network_id
            HAVING bool_and(source_id = ANY($2::text[]))""",
            catalog_bindings.metadata_generation,
            sorted(accept_drop_source_ids),
        )
        accepted_source_excluded_ids = {entry["network_id"] for entry in excluded_entries}
    return current_network_ids, accepted_source_excluded_ids


def _provider_only_stage_arms(source_stage) -> tuple[list[str], list[bytes] | None]:
    """Return deduplicated SQL SELECT arms for all staged provider-only temp tables."""
    arms: list[str] = []
    matches = source_stage.office_matches
    if matches is not None:
        for po_relation in dict.fromkeys(mapping.relation("provider_only") for mapping in matches.mappings):
            arms.append(f"SELECT network_id, provider_system, provider_id FROM {po_relation}")
    native_stages = getattr(source_stage, "native_provider_stages", ())
    if not native_stages:
        return arms, None
    from process.registry_native_provider_source import is_native_provider_batch, native_provider_batch_keys

    first_relation = native_stages[0].provider_only_table
    if is_native_provider_batch(first_relation):
        keys_relation = native_provider_batch_keys(first_relation)
        native_ids = [bytes.fromhex(native.recipe_sha256) for native in native_stages]
        arms.append(
            f"SELECT po.network_id, po.provider_system, po.provider_id FROM {first_relation} po "
            f"JOIN {keys_relation} k USING (source_slot) WHERE k.recipe_sha256 = ANY($1::bytea[])"
        )
        return arms, native_ids
    for relation in dict.fromkeys(native.provider_only_table for native in native_stages):
        arms.append(f"SELECT network_id, provider_system, provider_id FROM {relation}")
    return arms, None


async def _in_memory_coarse_po_counts(connection, source_stage) -> dict[int, int] | None:
    """Compute coarse provider-only row counts from Rust spool, FHIR map counts, and clean predecessor PK."""
    spool_bundle = getattr(source_stage, "provider_only_spool", None)
    if spool_bundle is None:
        return None
    matches = source_stage.office_matches
    if matches is not None and any(
        getattr(mapping, "provider_only_counts_by_network", None) is None for mapping in matches.mappings
    ):
        return None
    po_by_network: dict[int, int] = {
        int(net_id): int(cnt)
        for net_id, cnt in (getattr(source_stage, "native_po_counts_by_network", None) or {}).items()
    }
    if matches is not None:
        for mapping in matches.mappings:
            for net_id, cnt in (mapping.provider_only_counts_by_network or {}).items():
                po_by_network[net_id] = po_by_network.get(net_id, 0) + int(cnt)
    carry_plan = getattr(source_stage, "provider_only_carry", None)
    if carry_plan is not None:
        pred_ns = _identifier(carry_plan.predecessor_schema)
        excluded = sorted(carry_plan.excluded_clean_network_ids)
        if excluded:
            clean_entries = await connection.fetch(
                f"SELECT network_id, count(*)::bigint AS cnt FROM ONLY {pred_ns}.{PO_TABLE} "
                "WHERE NOT (network_id = ANY($1::integer[])) GROUP BY network_id",
                excluded,
            )
        else:
            clean_entries = await connection.fetch(
                f"SELECT network_id, count(*)::bigint AS cnt FROM ONLY {pred_ns}.{PO_TABLE} GROUP BY network_id"
            )
        for entry in clean_entries:
            net_id = int(entry["network_id"])
            po_by_network[net_id] = po_by_network.get(net_id, 0) + int(entry["cnt"])
    return po_by_network


async def _collect_coarse_candidate_counts(
    connection, source_stage, *, baseline_map: dict[int, NetworkBaselineCounts] | None = None
) -> tuple[dict[int, int], dict[int, int]]:
    """Stage-1 parallel coarse counts per network without expanding factored rows or sorting DISTINCT."""
    if is_factored_source_stage(source_stage):
        stage_mem = factored_stage_membership_relation(source_stage)
        stage_sets = factored_stage_sets_relation(source_stage)
        office_entries = await connection.fetch(
            f"""WITH set_counts AS (
              SELECT network_set_id, count(*)::bigint AS office_rows
              FROM {stage_mem}
              GROUP BY network_set_id
            )
            SELECT u.network_id, sum(sc.office_rows)::bigint AS office_rows
            FROM set_counts sc
            JOIN {stage_sets} s USING (network_set_id)
            CROSS JOIN LATERAL unnest(s.network_ids) AS u(network_id)
            GROUP BY u.network_id"""
        )
    else:
        stage_mem = "pg_temp." + _identifier(source_stage.table_name)
        office_entries = await connection.fetch(
            f"SELECT network_id, count(*)::bigint AS office_rows FROM {stage_mem} GROUP BY network_id"
        )
    office_by_network = {entry["network_id"]: int(entry["office_rows"]) for entry in office_entries}

    in_mem_po = await _in_memory_coarse_po_counts(connection, source_stage)
    if in_mem_po is not None:
        return office_by_network, in_mem_po

    po_arms, native_ids = _provider_only_stage_arms(source_stage)
    if not po_arms:
        return office_by_network, {}
    union_sql = " UNION ALL ".join(po_arms)
    po_sql = f"SELECT network_id, count(*)::bigint AS po_rows FROM ({union_sql}) po GROUP BY network_id"
    po_entries = (
        await connection.fetch(po_sql, native_ids) if native_ids is not None else await connection.fetch(po_sql)
    )
    po_by_network = {entry["network_id"]: int(entry["po_rows"]) for entry in po_entries}
    return office_by_network, po_by_network


async def _spool_exact_suspect_po_sql(source_stage, suspect_ids: list[int]) -> tuple[str, list]:
    """Build exact suspect provider-only CTE from Rust spool, non-empty FHIR temp tables, and clean carry."""
    spool_bundle = source_stage.provider_only_spool
    arms: list[str] = []
    extra_params: list = []
    matches = source_stage.office_matches
    if matches is not None:
        for po_rel in dict.fromkeys(
            mapping.relation("provider_only")
            for mapping in matches.mappings
            if getattr(mapping, "provider_only_rows", None) != 0
        ):
            arms.append(
                f"SELECT network_id, provider_system, provider_id FROM {po_rel} WHERE network_id = ANY($1::integer[])"
            )
    spool_provs = await asyncio.to_thread(spool_bundle.spool.distinct_providers_for_networks, suspect_ids)
    if spool_provs:
        idx = 2 + len(extra_params)
        extra_params.extend(
            (
                [prov_entry[0] for prov_entry in spool_provs],
                [prov_entry[1] for prov_entry in spool_provs],
                [prov_entry[2] for prov_entry in spool_provs],
            )
        )
        arms.append(
            f"SELECT network_id, provider_system, provider_id FROM unnest(${idx}::integer[], ${idx + 1}::text[], "
            f"${idx + 2}::text[]) AS sp(network_id, provider_system, provider_id)"
        )
    carry_plan = getattr(source_stage, "provider_only_carry", None)
    if carry_plan is not None:
        clean_suspects = [nid for nid in suspect_ids if nid not in carry_plan.excluded_clean_network_ids]
        if clean_suspects:
            idx = 2 + len(extra_params)
            extra_params.append(clean_suspects)
            pred_ns = _identifier(carry_plan.predecessor_schema)
            arms.append(
                'SELECT network_id, provider_system COLLATE "default" AS provider_system, '
                'provider_id COLLATE "default" AS provider_id '
                f"FROM ONLY {pred_ns}.{PO_TABLE} "
                f"WHERE network_id = ANY(${idx}::integer[])"
            )
    if not arms:
        return (
            "SELECT NULL::integer AS network_id, NULL::text AS provider_system, NULL::text AS provider_id WHERE FALSE",
            extra_params,
        )
    return (
        f"SELECT DISTINCT network_id, provider_system, provider_id FROM ({' UNION ALL '.join(arms)}) po",
        extra_params,
    )


async def _collect_exact_suspect_counts(
    connection, source_stage, suspect_ids: list[int]
) -> dict[int, tuple[int, int, int]]:
    """Stage-2 exact distinct-provider counts restricted strictly to the small suspect network set."""
    if not suspect_ids:
        return {}
    if is_factored_source_stage(source_stage):
        stage_mem = factored_stage_membership_relation(source_stage)
        stage_sets = factored_stage_sets_relation(source_stage)
        office_sql = (
            "SELECT DISTINCT u.network_id, m.provider_system, m.provider_id "
            f"FROM (SELECT network_set_id, ARRAY(SELECT nid FROM unnest(network_ids) AS nid WHERE nid = ANY($1::integer[])) AS kept "
            f"FROM {stage_sets} WHERE network_ids && $1::integer[]) ts "
            f"JOIN {stage_mem} m USING (network_set_id) "
            "CROSS JOIN LATERAL unnest(ts.kept) AS u(network_id)"
        )
    else:
        stage_mem = "pg_temp." + _identifier(source_stage.table_name)
        office_sql = f"SELECT DISTINCT network_id, provider_system, provider_id FROM {stage_mem} WHERE network_id = ANY($1::integer[])"
    extra_params: list = []
    if getattr(source_stage, "provider_only_spool", None) is not None:
        po_sql, extra_params = await _spool_exact_suspect_po_sql(source_stage, suspect_ids)
    else:
        po_arms, native_ids = _provider_only_stage_arms(source_stage)
        if po_arms:
            shifted_arms = [arm.replace("$1::bytea[]", "$2::bytea[]") for arm in po_arms]
            po_sql = (
                "SELECT DISTINCT network_id, provider_system, provider_id "
                f"FROM ({' UNION ALL '.join(shifted_arms)}) po WHERE network_id = ANY($1::integer[])"
            )
            if native_ids is not None:
                extra_params.append(native_ids)
        else:
            po_sql = "SELECT NULL::integer AS network_id, NULL::text AS provider_system, NULL::text AS provider_id WHERE FALSE"
    query = f"""WITH office_provs AS ({office_sql}),
      po_provs AS ({po_sql}),
      all_provs AS (
        SELECT network_id, provider_system, provider_id FROM office_provs
        UNION
        SELECT network_id, provider_system, provider_id FROM po_provs
      ),
      o_cnt AS (SELECT network_id, count(*)::integer AS cnt FROM office_provs GROUP BY network_id),
      p_cnt AS (SELECT network_id, count(*)::integer AS cnt FROM po_provs GROUP BY network_id),
      a_cnt AS (SELECT network_id, count(*)::integer AS cnt FROM all_provs GROUP BY network_id)
    SELECT nid.network_id,
      coalesce(a_cnt.cnt, 0)::integer AS total_npi_count,
      coalesce(o_cnt.cnt, 0)::integer AS office_npi_count,
      coalesce(p_cnt.cnt, 0)::integer AS po_npi_count
    FROM unnest($1::integer[]) AS nid(network_id)
    LEFT JOIN a_cnt USING (network_id)
    LEFT JOIN o_cnt USING (network_id)
    LEFT JOIN p_cnt USING (network_id)"""
    fetched_exact = await connection.fetch(query, suspect_ids, *extra_params)
    return {
        entry["network_id"]: (entry["total_npi_count"], entry["office_npi_count"], entry["po_npi_count"])
        for entry in fetched_exact
    }


async def _strip_broken_factored_stage(connection, source_stage, broken_ids: list[int]) -> int:
    """Remove broken network IDs from the factored stage and prune orphaned broken bindings."""
    stage_mem = factored_stage_membership_relation(source_stage)
    stage_sets = factored_stage_sets_relation(source_stage)
    factored_scratch = getattr(source_stage, "factored_scratch", None)
    affected_sets = await connection.fetch(
        f"""SELECT network_set_id,
          cardinality(network_ids) AS old_card,
          ARRAY(SELECT nid FROM unnest(network_ids) AS nid WHERE NOT (nid = ANY($1::integer[])) ORDER BY nid) AS new_ids
        FROM {stage_sets}
        WHERE network_ids && $1::integer[]""",
        broken_ids,
    )
    if not affected_sets:
        return 0
    empty_set_ids = [entry["network_set_id"] for entry in affected_sets if not entry["new_ids"]]
    shrunk_entries = [entry for entry in affected_sets if entry["new_ids"]]
    removed_rows = 0

    if empty_set_ids:
        removed_offices_rel = "pg_temp." + _identifier("carry_prune_offices_" + uuid4().hex)
        await connection.execute(
            f"""CREATE TEMP TABLE {removed_offices_rel} ON COMMIT DROP AS
            SELECT DISTINCT provider_system, provider_id, location_id
            FROM {stage_mem}
            WHERE network_set_id = ANY($1::integer[])""",
            empty_set_ids,
        )
        deleted_sum = await connection.fetchval(
            f"""WITH deleted AS (
              DELETE FROM {stage_mem} WHERE network_set_id = ANY($1::integer[]) RETURNING membership_rows
            )
            SELECT COALESCE(sum(membership_rows), 0)::bigint FROM deleted""",
            empty_set_ids,
        )
        removed_rows += int(deleted_sum or 0)
        await connection.execute(f"DELETE FROM {stage_sets} WHERE network_set_id = ANY($1::integer[])", empty_set_ids)
        from process.registry_typed_source_stage import typed_office_bindings_relation

        bindings_rel = typed_office_bindings_relation(source_stage.office_matches)
        deleted_bindings = await _prune_orphaned_bindings(connection, bindings_rel, removed_offices_rel, stage_mem)
        scratch = getattr(source_stage.office_matches, "binding_scratch", None)
        if deleted_bindings > 0 and scratch is not None:
            scratch.has_deleted_rows = True

    if shrunk_entries:
        removed_rows += await _apply_shrunk_factored_sets(connection, stage_mem, stage_sets, shrunk_entries)
    if factored_scratch is not None:
        factored_scratch.has_mutated_rows = True
    return removed_rows


def _plan_shrunk_set_remaps(shrunk_entries, canonical_by_array: dict[tuple[int, ...], int]):
    """Compute in-place set updates, duplicate deletions, and membership remapping tuples."""
    update_set_pairs: list[tuple[int, list[int]]] = []
    delete_set_ids: list[int] = []
    remap_triples: list[tuple[int, int, int, int]] = []
    for entry in shrunk_entries:
        old_id = entry["network_set_id"]
        old_card = entry["old_card"]
        new_network_ids = tuple(entry["new_ids"])
        new_card = len(new_network_ids)
        target_id = canonical_by_array.get(new_network_ids)
        if target_id is None:
            canonical_by_array[new_network_ids] = old_id
            target_id = old_id
            update_set_pairs.append((old_id, list(new_network_ids)))
        else:
            delete_set_ids.append(old_id)
        remap_triples.append((old_id, target_id, old_card, new_card))
    return update_set_pairs, delete_set_ids, remap_triples


async def _apply_shrunk_factored_sets(connection, stage_mem: str, stage_sets: str, shrunk_entries) -> int:
    """Remap shrunk network sets in-place, deduplicating against existing sets in stage_sets."""
    shrunk_ids = [entry["network_set_id"] for entry in shrunk_entries]
    unique_new_arrays = sorted({tuple(entry["new_ids"]) for entry in shrunk_entries})
    array_literals = ["{" + ",".join(str(nid) for nid in arr) + "}" for arr in unique_new_arrays]
    existing_matches = await connection.fetch(
        f"""SELECT network_set_id, network_ids
        FROM {stage_sets}
        WHERE NOT (network_set_id = ANY($1::integer[]))
          AND network_ids::text = ANY($2::text[])""",
        shrunk_ids,
        array_literals,
    )
    canonical_by_array: dict[tuple[int, ...], int] = {
        tuple(entry["network_ids"]): entry["network_set_id"] for entry in existing_matches
    }
    update_set_pairs, delete_set_ids, remap_triples = _plan_shrunk_set_remaps(shrunk_entries, canonical_by_array)
    if update_set_pairs:
        await connection.execute(
            f"""UPDATE {stage_sets} s
            SET network_ids = arr.new_ids
            FROM unnest($1::integer[], $2::jsonb[]) AS u(set_id, new_ids_json)
            CROSS JOIN LATERAL (SELECT ARRAY(SELECT jsonb_array_elements_text(u.new_ids_json)::integer) AS new_ids) arr
            WHERE s.network_set_id = u.set_id""",
            [pair[0] for pair in update_set_pairs],
            [json.dumps(pair[1]) for pair in update_set_pairs],
        )
    if delete_set_ids:
        await connection.execute(f"DELETE FROM {stage_sets} WHERE network_set_id = ANY($1::integer[])", delete_set_ids)
    delta_rows = await connection.fetchval(
        f"""WITH remap AS (
          SELECT * FROM unnest($1::integer[], $2::integer[], $3::integer[], $4::integer[])
            AS r(old_id, target_id, old_card, new_card)
        ), updated AS (
          UPDATE {stage_mem} m
          SET network_set_id = r.target_id,
              membership_rows = (m.membership_rows / r.old_card) * r.new_card
          FROM remap r
          WHERE m.network_set_id = r.old_id
          RETURNING (m.membership_rows / r.new_card) * (r.old_card - r.new_card) AS dropped
        )
        SELECT COALESCE(sum(dropped), 0)::bigint FROM updated""",
        [triple[0] for triple in remap_triples],
        [triple[1] for triple in remap_triples],
        [triple[2] for triple in remap_triples],
        [triple[3] for triple in remap_triples],
    )
    return int(delta_rows or 0)


async def _strip_broken_flat_stage(connection, source_stage, broken_ids: list[int]) -> int:
    """Remove broken network rows from a flat typed stage and prune orphaned broken bindings."""
    from process.registry_typed_source_stage import typed_office_bindings_relation

    stage_mem = "pg_temp." + _identifier(source_stage.table_name)
    removed_offices_rel = "pg_temp." + _identifier("carry_prune_flat_" + uuid4().hex)
    await connection.execute(
        f"""CREATE TEMP TABLE {removed_offices_rel} ON COMMIT DROP AS
        SELECT DISTINCT provider_system, provider_id, location_id
        FROM {stage_mem}
        WHERE network_id = ANY($1::integer[])""",
        broken_ids,
    )
    status = await connection.execute(f"DELETE FROM {stage_mem} WHERE network_id = ANY($1::integer[])", broken_ids)
    removed_rows = int(status.rsplit(" ", 1)[-1])
    if removed_rows:
        bindings_rel = typed_office_bindings_relation(source_stage.office_matches)
        deleted_bindings = await _prune_orphaned_bindings(connection, bindings_rel, removed_offices_rel, stage_mem)
        scratch = getattr(source_stage.office_matches, "binding_scratch", None)
        if deleted_bindings > 0 and scratch is not None:
            scratch.has_deleted_rows = True
    return removed_rows


async def _strip_broken_provider_only_tables(
    connection, source_stage, broken_ids: list[int], *, carried_ids: list[int] = ()
) -> int:
    """Delete broken provider-only rows from staged temp tables or Rust spool by network_id."""
    removed_po = 0
    seen_relations: set[str] = set()
    matches = source_stage.office_matches
    if matches is not None:
        for mapping in matches.mappings:
            po_rel = mapping.relation("provider_only")
            if po_rel not in seen_relations:
                seen_relations.add(po_rel)
                if getattr(mapping, "provider_only_rows", None) == 0:
                    continue
                status = await connection.execute(
                    f"DELETE FROM {po_rel} WHERE network_id = ANY($1::integer[])", broken_ids
                )
                removed_po += int(status.rsplit(" ", 1)[-1])
    spool_bundle = getattr(source_stage, "provider_only_spool", None)
    if spool_bundle is not None:
        if broken_ids:
            removed_po += await asyncio.to_thread(spool_bundle.spool.exclude_networks, broken_ids)
        extra_carried_ids = [nid for nid in carried_ids if nid not in set(broken_ids)]
        if extra_carried_ids:
            await asyncio.to_thread(spool_bundle.spool.exclude_networks, extra_carried_ids)
        carry_plan = getattr(source_stage, "provider_only_carry", None)
        if carry_plan is not None and broken_ids:
            clean_broken_ids = [nid for nid in broken_ids if nid not in carry_plan.excluded_clean_network_ids]
            if clean_broken_ids:
                pred_ns = _identifier(carry_plan.predecessor_schema)
                removed_po += int(
                    await connection.fetchval(
                        f"SELECT count(*)::bigint FROM ONLY {pred_ns}.{PO_TABLE} WHERE network_id = ANY($1::integer[])",
                        clean_broken_ids,
                    )
                    or 0
                )
        return removed_po
    for native in getattr(source_stage, "native_provider_stages", ()):
        po_rel = native.provider_only_table
        if po_rel not in seen_relations:
            seen_relations.add(po_rel)
            status = await connection.execute(f"DELETE FROM {po_rel} WHERE network_id = ANY($1::integer[])", broken_ids)
            removed_po += int(status.rsplit(" ", 1)[-1])
    return removed_po


async def _assign_factored_target_sets(connection, stage_sets: str, set_map_rel: str) -> None:
    """Resolve or allocate target network_set_id values for every carried predecessor set."""
    await connection.execute(f"ALTER TABLE {set_map_rel} ADD COLUMN target_set_id integer")
    await connection.execute(
        f"""UPDATE {set_map_rel} csm
        SET target_set_id = existing.network_set_id
        FROM {stage_sets} existing
        WHERE existing.network_ids = csm.kept_ids"""
    )
    next_id = int(await connection.fetchval(f"SELECT COALESCE(max(network_set_id), 0) FROM {stage_sets}"))
    await connection.execute(
        f"""WITH missing_arrays AS (
          SELECT DISTINCT kept_ids FROM {set_map_rel} WHERE target_set_id IS NULL
        ), inserted_sets AS (
          INSERT INTO {stage_sets}(network_set_id, network_ids)
          SELECT $1 + row_number() OVER (ORDER BY kept_ids)::integer, kept_ids
          FROM missing_arrays
          RETURNING network_set_id, network_ids
        )
        UPDATE {set_map_rel} csm
        SET target_set_id = ins.network_set_id
        FROM inserted_sets ins
        WHERE csm.target_set_id IS NULL AND csm.kept_ids = ins.network_ids""",
        next_id,
    )


async def _has_office_triple_primary_key(connection, relation: str) -> bool:
    """Return True when relation has a valid immediate PK on (provider_system, provider_id, location_id)."""
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
              SELECT 1
              FROM pg_catalog.pg_index i
              JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
              WHERE c.oid = $1::regclass
                AND i.indisprimary
                AND i.indisvalid
                AND i.indisready
                AND i.indislive
                AND i.indimmediate
                AND i.indpred IS NULL
                AND i.indexprs IS NULL
                AND i.indnkeyatts = 3
                AND (
                  SELECT array_agg(a.attname::text ORDER BY k.pos)
                  FROM unnest(i.indkey::smallint[]) WITH ORDINALITY k(attnum, pos)
                  JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                  WHERE k.pos <= i.indnkeyatts
                ) = ARRAY['provider_system', 'provider_id', 'location_id']
            )""",
            relation,
        )
    )


async def _prune_orphaned_bindings(connection, bindings_rel: str, removed_offices_rel: str, stage_mem: str) -> int:
    """Delete bindings orphaned by stripped networks without forcing a serial pg_temp primary key build."""
    from process.registry_network_import_progress import log_substep_elapsed

    started = time.monotonic()
    has_pk = await _has_office_triple_primary_key(connection, bindings_rel)
    if has_pk:
        status = await connection.execute(
            f"""DELETE FROM {bindings_rel} b
            WHERE EXISTS (
              SELECT 1 FROM {removed_offices_rel} r
              WHERE (r.provider_system, r.provider_id, r.location_id) = (b.provider_system, b.provider_id, b.location_id)
            )
            AND NOT EXISTS (
              SELECT 1 FROM {stage_mem} m
              WHERE (m.provider_system, m.provider_id, m.location_id) = (b.provider_system, b.provider_id, b.location_id)
            )"""
        )
        deleted_rows = int(status.rsplit(" ", 1)[-1])
        log_substep_elapsed("preserve_strip_bindings", time.monotonic() - started, metrics={"pk_present": 1})
        return deleted_rows
    orphaned_rel = "pg_temp." + _identifier("carry_orphans_" + uuid4().hex)
    deleted_rows = 0
    async with optional_build_settings_scope(connection):
        await connection.execute(
            f"ANALYZE {removed_offices_rel}; ANALYZE {stage_mem}(provider_system, provider_id, location_id);"
        )
        await connection.execute(
            f"""CREATE TEMP TABLE {orphaned_rel}(
              provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL
            ) ON COMMIT DROP"""
        )
        await connection.execute(
            f"""INSERT INTO {orphaned_rel}(provider_system, provider_id, location_id)
            SELECT r.provider_system, r.provider_id, r.location_id
            FROM {removed_offices_rel} r
            WHERE NOT EXISTS (
              SELECT 1 FROM {stage_mem} m
              WHERE (m.provider_system, m.provider_id, m.location_id) = (r.provider_system, r.provider_id, r.location_id)
            )"""
        )
        if await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {orphaned_rel})"):
            await connection.execute(
                f"ANALYZE {orphaned_rel}; ANALYZE {bindings_rel}(provider_system, provider_id, location_id);"
            )
            status = await connection.execute(
                f"""DELETE FROM {bindings_rel} b
                USING {orphaned_rel} o
                WHERE (o.provider_system, o.provider_id, o.location_id) = (b.provider_system, b.provider_id, b.location_id)"""
            )
            deleted_rows = int(status.rsplit(" ", 1)[-1])
        await connection.execute(f"DROP TABLE {orphaned_rel}")
    log_substep_elapsed("preserve_strip_bindings", time.monotonic() - started, metrics={"pk_present": 0})
    return deleted_rows


async def _insert_carried_bindings_on_conflict(
    connection, prev_ns: str, bindings_rel: str, keys_rel: str, carried_offices_sql: str
) -> int:
    """Insert missing predecessor bindings using an existing or lazily created office-triple PK."""
    binding_cols = ",".join(BINDING_COLUMNS)
    return int(
        await connection.fetchval(
            f"""WITH carried_offices AS (
              {carried_offices_sql}
            ), inserted_bindings AS (
              INSERT INTO {bindings_rel}({binding_cols})
              SELECT b.provider_system, b.provider_id, b.location_id, b.location_key, b.entity_type, b.entity_id
              FROM carried_offices co
              JOIN ONLY {prev_ns}.provider_location_binding b USING (provider_system, provider_id, location_id)
              ON CONFLICT (provider_system, provider_id, location_id) DO NOTHING
              RETURNING location_key
            ), saved_keys AS (
              INSERT INTO {keys_rel}(location_key)
              SELECT DISTINCT location_key FROM inserted_bindings
              ON CONFLICT DO NOTHING
            )
            SELECT count(*)::bigint FROM inserted_bindings"""
        )
        or 0
    )


async def _insert_missing_carried_bindings(
    connection, prev_ns: str, bindings_rel: str, keys_rel: str, carried_offices_sql: str
) -> int:
    """Insert missing bindings without a serial pg_temp PK; carried_offices_sql must yield distinct triples."""
    from process.registry_network_import_progress import log_substep_elapsed

    started = time.monotonic()
    has_bindings_pk = await _has_office_triple_primary_key(connection, bindings_rel)
    has_prev_pk = await _has_office_triple_primary_key(connection, f"{prev_ns}.provider_location_binding")
    if has_bindings_pk or not has_prev_pk:
        if not has_bindings_pk:
            from process.registry_typed_source_stage import ensure_typed_office_bindings_pk

            await ensure_typed_office_bindings_pk(connection, bindings_rel)
        carried_binding_rows = await _insert_carried_bindings_on_conflict(
            connection, prev_ns, bindings_rel, keys_rel, carried_offices_sql
        )
    else:
        triples_rel = "pg_temp." + _identifier("carry_triples_" + uuid4().hex)
        async with optional_build_settings_scope(connection):
            await connection.execute(
                f"""CREATE TEMP TABLE {triples_rel}(
                  provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL
                ) ON COMMIT DROP"""
            )
            await connection.execute(
                f"INSERT INTO {triples_rel}(provider_system, provider_id, location_id) {carried_offices_sql}"
            )
            carried_binding_rows = await _copy_surviving_carried_triples(
                connection, prev_ns, bindings_rel, keys_rel, triples_rel
            )
            await connection.execute(f"DROP TABLE {triples_rel}")
    log_substep_elapsed(
        "preserve_copy_bindings",
        time.monotonic() - started,
        metrics={"pk_present": int(has_bindings_pk), "prev_pk": int(has_prev_pk), "inserted": carried_binding_rows},
    )
    return carried_binding_rows


async def _copy_surviving_carried_triples(
    connection, prev_ns: str, bindings_rel: str, keys_rel: str, triples_rel: str
) -> int:
    """Remove triples already present in bindings_rel, then copy surviving payloads from prev_ns."""
    if not await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {triples_rel})"):
        return 0
    if await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {bindings_rel})"):
        await connection.execute(
            f"ANALYZE {triples_rel}; ANALYZE {bindings_rel}(provider_system, provider_id, location_id);"
        )
        await connection.execute(
            f"""DELETE FROM {triples_rel} c
            USING {bindings_rel} b
            WHERE (b.provider_system, b.provider_id, b.location_id) = (c.provider_system, c.provider_id, c.location_id)"""
        )
        if not await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {triples_rel})"):
            return 0
    await connection.execute(f"ANALYZE {triples_rel}")
    binding_cols = ",".join(BINDING_COLUMNS)
    return int(
        await connection.fetchval(
            f"""WITH inserted_bindings AS (
              INSERT INTO {bindings_rel}({binding_cols})
              SELECT b.provider_system, b.provider_id, b.location_id, b.location_key, b.entity_type, b.entity_id
              FROM {triples_rel} c
              JOIN ONLY {prev_ns}.provider_location_binding b USING (provider_system, provider_id, location_id)
              RETURNING location_key
            ), saved_keys AS (
              INSERT INTO {keys_rel}(location_key)
              SELECT DISTINCT location_key FROM inserted_bindings
              ON CONFLICT DO NOTHING
            )
            SELECT count(*)::bigint FROM inserted_bindings"""
        )
        or 0
    )


async def _copy_factored_bindings(connection, prev_ns: str, set_map_rel: str, bindings_rel: str, keys_rel: str) -> int:
    """Copy missing provider_location_binding rows for carried offices and record their location_keys."""
    await connection.execute(f"CREATE TEMP TABLE {keys_rel}(location_key varchar(64) PRIMARY KEY) ON COMMIT DROP")
    carried_offices_sql = (
        f"SELECT DISTINCT m.provider_system, m.provider_id, m.location_id "
        f"FROM {set_map_rel} csm "
        f"JOIN ONLY {prev_ns}.{FACTORED_MEMBERSHIP_TABLE} m ON m.network_set_id = csm.prev_set_id"
    )
    return await _insert_missing_carried_bindings(connection, prev_ns, bindings_rel, keys_rel, carried_offices_sql)


async def _copy_factored_offices_from_predecessor(
    connection, prev_ns: str, source_stage, carried_ids: list[int]
) -> tuple[int, int, str]:
    """Indexed GIN + set-provider copy of carried offices into factored stage without flat expansion."""
    from process.registry_typed_source_stage import typed_office_bindings_relation

    stage_mem = factored_stage_membership_relation(source_stage)
    stage_sets = factored_stage_sets_relation(source_stage)
    factored_scratch = getattr(source_stage, "factored_scratch", None)
    bindings_rel = typed_office_bindings_relation(source_stage.office_matches)
    set_map_rel = "pg_temp." + _identifier("carry_set_map_" + uuid4().hex)
    keys_rel = "pg_temp." + _identifier("carry_loc_keys_" + uuid4().hex)

    await connection.execute(
        f"""CREATE TEMP TABLE {set_map_rel} ON COMMIT DROP AS
        SELECT prev_s.network_set_id AS prev_set_id,
          cardinality(prev_s.network_ids) AS prev_card,
          ARRAY(SELECT nid FROM unnest(prev_s.network_ids) AS nid WHERE nid = ANY($1::integer[]) ORDER BY nid) AS kept_ids
        FROM ONLY {prev_ns}.{FACTORED_SET_DICT_TABLE} prev_s
        WHERE prev_s.network_ids && $1::integer[]""",
        carried_ids,
    )
    if not await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {set_map_rel})"):
        await connection.execute(f"CREATE TEMP TABLE {keys_rel}(location_key varchar(64) PRIMARY KEY) ON COMMIT DROP")
        return 0, 0, keys_rel

    if factored_scratch is not None:
        factored_scratch.has_mutated_rows = True
    await _assign_factored_target_sets(connection, stage_sets, set_map_rel)
    carried_office_rows = int(
        await connection.fetchval(
            f"""WITH inserted AS (
              INSERT INTO {stage_mem}(provider_system, provider_id, location_id, network_set_id, membership_rows)
              SELECT m.provider_system,
                m.provider_id,
                m.location_id,
                csm.target_set_id,
                (m.membership_rows / csm.prev_card) * cardinality(csm.kept_ids)
              FROM {set_map_rel} csm
              JOIN ONLY {prev_ns}.{FACTORED_MEMBERSHIP_TABLE} m ON m.network_set_id = csm.prev_set_id
              RETURNING membership_rows
            )
            SELECT COALESCE(sum(membership_rows), 0)::bigint FROM inserted"""
        )
        or 0
    )
    carried_binding_rows = await _copy_factored_bindings(connection, prev_ns, set_map_rel, bindings_rel, keys_rel)
    scratch = getattr(source_stage.office_matches, "binding_scratch", None)
    if carried_binding_rows > 0 and scratch is not None:
        scratch.needs_analyze = True
    return carried_office_rows, carried_binding_rows, keys_rel


async def _copy_flat_offices_from_predecessor(
    connection, prev_ns: str, source_stage, carried_ids: list[int]
) -> tuple[int, int, str]:
    """Copy carried offices from a flat predecessor or into a flat typed target stage."""
    from process.registry_typed_source_stage import typed_office_bindings_relation

    bindings_rel = typed_office_bindings_relation(source_stage.office_matches)
    keys_rel = "pg_temp." + _identifier("carry_loc_keys_" + uuid4().hex)
    await connection.execute(f"CREATE TEMP TABLE {keys_rel}(location_key varchar(64) PRIMARY KEY) ON COMMIT DROP")
    has_prev_factored = await _has_relation(
        connection, f"{prev_ns}.{FACTORED_MEMBERSHIP_TABLE}"
    ) and await _has_relation(connection, f"{prev_ns}.{FACTORED_SET_DICT_TABLE}")
    if has_prev_factored:
        from process.network_factored_membership import factored_expanded_memberships_sql

        prev_flat_rel = factored_expanded_memberships_sql(prev_ns.strip('"'))
    elif await _has_relation(connection, f"{prev_ns}.network_membership"):
        prev_flat_rel = f"ONLY {prev_ns}.network_membership"
    else:
        return 0, 0, keys_rel

    ids_csv = ",".join(str(int(nid)) for nid in carried_ids)
    flat_select = f"SELECT {','.join(MEMBER_COLUMNS)} FROM {prev_flat_rel} m WHERE m.network_id IN ({ids_csv})"
    if is_factored_source_stage(source_stage):
        carried_office_rows = await fold_flat_rows_into_factored_stage(
            connection, flat_select, source_stage.table_name, source_stage.factored_sets_table, stage=source_stage
        )
    else:
        stage_mem = "pg_temp." + _identifier(source_stage.table_name)
        status = await connection.execute(f"INSERT INTO {stage_mem}({','.join(MEMBER_COLUMNS)}) {flat_select}")
        carried_office_rows = int(status.rsplit(" ", 1)[-1])
    if not carried_office_rows:
        return 0, 0, keys_rel
    carried_offices_sql = f"SELECT DISTINCT provider_system, provider_id, location_id FROM ({flat_select}) m"
    carried_binding_rows = await _insert_missing_carried_bindings(
        connection, prev_ns, bindings_rel, keys_rel, carried_offices_sql
    )
    scratch = getattr(source_stage.office_matches, "binding_scratch", None)
    if carried_binding_rows > 0 and scratch is not None:
        scratch.needs_analyze = True
    return carried_office_rows, carried_binding_rows, keys_rel


async def _copy_provider_only_from_predecessor(
    connection, prev_ns: str, carried_ids: list[int]
) -> tuple[str | None, int]:
    """Indexed PK range copy of carried provider-only rows into a session temp table."""
    prev_po = f"{prev_ns}.{PO_TABLE}"
    if not await _has_relation(connection, prev_po):
        return None, 0
    table_name = _CARRY_PO_PREFIX + uuid4().hex
    po_relation = "pg_temp." + _identifier(table_name)
    await connection.execute(
        f"""CREATE TEMP TABLE {po_relation}(
          network_id integer NOT NULL,
          provider_system text COLLATE "C" NOT NULL,
          provider_id text COLLATE "C" NOT NULL,
          evidence_id text COLLATE "C" NOT NULL
        )"""
    )
    status = await connection.execute(
        f"""INSERT INTO {po_relation}({PO_COLUMNS})
        SELECT {PO_COLUMNS} FROM ONLY {prev_po}
        WHERE network_id = ANY($1::integer[])""",
        carried_ids,
    )
    copied_rows = int(status.rsplit(" ", 1)[-1])
    if copied_rows == 0:
        await connection.execute(f"DROP TABLE IF EXISTS {po_relation}")
        return None, 0
    return po_relation, copied_rows


async def _count_missing_base_addresses(connection, keys_rel: str, address_source) -> int:
    """Count distinct carried location_keys absent from the current pinned base address relation."""
    base_rel = await phase_source_sql(connection, address_source)
    return int(
        await connection.fetchval(
            f"""SELECT count(*)::bigint
            FROM {keys_rel} k
            LEFT JOIN {base_rel} base USING (location_key)
            WHERE base.location_key IS NULL"""
        )
        or 0
    )


def _select_suspect_networks(
    baseline_map: dict[int, NetworkBaselineCounts],
    cand_office_rows: dict[int, int],
    cand_po_rows: dict[int, int],
    current_catalog_ids: set[int] | None,
    excluded_ids: set[int],
    policy: NetworkPreservationPolicy,
) -> tuple[list[int], list[int]]:
    """Run Stage-1 coarse filter and partition suspects into zero-row vs nonzero-row sets."""
    suspect_ids: list[int] = []
    suspect_nonzero_ids: list[int] = []
    for network_id, baseline in baseline_map.items():
        if (
            network_id in excluded_ids
            or network_id in policy.retired_network_ids
            or network_id in policy.accept_drop_network_ids
        ):
            continue
        off_rows = cand_office_rows.get(network_id, 0)
        po_rows = cand_po_rows.get(network_id, 0)
        is_in_catalog = True if current_catalog_ids is None else (network_id in current_catalog_ids)
        if is_coarse_suspect_network(baseline, off_rows, po_rows, is_in_catalog, policy):
            suspect_ids.append(network_id)
            if off_rows > 0 or po_rows > 0:
                suspect_nonzero_ids.append(network_id)
    return suspect_ids, suspect_nonzero_ids


@dataclass(frozen=True)
class _PreservationScope:
    baseline_map: dict[int, NetworkBaselineCounts]
    cand_office_rows: dict[int, int]
    cand_po_rows: dict[int, int]
    exact_counts: dict[int, tuple[int, int, int]]
    current_catalog_ids: set[int] | None
    excluded_ids: set[int]
    prior_carry_map: dict[int, dict]
    predecessor_generation: int
    policy: NetworkPreservationPolicy


def _finalize_decisions(
    suspect_ids: list[int],
    scope: _PreservationScope,
) -> tuple[list[CarriedNetworkDecision], list[int]]:
    """Evaluate exact counts for Stage-1 suspects and separate broken nonzero networks."""
    decisions: list[CarriedNetworkDecision] = []
    broken_ids: list[int] = []
    for network_id in sorted(suspect_ids):
        baseline = scope.baseline_map[network_id]
        off_rows = scope.cand_office_rows.get(network_id, 0)
        po_rows = scope.cand_po_rows.get(network_id, 0)
        total_npi, office_npi, po_npi = scope.exact_counts.get(network_id, (0, 0, 0))
        is_in_catalog = True if scope.current_catalog_ids is None else (network_id in scope.current_catalog_ids)
        candidate_counts = NetworkCandidateCounts(
            network_id=network_id,
            total_npi_count=total_npi,
            office_npi_count=office_npi,
            provider_only_npi_count=po_npi,
            office_rows=off_rows,
            provider_only_rows=po_rows,
            is_in_catalog=is_in_catalog,
        )
        decision = classify_network_preservation(
            baseline,
            candidate_counts,
            scope.policy,
            predecessor_generation=scope.predecessor_generation,
            prior_decision=scope.prior_carry_map.get(network_id),
            is_excluded=network_id in scope.excluded_ids,
        )
        if decision is not None:
            decisions.append(decision)
            if off_rows > 0 or po_rows > 0:
                broken_ids.append(network_id)
    return decisions, broken_ids


async def _execute_stage_carry(
    connection, prev_ns: str, source_stage, carried_ids: list[int], broken_ids: list[int]
) -> tuple[NetworkPreservationCounters, str | None]:
    """Strip broken current rows and copy working factored/flat/binding/provider-only rows from predecessor."""
    removed_office_rows = 0
    removed_po_rows = 0
    if broken_ids:
        if is_factored_source_stage(source_stage):
            removed_office_rows = await _strip_broken_factored_stage(connection, source_stage, broken_ids)
        else:
            removed_office_rows = await _strip_broken_flat_stage(connection, source_stage, broken_ids)
        removed_po_rows = await _strip_broken_provider_only_tables(
            connection, source_stage, broken_ids, carried_ids=carried_ids
        )
    elif carried_ids and getattr(source_stage, "provider_only_spool", None) is not None:
        await _strip_broken_provider_only_tables(connection, source_stage, [], carried_ids=carried_ids)

    has_prev_factored = await _has_relation(
        connection, f"{prev_ns}.{FACTORED_MEMBERSHIP_TABLE}"
    ) and await _has_relation(connection, f"{prev_ns}.{FACTORED_SET_DICT_TABLE}")
    if is_factored_source_stage(source_stage) and has_prev_factored:
        carried_office_rows, carried_binding_rows, keys_rel = await _copy_factored_offices_from_predecessor(
            connection, prev_ns, source_stage, carried_ids
        )
    else:
        carried_office_rows, carried_binding_rows, keys_rel = await _copy_flat_offices_from_predecessor(
            connection, prev_ns, source_stage, carried_ids
        )
    carried_address_rows = (
        await _count_missing_base_addresses(connection, keys_rel, source_stage.office_matches.address_source)
        if carried_binding_rows > 0
        else 0
    )
    po_relation, carried_po_rows = await _copy_provider_only_from_predecessor(connection, prev_ns, carried_ids)
    counters = NetworkPreservationCounters(
        broken_network_count=len(broken_ids),
        removed_office_rows=removed_office_rows,
        carried_office_rows=carried_office_rows,
        carried_binding_rows=carried_binding_rows,
        removed_provider_only_rows=removed_po_rows,
        carried_provider_only_rows=carried_po_rows,
        carried_address_rows=carried_address_rows,
    )
    return counters, po_relation


async def _detect_carry_decisions(
    connection,
    source_manifest,
    source_stage,
    approved_revision: int,
    catalog_bindings,
    control_schema: str,
    active_policy: NetworkPreservationPolicy,
) -> tuple[int, list[int], list[CarriedNetworkDecision], list[int]]:
    """Run two-stage coarse-to-exact detection against predecessor baseline counts."""
    baseline_map = await _load_predecessor_baseline(connection, source_manifest.schema_name)
    if not baseline_map:
        return 0, [], [], []
    archived_ids = await _load_archived_network_ids(connection, approved_revision, control_schema)
    current_catalog_ids, source_excluded_ids = await _load_current_catalog_scope(
        connection, catalog_bindings, control_schema, active_policy.accept_drop_source_ids
    )
    excluded_ids = archived_ids | source_excluded_ids
    prior_carry_map = await _load_prior_carry_map(connection, source_manifest, control_schema)
    cand_office_rows, cand_po_rows = await _collect_coarse_candidate_counts(
        connection, source_stage, baseline_map=baseline_map
    )
    suspect_ids, suspect_nonzero_ids = _select_suspect_networks(
        baseline_map, cand_office_rows, cand_po_rows, current_catalog_ids, excluded_ids, active_policy
    )
    exact_counts = await _collect_exact_suspect_counts(connection, source_stage, suspect_nonzero_ids)
    scope = _PreservationScope(
        baseline_map=baseline_map,
        cand_office_rows=cand_office_rows,
        cand_po_rows=cand_po_rows,
        exact_counts=exact_counts,
        current_catalog_ids=current_catalog_ids,
        excluded_ids=excluded_ids,
        prior_carry_map=prior_carry_map,
        predecessor_generation=source_manifest.generation_id,
        policy=active_policy,
    )
    decisions, broken_ids = _finalize_decisions(suspect_ids, scope)
    return len(baseline_map), suspect_ids, decisions, broken_ids


def _log_preservation_summary(
    generation_id: int,
    decision_entries: tuple[CarriedNetworkDecision, ...],
    broken_count: int,
    counters: NetworkPreservationCounters,
    elapsed_seconds: float,
) -> None:
    sample_summaries = [
        f"{entry.network_id}({entry.reason}:{entry.prev_total_npi}->{entry.new_total_npi})"
        for entry in decision_entries[:10]
    ]
    LOGGER.warning(
        "Preserved %d networks from generation %d (broken=%d, office=-%d/+%d, bind=+%d, po=-%d/+%d, addr=%d, %.2fs): %s",
        len(decision_entries),
        generation_id,
        broken_count,
        counters.removed_office_rows,
        counters.carried_office_rows,
        counters.carried_binding_rows,
        counters.removed_provider_only_rows,
        counters.carried_provider_only_rows,
        counters.carried_address_rows,
        elapsed_seconds,
        ", ".join(sample_summaries),
    )


def _preservation_stage_extras(source_stage, broken_ids: list[int], carried_ids: tuple[int, ...]) -> dict:
    """Update provider-only carry exclusions and coarse count map for preserved or broken networks."""
    updates_by_field: dict = {}
    dropped_net_ids = frozenset(broken_ids) | frozenset(carried_ids)
    po_carry = getattr(source_stage, "provider_only_carry", None)
    if po_carry is not None:
        updates_by_field["provider_only_carry"] = replace(
            po_carry,
            excluded_clean_network_ids=po_carry.excluded_clean_network_ids | dropped_net_ids,
        )
    native_po_counts = getattr(source_stage, "native_po_counts_by_network", None)
    if native_po_counts is not None:
        updates_by_field["native_po_counts_by_network"] = {
            net_id: cnt for net_id, cnt in native_po_counts.items() if net_id not in dropped_net_ids
        }
    return updates_by_field


def _wrap_stage_with_preservation(
    source_stage,
    source_manifest,
    decisions: list[CarriedNetworkDecision],
    broken_ids: list[int],
    counters: NetworkPreservationCounters,
    po_relation: str | None,
    active_policy: NetworkPreservationPolicy,
    elapsed_seconds: float,
):
    """Build the receipt, log carried summary, and return the updated staged recipe descriptor."""
    decision_entries = tuple(decisions)
    carried_ids = tuple(entry.network_id for entry in decision_entries)
    receipt_doc = build_network_preservation_receipt(
        predecessor_generation=source_manifest.generation_id,
        predecessor_schema=source_manifest.schema_name,
        decisions=decision_entries,
        counters=counters,
        policy=active_policy,
    )
    preservation = NetworkGenerationPreservation(
        predecessor_generation=source_manifest.generation_id,
        predecessor_schema=source_manifest.schema_name,
        carried_network_ids=carried_ids,
        broken_network_ids=tuple(broken_ids),
        removed_office_rows=counters.removed_office_rows,
        carried_office_rows=counters.carried_office_rows,
        carried_binding_rows=counters.carried_binding_rows,
        removed_provider_only_rows=counters.removed_provider_only_rows,
        carried_provider_only_rows=counters.carried_provider_only_rows,
        carried_address_rows=counters.carried_address_rows,
        provider_only_table=po_relation,
        decisions=decision_entries,
        receipt=receipt_doc,
    )
    updated_membership_rows = source_stage.membership_rows - counters.removed_office_rows + counters.carried_office_rows
    updated_po_rows = max(
        0, source_stage.provider_only_rows - counters.removed_provider_only_rows + counters.carried_provider_only_rows
    )
    updated_generation = hashlib.sha256(
        json.dumps(
            [source_stage.generation_sha256, network_preservation_sha256(receipt_doc)], separators=(",", ":")
        ).encode()
    ).hexdigest()
    _log_preservation_summary(
        source_manifest.generation_id, decision_entries, len(broken_ids), counters, elapsed_seconds
    )
    return replace(
        source_stage,
        membership_rows=updated_membership_rows,
        provider_only_rows=updated_po_rows,
        generation_sha256=updated_generation,
        selected_stage=source_stage.selected_stage or source_stage,
        network_preservation=preservation,
        **_preservation_stage_extras(source_stage, broken_ids, carried_ids),
    )


def _mark_preserved_binding_scratch_writes(
    source_stage, source_manifest, counters: NetworkPreservationCounters
) -> None:
    scratch = getattr(source_stage.office_matches, "binding_scratch", None)
    if scratch is None:
        return
    if counters.carried_binding_rows == 0 and counters.removed_office_rows == 0 and counters.broken_network_count == 0:
        return
    is_same_predecessor = (
        source_manifest.generation_id == scratch.carried_predecessor_generation
        and source_manifest.candidate_id == scratch.carried_predecessor_candidate_id
        and source_manifest.schema_name == scratch.carried_predecessor_schema
    )
    if (
        not is_same_predecessor
        or counters.carried_address_rows > 0
        or counters.removed_office_rows > 0
        or counters.broken_network_count > 0
    ):
        scratch.has_untracked_writes = True


async def apply_network_generation_preservation(
    connection,
    source_manifest,
    source_stage,
    *,
    approved_revision: int,
    catalog_bindings,
    control_schema: str,
    policy: NetworkPreservationPolicy | None = None,
):
    """Detect missing/blank/collapsed networks and copy working rows from source_manifest into source_stage."""
    active_policy = load_network_preservation_policy() if policy is None else policy
    from process.registry_typed_source_stage import is_typed_source_stage

    if (
        not active_policy.enabled
        or source_manifest is None
        or not is_typed_source_stage(source_stage)
        or source_stage.preservation is not None
    ):
        return source_stage
    started_at = time.monotonic()
    prev_ns = _identifier(source_manifest.schema_name)

    async with optional_build_settings_scope(connection):
        baseline_count, suspect_ids, decisions, broken_ids = await _detect_carry_decisions(
            connection,
            source_manifest,
            source_stage,
            approved_revision,
            catalog_bindings,
            control_schema,
            active_policy,
        )
        if not decisions:
            if baseline_count > 0:
                LOGGER.info(
                    "Network generation preservation check passed with 0 carried networks (checked=%d, suspects=%d, elapsed=%.2fs)",
                    baseline_count,
                    len(suspect_ids),
                    time.monotonic() - started_at,
                )
            return source_stage
        carried_ids = [entry.network_id for entry in decisions]
        counters, po_relation = await _execute_stage_carry(connection, prev_ns, source_stage, carried_ids, broken_ids)
        _mark_preserved_binding_scratch_writes(source_stage, source_manifest, counters)

    return _wrap_stage_with_preservation(
        source_stage,
        source_manifest,
        decisions,
        broken_ids,
        counters,
        po_relation,
        active_policy,
        time.monotonic() - started_at,
    )


async def drop_network_preservation_stage(connection, source_stage) -> None:
    """Drop any session-local provider-only temp heap created by network preservation."""
    preservation = getattr(source_stage, "network_preservation", None)
    if preservation is None or preservation.provider_only_table is None:
        return
    if _is_valid_carry_po_relation(preservation.provider_only_table):
        await connection.execute(f"DROP TABLE IF EXISTS {preservation.provider_only_table}")


async def _find_disappeared_catalog_network_ids(
    connection,
    prev_ns: str,
    cand_ns: str,
    control_ns: str,
    snapshot: dict,
    active_policy: NetworkPreservationPolicy,
    skip_generations: tuple[str, ...],
) -> list[int]:
    """Find non-archived predecessor catalog networks missing all bindings in the candidate catalog."""
    excluded_network_ids = sorted(active_policy.retired_network_ids | active_policy.accept_drop_network_ids)
    excluded_source_ids = sorted(active_policy.accept_drop_source_ids)
    missing_entries = await connection.fetch(
        f"""SELECT prev_n.network_id
        FROM ONLY {prev_ns}.registry_fhir_catalog_network prev_n
        LEFT JOIN ONLY {control_ns}.registry_approved_record manual_n
          ON manual_n.approved_revision = $2
         AND manual_n.record_kind = 'network'
         AND manual_n.record_key = prev_n.network_id::text
        WHERE NOT prev_n.archived
          AND EXISTS (SELECT 1 FROM ONLY {prev_ns}.registry_fhir_catalog_binding pb WHERE pb.network_id = prev_n.network_id)
          AND NOT EXISTS (
            SELECT 1 FROM ONLY {cand_ns}.registry_fhir_catalog_binding cur_b
            WHERE cur_b.metadata_generation = $1 AND cur_b.network_id = prev_n.network_id
          )
          AND coalesce((manual_n.record_json->>'archived')::boolean, false) = false
          AND NOT (prev_n.network_id = ANY($3::integer[]))
          AND NOT (
            cardinality($4::text[]) > 0
            AND NOT EXISTS (
              SELECT 1 FROM ONLY {prev_ns}.registry_fhir_catalog_binding pb
              WHERE pb.network_id = prev_n.network_id AND NOT (pb.source_id = ANY($4::text[]))
            )
          )
          AND NOT (
            cardinality($5::text[]) > 0
            AND NOT EXISTS (
              SELECT 1 FROM ONLY {prev_ns}.registry_fhir_catalog_binding pb
              WHERE pb.network_id = prev_n.network_id
                AND NOT (
                  pb.document_json->'source_scope'->>'source_generation' = ANY($5::text[])
                  OR split_part(pb.document_json->>'evidence_id', ':', 1) = ANY($5::text[])
                )
            )
          )
        ORDER BY prev_n.network_id""",
        snapshot["metadata_generation"],
        snapshot["metadata_approved_revision"],
        excluded_network_ids,
        excluded_source_ids,
        list(skip_generations),
    )
    return [entry["network_id"] for entry in missing_entries]


async def _copy_disappeared_catalog_rows(
    connection, prev_ns: str, cand_ns: str, metadata_generation: str, missing_ids: list[int]
) -> dict:
    """Copy network, last_good binding, and non-manual relationship rows for disappeared networks."""
    net_status = await connection.execute(
        f"""INSERT INTO {cand_ns}.registry_fhir_catalog_network
          (metadata_generation, network_id, display_name, aliases, archived, revision, benefit_codes, search_name)
        SELECT $1, network_id, display_name, aliases, archived, revision, benefit_codes, search_name
        FROM ONLY {prev_ns}.registry_fhir_catalog_network
        WHERE network_id = ANY($2::integer[])
        ON CONFLICT (metadata_generation, network_id) DO NOTHING""",
        metadata_generation,
        missing_ids,
    )
    bind_status = await connection.execute(
        f"""INSERT INTO {cand_ns}.registry_fhir_catalog_binding
          (metadata_generation, network_id, binding_id, source_id, document_json)
        SELECT $1, network_id, binding_id, source_id, document_json || '{{"status":"last_good"}}'::jsonb
        FROM ONLY {prev_ns}.registry_fhir_catalog_binding
        WHERE network_id = ANY($2::integer[])
        ON CONFLICT (metadata_generation, binding_id) DO NOTHING""",
        metadata_generation,
        missing_ids,
    )
    rel_status = await connection.execute(
        f"""INSERT INTO {cand_ns}.registry_fhir_catalog_relationship
          (metadata_generation, relationship_id, network_id, source_id, source_generation,
           binding_id, company_id, group_id, company_search, plan_search, document_json)
        SELECT $1, relationship_id, network_id, source_id, source_generation,
          binding_id, company_id, group_id, company_search, plan_search, document_json
        FROM ONLY {prev_ns}.registry_fhir_catalog_relationship
        WHERE network_id = ANY($2::integer[])
          AND source_id <> 'registry-manual'
        ON CONFLICT (metadata_generation, relationship_id) DO NOTHING""",
        metadata_generation,
        missing_ids,
    )
    return {
        "preserved_networks": int(net_status.rsplit(" ", 1)[-1]),
        "preserved_bindings": int(bind_status.rsplit(" ", 1)[-1]),
        "preserved_relationships": int(rel_status.rsplit(" ", 1)[-1]),
    }


async def preserve_disappeared_catalog_networks(
    connection,
    copy_target,
    snapshot: dict,
    previous: dict | None,
    *,
    control_schema: str,
    skip_generations: tuple[str, ...] = (),
    policy: NetworkPreservationPolicy | None = None,
) -> dict:
    """Retain catalog metadata, last_good bindings, and relationships for networks missing after source update."""
    active_policy = load_network_preservation_policy() if policy is None else policy
    if previous is None or not active_policy.enabled:
        return {"preserved_networks": 0, "preserved_bindings": 0, "preserved_relationships": 0}
    prev_ns = storage_identifier(previous["schema_name"])
    cand_ns = storage_identifier(copy_target.schema_name)
    control_ns = storage_identifier(control_schema)
    missing_ids = await _find_disappeared_catalog_network_ids(
        connection, prev_ns, cand_ns, control_ns, snapshot, active_policy, skip_generations
    )
    if not missing_ids:
        return {"preserved_networks": 0, "preserved_bindings": 0, "preserved_relationships": 0}
    summary_by_kind = await _copy_disappeared_catalog_rows(
        connection, prev_ns, cand_ns, snapshot["metadata_generation"], missing_ids
    )
    LOGGER.warning(
        "Preserved %d disappeared catalog networks (bindings=%d, relationships=%d, sample=%s)",
        summary_by_kind["preserved_networks"],
        summary_by_kind["preserved_bindings"],
        summary_by_kind["preserved_relationships"],
        missing_ids[:10],
    )
    return summary_by_kind
