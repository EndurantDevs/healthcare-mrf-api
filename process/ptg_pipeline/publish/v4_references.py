# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 compiler artifact lookup, reference streaming, parity guards, and failed-block GC."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_shared_blocks import SharedBlockReference
from process.ptg_parts.ptg2_shared_publish import V4CASBlockStagePublication
from process.ptg_parts.ptg2_v4_graph_compiler import (
    V4GraphCompilationResult,
    v4_adaptive_layout_decision_from_summary,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import V4SnapshotMapSummary
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import _V4ReferenceContract


def _v4_compiler_artifact(
    compilation: V4GraphCompilationResult,
    name: str,
) -> Any:
    matches = tuple(artifact for artifact in compilation.output_artifacts if artifact.name == name)
    if len(matches) != 1:
        raise RuntimeError(f"PTG V4 compiler output is missing {name!r}")
    return matches[0]


def _v4_reference_contract(
    expected_byte_count: int | None,
    expected_sha256: str | None,
    expected_row_count: int | None,
) -> _V4ReferenceContract | None:
    """Require either every reference measurement or no measurements."""
    if expected_byte_count is None and expected_sha256 is None and expected_row_count is None:
        return None
    if expected_byte_count is None or expected_sha256 is None or expected_row_count is None:
        raise ValueError("PTG V4 graph reference authentication is incomplete")
    return _V4ReferenceContract(
        byte_count=expected_byte_count,
        sha256=expected_sha256,
        row_count=expected_row_count,
    )


def _parse_v4_reference_line(
    reference_line: bytes,
    line_number: int,
    previous_coordinate: tuple[str, int, int] | None,
) -> tuple[SharedBlockReference, tuple[str, int, int]]:
    """Parse and validate one bounded, monotonically ordered reference."""
    if not reference_line or len(reference_line) > 64 * 1024:
        raise RuntimeError("PTG V4 graph reference record is not bounded")
    try:
        reference_fields = json.loads(reference_line)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"PTG V4 graph reference {line_number} is invalid JSON") from exc
    if not isinstance(reference_fields, dict) or reference_fields.get("codec") != "none":
        raise RuntimeError("PTG V4 graph reference has an invalid codec")
    try:
        object_kind = str(reference_fields["object_kind"])
        block_key = int(reference_fields["block_key"])
        fragment_no = int(reference_fields["fragment_no"])
        entry_count = int(reference_fields["entry_count"])
        raw_byte_count = int(reference_fields["raw_byte_count"])
        stored_byte_count = int(reference_fields["stored_byte_count"])
        block_hash = bytes.fromhex(str(reference_fields["hash"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("PTG V4 graph reference fields are invalid") from exc
    coordinate = (object_kind, block_key, fragment_no)
    if (
        not object_kind.startswith("v4_")
        or min(block_key, fragment_no, entry_count, raw_byte_count) < 0
        or stored_byte_count != raw_byte_count
        or len(block_hash) != 32
        or (previous_coordinate is not None and coordinate <= previous_coordinate)
    ):
        raise RuntimeError("PTG V4 graph reference ordering or metadata changed")
    return (
        SharedBlockReference(
            object_kind=object_kind,
            block_key=block_key,
            fragment_no=fragment_no,
            entry_count=entry_count,
            block_hash=block_hash,
            raw_byte_count=raw_byte_count,
        ),
        coordinate,
    )


def _require_v4_reference_digest(
    contract: _V4ReferenceContract | None,
    observed_byte_count: int,
    observed_row_count: int,
    observed_digest: str,
) -> None:
    """Authenticate the fully consumed reference stream when requested."""
    if contract is None:
        return
    if (
        observed_byte_count != int(contract.byte_count)
        or observed_row_count != int(contract.row_count)
        or not hmac.compare_digest(observed_digest, str(contract.sha256))
    ):
        raise RuntimeError("PTG V4 graph reference authentication changed")


def _iter_v4_block_references(
    path: Path,
    *,
    expected_byte_count: int | None = None,
    expected_sha256: str | None = None,
    expected_row_count: int | None = None,
) -> Iterable[SharedBlockReference]:
    """Re-read compiler coordinates as a bounded, optionally authenticated stream."""
    contract_builder = publish_override("_v4_reference_contract", _v4_reference_contract)
    parse_line = publish_override("_parse_v4_reference_line", _parse_v4_reference_line)
    require_digest = publish_override("_require_v4_reference_digest", _require_v4_reference_digest)
    reference_contract = contract_builder(
        expected_byte_count,
        expected_sha256,
        expected_row_count,
    )
    previous_coordinate: tuple[str, int, int] | None = None
    observed_byte_count = 0
    observed_row_count = 0
    observed_sha256 = hashlib.sha256()
    with path.open("rb") as reference_file:
        for line_number, reference_line in enumerate(reference_file, 1):
            observed_byte_count += len(reference_line)
            observed_row_count += 1
            observed_sha256.update(reference_line)
            reference, coordinate = parse_line(
                reference_line,
                line_number,
                previous_coordinate,
            )
            previous_coordinate = coordinate
            yield reference
    require_digest(
        reference_contract,
        observed_byte_count,
        observed_row_count,
        observed_sha256.hexdigest(),
    )


def _require_v4_atomic_coordinate_counts(
    expected_block_count: int,
    cas_publication: V4CASBlockStagePublication,
    map_summary: V4SnapshotMapSummary,
) -> None:
    """Require compiler, CAS-stage, and packed-map coordinate parity."""
    if int(cas_publication.staged_row_count) != int(expected_block_count) or int(map_summary.coordinate_count) != int(
        expected_block_count
    ):
        raise RuntimeError("PTG V4 CAS and packed-map coordinate counts changed")


def _require_v4_compilation_layout_selection(
    compilation: V4GraphCompilationResult,
) -> Mapping[str, Any]:
    """Reject disagreement between the compiler result and adaptive summary."""
    decision_loader = publish_override(
        "v4_adaptive_layout_decision_from_summary",
        v4_adaptive_layout_decision_from_summary,
    )
    adaptive_layout = decision_loader(compilation.summary)
    expected_representation = "pattern_v1" if compilation.selected_layout == "pattern" else "direct_v1"
    if adaptive_layout["selected_representation"] != expected_representation:
        raise RuntimeError("PTG V4 adaptive layout publication selection changed")
    return adaptive_layout


def _require_v4_atomic_map_publication(
    compilation: V4GraphCompilationResult,
    cas_publication: V4CASBlockStagePublication,
    map_summary: V4SnapshotMapSummary,
) -> None:
    """Reject CAS/map count or adaptive-plan drift before atomic commit."""
    require_counts = publish_override(
        "_require_v4_atomic_coordinate_counts",
        _require_v4_atomic_coordinate_counts,
    )
    require_layout = publish_override(
        "_require_v4_compilation_layout_selection",
        _require_v4_compilation_layout_selection,
    )
    require_counts(int(compilation.block_count), cas_publication, map_summary)
    adaptive_layout = require_layout(compilation)
    selected_layout_evidence = adaptive_layout["pattern" if compilation.selected_layout == "pattern" else "direct"]
    if (
        int(map_summary.stored_map_byte_count) != int(selected_layout_evidence["map_payload_encoded_bytes"])
        or int(map_summary.coordinate_count) != int(selected_layout_evidence["map_coordinate_count"])
        or int(map_summary.map_pack_count) != int(selected_layout_evidence["map_pack_count"])
        or int(map_summary.object_kind_count) != int(selected_layout_evidence["map_object_kind_count"])
    ):
        raise RuntimeError("PTG V4 adaptive layout packed-map plan differs from publication")


async def _queue_failed_v4_graph_blocks(
    *,
    schema_name: str,
    reference_manifest_path: Path,
) -> None:
    """Queue orphanable compiler CAS hashes; the normal sweep rechecks reachability."""
    active_db: Any = publish_override("db", db)
    iter_references = publish_override("_iter_v4_block_references", _iter_v4_block_references)
    schema = _quote_ident(schema_name)
    hashes: list[bytes] = []

    async def flush() -> None:
        """Persist the currently buffered unreachable block hashes."""
        if not hashes:
            return
        async with active_db.transaction() as session:
            await session.execute(
                active_db.text(
                    f"""
                    INSERT INTO {schema}.ptg2_v3_gc_candidate AS candidate
                        (block_hash, eligible_at, queued_at)
                    SELECT DISTINCT requested.block_hash, transaction_timestamp(),
                           transaction_timestamp()
                      FROM unnest(CAST(:block_hashes AS bytea[]))
                           AS requested(block_hash)
                      JOIN {schema}.ptg2_v3_block AS stored
                        ON stored.block_hash = requested.block_hash
                    ON CONFLICT (block_hash) DO UPDATE
                        SET eligible_at = GREATEST(
                            candidate.eligible_at,
                            EXCLUDED.eligible_at
                        )
                    """
                ),
                {"block_hashes": list(hashes)},
            )
        hashes.clear()

    for reference in iter_references(reference_manifest_path):
        hashes.append(bytes(reference.block_hash))
        if len(hashes) >= 8_192:
            await flush()
    await flush()
