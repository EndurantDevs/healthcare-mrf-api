# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 tax-identity contract validation, canonical digest verification, and publication."""

from __future__ import annotations

import hashlib
import hmac
import json
import struct
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_snapshot_candidates import copy_snapshot_candidate
from process.ptg_parts.ptg2_v4_graph_compiler import V4GraphCompilationResult
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import (
    _V4_TAX_AUTHORITY_CONTRACT,
    _V4_TAX_CANDIDATE_PREFIX_CONTRACT,
    _V4_TAX_CONTENT_DOMAIN,
    _V4_TAX_HMAC_CONTRACT,
    _V4_TAX_IDENTITY_MANIFEST_CONTRACT,
    _V4_TAX_IDENTITY_PROJECTION_CONTRACT,
    _V4_TAX_NORMALIZATION_CONTRACT,
    _V4_TAX_POLICY_DESCRIPTOR_DOMAIN,
    _V4_TAX_POLICY_ID,
    _V4_TAX_SOURCE_ORDINAL_CONTRACT,
    _V4_TAX_SOURCE_ORDINAL_DOMAIN,
    _V4_TAX_STATE_CODE,
    _V4_TAX_SUMMARY_FIELDS,
    _V4TaxIdentityContract,
)
from process.ptg_pipeline.publish.v4_dictionaries import _await_v4_dictionary_statement


def _v4_tax_length_prefixed_digest(
    domain: bytes,
    fields: Iterable[bytes],
) -> bytes:
    """Hash independently framed contract fields exactly as the Rust compiler."""
    digest = hashlib.sha256()
    digest.update(domain)
    for field in fields:
        digest.update(struct.pack(">I", len(field)))
        digest.update(field)
    return digest.digest()


def _v4_tax_policy_descriptor(token_policy_id: str) -> bytes:
    """Rebuild the policy descriptor without trusting compiler output."""
    return _v4_tax_length_prefixed_digest(
        _V4_TAX_POLICY_DESCRIPTOR_DOMAIN,
        (
            token_policy_id.encode("ascii"),
            _V4_TAX_NORMALIZATION_CONTRACT.encode("ascii"),
            _V4_TAX_HMAC_CONTRACT.encode("ascii"),
            _V4_TAX_CANDIDATE_PREFIX_CONTRACT.encode("ascii"),
            _V4_TAX_AUTHORITY_CONTRACT.encode("ascii"),
        ),
    )


def _v4_tax_source_ordinal_digest(
    source_ordinal_map: Iterable[Mapping[str, Any]],
) -> bytes:
    """Bind stable source ordinals and names through an independent digest."""
    entries = tuple(source_ordinal_map)
    digest = hashlib.sha256()
    digest.update(_V4_TAX_SOURCE_ORDINAL_DOMAIN)
    digest.update(struct.pack(">I", len(entries)))
    for expected_ordinal, entry in enumerate(entries):
        if (
            not isinstance(entry, Mapping)
            or set(entry) != {"shard_id", "ordinal"}
            or entry.get("ordinal") != expected_ordinal
            or not isinstance(entry.get("shard_id"), str)
            or not entry["shard_id"]
        ):
            raise RuntimeError("PTG V4 tax identity source ordinal map changed")
        encoded_shard_id = entry["shard_id"].encode("utf-8")
        digest.update(struct.pack(">I", len(encoded_shard_id)))
        digest.update(encoded_shard_id)
        digest.update(struct.pack(">I", expected_ordinal))
    return digest.digest()


def _v4_tax_summary_digest(value: Any, label: str) -> bytes:
    """Decode one exact lowercase SHA-256 field."""
    if not isinstance(value, str) or len(value) != 64 or value.lower() != value:
        raise RuntimeError(f"PTG V4 tax identity {label} changed")
    try:
        decoded = bytes.fromhex(value)
    except ValueError as exc:
        raise RuntimeError(f"PTG V4 tax identity {label} changed") from exc
    if len(decoded) != 32:
        raise RuntimeError(f"PTG V4 tax identity {label} changed")
    return decoded


def _v4_tax_summary_count(summary: Mapping[str, Any], name: str) -> int:
    """Read one strict nonnegative counter without accepting booleans."""
    value = summary.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise RuntimeError(f"PTG V4 tax identity {name} changed")
    return int(value)


def _has_expected_v4_tax_contract(
    tax_summary: Mapping[str, Any],
    token_policy_id: Any,
) -> bool:
    """Return whether scalar policy fields match the frozen Release-1 wire."""
    return (
        set(tax_summary) == _V4_TAX_SUMMARY_FIELDS
        and tax_summary.get("contract") == _V4_TAX_IDENTITY_PROJECTION_CONTRACT
        and isinstance(token_policy_id, str)
        and _V4_TAX_POLICY_ID.fullmatch(token_policy_id) is not None
        and len(token_policy_id.encode("ascii")) <= 55
        and tax_summary.get("normalization_contract") == _V4_TAX_NORMALIZATION_CONTRACT
        and tax_summary.get("hmac_contract") == _V4_TAX_HMAC_CONTRACT
        and tax_summary.get("candidate_prefix_contract") == _V4_TAX_CANDIDATE_PREFIX_CONTRACT
        and tax_summary.get("authority_contract") == _V4_TAX_AUTHORITY_CONTRACT
        and tax_summary.get("source_ordinal_contract") == _V4_TAX_SOURCE_ORDINAL_CONTRACT
    )


def _v4_tax_contract_header(
    tax_summary: Mapping[str, Any],
) -> tuple[str, tuple[Mapping[str, Any], ...], bytes, bytes]:
    """Validate descriptor fields and return independently rebuilt bindings."""
    has_expected_contract = publish_override("_has_expected_v4_tax_contract", _has_expected_v4_tax_contract)
    ordinal_digest_fn = publish_override("_v4_tax_source_ordinal_digest", _v4_tax_source_ordinal_digest)
    policy_descriptor_fn = publish_override("_v4_tax_policy_descriptor", _v4_tax_policy_descriptor)
    summary_digest_fn = publish_override("_v4_tax_summary_digest", _v4_tax_summary_digest)
    token_policy_id = tax_summary.get("token_policy_id")
    if not isinstance(token_policy_id, str) or not has_expected_contract(tax_summary, token_policy_id):
        raise RuntimeError("PTG V4 tax identity contract changed")
    raw_source_ordinals = tax_summary.get("source_ordinal_map")
    if not isinstance(raw_source_ordinals, list) or not raw_source_ordinals:
        raise RuntimeError("PTG V4 tax identity source map changed")
    source_ordinals: tuple[Any, ...] = tuple(
        dict(entry) if isinstance(entry, Mapping) else entry for entry in raw_source_ordinals
    )
    source_shard_ids: tuple[Any, ...] = tuple(
        entry.get("shard_id") for entry in source_ordinals if isinstance(entry, Mapping)
    )
    if source_shard_ids != tuple(sorted(set(source_shard_ids))):
        raise RuntimeError("PTG V4 tax identity source map changed")
    source_ordinal_map_digest = ordinal_digest_fn(source_ordinals)
    token_policy_descriptor = policy_descriptor_fn(token_policy_id)
    if not hmac.compare_digest(
        token_policy_descriptor,
        summary_digest_fn(tax_summary.get("token_policy_descriptor_sha256"), "policy descriptor"),
    ) or not hmac.compare_digest(
        source_ordinal_map_digest,
        summary_digest_fn(tax_summary.get("source_ordinal_map_digest"), "source ordinal digest"),
    ):
        raise RuntimeError("PTG V4 tax identity descriptor changed")
    return (
        token_policy_id,
        source_ordinals,
        token_policy_descriptor,
        source_ordinal_map_digest,
    )


def _v4_tax_contract_counts(
    tax_summary: Mapping[str, Any],
    *,
    expected_group_count: int,
) -> Mapping[str, int]:
    """Validate source width and exact per-state publication counts."""
    summary_count_fn = publish_override("_v4_tax_summary_count", _v4_tax_summary_count)
    source_shard_count = summary_count_fn(tax_summary, "source_shard_count")
    source_bitmap_bytes = summary_count_fn(tax_summary, "source_bitmap_bytes")
    if source_bitmap_bytes != (source_shard_count + 7) // 8 or source_shard_count <= 0:
        raise RuntimeError("PTG V4 tax identity source shape changed")
    count_by_name = {
        name: summary_count_fn(tax_summary, name)
        for name in (
            "provider_group_count",
            "tax_identity_count",
            "matched_ein_count",
            "missing_count",
            "malformed_count",
            "unsupported_type_count",
        )
    }
    if (
        sum(
            count_by_name[name]
            for name in (
                "matched_ein_count",
                "missing_count",
                "malformed_count",
                "unsupported_type_count",
            )
        )
        != count_by_name["provider_group_count"]
        or count_by_name["tax_identity_count"] > count_by_name["matched_ein_count"]
        or count_by_name["provider_group_count"] != expected_group_count
    ):
        raise RuntimeError("PTG V4 tax identity counts changed")
    return {
        **count_by_name,
        "source_shard_count": source_shard_count,
        "source_bitmap_bytes": source_bitmap_bytes,
    }


def _validated_v4_tax_identity_contract(
    compilation: V4GraphCompilationResult,
) -> _V4TaxIdentityContract:
    """Recompute all non-row tax contracts before any durable persistence."""
    contract_header_fn = publish_override("_v4_tax_contract_header", _v4_tax_contract_header)
    contract_counts_fn = publish_override("_v4_tax_contract_counts", _v4_tax_contract_counts)
    summary_digest_fn = publish_override("_v4_tax_summary_digest", _v4_tax_summary_digest)
    tax_summary = compilation.summary.get("tax_identity")
    if not isinstance(tax_summary, Mapping):
        raise RuntimeError("PTG V4 tax identity summary is missing")
    (
        token_policy_id,
        source_ordinals,
        token_policy_descriptor,
        source_ordinal_map_digest,
    ) = contract_header_fn(tax_summary)
    count_by_name = contract_counts_fn(
        tax_summary,
        expected_group_count=int(compilation.observe.get("group_count") or 0),
    )
    if count_by_name["source_shard_count"] != len(source_ordinals):
        raise RuntimeError("PTG V4 tax identity source shape changed")
    return _V4TaxIdentityContract(
        token_policy_id=token_policy_id,
        token_policy_descriptor_sha256=token_policy_descriptor,
        source_ordinal_map=source_ordinals,
        source_ordinal_map_digest=source_ordinal_map_digest,
        source_shard_count=count_by_name["source_shard_count"],
        source_bitmap_bytes=count_by_name["source_bitmap_bytes"],
        provider_group_count=count_by_name["provider_group_count"],
        tax_identity_count=count_by_name["tax_identity_count"],
        matched_ein_count=count_by_name["matched_ein_count"],
        missing_count=count_by_name["missing_count"],
        malformed_count=count_by_name["malformed_count"],
        unsupported_type_count=count_by_name["unsupported_type_count"],
        content_digest=summary_digest_fn(tax_summary.get("content_digest"), "content digest"),
    )


def _v4_tax_artifact_byte_count(
    compilation: V4GraphCompilationResult,
) -> int:
    """Account both mandatory token-only COPY artifacts separately."""
    artifact_by_name = {artifact.name: artifact for artifact in compilation.output_artifacts}
    expected_names = (
        "provider_tax_identities",
        "provider_group_tax_identities",
    )
    if any(name not in artifact_by_name for name in expected_names):
        raise RuntimeError("PTG V4 tax identity artifacts are missing")
    return sum(int(artifact_by_name[name].byte_count) for name in expected_names)


def _append_v4_tax_group_digest(
    content_digest: Any,
    *,
    group_id: bytes,
    tax_state: str,
    tin_key: int | None,
    source_bitmap: bytes,
) -> None:
    """Append one canonical provider-group row to the content digest."""
    content_digest.update(group_id)
    content_digest.update(bytes([_V4_TAX_STATE_CODE[tax_state]]))
    if tin_key is None:
        content_digest.update(b"\x00")
    else:
        content_digest.update(b"\x01")
        content_digest.update(struct.pack(">I", tin_key))
    content_digest.update(struct.pack(">I", len(source_bitmap)))
    content_digest.update(source_bitmap)


def _v4_tax_content_hasher(
    contract: _V4TaxIdentityContract,
) -> Any:
    """Initialize the independently reconstructed content digest."""
    content_digest = hashlib.sha256()
    content_digest.update(_V4_TAX_CONTENT_DOMAIN)
    content_digest.update(contract.token_policy_descriptor_sha256)
    content_digest.update(contract.source_ordinal_map_digest)
    content_digest.update(struct.pack(">Q", contract.tax_identity_count))
    return content_digest


async def _validate_v4_tax_identity_stages(
    session: Any,
    *,
    schema: str,
    group_dictionary_stage: str,
    tax_identity_stage: str,
    group_tax_identity_stage: str,
    contract: _V4TaxIdentityContract,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Keep the build heartbeat alive throughout set validation and digest encoding."""
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    validate_set = publish_override("_validate_v4_tax_identity_set", _validate_v4_tax_identity_set)
    await await_statement(
        validate_set(
            session,
            schema=schema,
            group_dictionary_stage=group_dictionary_stage,
            tax_identity_stage=tax_identity_stage,
            group_tax_identity_stage=group_tax_identity_stage,
            contract=contract,
            progress_callback=progress_callback,
        ),
        heartbeat_callback=heartbeat_callback,
    )


async def _verify_v4_tax_token_stage(
    session: Any,
    tokens_rel: str,
    expected_count: int,
) -> None:
    """Verify staged tax identity tokens cover 0..expected_count-1 in monotonic HMAC order."""
    active_db = publish_override("db", db)
    token_summary = (
        await session.execute(
            active_db.text(f"""
        SELECT count(*),count(DISTINCT tin_key),COALESCE(min(tin_key),0),COALESCE(max(tin_key),-1),
          COALESCE(bool_and(octet_length(tin_id_128)=16 AND octet_length(tin_hmac_sha256)=32
              AND tin_id_128=substring(tin_hmac_sha256 FROM 1 FOR 16)
              AND (previous_hmac IS NULL OR previous_hmac<tin_hmac_sha256)),true)
          FROM (SELECT *,lag(tin_hmac_sha256) OVER(ORDER BY tin_key) AS previous_hmac FROM {tokens_rel}) ordered
    """)
        )
    ).one()
    if tuple(token_summary) != (expected_count, expected_count, 0, expected_count - 1, True):
        raise RuntimeError("PTG V4 tax identity dictionary changed")


async def _verify_v4_tax_stage_digest(
    session: Any,
    tokens: str,
    groups: str,
    contract: _V4TaxIdentityContract,
) -> None:
    """Encode the already-validated staged rows in their canonical digest order."""
    active_db = publish_override("db", db)
    content_hasher = publish_override("_v4_tax_content_hasher", _v4_tax_content_hasher)
    append_group = publish_override("_append_v4_tax_group_digest", _append_v4_tax_group_digest)
    content_digest = content_hasher(contract)
    async for digest_row in await session.stream(
        active_db.text(f"SELECT tin_hmac_sha256 FROM {tokens} ORDER BY tin_key")
    ):
        content_digest.update(bytes(digest_row[0]))
    content_digest.update(struct.pack(">Q", contract.provider_group_count))
    async for digest_row in await session.stream(
        active_db.text(f"""SELECT provider_group_global_id_128,
        tax_identity_state,tin_key,source_bitmap FROM {groups} ORDER BY provider_group_global_id_128""")
    ):
        append_group(
            content_digest,
            group_id=bytes(digest_row[0]),
            tax_state=digest_row[1],
            tin_key=digest_row[2],
            source_bitmap=bytes(digest_row[3]),
        )
    if not hmac.compare_digest(content_digest.digest(), contract.content_digest):
        raise RuntimeError("PTG V4 tax identity content digest changed")


async def _validate_v4_tax_identity_set(
    session: Any,
    *,
    schema: str,
    group_dictionary_stage: str,
    tax_identity_stage: str,
    group_tax_identity_stage: str,
    contract: _V4TaxIdentityContract,
    progress_callback: Callable[[str, int], None] | None,
) -> None:
    """Recompute content and relational completeness from staged COPY rows."""
    active_db = publish_override("db", db)
    verify_tokens = publish_override("_verify_v4_tax_token_stage", _verify_v4_tax_token_stage)
    verify_digest = publish_override("_verify_v4_tax_stage_digest", _verify_v4_tax_stage_digest)
    tokens = f"{schema}.{_quote_ident(tax_identity_stage)}"
    groups = f"{schema}.{_quote_ident(group_tax_identity_stage)}"
    dictionary = f"{schema}.{_quote_ident(group_dictionary_stage)}"
    await session.execute(active_db.text(f"LOCK TABLE {tokens}, {groups}, {dictionary} IN SHARE MODE"))
    count = contract.tax_identity_count
    await verify_tokens(session, tokens, count)
    summary = (
        await session.execute(
            active_db.text(f"""
        SELECT count(*),count(DISTINCT g.provider_group_global_id_128),
          count(*) FILTER(WHERE g.tax_identity_state='matched_ein'),
          count(*) FILTER(WHERE g.tax_identity_state='missing'),
          count(*) FILTER(WHERE g.tax_identity_state='malformed'),
          count(*) FILTER(WHERE g.tax_identity_state='unsupported_type'),count(DISTINCT g.tin_key),
          COALESCE(bool_and(d.provider_group_global_id_128 IS NOT NULL
            AND octet_length(g.provider_group_global_id_128)=16
            AND ((g.tax_identity_state='matched_ein' AND t.tin_key IS NOT NULL)
                 OR (g.tax_identity_state IN('missing','malformed','unsupported_type') AND g.tin_key IS NULL))
            AND octet_length(g.source_bitmap)=:bitmap_bytes
            AND g.source_bitmap<>decode(repeat('00',:bitmap_bytes),'hex')
            AND CASE WHEN :unused_bits=0 THEN true ELSE
              get_byte(g.source_bitmap,octet_length(g.source_bitmap)-1)<(1<<(8-:unused_bits)) END),true)
          FROM {groups} g LEFT JOIN {dictionary} d USING(provider_group_global_id_128)
          LEFT JOIN {tokens} t ON t.tin_key=g.tin_key
    """),
            {
                "bitmap_bytes": contract.source_bitmap_bytes,
                "unused_bits": contract.source_bitmap_bytes * 8 - contract.source_shard_count,
            },
        )
    ).one()
    expected = (
        contract.provider_group_count,
        contract.provider_group_count,
        contract.matched_ein_count,
        contract.missing_count,
        contract.malformed_count,
        contract.unsupported_type_count,
        count,
        True,
    )
    if tuple(summary) != expected:
        raise RuntimeError("PTG V4 provider-group tax identity changed")
    await verify_digest(session, tokens, groups, contract)
    if progress_callback is not None:
        progress_callback("validated_dictionary_rows", count + contract.provider_group_count)


def _v4_tax_manifest_values(
    *,
    snapshot_key: int,
    contract: _V4TaxIdentityContract,
) -> Mapping[str, Any]:
    """Build exact database manifest values from the validated contract."""
    return {
        "snapshot_key": int(snapshot_key),
        "contract": _V4_TAX_IDENTITY_MANIFEST_CONTRACT,
        "token_policy_id": contract.token_policy_id,
        "token_policy_descriptor_sha256": contract.token_policy_descriptor_sha256,
        "normalization_contract": _V4_TAX_NORMALIZATION_CONTRACT,
        "hmac_contract": _V4_TAX_HMAC_CONTRACT,
        "source_ordinal_contract": _V4_TAX_SOURCE_ORDINAL_CONTRACT,
        "source_ordinal_map": [dict(entry) for entry in contract.source_ordinal_map],
        "source_ordinal_map_digest": contract.source_ordinal_map_digest,
        "source_shard_count": contract.source_shard_count,
        "provider_group_count": contract.provider_group_count,
        "tax_identity_count": contract.tax_identity_count,
        "matched_ein_count": contract.matched_ein_count,
        "missing_count": contract.missing_count,
        "malformed_count": contract.malformed_count,
        "unsupported_type_count": contract.unsupported_type_count,
        "content_digest": contract.content_digest,
    }


async def _insert_v4_tax_manifest(
    session: Any,
    *,
    schema: str,
    expected_by_name: Mapping[str, Any],
) -> tuple[str, ...]:
    """Insert the manifest idempotently and return its stable column order."""
    active_db = publish_override("db", db)
    parameters_by_name = {
        **expected_by_name,
        "source_ordinal_map": json.dumps(
            expected_by_name["source_ordinal_map"],
            sort_keys=True,
            separators=(",", ":"),
        ),
    }
    columns = tuple(expected_by_name)
    value_expressions = tuple(
        ("CAST(:source_ordinal_map AS jsonb)" if column == "source_ordinal_map" else f":{column}") for column in columns
    )
    await session.execute(
        active_db.text(
            f"""
            INSERT INTO {schema}.ptg2_provider_tax_identity_manifest
                ({", ".join(columns)})
            VALUES
                ({", ".join(value_expressions)})
            ON CONFLICT DO NOTHING
            """
        ),
        parameters_by_name,
    )
    return columns


async def _stored_v4_tax_manifest(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    columns: tuple[str, ...],
) -> Mapping[str, Any]:
    """Read the immutable manifest through the same canonical column order."""
    active_db = publish_override("db", db)
    stored_result = await session.execute(
        active_db.text(
            f"""
            SELECT {", ".join(columns[1:])}
              FROM {schema}.ptg2_provider_tax_identity_manifest
             WHERE snapshot_key = :snapshot_key
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    return dict(zip(columns[1:], stored_result.one(), strict=False))


async def _publish_v4_tax_identity_manifest(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    contract: _V4TaxIdentityContract,
) -> Mapping[str, Any]:
    """Publish and re-read the immutable manifest before any child rows."""
    manifest_values_fn = publish_override("_v4_tax_manifest_values", _v4_tax_manifest_values)
    insert_manifest = publish_override("_insert_v4_tax_manifest", _insert_v4_tax_manifest)
    stored_manifest = publish_override("_stored_v4_tax_manifest", _stored_v4_tax_manifest)
    expected_by_name = manifest_values_fn(
        snapshot_key=snapshot_key,
        contract=contract,
    )
    columns = await insert_manifest(
        session,
        schema=schema,
        expected_by_name=expected_by_name,
    )
    stored_by_name = await stored_manifest(
        session,
        schema=schema,
        snapshot_key=snapshot_key,
        columns=columns,
    )
    for name, expected in expected_by_name.items():
        if name == "snapshot_key":
            continue
        observed = stored_by_name[name]
        if isinstance(expected, bytes):
            is_matching = hmac.compare_digest(bytes(observed), expected)
        else:
            is_matching = observed == expected
        if not is_matching:
            raise RuntimeError("PTG V4 tax identity manifest replay changed")
    return {
        name: (manifest_value.hex() if isinstance(manifest_value, bytes) else manifest_value)
        for name, manifest_value in expected_by_name.items()
    }


async def _publish_v4_tax_group_ranges(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    stage_table: str,
    expected_count: int,
    progress_callback: Callable[[str, int], None] | None,
    build_token: str,
    heartbeat_callback: Callable[[], None] | None = None,
) -> None:
    """Attach a complete indexed provider-group candidate in the caller transaction."""
    if not build_token:
        raise RuntimeError("PTG tax candidate requires its build token")
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    copy_candidate = publish_override("copy_snapshot_candidate", copy_snapshot_candidate)
    await await_statement(
        copy_candidate(
            session,
            schema_name=schema[1:-1].replace('""', '"'),
            table="ptg2_provider_group_tax_identity",
            snapshot_key=snapshot_key,
            build_token=build_token,
            stage_table=stage_table,
            columns=("provider_group_global_id_128", "tax_identity_state", "tin_key", "source_bitmap"),
            expected_count=expected_count,
        ),
        heartbeat_callback=heartbeat_callback,
    )
    if progress_callback is not None:
        progress_callback("published_dictionary_rows", expected_count)
