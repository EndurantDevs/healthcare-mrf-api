# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory SQLAlchemy and SQL upsert expressions for source metadata and address keys."""

from __future__ import annotations

from typing import Any

from sqlalchemy import and_, case, func, literal, or_
from sqlalchemy.dialects.postgresql import JSONB

from db.models import (
    ProviderDirectoryAPIEndpoint,
    ProviderDirectoryCanonicalResource,
    ProviderDirectoryLocation,
    ProviderDirectorySource,
)
from process import provider_directory_kaiser as kaiser
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.provider_directory_fhir_root_policy import POLICY_PENDING_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_PENDING
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    REVIEWED_ROOT_POLICY_VERSION,
    ordinary_reviewed_generation_reset_expression,
    ordinary_reviewed_generation_reset_sql,
)
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
)
from process.provider_directory_fhir_subset_activation_contract import (
    ACTIVATION_METADATA_KEY_V2 as REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
)
from process.provider_directory_fhir_subset_activation_contract import (
    VERIFIED_STATUS as REVIEWED_SUBSET_VERIFIED_STATUS,
)

__all__ = (
    "PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS",
    "PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS",
    "PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS",
    "_effective_update_expression",
    "_effective_update_sql",
    "_location_address_key_update_expression",
    "_location_address_key_update_sql",
    "_ordinary_partition_generation_reset_expression",
    "_ordinary_partition_generation_reset_sql",
    "_pending_policy_generation_reset_expression",
    "_pending_policy_generation_reset_sql",
    "_preserved_source_activation_expression",
    "_preserved_source_activation_sql",
    "_preserved_source_reviewed_root_policy_expression",
    "_preserved_source_reviewed_root_policy_sql",
    "_should_preserve_null_location_address_key",
    "_source_generation_metadata_without_state_expression",
    "_source_generation_metadata_without_state_sql",
    "_source_metadata_update_expression",
    "_source_metadata_update_sql",
)


PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS = frozenset({"last_seen_run_id", "observed_at", "updated_at"})

PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS = frozenset(
    {
        "last_probe_status",
        "last_probe_status_code",
        "last_probe_error",
        "last_probe_run_id",
        "last_probed_at",
    }
)

PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS = (
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
)


def _should_preserve_null_location_address_key(table) -> bool:
    return table.name == monolith_override("ProviderDirectoryLocation", ProviderDirectoryLocation).__tablename__


def _location_address_key_update_expression(table, excluded):
    or_fn = monolith_override("or_", or_)
    case_fn = monolith_override("case", case)
    raw_address_changed = or_fn(
        *(
            getattr(table.c, column).is_distinct_from(getattr(excluded, column))
            for column in monolith_override(
                "PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS",
                PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS,
            )
        )
    )
    return case_fn(
        (excluded.address_key.isnot(None), excluded.address_key),
        (raw_address_changed, None),
        else_=table.c.address_key,
    )


def _location_address_key_update_sql(
    *,
    target_prefix: str,
    incoming_prefix: str,
) -> str:
    raw_address_changed = " OR ".join(
        f"{target_prefix}.{monolith_attr('_q')(column)} IS DISTINCT FROM {incoming_prefix}.{monolith_attr('_q')(column)}"
        for column in monolith_override(
            "PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS",
            PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS,
        )
    )
    address_key = monolith_attr("_q")("address_key")
    return (
        f"CASE "
        f"WHEN {incoming_prefix}.{address_key} IS NOT NULL THEN {incoming_prefix}.{address_key} "
        f"WHEN {raw_address_changed} THEN NULL "
        f"ELSE {target_prefix}.{address_key} "
        f"END"
    )


def _preserved_source_activation_expression(
    target_metadata: Any,
    merged_metadata: Any,
) -> Any:
    """Keep an existing sealed activation marker across catalog upserts."""

    literal_fn = monolith_override("literal", literal)
    sql_func = monolith_override("func", func)
    case_fn = monolith_override("case", case)
    activation_key = monolith_override(
        "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY
    )
    activation_key_v2 = monolith_override(
        "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2
    )
    root_policy_key = monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
    activation_marker = target_metadata.op("->")(literal_fn(activation_key))
    activation_marker_v2 = target_metadata.op("->")(literal_fn(activation_key_v2))
    root_policy = target_metadata.op("->")(literal_fn(root_policy_key))
    preserved_activation = sql_func.jsonb_build_object(
        literal_fn("provider_directory_candidate_status"),
        literal_fn(monolith_override("REVIEWED_SUBSET_VERIFIED_STATUS", REVIEWED_SUBSET_VERIFIED_STATUS)),
        literal_fn(activation_key),
        activation_marker,
    )
    preserved_activation_v2 = sql_func.jsonb_build_object(
        literal_fn("provider_directory_candidate_status"),
        literal_fn(
            monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)
        ),
        literal_fn(root_policy_key),
        root_policy,
        literal_fn(activation_key_v2),
        activation_marker_v2,
    )
    return case_fn(
        (
            sql_func.jsonb_typeof(activation_marker) == literal_fn("object"),
            merged_metadata.op("-")(literal_fn(root_policy_key))
            .op("-")(literal_fn(activation_key_v2))
            .op("||")(preserved_activation),
        ),
        (
            sql_func.jsonb_typeof(activation_marker_v2) == literal_fn("object"),
            merged_metadata.op("-")(literal_fn(activation_key)).op("||")(preserved_activation_v2),
        ),
        else_=merged_metadata,
    )


def _preserved_source_activation_sql(
    target_metadata: str,
    merged_metadata: str,
) -> str:
    """Render COPY-upsert parity for sealed activation preservation."""

    activation_key = monolith_override(
        "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY
    )
    activation_key_v2 = monolith_override(
        "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2
    )
    root_policy_key = monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
    return (
        "CASE WHEN pg_catalog.jsonb_typeof("
        f"{target_metadata} -> '{activation_key}') = 'object' "
        f"THEN (({merged_metadata}) - "
        f"'{root_policy_key}' - '{activation_key_v2}') || "
        "pg_catalog.jsonb_build_object("
        "'provider_directory_candidate_status', "
        f"'{monolith_override('REVIEWED_SUBSET_VERIFIED_STATUS', REVIEWED_SUBSET_VERIFIED_STATUS)}', "
        f"'{activation_key}', {target_metadata} -> '{activation_key}') "
        "WHEN pg_catalog.jsonb_typeof("
        f"{target_metadata} -> '{activation_key_v2}') = 'object' "
        f"THEN (({merged_metadata}) - '{activation_key}') || "
        "pg_catalog.jsonb_build_object("
        "'provider_directory_candidate_status', "
        f"'{monolith_override('PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED', PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)}', "
        f"'{root_policy_key}', {target_metadata} -> '{root_policy_key}', "
        f"'{activation_key_v2}', {target_metadata} -> '{activation_key_v2}') "
        f"ELSE {merged_metadata} END"
    )


def _preserved_source_reviewed_root_policy_expression(
    target_metadata: Any,
    merged_metadata: Any,
) -> Any:
    """Keep the audited campaign policy across catalog upserts."""

    literal_fn = monolith_override("literal", literal)
    sql_func = monolith_override("func", func)
    case_fn = monolith_override("case", case)
    and_fn = monolith_override("and_", and_)
    policy_key = monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
    policy = target_metadata.op("->")(literal_fn(policy_key))
    candidate_status = target_metadata.op("->>")(literal_fn("provider_directory_candidate_status"))
    preserved_policy = sql_func.jsonb_build_object(literal_fn(policy_key), policy)
    preserved_policy_and_status = sql_func.jsonb_build_object(
        literal_fn(policy_key),
        policy,
        literal_fn("provider_directory_candidate_status"),
        candidate_status,
    )
    has_policy = sql_func.jsonb_typeof(policy) == literal_fn("object")
    return case_fn(
        (
            and_fn(
                has_policy,
                candidate_status.in_(
                    (
                        literal_fn(
                            monolith_override(
                                "PROVIDER_DIRECTORY_ROOT_POLICY_PENDING", PROVIDER_DIRECTORY_ROOT_POLICY_PENDING
                            )
                        ),
                        literal_fn(
                            monolith_override(
                                "PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED
                            )
                        ),
                    )
                ),
            ),
            merged_metadata.op("||")(preserved_policy_and_status),
        ),
        (has_policy, merged_metadata.op("||")(preserved_policy)),
        else_=merged_metadata,
    )


def _preserved_source_reviewed_root_policy_sql(
    target_metadata: str,
    merged_metadata: str,
) -> str:
    """Render COPY-upsert parity for campaign-policy preservation."""

    policy_key = monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
    status_key = "provider_directory_candidate_status"
    policy = f"{target_metadata} -> '{policy_key}'"
    status = f"{target_metadata} ->> '{status_key}'"
    preserved_policy = f"pg_catalog.jsonb_build_object('{policy_key}', {policy})"
    preserved_policy_and_status = f"pg_catalog.jsonb_build_object('{policy_key}', {policy}, '{status_key}', {status})"
    return (
        "CASE WHEN pg_catalog.jsonb_typeof("
        f"{policy}) = 'object' AND {status} IN ("
        f"'{monolith_override('PROVIDER_DIRECTORY_ROOT_POLICY_PENDING', PROVIDER_DIRECTORY_ROOT_POLICY_PENDING)}', "
        f"'{monolith_override('PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED', PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)}') "
        f"THEN ({merged_metadata}) || {preserved_policy_and_status} "
        "WHEN pg_catalog.jsonb_typeof("
        f"{policy}) = 'object' "
        f"THEN ({merged_metadata}) || {preserved_policy} "
        f"ELSE {merged_metadata} END"
    )


def _pending_policy_generation_reset_expression(
    target_metadata: Any,
    incoming_metadata: Any,
) -> Any:
    """Recognize one explicit unactivated policy-two to policy-one reset."""

    literal_fn = monolith_override("literal", literal)
    sql_func = monolith_override("func", func)
    and_fn = monolith_override("and_", and_)
    campaign_key = literal_fn(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"))
    status_key = literal_fn("provider_directory_candidate_status")
    policy_key = literal_fn(monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY))
    pending_status = literal_fn(
        monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_PENDING", PROVIDER_DIRECTORY_ROOT_POLICY_PENDING)
    )
    activation_key = literal_fn(
        monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY)
    )
    activation_key_v2 = literal_fn(
        monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2)
    )
    target_campaign = target_metadata.op("->>")(campaign_key)
    incoming_campaign = incoming_metadata.op("->>")(campaign_key)

    def _policy(required_root_count: int) -> Any:
        return sql_func.jsonb_build_object(
            literal_fn("policy_version"),
            literal_fn(monolith_override("REVIEWED_ROOT_POLICY_VERSION", REVIEWED_ROOT_POLICY_VERSION)),
            literal_fn("required_root_count"),
            literal_fn(required_root_count),
        )

    return and_fn(
        sql_func.nullif(target_campaign, literal_fn("")).isnot(None),
        sql_func.nullif(incoming_campaign, literal_fn("")).isnot(None),
        incoming_campaign.is_distinct_from(target_campaign),
        target_metadata.op("->>")(status_key) == pending_status,
        target_metadata.op("->")(policy_key) == _policy(2),
        incoming_metadata.op("->>")(status_key) == pending_status,
        incoming_metadata.op("->")(policy_key) == _policy(1),
        target_metadata.op("?")(activation_key) == literal_fn(False),
        target_metadata.op("?")(activation_key_v2) == literal_fn(False),
        incoming_metadata.op("?")(activation_key) == literal_fn(False),
        incoming_metadata.op("?")(activation_key_v2) == literal_fn(False),
    )


def _pending_policy_generation_reset_sql(
    target_metadata: str,
    incoming_metadata: str,
) -> str:
    """Render COPY-upsert parity for the closed pending reset."""

    campaign_key = monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")
    status_key = "provider_directory_candidate_status"
    policy_key = monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
    activation_key = monolith_override(
        "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY
    )
    activation_key_v2 = monolith_override(
        "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2
    )

    def _policy(required_root_count: int) -> str:
        return (
            "pg_catalog.jsonb_build_object("
            f"'policy_version', '{monolith_override('REVIEWED_ROOT_POLICY_VERSION', REVIEWED_ROOT_POLICY_VERSION)}', "
            f"'required_root_count', {required_root_count})"
        )

    return (
        f"NULLIF({target_metadata} ->> '{campaign_key}', '') IS NOT NULL "
        f"AND NULLIF({incoming_metadata} ->> '{campaign_key}', '') "
        "IS NOT NULL "
        f"AND {incoming_metadata} ->> '{campaign_key}' IS DISTINCT FROM "
        f"{target_metadata} ->> '{campaign_key}' "
        f"AND {target_metadata} ->> '{status_key}' = "
        f"'{monolith_override('PROVIDER_DIRECTORY_ROOT_POLICY_PENDING', PROVIDER_DIRECTORY_ROOT_POLICY_PENDING)}' "
        f"AND {target_metadata} -> '{policy_key}' = {_policy(2)} "
        f"AND {incoming_metadata} ->> '{status_key}' = "
        f"'{monolith_override('PROVIDER_DIRECTORY_ROOT_POLICY_PENDING', PROVIDER_DIRECTORY_ROOT_POLICY_PENDING)}' "
        f"AND {incoming_metadata} -> '{policy_key}' = {_policy(1)} "
        f"AND NOT ({target_metadata} ? '{activation_key}') "
        f"AND NOT ({target_metadata} ? '{activation_key_v2}') "
        f"AND NOT ({incoming_metadata} ? '{activation_key}') "
        f"AND NOT ({incoming_metadata} ? '{activation_key_v2}')"
    )


def _ordinary_partition_generation_reset_expression(
    target_metadata: Any,
    incoming_metadata: Any,
) -> Any:
    """Retire legacy reviewed twin-root profiles without changing transport."""

    return monolith_override(
        "ordinary_reviewed_generation_reset_expression", ordinary_reviewed_generation_reset_expression
    )(monolith_module(), target_metadata, incoming_metadata)


def _ordinary_partition_generation_reset_sql(
    target_metadata: str,
    incoming_metadata: str,
) -> str:
    """Render COPY-upsert parity for legacy reviewed twin-root resets."""

    return monolith_override("ordinary_reviewed_generation_reset_sql", ordinary_reviewed_generation_reset_sql)(
        monolith_module(), target_metadata, incoming_metadata
    )


def _source_generation_metadata_without_state_expression(metadata: Any) -> Any:
    """Remove only mutable reviewed-generation state before a closed reset."""

    literal_fn = monolith_override("literal", literal)
    return (
        metadata.op("-")(literal_fn("provider_directory_candidate_status"))
        .op("-")(literal_fn(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY")))
        .op("-")(literal_fn(monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)))
        .op("-")(
            literal_fn(
                monolith_override("REVIEWED_SUBSET_ACTIVATION_METADATA_KEY", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY)
            )
        )
        .op("-")(
            literal_fn(
                monolith_override(
                    "REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2", REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2
                )
            )
        )
    )


def _source_generation_metadata_without_state_sql(metadata: str) -> str:
    """Render the reviewed-generation state scrub for COPY upserts."""

    return (
        f"(({metadata}) - 'provider_directory_candidate_status' "
        f"- '{monolith_attr('PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY')}' "
        f"- '{monolith_override('REVIEWED_ROOT_POLICY_METADATA_KEY', REVIEWED_ROOT_POLICY_METADATA_KEY)}' "
        f"- '{monolith_override('REVIEWED_SUBSET_ACTIVATION_METADATA_KEY', REVIEWED_SUBSET_ACTIVATION_METADATA_KEY)}' "
        f"- '{monolith_override('REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2', REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2)}')"
    )


def _source_metadata_update_expression(table, excluded_value):
    sql_func = monolith_override("func", func)
    jsonb_type = monolith_override("JSONB", JSONB)
    or_fn = monolith_override("or_", or_)
    case_fn = monolith_override("case", case)
    literal_fn = monolith_override("literal", literal)
    target_metadata = sql_func.coalesce(table.c.metadata_json.cast(jsonb_type), sql_func.jsonb_build_object())
    incoming_metadata = sql_func.coalesce(excluded_value.cast(jsonb_type), sql_func.jsonb_build_object())
    ordinary_reset_fn = monolith_override(
        "_ordinary_partition_generation_reset_expression", _ordinary_partition_generation_reset_expression
    )
    generation_reset = or_fn(
        monolith_override("_pending_policy_generation_reset_expression", _pending_policy_generation_reset_expression)(
            target_metadata, incoming_metadata
        ),
        ordinary_reset_fn(target_metadata, incoming_metadata),
    )
    retired_replay = ordinary_reset_fn(incoming_metadata, target_metadata)
    policy_preserved_metadata = monolith_override(
        "_preserved_source_reviewed_root_policy_expression", _preserved_source_reviewed_root_policy_expression
    )(target_metadata, target_metadata.op("||")(incoming_metadata))
    preserved_metadata = monolith_override(
        "_preserved_source_activation_expression", _preserved_source_activation_expression
    )(target_metadata, policy_preserved_metadata)
    effective_metadata = case_fn(
        (
            generation_reset,
            monolith_override(
                "_source_generation_metadata_without_state_expression",
                _source_generation_metadata_without_state_expression,
            )(target_metadata).op("||")(incoming_metadata),
        ),
        else_=preserved_metadata,
    )
    update = case_fn(
        (
            sql_func.coalesce(
                incoming_metadata.op("->>")(literal_fn("provider_directory_acquisition_enabled")),
                literal_fn("false"),
            )
            == literal_fn("true"),
            effective_metadata.op("-")(literal_fn("provider_directory_acquisition_blocked_reason")),
        ),
        else_=effective_metadata,
    )
    return monolith_override("kaiser", kaiser).retired_metadata_expression(
        target_metadata, incoming_metadata, case_fn((retired_replay, target_metadata), else_=update)
    )


def _effective_update_expression(table, statement, column: str):
    excluded_value = getattr(statement.excluded, column)
    case_fn = monolith_override("case", case)
    sql_func = monolith_override("func", func)
    if (
        table.name
        == monolith_override("ProviderDirectoryCanonicalResource", ProviderDirectoryCanonicalResource).__tablename__
        and column == "payload_json"
    ):
        return case_fn(
            (excluded_value.isnot(None), excluded_value),
            (table.c.payload_hash.is_distinct_from(statement.excluded.payload_hash), None),
            else_=table.c.payload_json,
        )
    if (
        table.name
        == monolith_override("ProviderDirectoryCanonicalResource", ProviderDirectoryCanonicalResource).__tablename__
        and column == "first_seen_run_id"
    ):
        return sql_func.coalesce(table.c.first_seen_run_id, excluded_value)
    if table.name == monolith_override(
        "ProviderDirectoryAPIEndpoint", ProviderDirectoryAPIEndpoint
    ).__tablename__ and column in {"first_seen_at", "created_at"}:
        return sql_func.coalesce(getattr(table.c, column), excluded_value)
    if (
        table.name == monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
        and column == "endpoint_id"
    ):
        return monolith_override("kaiser", kaiser).retired_endpoint_expression(table, statement.excluded)
    if (
        table.name == monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
        and column == "metadata_json"
    ):
        return monolith_override("_source_metadata_update_expression", _source_metadata_update_expression)(
            table, excluded_value
        )
    if table.name == monolith_override(
        "ProviderDirectorySource", ProviderDirectorySource
    ).__tablename__ and column in monolith_override(
        "PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS", PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS
    ):
        return case_fn(
            (statement.excluded.last_probe_status.is_(None), getattr(table.c, column)),
            else_=excluded_value,
        )
    if column == "address_key" and monolith_override(
        "_should_preserve_null_location_address_key", _should_preserve_null_location_address_key
    )(table):
        return monolith_override("_location_address_key_update_expression", _location_address_key_update_expression)(
            table, statement.excluded
        )
    return excluded_value


def _source_metadata_update_sql(
    column: str,
    *,
    target_prefix: str,
    incoming_prefix: str,
) -> str:
    quoted = monolith_attr("_q")(column)
    target_metadata = f"COALESCE({target_prefix}.{quoted}::jsonb, '{{}}'::jsonb)"
    incoming_metadata = f"COALESCE({incoming_prefix}.{quoted}::jsonb, '{{}}'::jsonb)"
    merged_metadata = f"{target_metadata} || {incoming_metadata}"
    policy_preserved_metadata = monolith_override(
        "_preserved_source_reviewed_root_policy_sql", _preserved_source_reviewed_root_policy_sql
    )(
        target_metadata,
        merged_metadata,
    )
    preserved_metadata = monolith_override("_preserved_source_activation_sql", _preserved_source_activation_sql)(
        target_metadata,
        policy_preserved_metadata,
    )
    retired_replay = monolith_override(
        "_ordinary_partition_generation_reset_sql", _ordinary_partition_generation_reset_sql
    )(incoming_metadata, target_metadata)
    generation_reset = (
        f"({monolith_override('_pending_policy_generation_reset_sql', _pending_policy_generation_reset_sql)(target_metadata, incoming_metadata)}) "
        "OR ("
        f"{monolith_override('_ordinary_partition_generation_reset_sql', _ordinary_partition_generation_reset_sql)(target_metadata, incoming_metadata)})"
    )
    effective_metadata = (
        f"CASE WHEN {generation_reset} "
        f"THEN {monolith_override('_source_generation_metadata_without_state_sql', _source_generation_metadata_without_state_sql)(target_metadata)} "
        f"|| {incoming_metadata} ELSE {preserved_metadata} END"
    )
    return monolith_override("kaiser", kaiser).retired_metadata_sql(
        target_metadata,
        incoming_metadata,
        (
            f"CASE WHEN ({retired_replay}) THEN {target_metadata} "
            "ELSE CASE WHEN COALESCE("
            f"{incoming_prefix}.{quoted}::jsonb ->> "
            "'provider_directory_acquisition_enabled', 'false') = 'true' "
            f"THEN ({effective_metadata}) - "
            "'provider_directory_acquisition_blocked_reason' "
            f"ELSE {effective_metadata} END END"
        ),
    )


def _effective_update_sql(table, column: str, *, target_prefix: str, incoming_prefix: str) -> str:
    quote = monolith_attr("_q")
    canonical_table = monolith_override(
        "ProviderDirectoryCanonicalResource", ProviderDirectoryCanonicalResource
    ).__tablename__
    if table.name == canonical_table and column == "payload_json":
        payload_json, payload_hash = quote("payload_json"), quote("payload_hash")
        return (
            f"CASE WHEN {incoming_prefix}.{payload_json} IS NOT NULL THEN {incoming_prefix}.{payload_json} "
            f"WHEN {target_prefix}.{payload_hash} IS DISTINCT FROM {incoming_prefix}.{payload_hash} THEN NULL "
            f"ELSE {target_prefix}.{payload_json} END"
        )
    if table.name == canonical_table and column == "first_seen_run_id":
        return f"COALESCE({target_prefix}.{quote(column)}, {incoming_prefix}.{quote(column)})"
    if table.name == monolith_override(
        "ProviderDirectoryAPIEndpoint", ProviderDirectoryAPIEndpoint
    ).__tablename__ and column in {"first_seen_at", "created_at"}:
        return f"COALESCE({target_prefix}.{quote(column)}, {incoming_prefix}.{quote(column)})"
    source_table = monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
    if table.name == source_table and column == "endpoint_id":
        return monolith_override("kaiser", kaiser).retired_endpoint_sql(target_prefix, incoming_prefix)
    if table.name == source_table and column == "metadata_json":
        return monolith_override("_source_metadata_update_sql", _source_metadata_update_sql)(
            column, target_prefix=target_prefix, incoming_prefix=incoming_prefix
        )
    if table.name == source_table and column in monolith_override(
        "PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS", PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS
    ):
        quoted, probe_status = quote(column), quote("last_probe_status")
        return f"CASE WHEN {incoming_prefix}.{probe_status} IS NULL THEN {target_prefix}.{quoted} ELSE {incoming_prefix}.{quoted} END"
    if column == "address_key" and monolith_override(
        "_should_preserve_null_location_address_key", _should_preserve_null_location_address_key
    )(table):
        return monolith_override("_location_address_key_update_sql", _location_address_key_update_sql)(
            target_prefix=target_prefix, incoming_prefix=incoming_prefix
        )
    return f"{incoming_prefix}.{quote(column)}"
