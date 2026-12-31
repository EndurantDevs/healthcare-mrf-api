# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""One request's exact canonical network and immutable address relation."""

import hashlib
import json
import os
import re
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from typing import Any
from urllib.parse import parse_qs
from uuid import UUID

import asyncpg
from sanic.exceptions import Forbidden, InvalidUsage, SanicException, ServiceUnavailable
from sqlalchemy import BigInteger, Boolean, MetaData, String, all_, any_, bindparam, cast, func, or_, select, text
from sqlalchemy.dialects.postgresql import ARRAY, INTEGER, JSONB
from sqlalchemy.exc import DBAPIError
from sqlalchemy.sql import visitors
from sqlalchemy.sql.elements import TextClause

from db.models import EntityAddressUnified
from process.registry_catalog_policy import RegistryOrganizationVisibility
from process.registry_effective_network_catalog import (
    apply_effective_catalog_sql,
    current_catalog_networks_sql,
    current_catalog_records_sql,
    effective_catalog_networks_sql,
    effective_catalog_read_scope,
    effective_catalog_sql,
)

_SCOPE = ContextVar("canonical_network_address_scope", default=None)


@dataclass(frozen=True)
class NetworkAddressReadScope:
    manifest: object
    network_ids: tuple[int, ...] | None
    address_relation: object
    access_scope_sha256: str | None = None
    excluded_network_ids: tuple[int, ...] | None = None
    address_predicate_sql: str | None = None
    organization_policy: RegistryOrganizationVisibility | None = None
    legacy_checksums: tuple[int, ...] | None = None
    flat_physical_table: object | None = None
    flat_physical_predicate: object | None = None
    provider_only: Any = None
    standard_network_ids: tuple[int, ...] | None = None
    custom_scope: Any = None

    @property
    def effective_standard_network_ids(self) -> tuple[int, ...] | None:
        """Return only standard canonical network IDs (<=1.5B); empty tuple for custom-only."""
        if self.network_ids is None:
            return None
        if self.standard_network_ids is not None:
            return self.standard_network_ids
        return self.network_ids

    @property
    def has_custom_networks(self) -> bool:
        """Whether any selected canonical network is a client-managed custom network (>1.5B)."""
        return bool(self.custom_scope is not None and self.custom_scope.is_selected)

    @property
    def is_custom_only(self) -> bool:
        """Whether selected canonical networks consist exclusively of custom networks (>1.5B)."""
        return self.network_ids is not None and not self.effective_standard_network_ids and self.has_custom_networks

    @property
    def is_mixed_custom(self) -> bool:
        """Whether selected networks combine standard (<=1.5B) and custom (>1.5B) networks."""
        return bool(self.effective_standard_network_ids) and self.has_custom_networks

    @property
    def has_unfiltered_custom(self) -> bool:
        """Whether an unfiltered owner request carries active custom networks."""
        return bool(self.custom_scope is not None and self.custom_scope.is_unfiltered_owner)

    @property
    def is_compact_network_selection(self) -> bool:
        """Whether the address relation filters compact office edges by canonical network ID."""
        return (
            bool(self.effective_standard_network_ids)
            and self.legacy_checksums is None
            and self.manifest.compact_layout is not None
        )

    @property
    def has_provider_only(self) -> bool:
        """Whether any selected canonical network has provider-only NPI evidence."""
        return bool(self.provider_only is not None and self.provider_only.has_provider_only)

    @property
    def is_standard_pure_provider_only(self) -> bool:
        """Whether the selected standard networks (<=1.5B) are exclusively provider-only."""
        return bool(self.provider_only is not None and self.provider_only.is_pure_provider_only)

    @property
    def is_pure_provider_only(self) -> bool:
        """Whether all selected networks are exclusively provider-only (zero office edges and zero custom)."""
        return bool(
            self.provider_only is not None and self.provider_only.is_pure_provider_only and not self.has_custom_networks
        )

    @property
    def is_combined_provider_only(self) -> bool:
        """Whether selected standard networks combine office edges and provider-only NPIs."""
        return bool(self.provider_only is not None and self.provider_only.is_combined and not self.has_custom_networks)


def _provider_only_of(scope):
    return None if scope is None else getattr(scope, "provider_only", None)


def current_network_provider_only_scope():
    """Return the active provider-only scope classification when present."""
    return _provider_only_of(_SCOPE.get())


class _LegacyNetworkScopeMismatch(Forbidden):
    """The signed legacy subset differs from its authenticated canonical identities."""


def current_network_address_scope():
    """Return only the context bound by the trusted request integration."""
    return _SCOPE.get()


def _policy_record_table(alias):
    """Build the same policy columns from the request's native or legacy read relation."""
    from db.models.registry_approval import RegistryApprovedRecord
    from db.registry_schema import registry_schema

    records = current_catalog_records_sql()
    if records is None:
        return RegistryApprovedRecord.__table__.to_metadata(MetaData(), schema=registry_schema()).alias(alias)
    return (
        text("SELECT approved_revision,record_kind,record_key,record_json FROM " + records + " effective")
        .columns(approved_revision=BigInteger, record_kind=String, record_key=String, record_json=JSONB)
        .subquery(alias)
    )


def _policy_relation_sql():
    from db.registry_schema import registry_schema

    return current_catalog_records_sql() or 'ONLY "' + registry_schema() + '".registry_approved_record'


def _approved_network_clause(network_id, scope):
    """Use active effective identity at the pinned revision, without listing IDs."""
    if current_catalog_networks_sql() is not None:
        network = (
            text("SELECT * FROM " + current_catalog_networks_sql() + " policy")
            .columns(network_id=INTEGER, archived=Boolean, approved_revision=BigInteger)
            .subquery("policy_network")
        )
        return (
            select(1)
            .select_from(network)
            .where(
                network.c.network_id == network_id,
                network.c.archived.is_(False),
                network.c.approved_revision == scope.manifest.approved_custom_revision,
                network_id
                != all_(bindparam("_network_excluded_ids", list(scope.excluded_network_ids), type_=ARRAY(INTEGER))),
            )
            .exists()
        )
    network = _policy_record_table("policy_network")
    identity = cast(network_id, String)
    statement = (
        select(1)
        .select_from(network)
        .where(
            network.c.approved_revision == scope.manifest.approved_custom_revision,
            network.c.record_kind == "network",
            network.c.record_key == identity,
            network.c.record_json["archived"].as_boolean().is_(False),
            func.jsonb_typeof(network.c.record_json["network_id"]) == "number",
            network.c.record_json["network_id"].astext == identity,
            network_id
            != all_(bindparam("_network_excluded_ids", list(scope.excluded_network_ids), type_=ARRAY(INTEGER))),
        )
    )
    if current_catalog_records_sql() is None:
        statement = statement.with_hint(network, "ONLY", "postgresql")
    return statement.exists()


def _visible_membership_predicate():
    """Require an active approved canonical membership permitted by this policy."""
    if current_catalog_networks_sql() is not None:
        return f"""EXISTS(SELECT FROM unnest(canonical_network_ids) AS policy_ids(network_id)
          JOIN LATERAL (SELECT archived,approved_revision FROM {current_catalog_networks_sql()} selected
            WHERE selected.network_id=policy_ids.network_id OFFSET 0) policy_network ON true
          WHERE policy_network.approved_revision=:_network_approved_revision AND NOT policy_network.archived
            AND NOT policy_ids.network_id=ANY(CAST(:_network_excluded_ids AS integer[])))"""
    return f"""EXISTS (
      SELECT 1 FROM unnest(canonical_network_ids) AS policy_ids(network_id)
      JOIN {_policy_relation_sql()} policy_network
        ON policy_network.record_key=policy_ids.network_id::text
      WHERE policy_network.approved_revision=:_network_approved_revision
        AND policy_network.record_kind='network'
        AND policy_network.record_json->'archived'='false'::jsonb
        AND jsonb_typeof(policy_network.record_json->'network_id')='number'
        AND policy_network.record_json->>'network_id'=policy_ids.network_id::text
        AND NOT policy_ids.network_id=ANY(CAST(:_network_excluded_ids AS integer[])))"""


def _default_address_predicate():
    """Keep public imported offices; custom offices need permitted approved membership."""
    # Publisher masks do not restrict ordinary public contact facts.
    return "row_origin IN ('base','ptg_overlay') OR " + _visible_membership_predicate()


def scoped_address_insurance_predicate():
    """Use visible canonical membership for managed reads and legacy semantics otherwise."""
    scope = current_network_address_scope()
    if scope is None or scope.legacy_checksums is not None:
        return "NOT (plans_network_array @@ '0'::query_int)"
    if scope.network_ids is not None:
        if getattr(scope, "has_provider_only", False) or getattr(scope, "has_custom_networks", False):
            # Scoped PO/combined/custom relations already enforce authorized canonical network membership.
            return "TRUE"
        # The trusted scope already authorizes this exact approved selection.
        return "canonical_network_ids && CAST(:_canonical_network_ids AS INTEGER[])"
    return _visible_membership_predicate()


def scoped_address_aca_insurance_predicate():
    """Require the same visible office membership and an active approved ACA binding."""
    scope = current_network_address_scope()
    if scope is None or scope.legacy_checksums is not None:
        return "NOT (plans_network_array @@ '0'::query_int)"
    permitted = (
        "policy_ids.network_id=ANY(CAST(:_canonical_network_ids AS INTEGER[]))"
        if scope.network_ids is not None
        else "NOT policy_ids.network_id=ANY(CAST(:_network_excluded_ids AS INTEGER[]))"
    )
    revision = scope.manifest.approved_custom_revision
    return f"""EXISTS (
      SELECT 1 FROM unnest(canonical_network_ids) AS policy_ids(network_id)
      JOIN {_policy_relation_sql()} policy_network
        ON policy_network.record_key=policy_ids.network_id::text
      JOIN {_policy_relation_sql()} aca_binding
        ON aca_binding.record_json->>'network_id'=policy_ids.network_id::text
      WHERE policy_network.approved_revision={revision}
        AND policy_network.record_kind='network'
        AND policy_network.record_json->'archived'='false'::jsonb
        AND jsonb_typeof(policy_network.record_json->'network_id')='number'
        AND policy_network.record_json->>'network_id'=policy_ids.network_id::text
        AND aca_binding.approved_revision={revision} AND aca_binding.record_kind='network_binding'
        AND aca_binding.record_json->'archived'='false'::jsonb
        AND aca_binding.record_json->>'source_system'='aca'
        AND jsonb_typeof(aca_binding.record_json->'network_id')='number'
        AND jsonb_typeof(aca_binding.record_json->'source_scope_json'->'plan_id')='string'
        AND aca_binding.record_json->'source_scope_json'->>'plan_id'<>''
        AND jsonb_typeof(aca_binding.record_json->'source_scope_json'->'plan_year')='number'
        AND jsonb_typeof(aca_binding.record_json->'source_scope_json'->'issuer_id')='string'
        AND jsonb_typeof(aca_binding.record_json->'source_scope_json'->'state')='string'
        AND aca_binding.record_json->'source_scope_json'->>'state'<>''
        AND jsonb_typeof(aca_binding.record_json->'source_scope_json'->'checksum_network')='number'
        AND {permitted})"""


def scoped_aca_plan_clause(*, plan_id, year, issuer_id, state, checksum_network):
    """Match complete approved ACA plan coordinates in the pinned revision."""
    scope = current_network_address_scope()
    if scope is None:
        raise ValueError("network_address_scope_required")
    binding = _policy_record_table("approved_aca_binding")
    binding_record_json = binding.c.record_json
    source_scope = binding_record_json["source_scope_json"]
    network_id = binding_record_json["network_id"].astext.cast(INTEGER)
    network_clause = (
        network_id == any_(bindparam("_scoped_aca_network_ids", value=list(scope.network_ids), type_=ARRAY(INTEGER)))
        if scope.network_ids is not None
        else _approved_network_clause(network_id, scope)
    )
    return (
        select(1)
        .select_from(binding)
        .where(
            binding.c.approved_revision == scope.manifest.approved_custom_revision,
            binding.c.record_kind == "network_binding",
            binding_record_json["archived"].as_boolean().is_(False),
            binding_record_json["source_system"].astext == "aca",
            network_clause,
            source_scope["plan_id"].astext == plan_id,
            source_scope["plan_year"].astext.cast(INTEGER) == year,
            source_scope["issuer_id"].astext.cast(INTEGER) == issuer_id,
            source_scope["state"].astext == state,
            source_scope["checksum_network"].astext.cast(INTEGER) == checksum_network,
        )
        .exists()
    )


def _validate_network_scope_inputs(
    manifest, network_ids, access_scope_sha256, excluded_network_ids, organization_policy
):
    """Validate selectors and independent visibility before installing address scope."""
    from process.network_serving_read import PinnedNetworkServingManifest

    if type(manifest) is not PinnedNetworkServingManifest:
        raise ValueError("network_address_scope_invalid")
    if organization_policy is not None and type(organization_policy) is not RegistryOrganizationVisibility:
        raise ValueError("network_address_scope_invalid")
    if network_ids is None:
        from process.registry_network_catalog_read import _exclusions

        try:
            _exclusions(excluded_network_ids)
        except ValueError as error:
            raise ValueError("network_address_scope_invalid") from error
        if (
            type(manifest.approved_custom_revision) is not int
            or not 0 <= manifest.approved_custom_revision <= 9223372036854775807
        ):
            raise ValueError("network_address_scope_invalid")
        if access_scope_sha256 is None:
            raise ValueError("network_access_scope_invalid")
    elif (
        type(network_ids) is not tuple
        or not network_ids
        or len(network_ids) > 100
        or any(type(network_id) is not int or not 1 <= network_id <= 2147483647 for network_id in network_ids)
        or network_ids != tuple(sorted(set(network_ids)))
        or excluded_network_ids is not None
    ):
        raise ValueError("network_address_scope_invalid")
    if access_scope_sha256 is not None and (
        type(access_scope_sha256) is not str or re.fullmatch(r"[0-9a-f]{64}", access_scope_sha256) is None
    ):
        raise ValueError("network_access_scope_invalid")
    if manifest.schema_name != "network_candidate_" + UUID(manifest.candidate_id).hex:
        raise ValueError("network_address_scope_invalid")
    if manifest.compact_layout is not None:
        from process.network_compact_layout import CompactNetworkLayout

        if (
            type(manifest.compact_layout) is not CompactNetworkLayout
            or manifest.compact_layout.ref_map.schema_name != manifest.schema_name
            or manifest.compact_layout.base != manifest.address_relation
        ):
            raise ValueError("network_address_scope_invalid")


def _build_address_relation(manifest, network_ids, predicate_sql, legacy_checksums):
    """Build the exact pinned flat or compact relation before installing request scope."""
    if network_ids == () and legacy_checksums is None and predicate_sql is None:
        physical = EntityAddressUnified.__table__.to_metadata(MetaData(), schema=manifest.schema_name)
        relation = select(physical).where(text("FALSE")).subquery("entity_address_unified")
        return relation, None, None
    if manifest.compact_layout is not None:
        from api.network_compact_address import compact_address_selectable

        relation = compact_address_selectable(
            manifest.compact_layout,
            network_ids=None if legacy_checksums is not None else network_ids,
            visible_membership_sql="TRUE"
            if legacy_checksums is not None
            else (_visible_membership_predicate() if network_ids is None else None),
        )
        if legacy_checksums is not None:
            relation = (
                select(relation)
                .where(
                    relation.c.plans_network_array.op("&&")(
                        bindparam("_legacy_network_checksums", type_=ARRAY(INTEGER))
                    )
                )
                .subquery("entity_address_unified")
            )
        return relation, None, None
    physical = EntityAddressUnified.__table__.to_metadata(MetaData(), schema=manifest.schema_name)
    predicate = (
        text(predicate_sql)
        if predicate_sql is not None
        else physical.c.canonical_network_ids.op("&&")(bindparam("_canonical_network_ids", type_=ARRAY(INTEGER)))
    )
    if legacy_checksums is not None:
        predicate = physical.c.plans_network_array.op("&&")(
            bindparam("_legacy_network_checksums", type_=ARRAY(INTEGER))
        )
    relation = (
        select(physical).with_hint(physical, "ONLY", "postgresql").where(predicate).subquery("entity_address_unified")
    )
    return relation, physical, predicate


@contextmanager
def network_address_read_scope(
    manifest,
    network_ids,
    *,
    access_scope_sha256=None,
    excluded_network_ids=None,
    organization_policy=None,
    legacy_checksums=None,
    provider_only=None,
    custom_scope=None,
):
    """Keep SQL and hydration on the same pinned addresses and memberships."""
    _validate_network_scope_inputs(
        manifest, network_ids, access_scope_sha256, excluded_network_ids, organization_policy
    )
    if manifest.source_generations.get("fhir_catalog") is not None and current_catalog_records_sql() is None:
        raise ValueError("network_effective_catalog_scope_required")
    if legacy_checksums is not None and (
        network_ids is None
        or type(legacy_checksums) is not tuple
        or not 1 <= len(legacy_checksums) <= 50
        or any(type(checksum) is not int or not -2147483648 <= checksum <= 2147483647 for checksum in legacy_checksums)
        or legacy_checksums != tuple(sorted(set(legacy_checksums)))
    ):
        raise ValueError("network_legacy_scope_invalid")
    if provider_only is not None:
        from api.network_provider_only_scope import NetworkProviderOnlyScope

        if type(provider_only) is not NetworkProviderOnlyScope or network_ids is None or legacy_checksums is not None:
            raise ValueError("network_provider_only_scope_invalid")
    from api.custom_network_read_scope import partition_network_ids

    effective_standard_ids = partition_network_ids(network_ids)[0] if network_ids is not None else None
    predicate_sql = _default_address_predicate() if network_ids is None else None
    relation, flat_table, flat_pred = _build_address_relation(
        manifest, effective_standard_ids, predicate_sql, legacy_checksums
    )
    token = _SCOPE.set(
        NetworkAddressReadScope(
            manifest,
            network_ids,
            relation,
            access_scope_sha256,
            excluded_network_ids,
            predicate_sql,
            organization_policy,
            legacy_checksums,
            flat_table,
            flat_pred,
            provider_only,
            effective_standard_ids,
            custom_scope,
        )
    )
    try:
        yield _SCOPE.get()
    finally:
        _SCOPE.reset(token)


@asynccontextmanager
async def network_address_read_session_scope(
    session,
    manifest,
    network_ids,
    *,
    access_scope_sha256=None,
    excluded_network_ids=None,
    organization_policy=None,
    legacy_checksums=None,
):
    """Authenticate control pins and guard actual buffered reads on the original Reader."""
    from api.network_read_execution import _read_driver
    from process.network_approved_membership_source import pin_api_retained_approved_membership_source

    transaction = session.get_transaction()
    try:
        driver = await _read_driver(session)
        _approved, approved_relation = await pin_api_retained_approved_membership_source(driver, manifest)
    except (ValueError, TypeError, KeyError) as error:
        raise ServiceUnavailable(
            "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
        ) from error
    async with _bound_address_read_session_scope(
        session,
        transaction,
        driver,
        manifest,
        approved_relation,
        network_ids,
        access_scope_sha256=access_scope_sha256,
        excluded_network_ids=excluded_network_ids,
        organization_policy=organization_policy,
        legacy_checksums=legacy_checksums,
    ) as scope:
        yield scope


async def _resolve_session_scope_extensions(
    driver, manifest, approved_relation, networks, network_ids, scope_options_by_name
):
    from api.custom_network_read_scope import partition_network_ids, resolve_custom_network_read_scope

    options = dict(scope_options_by_name)
    office_only = bool(options.pop("office_only", False))
    custom_client_id = options.pop("custom_client_id", None)
    pinned_custom_versions = options.pop("pinned_custom_versions", None)
    client_custom_revision = options.pop("client_custom_revision", None)
    standard_ids, custom_ids = partition_network_ids(network_ids) if network_ids is not None else (None, ())
    custom_scope = await resolve_custom_network_read_scope(
        driver,
        manifest,
        client_id=custom_client_id,
        requested_custom_ids=custom_ids,
        pinned_versions=pinned_custom_versions,
        client_revision=client_custom_revision,
        unfiltered=(network_ids is None),
        excluded_network_ids=options.get("excluded_network_ids") or (),
    )
    if custom_scope is not None:
        options["custom_scope"] = custom_scope
    provider_only = None if office_only else options.get("provider_only")
    if office_only:
        options["provider_only"] = None
    if not office_only and provider_only is None and bool(standard_ids) and options.get("legacy_checksums") is None:
        from api.network_provider_only_scope import resolve_network_provider_only_scope

        runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
        provider_only = await resolve_network_provider_only_scope(
            driver,
            manifest,
            standard_ids,
            runtime_schema=runtime_schema,
            networks_sql=networks,
            approved_schema=approved_relation.schema_name,
            excluded_network_ids=options.get("excluded_network_ids"),
        )
        if provider_only is not None:
            options["provider_only"] = provider_only
    return options


@asynccontextmanager
async def _bound_address_read_session_scope(
    session, transaction, driver, manifest, approved_relation, network_ids, **scope_options_by_name
):
    """Keep filtering and legacy scope checks in the selected generation's transaction."""
    if session.get_transaction() is not transaction or transaction is None:
        raise ServiceUnavailable(
            "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
        )
    catalog_records = await effective_catalog_sql(driver, manifest, approved_relation.schema_name)
    networks = await effective_catalog_networks_sql(driver, manifest, approved_relation.schema_name)
    resolved_options = await _resolve_session_scope_extensions(
        driver, manifest, approved_relation, networks, network_ids, scope_options_by_name
    )
    with (
        effective_catalog_read_scope(catalog_records, networks),
        network_address_read_scope(manifest, network_ids, **resolved_options) as scope,
    ):
        if scope.legacy_checksums is not None:
            await _require_legacy_mapping(driver, approved_relation, manifest, network_ids, scope.legacy_checksums)
        if session.get_transaction() is not transaction:
            raise ServiceUnavailable(
                "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            )
        yield scope
        if session.get_transaction() is not transaction:
            raise ServiceUnavailable(
                "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            )


async def _require_legacy_mapping(driver, approved_relation, manifest, network_ids, legacy_checksums):
    """Compare the approved legacy map with its authenticated canonical subset."""
    from process.network_address_projection import _identifier
    from process.registry_network_catalog_read import _LEGACY_BATCH_SQL

    try:
        mapping = await driver.fetchrow(
            apply_effective_catalog_sql(
                _LEGACY_BATCH_SQL.format(control="ONLY " + _identifier(approved_relation.schema_name)),
                current_catalog_records_sql(),
                approved_relation.schema_name,
            ),
            manifest.approved_custom_revision,
            tuple(map(str, legacy_checksums)),
            "checksum_network",
            (),
        )
    except (asyncpg.PostgresError, DBAPIError) as error:
        raise ServiceUnavailable(
            "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
        ) from error
    if mapping is None or mapping["complete"] is not True or mapping["network_ids"] != list(network_ids):
        raise _LegacyNetworkScopeMismatch(
            "Legacy network scope does not match its authorized canonical identities.",
            headers={"Cache-Control": "private, no-store"},
        )


def _effective_standard_network_ids(scope):
    return getattr(scope, "effective_standard_network_ids", getattr(scope, "network_ids", None))


def scoped_address_relation_sql(table_ref, *, location_lookup=False, zip_lookup=False, columns=None):
    """Return a parameterized filtered relation only for the unified table."""
    if type(location_lookup) is not bool or type(zip_lookup) is not bool:
        raise ValueError("network_address_lookup_invalid")
    scope = _SCOPE.get()
    if scope is None or not table_ref.endswith(".entity_address_unified"):
        return table_ref
    if getattr(scope, "is_custom_only", False) and scope.legacy_checksums is None:
        from api.custom_network_read_scope import custom_public_base_address_relation_sql
        from process.network_compact_layout import compact_identifier

        if columns is not None:
            valid_columns = _model_table_columns(EntityAddressUnified) | {"payer_positive_logits"}
            if not columns or any(name not in valid_columns for name in columns):
                raise ValueError("network_address_lookup_invalid")
            req_cols = tuple(columns)
        else:
            req_cols = tuple(col.name for col in EntityAddressUnified.__table__.columns)
        pub_rel = custom_public_base_address_relation_sql(scope.custom_scope, columns=req_cols)
        col_list = ",".join(compact_identifier(name) for name in req_cols)
        return f"(SELECT {col_list} FROM {pub_rel} _cn_std_empty WHERE FALSE)"
    if scope.manifest.compact_layout is not None:
        from api.network_compact_address import compact_address_relation_sql

        relation = compact_address_relation_sql(
            scope.manifest.compact_layout,
            network_ids=None if scope.legacy_checksums is not None else _effective_standard_network_ids(scope),
            visible_membership_sql="TRUE"
            if scope.legacy_checksums is not None
            else (_visible_membership_predicate() if scope.network_ids is None else None),
            location_lookup=(location_lookup or zip_lookup) and scope.manifest.supports_location_lookup,
            zip_lookup=zip_lookup and scope.is_compact_network_selection and scope.manifest.supports_location_lookup,
            columns=columns,
        )
        if scope.legacy_checksums is not None:
            relation = (
                f"(SELECT * FROM {relation} legacy_office "
                "WHERE plans_network_array && CAST(:_legacy_network_checksums AS INTEGER[]))"
            )
    else:
        if columns is None:
            projection = "*"
        else:
            valid_columns = _model_table_columns(EntityAddressUnified)
            if not columns or any(name not in valid_columns for name in columns):
                raise ValueError("network_address_lookup_invalid")
            projection = ",".join(f'"{name}"' for name in columns)
        if scope.network_ids is None:
            predicate = scope.address_predicate_sql
        elif scope.legacy_checksums is not None:
            predicate = "plans_network_array && CAST(:_legacy_network_checksums AS INTEGER[])"
        else:
            predicate = "canonical_network_ids && CAST(:_canonical_network_ids AS INTEGER[])"
        relation = (
            f'(SELECT {projection} FROM ONLY "{scope.manifest.schema_name}".entity_address_unified WHERE {predicate})'
        )
    return relation


def _po_relation_cache(scope):
    relation_by_key = getattr(scope, "_po_relation_cache", None)
    if relation_by_key is None:
        relation_by_key = {}
        object.__setattr__(scope, "_po_relation_cache", relation_by_key)
    return relation_by_key


def scoped_public_base_address_relation_sql(*, columns=None, include_payer_logits=False):
    """Return the pinned public-only base address relation for provider-only discovery."""
    scope = _SCOPE.get()
    po_scope = _provider_only_of(scope)
    if scope is None or po_scope is None:
        return None
    cache = _po_relation_cache(scope)
    key = ("public", tuple(columns) if columns is not None else None, bool(include_payer_logits))
    cached = cache.get(key)
    if cached is not None:
        return cached
    from api.network_provider_only_scope import public_base_address_relation_sql

    relation = public_base_address_relation_sql(
        po_scope,
        columns=columns,
        include_payer_logits=bool(include_payer_logits),
    )
    cache[key] = relation
    return relation


def scoped_discovery_address_relation_sql(*, location_lookup=False, has_inferred_npi=True):
    """Return the discovery address relation combining office edges and provider-only public offices."""
    scope = _SCOPE.get()
    po_scope = _provider_only_of(scope)
    if scope is None or po_scope is None:
        return scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=location_lookup)
    if po_scope.is_pure_provider_only:
        return scoped_public_base_address_relation_sql()
    cache = _po_relation_cache(scope)
    key = ("discovery", bool(location_lookup), bool(has_inferred_npi))
    cached = cache.get(key)
    if cached is not None:
        return cached
    from api.network_provider_only_scope import combined_discovery_address_relation_sql

    office_relation = scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=location_lookup)
    office_lookup_relation = (
        office_relation
        if location_lookup
        else scoped_address_relation_sql("mrf.entity_address_unified", location_lookup=True)
    )
    relation = combined_discovery_address_relation_sql(
        office_relation,
        po_scope,
        has_inferred_npi=has_inferred_npi,
        office_lookup_relation_sql=office_lookup_relation,
    )
    cache[key] = relation
    return relation


_DEFAULT_PUBLIC_GEO_COLUMNS = tuple(
    column.name for column in EntityAddressUnified.__table__.columns if column.name != "canonical_network_ids"
)


def scoped_default_public_geo_relation_sql():
    """Return the compact public base relation without unused canonical_network_ids when no custom offices exist."""
    scope = _SCOPE.get()
    if (
        scope is None
        or scope.network_ids is not None
        or scope.legacy_checksums is not None
        or scope.manifest.compact_layout is None
        or scope.manifest.compact_layout.custom is not None
    ):
        return None
    from api.network_compact_address import compact_address_relation_sql

    return compact_address_relation_sql(
        scope.manifest.compact_layout,
        network_ids=None,
        visible_membership_sql=None,
        location_lookup=False,
        columns=_DEFAULT_PUBLIC_GEO_COLUMNS,
    )


def _is_office_scoped_address_relation(table_ref):
    scope = _SCOPE.get()
    return scope is not None and any(
        table_ref == scoped_address_relation_sql("mrf.entity_address_unified", **lookup)
        for lookup in ({}, {"location_lookup": True}, {"zip_lookup": True})
    )


def _is_custom_scoped_address_relation(scope, table_ref):
    from api.custom_network_read_scope import (
        custom_csv_projected_relation_sql,
        custom_list_address_relation_sql,
        custom_public_base_address_relation_sql,
    )

    if table_ref == custom_public_base_address_relation_sql(scope.custom_scope):
        return True
    if table_ref in (custom_csv_projected_relation_sql(), custom_csv_projected_relation_sql(include_geog=True)):
        return True
    po_scope = _provider_only_of(scope)
    for inf in (True, False):
        std_relations = (
            [
                scoped_address_relation_sql("mrf.entity_address_unified", **lookup)
                for lookup in ({}, {"location_lookup": True}, {"zip_lookup": True})
            ]
            if _effective_standard_network_ids(scope)
            else [None]
        )
        if po_scope is not None and getattr(scope, "is_standard_pure_provider_only", False):
            from api.network_provider_only_scope import pure_provider_only_npi_probe_sql

            pub_rel = scoped_public_base_address_relation_sql()
            npi_expr = "COALESCE(_po_std.npi, _po_std.inferred_npi)" if inf else "_po_std.npi"
            probe = pure_provider_only_npi_probe_sql(po_scope, npi_expr=npi_expr)
            std_relations.append(f"(SELECT * FROM {pub_rel} AS _po_std WHERE {probe})")
        elif po_scope is not None and po_scope.is_combined:
            std_relations.append(scoped_discovery_address_relation_sql(has_inferred_npi=inf))
        if any(
            table_ref == custom_list_address_relation_sql(scope, std_rel, has_inferred_npi=inf)
            for std_rel in std_relations
        ):
            return True
    return False


def is_scoped_address_relation(table_ref):
    """Recognize exactly the filtered relation bound in this request."""
    scope = _SCOPE.get()
    if scope is None:
        return False
    if _is_office_scoped_address_relation(table_ref):
        return True
    default_public_geo = scoped_default_public_geo_relation_sql()
    if default_public_geo is not None and table_ref == default_public_geo:
        return True
    po_scope = _provider_only_of(scope)
    if po_scope is not None:
        if table_ref == scoped_public_base_address_relation_sql() or table_ref == (
            scoped_public_base_address_relation_sql(include_payer_logits=True)
        ):
            return True
        if po_scope.is_combined and any(
            table_ref == scoped_discovery_address_relation_sql(location_lookup=loc, has_inferred_npi=inf)
            for loc in (False, True)
            for inf in (True, False)
        ):
            return True
    if getattr(scope, "has_custom_networks", False):
        return _is_custom_scoped_address_relation(scope, table_ref)
    return False


def has_scoped_geo_search_address_scores() -> bool:
    """Return True when the active network scope publishes v2+ LOO score columns on network_geo_search."""
    scope = _SCOPE.get()
    return bool(
        scope is not None
        and bool(_effective_standard_network_ids(scope))
        and scope.legacy_checksums is None
        and scope.manifest.compact_layout is not None
        and scope.manifest.compact_layout.has_geo_search_address_scores
    )


def has_scoped_geo_search_source_count() -> bool:
    """Return True when the active network scope publishes source_count on network_geo_search."""
    scope = _SCOPE.get()
    return bool(
        scope is not None
        and bool(_effective_standard_network_ids(scope))
        and scope.legacy_checksums is None
        and scope.manifest.compact_layout is not None
        and scope.manifest.compact_layout.has_geo_search_source_count
    )


def has_scoped_geo_search_telehealth_only() -> bool:
    """Return True when the active network scope publishes is_telehealth_only on network_geo_search."""
    scope = _SCOPE.get()
    return bool(
        scope is not None
        and bool(_effective_standard_network_ids(scope))
        and scope.legacy_checksums is None
        and scope.manifest.compact_layout is not None
        and scope.manifest.compact_layout.has_geo_search_telehealth_only
    )


def _has_incompatible_legacy_geo_telehealth(scope) -> bool:
    """Return True when the address edition carries is_telehealth_only but geo_search lacks it."""
    layout = getattr(scope.manifest, "compact_layout", None)
    if layout is None or getattr(layout, "has_geo_search_telehealth_only", False):
        return False
    address_columns = getattr(scope.manifest, "address_columns", None)
    return bool(address_columns and "is_telehealth_only" in address_columns)


def scoped_geo_search_capabilities() -> dict[str, object]:
    """Return optional v3 column capabilities published by the active network_geo_search projection."""
    scope = _SCOPE.get()
    if (
        scope is None
        or not _effective_standard_network_ids(scope)
        or scope.legacy_checksums is not None
        or scope.manifest.compact_layout is None
        or scope.manifest.compact_layout.geo_search is None
        or _has_incompatible_legacy_geo_telehealth(scope)
    ):
        return {}
    layout = scope.manifest.compact_layout
    capability_by_name: dict[str, object] = {}
    if layout.has_geo_search_address_scores:
        capability_by_name["search_has_network_scores"] = True
        po_scope = _provider_only_of(scope)
        office_ids = (
            po_scope.office_network_ids
            if po_scope is not None and po_scope.office_network_ids
            else _effective_standard_network_ids(scope)
        )
        if office_ids:
            capability_by_name["search_network_ids"] = tuple(int(nid) for nid in office_ids)
    if layout.has_geo_search_zip5_valid:
        capability_by_name["search_has_zip5_valid"] = True
    if layout.has_geo_search_provider_facts:
        capability_by_name["search_has_entity_type_code"] = True
        capability_by_name["search_has_primary_taxonomy_array"] = True
        capability_by_name["search_has_npi_exists"] = True
    if layout.has_geo_search_office_key and layout.has_geo_search_address_scores:
        capability_by_name["search_has_office_key"] = True
    if layout.has_geo_search_telehealth_only:
        capability_by_name["search_has_telehealth_only"] = True
    return capability_by_name


def scoped_geo_search_relation_sql(table_ref, *clauses):
    """Use a verified projection only for supported selected-network GEO predicates."""
    scope = _SCOPE.get()
    if (
        scope is None
        or not _effective_standard_network_ids(scope)
        or scope.legacy_checksums is not None
        or scope.manifest.compact_layout is None
        or scope.manifest.compact_layout.geo_search is None
        or _has_incompatible_legacy_geo_telehealth(scope)
        or not _is_office_scoped_address_relation(table_ref)
    ):
        return None
    from process.network_geo_search import (
        LEGACY_SEARCH_COLUMNS,
        OFFICE_KEY_COLUMNS,
        PROVIDER_FACT_COLUMNS,
        SCORE_SEARCH_COLUMNS,
        SOURCE_COUNT_COLUMN,
        TELEHEALTH_ONLY_COLUMN,
        ZIP5_VALID_COLUMN,
    )

    used_columns = {
        quoted or unquoted.lower()
        for quoted, unquoted in re.findall(
            r'(?<!\w)"?a"?\s*\.\s*(?:"([^"]+)"|([a-z_][a-z0-9_]*))', " ".join(clauses), re.IGNORECASE
        )
    }
    allowed_columns = set(LEGACY_SEARCH_COLUMNS)
    if scope.manifest.compact_layout.has_geo_search_address_scores:
        allowed_columns.update(SCORE_SEARCH_COLUMNS)
    if scope.manifest.compact_layout.has_geo_search_zip5_valid:
        allowed_columns.add(ZIP5_VALID_COLUMN)
    if scope.manifest.compact_layout.has_geo_search_provider_facts:
        allowed_columns.update(PROVIDER_FACT_COLUMNS)
    if scope.manifest.compact_layout.has_geo_search_source_count:
        allowed_columns.add(SOURCE_COUNT_COLUMN)
    if scope.manifest.compact_layout.has_geo_search_telehealth_only:
        allowed_columns.add(TELEHEALTH_ONLY_COLUMN)
    if scope.manifest.compact_layout.has_geo_search_office_key:
        allowed_columns.update(OFFICE_KEY_COLUMNS)
    if not used_columns <= allowed_columns:
        return None
    relation = scope.manifest.compact_layout.geo_search
    if relation not in scope.manifest.candidate_relation_pins:
        raise ValueError("network_geo_search_pin_invalid")
    po_scope = _provider_only_of(scope)
    network_param = (
        ":_po_office_network_ids" if po_scope is not None and po_scope.is_combined else ":_canonical_network_ids"
    )
    return (
        f'(SELECT * FROM ONLY "{relation.schema_name}"."{relation.table_name}" '
        f"WHERE canonical_network_ids && CAST({network_param} AS INTEGER[]))"
    )


def _is_reserved_parameter_equal(provided, expected):
    if type(provided) is not type(expected) or provided != expected:
        return False
    if type(expected) is list:
        return all(
            type(item) is type(exp) and type(item) in (int, str) for item, exp in zip(provided, expected, strict=True)
        )
    return True


def _validated_po_parameters(scope, parameters_by_name):
    """Validate and return typed provider-only bind parameters for the active scope."""
    from api.network_provider_only_scope import PO_RESERVED_PARAM_NAMES, provider_only_parameters

    po_scope = _provider_only_of(scope)
    po_parameters_by_name = provider_only_parameters(po_scope) if po_scope is not None else {}
    for po_key in PO_RESERVED_PARAM_NAMES:
        if po_key in parameters_by_name and (
            po_key not in po_parameters_by_name
            or not _is_reserved_parameter_equal(parameters_by_name[po_key], po_parameters_by_name[po_key])
        ):
            raise ValueError("network_address_reserved_parameter")
    return po_parameters_by_name


def _validated_custom_parameters(scope, parameters_by_name):
    """Validate and return typed custom-network bind parameters for the active scope."""
    from api.custom_network_read_scope import CUSTOM_RESERVED_PARAM_NAMES, custom_network_parameters

    cn_parameters_by_name = custom_network_parameters(getattr(scope, "custom_scope", None))
    for cn_key in CUSTOM_RESERVED_PARAM_NAMES:
        if cn_key in parameters_by_name and (
            cn_key not in cn_parameters_by_name
            or not _is_reserved_parameter_equal(parameters_by_name[cn_key], cn_parameters_by_name[cn_key])
        ):
            raise ValueError("network_address_reserved_parameter")
    return cn_parameters_by_name


def _validated_compact_parameters(scope, parameters_by_name):
    if scope.manifest.compact_layout is None:
        return parameters_by_name
    from api.network_compact_address import compact_address_parameters

    physical_parameters_by_name = compact_address_parameters(scope.manifest.compact_layout)
    if any(
        key.startswith("_compact_")
        and (
            key not in physical_parameters_by_name
            or not _is_reserved_parameter_equal(parameter_value, physical_parameters_by_name[key])
        )
        for key, parameter_value in parameters_by_name.items()
    ):
        raise ValueError("network_address_reserved_parameter")
    return {**parameters_by_name, **physical_parameters_by_name}


def scoped_address_parameters(parameters_by_name):
    """Supply the same typed selector to every count, page and raw hydration."""
    scope = _SCOPE.get()
    if scope is None:
        return dict(parameters_by_name)
    legacy_parameters_by_name = (
        {"_legacy_network_checksums": list(scope.legacy_checksums)} if scope.legacy_checksums is not None else {}
    )
    if "_legacy_network_checksums" in parameters_by_name and (
        "_legacy_network_checksums" not in legacy_parameters_by_name
        or not _is_reserved_parameter_equal(
            parameters_by_name["_legacy_network_checksums"], legacy_parameters_by_name["_legacy_network_checksums"]
        )
    ):
        raise ValueError("network_address_reserved_parameter")
    parameters_by_name = _validated_compact_parameters(scope, parameters_by_name)
    if scope.network_ids is None:
        from api.network_provider_only_scope import PO_RESERVED_PARAM_NAMES

        reserved_by_name = {
            "_network_excluded_ids": list(scope.excluded_network_ids),
            "_network_approved_revision": scope.manifest.approved_custom_revision,
        }
        if (
            "_canonical_network_ids" in parameters_by_name
            or any(po_key in parameters_by_name for po_key in PO_RESERVED_PARAM_NAMES)
            or any(
                key in parameters_by_name and not _is_reserved_parameter_equal(parameters_by_name[key], expected)
                for key, expected in reserved_by_name.items()
            )
        ):
            raise ValueError("network_address_reserved_parameter")
        return {**parameters_by_name, **reserved_by_name}
    if any(key in parameters_by_name for key in ("_network_excluded_ids", "_network_approved_revision")):
        raise ValueError("network_address_reserved_parameter")
    effective_standard_ids = list(_effective_standard_network_ids(scope) or ())
    if (
        "_canonical_network_ids" in parameters_by_name
        and parameters_by_name["_canonical_network_ids"] != effective_standard_ids
    ):
        raise ValueError("network_address_reserved_parameter")
    po_parameters_by_name = _validated_po_parameters(scope, parameters_by_name)
    cn_parameters_by_name = _validated_custom_parameters(scope, parameters_by_name)
    return {
        **parameters_by_name,
        "_canonical_network_ids": effective_standard_ids,
        **legacy_parameters_by_name,
        **po_parameters_by_name,
        **cn_parameters_by_name,
    }


def _is_whole_table_selection(raw_column, original) -> bool:
    deannotated = getattr(raw_column, "_deannotate", lambda: raw_column)()
    if deannotated is original or getattr(raw_column, "selectable", None) is original:
        return True
    return getattr(raw_column, "text", None) == "*" or getattr(raw_column, "name", None) == "*"


def _flat_scoped_relation_for_statement(scope, original, statement):
    """Project only columns referenced by ``statement`` from older flat network schemas."""
    if scope.flat_physical_table is None:
        return scope.address_relation
    seen_keys: list[str] = []
    seen_set: set[str] = set()
    for element in visitors.iterate(statement):
        raw_columns = getattr(element, "_raw_columns", None)
        if raw_columns and any(_is_whole_table_selection(raw_col, original) for raw_col in raw_columns):
            return scope.address_relation
        if getattr(element, "table", None) is original and element.key in scope.flat_physical_table.c:
            if element.key not in seen_set:
                seen_set.add(element.key)
                seen_keys.append(element.key)
    if not seen_keys:
        return scope.address_relation
    selected_columns = [scope.flat_physical_table.c[key] for key in seen_keys]
    return (
        select(*selected_columns)
        .with_hint(scope.flat_physical_table, "ONLY", "postgresql")
        .where(scope.flat_physical_predicate)
        .subquery("entity_address_unified")
    )


def scoped_address_statement(statement):
    """Adapt unified-table SQL expressions while retaining mapped-model identity."""
    scope = _SCOPE.get()
    if scope is None or isinstance(statement, TextClause):
        return statement
    if not getattr(statement, "is_select", False):
        raise ValueError("network_address_scope_read_only")
    original = EntityAddressUnified.__table__
    target_relation = _flat_scoped_relation_for_statement(scope, original, statement)

    def replace_address(element):
        """Replace only unified-address objects, leaving provider joins intact."""
        if element._deannotate() is original:
            return target_relation
        if getattr(element, "table", None) is original:
            return target_relation.c[element.key]
        return None

    return visitors.replacement_traverse(statement, {}, replace_address)


def scoped_address_cache_key(cache_key):
    """Separate canonical selectors, custom-network owner revisions, and retained serving manifests."""
    from api.custom_network_read_scope import current_unfiltered_custom_scope

    scope = _SCOPE.get()
    if scope is None:
        unf_custom = current_unfiltered_custom_scope()
        if unf_custom is not None:
            return f"{cache_key}|custom:{unf_custom.fingerprint()}"
        return cache_key
    custom_scope = getattr(scope, "custom_scope", None)
    cn_suffix = f":cn={custom_scope.fingerprint()}" if custom_scope is not None else ""
    if scope.network_ids is None:
        excluded_digest = hashlib.sha256(
            json.dumps(scope.excluded_network_ids, separators=(",", ":")).encode()
        ).hexdigest()
        return (
            f"{cache_key}|network:{scope.manifest.manifest_sha256}:default:"
            f"{scope.manifest.approved_custom_revision}:{excluded_digest}:{scope.access_scope_sha256}{cn_suffix}"
        )
    po_suffix = ""
    po_scope = _provider_only_of(scope)
    if po_scope is not None and po_scope.has_provider_only:
        from api.network_provider_only_scope import PO_DISCOVERY_VERSION

        po_suffix = (
            f":{PO_DISCOVERY_VERSION}"
            f":p={','.join(map(str, po_scope.pure_po_network_ids))}"
            f":m={','.join(map(str, po_scope.mixed_network_ids))}"
            f":pol={po_scope.location_policy.fingerprint()}"
        )
    return (
        f"{cache_key}|network:{scope.manifest.manifest_sha256}:{','.join(map(str, scope.network_ids))}"
        f":{scope.access_scope_sha256 or ''}"
        + (f":checksums:{','.join(map(str, scope.legacy_checksums))}" if scope.legacy_checksums is not None else "")
        + po_suffix
        + cn_suffix
    )


def _model_table_columns(model):
    table = getattr(model, "__table__", None)
    if table is None:
        return set()
    return {str(column.key) for column in table.columns if getattr(column, "key", None)}


def _provider_detail_address_type_clause(address_model, table):
    if address_model is EntityAddressUnified:
        return table.c.type.in_(("primary", "secondary", "practice", "site"))
    return or_(table.c.type == "primary", table.c.type == "secondary")


def _npi_batch_address_filters(address_model, address_table, npis, *, has_inferred_npi: bool = True):
    npis_param = bindparam("batch_npis", value=list(npis), type_=ARRAY(BigInteger))
    if address_model is EntityAddressUnified and has_inferred_npi:
        return [func.coalesce(address_table.c.npi, address_table.c.inferred_npi) == any_(npis_param)]
    return [address_table.c.npi == any_(npis_param)]


def _request_selector(request, native_args):
    query_string = getattr(request, "query_string", None)
    query_by_name = parse_qs(query_string or "", keep_blank_values=True)
    for field in ("network_ids", "network_generation"):
        if field in query_by_name and len(query_by_name[field]) != 1:
            raise InvalidUsage("Canonical network parameters must occur once.")
    args = (
        native_args
        if native_args is not None
        else (
            {key: query_values[0] for key, query_values in query_by_name.items()}
            if query_string is not None
            else request.args
        )
    )
    absent_selector = object()
    if args.get("network_ids", absent_selector) is absent_selector:
        if args.get("network_generation", absent_selector) is not absent_selector or (
            native_args is None and getattr(request, "headers", {}).get("X-Network-Legacy-Checksums") is not None
        ):
            raise InvalidUsage("network_generation requires network_ids.")
        return None
    if any(
        args.get(field, absent_selector) is not absent_selector
        for field in (
            "plan_network",
            "plan_network_checksum",
            "checksum",
            "network_checksum",
            "checksum_network",
            "custom_import",
            "attachment_id",
            "import_name",
            "healthporta_plan_id",
            "healthporta_plan_ids",
            "plan_id",
            "plan_release_id",
            "plan_release_ids",
            "plan_version_id",
        )
    ):
        raise InvalidUsage("Choose one explicit network selector namespace.")
    return args


def _request_legacy_checksums(request, args):
    """Accept a bounded exact checksum scope only beside trusted pinned authorization."""
    from process.registry_network_catalog_read import RegistryNetworkCatalogLegacyBatchSelector

    raw = request.headers.get("X-Network-Legacy-Checksums")
    if raw is None:
        return None
    if (
        len(request.headers.getall("X-Network-Legacy-Checksums")) != 1
        or len(raw) > 600
        or "network_generation" not in args
        or request.headers.get("X-Network-Access-Scope") is None
    ):
        raise ValueError("network_legacy_scope_invalid")
    selector = RegistryNetworkCatalogLegacyBatchSelector("checksum_network", tuple(raw.split(",")))
    checksums = tuple(int(value) for value in selector.values)
    if checksums != tuple(sorted(checksums)):
        raise ValueError("network_legacy_scope_invalid")
    return checksums


def _is_office_only_request(request) -> bool:
    """Require strict office-only membership when explicitly requested by the trusted gateway."""
    headers = getattr(request, "headers", None)
    if headers is None:
        return False
    raw_office_only = headers.get("X-Network-Office-Only")
    if raw_office_only is None:
        return False
    if raw_office_only == "true" and len(headers.getall("X-Network-Office-Only")) == 1:
        return True
    raise ValueError("network_office_only_invalid")


def _network_scope_claim(request, args):
    """Validate the complete trusted selector before opening a Reader or reading storage."""
    from api.control_auth import require_control_auth
    from process.network_serving_read import parse_canonical_network_ids

    require_control_auth(request)
    try:
        access_scope_sha256 = request.headers.get("X-Network-Access-Scope")
        if access_scope_sha256 is not None and re.fullmatch(r"[0-9a-f]{64}", access_scope_sha256) is None:
            raise ValueError("network_access_scope_invalid")
        network_ids = parse_canonical_network_ids(args["network_ids"])
        legacy_checksums = _request_legacy_checksums(request, args)
        _is_office_only_request(request)
        generation = args.get("network_generation")
        if generation is not None:
            if (
                type(generation) is not str
                or not generation.isascii()
                or not generation.isdecimal()
                or str(int(generation)) != generation
            ):
                raise ValueError("network_generation_invalid")
            generation = int(generation)
            if not 1 <= generation <= 9223372036854775807:
                raise ValueError("network_generation_invalid")
    except ValueError as error:
        raise InvalidUsage("Canonical network selector is invalid.") from error
    return network_ids, access_scope_sha256, legacy_checksums, generation


@asynccontextmanager
async def _pin_network_scope(request, args):
    from api.custom_network_read_scope import extract_custom_network_headers
    from api.network_read_execution import _read_driver
    from api.network_serving_api_read import api_catalog_read_snapshot
    from api.network_serving_read_context import bind_network_request_reader

    network_ids, access_scope_sha256, legacy_checksums, generation = _network_scope_claim(request, args)
    try:
        is_office_only = _is_office_only_request(request)
        custom_client_id, pinned_custom_versions, client_custom_revision = extract_custom_network_headers(request)
    except ValueError as error:
        raise InvalidUsage("Canonical network selector is invalid.") from error
    session = await bind_network_request_reader(request)
    await session.execute(text("SET LOCAL lock_timeout='1s'"))
    transaction = session.get_transaction()
    try:
        driver = await _read_driver(session)
    except (ValueError, TypeError, KeyError) as error:
        raise ServiceUnavailable(
            "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
        ) from error
    async with AsyncExitStack() as stack:
        try:
            manifest, approved_relation = await stack.enter_async_context(
                api_catalog_read_snapshot(session, generation)
            )
        except (ValueError, TypeError, KeyError) as error:
            raise ServiceUnavailable(
                "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            ) from error
        async with _bound_address_read_session_scope(
            session,
            transaction,
            driver,
            manifest,
            approved_relation,
            network_ids,
            access_scope_sha256=access_scope_sha256,
            legacy_checksums=legacy_checksums,
            office_only=is_office_only,
            custom_client_id=custom_client_id,
            pinned_custom_versions=pinned_custom_versions,
            client_custom_revision=client_custom_revision,
        ) as scope:
            yield scope


def _restore_request_session(ctx, had_session: bool) -> None:
    if ctx is None:
        return
    if had_session:
        ctx.sa_session = None
    else:
        del ctx.sa_session


@asynccontextmanager
async def _bind_unfiltered_custom_scope(request):
    """Bind owner custom-network scope inside one reader snapshot for unfiltered detail/batch reads."""
    from api.control_auth import require_control_auth
    from api.custom_network_catalog_read import verify_pinned_custom_versions_exist
    from api.custom_network_read_scope import (
        CUSTOM_CLIENT_ID_HEADER,
        extract_custom_network_headers,
        reset_unfiltered_custom_scope,
        resolve_custom_network_read_scope,
        set_unfiltered_custom_scope,
    )
    from db.connection import db

    headers = getattr(request, "headers", None)
    if headers is None or headers.get(CUSTOM_CLIENT_ID_HEADER) is None:
        yield None
        return
    require_control_auth(request)
    try:
        custom_client_id, _pinned, client_custom_revision = extract_custom_network_headers(request)
    except ValueError as error:
        raise InvalidUsage("Custom network client header is invalid.") from error
    if not custom_client_id:
        yield None
        return
    ctx = getattr(request, "ctx", None)
    session = getattr(ctx, "sa_session", None)
    had_session = ctx is not None and hasattr(ctx, "sa_session")
    async with AsyncExitStack() as stack:
        active_session = session
        if active_session is None:
            active_session = await stack.enter_async_context(db.reader_session())
            if ctx is not None:
                ctx.sa_session = active_session
        custom_scope = await resolve_custom_network_read_scope(
            active_session,
            None,
            client_id=custom_client_id,
            client_revision=client_custom_revision,
            unfiltered=True,
        )
        token = set_unfiltered_custom_scope(custom_scope)
        try:
            yield custom_scope
            current_req_session = getattr(ctx, "sa_session", None) if ctx is not None else active_session
            await verify_pinned_custom_versions_exist(current_req_session or active_session, custom_scope)
        finally:
            reset_unfiltered_custom_scope(token)
            if session is None:
                _restore_request_session(ctx, had_session)


def canonical_network_read(handler):
    """Require trusted selectors and bind one retained heap for the whole handler."""

    @wraps(handler)
    async def wrapped(request, *args, **kwargs):
        """Hold the resolved address heap for this trusted handler invocation."""
        try:
            selector = _request_selector(request, kwargs.get("native_args"))
        except SanicException as refusal:
            refusal.headers = {**(refusal.headers or {}), "Cache-Control": "private, no-store"}
            raise
        if selector is None:
            from api.custom_network_read_scope import CUSTOM_CLIENT_ID_HEADER

            has_custom_client_header = (getattr(request, "headers", None) or {}).get(
                CUSTOM_CLIENT_ID_HEADER
            ) is not None
            async with _bind_unfiltered_custom_scope(request):
                http_response = await handler(request, *args, **kwargs)
                if has_custom_client_header and hasattr(http_response, "headers"):
                    http_response.headers["Cache-Control"] = "private, no-store"
                return http_response
        from process.network_serving_read import NetworkServingReadUnavailable

        try:
            async with _pin_network_scope(request, selector) as scope:
                return await _canonical_network_response(handler, request, args, kwargs, scope)
        except SanicException as refusal:
            refusal.headers = {**(refusal.headers or {}), "Cache-Control": "private, no-store"}
            raise
        except (NetworkServingReadUnavailable, asyncpg.PostgresError, DBAPIError) as error:
            raise ServiceUnavailable(
                "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            ) from error

    return wrapped


async def _canonical_network_response(handler, request, args, kwargs, scope):
    """Preserve generation and legacy acknowledgements on both success and refusal."""
    pinned_headers_by_name = {
        "X-Network-Generation": str(scope.manifest.generation_id),
        "Cache-Control": "private, no-store",
    }
    if scope.legacy_checksums is not None:
        pinned_headers_by_name["X-Network-Legacy-Checksums"] = ",".join(map(str, scope.legacy_checksums))
    try:
        http_response = await handler(request, *args, **kwargs)
    except SanicException as error:
        error.headers = {**(error.headers or {}), **pinned_headers_by_name}
        raise
    except (asyncpg.PostgresError, DBAPIError) as error:
        raise ServiceUnavailable("Canonical network data is unavailable.", headers=pinned_headers_by_name) from error
    http_response.headers.update(pinned_headers_by_name)
    return http_response
