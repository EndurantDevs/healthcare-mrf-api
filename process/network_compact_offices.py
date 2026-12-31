# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Match compact memberships against retained public and current custom offices."""

from dataclasses import dataclass, replace

from process.network_address_projection import PinnedAddressSource, _identifier, _projection_columns
from process.network_compact_layout import CompactAddressRelation, with_optional_address_columns


class CompactOfficeSourceError(ValueError):
    """Office relation names, logical scope or data projection differ."""


@dataclass(frozen=True)
class CompactOfficeSources:
    base: PinnedAddressSource
    custom: CompactAddressRelation | None = None
    physical_base: CompactAddressRelation | None = None
    carriers: object | None = None

    def __post_init__(self):
        if (
            type(self.base) is not PinnedAddressSource
            or (self.custom is not None and type(self.custom) is not CompactAddressRelation)
            or (self.physical_base is not None and type(self.physical_base) is not CompactAddressRelation)
        ):
            raise CompactOfficeSourceError("Compact office source types differ")
        if self.carriers is not None:
            from process.network_compact_address_carriers import CompactAddressCarrierReceipt

            if type(self.carriers) is not CompactAddressCarrierReceipt:
                raise CompactOfficeSourceError("Compact carrier receipt type differs")


def compact_base_relation_sql(office_sources):
    """Use the retained qualified name when the original alias has rotated."""
    base = office_sources.physical_base or office_sources.base
    if base.schema_name != office_sources.base.schema_name:
        raise CompactOfficeSourceError("Physical office namespace differs")
    return _identifier(base.schema_name) + "." + _identifier(base.table_name)


def compact_office_relation_sql(office_sources, *, columns=()):
    """Render the checked column order on both sides of the base/contribution union."""
    if type(office_sources) is not CompactOfficeSources:
        raise CompactOfficeSourceError("Exact compact office sources are required")
    base = compact_base_relation_sql(office_sources)
    names = ",".join(_identifier(name) for name in columns) or "*"
    query = f"SELECT {names} FROM {base} WHERE row_origin<>'network_custom'"
    if office_sources.custom is not None:
        custom = office_sources.custom
        query += f" UNION ALL SELECT {names} FROM {_identifier(custom.schema_name)}.{_identifier(custom.table_name)}"
    optional_cols = tuple(name for name in ("is_telehealth_only", "payer_positive_logits") if name in columns)
    if optional_cols:
        query = with_optional_address_columns(query, optional_cols)
    return "(" + query + ")"


def compact_bound_office_sql(office_sources):
    """Keep each office lookup inside its pinned source UNION arm."""
    fields = "a.location_key,a.entity_type,a.entity_id"
    exact = "(" + fields + ")=(b.location_key,b.entity_type,b.entity_id)"
    arms = [
        f"SELECT {fields} FROM {compact_base_relation_sql(office_sources)} a "
        f"WHERE a.row_origin<>'network_custom' AND {exact} OFFSET 0"
    ]
    if office_sources.custom is not None:
        custom = office_sources.custom
        table = _identifier(custom.schema_name) + "." + _identifier(custom.table_name)
        arms.append(f"SELECT {fields} FROM {table} a WHERE {exact} OFFSET 0")
    return "LATERAL (" + " UNION ALL ".join("(" + arm + ")" for arm in arms) + ")"


async def _shape(connection, table_name):
    # LIKE can reset informational array dimensions without changing the native type.
    return await connection.fetch(
        "SELECT a.attname,format_type(a.atttypid,a.atttypmod) AS type_name,a.attnotnull,"
        "cn.nspname AS collation_schema,c.collname AS collation_name,a.attgenerated::text "
        "FROM pg_attribute a LEFT JOIN pg_collation c ON c.oid=a.attcollation "
        "LEFT JOIN pg_namespace cn ON cn.oid=c.collnamespace "
        "WHERE a.attrelid=to_regclass($1) AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum",
        table_name,
    )


async def pin_compact_office_sources(connection, copy_target, office_sources):
    """Check candidate scope, column semantics and public/custom row separation."""
    if type(office_sources) is not CompactOfficeSources or not connection.is_in_transaction():
        raise CompactOfficeSourceError("Exact compact office sources and transaction are required")
    base = compact_base_relation_sql(office_sources)
    if office_sources.base.schema_name == copy_target.schema_name:
        raise CompactOfficeSourceError("Public addresses must be retained outside the candidate")
    # Unprepared on purpose: a cached plan would skip the schema USAGE check this probe relies on.
    await connection.execute(f"SELECT * FROM {base} LIMIT 0")
    await _projection_columns(connection, base)
    base_shape = await _shape(connection, base)
    if "row_origin" not in {attribute["attname"] for attribute in base_shape}:
        raise CompactOfficeSourceError("Compact offices require explicit row origin")
    custom = office_sources.custom
    if custom is None:
        return compact_office_relation_sql(office_sources)
    columns = await _pin_custom(connection, copy_target, custom, base, base_shape, office_sources.carriers)
    return compact_office_relation_sql(office_sources, columns=columns)


async def _pin_custom(connection, copy_target, custom, base_table, base_shape, carriers):
    if custom.schema_name != copy_target.schema_name or custom.table_name != "entity_address_unified":
        raise CompactOfficeSourceError("Custom offices must be the exact candidate contribution")
    table = _identifier(custom.schema_name) + "." + _identifier(custom.table_name)
    # Unprepared on purpose: a cached plan would skip the schema USAGE check this probe relies on.
    await connection.execute(f"SELECT * FROM {table} LIMIT 0")
    await _projection_columns(connection, table)
    custom_shape = await _shape(connection, table)
    base_shape_by_name = {row["attname"]: row for row in base_shape}
    custom_shape_by_name = {row["attname"]: row for row in custom_shape}
    has_payer_weights = "payer_positive_logits" in base_shape_by_name or "payer_positive_logits" in custom_shape_by_name
    has_telehealth = "is_telehealth_only" in base_shape_by_name or "is_telehealth_only" in custom_shape_by_name
    for shape in (base_shape_by_name, custom_shape_by_name):
        weight = shape.pop("payer_positive_logits", None)
        if weight and (weight["type_name"] != "jsonb" or weight["attnotnull"] or weight["attgenerated"]):
            raise CompactOfficeSourceError("Custom office payer weights require a nullable jsonb column")
        telehealth_col = shape.pop("is_telehealth_only", None)
        if telehealth_col and (telehealth_col["type_name"] != "boolean" or telehealth_col["attgenerated"]):
            raise CompactOfficeSourceError("Custom office telehealth flag requires an ordinary boolean column")
    if base_shape_by_name != custom_shape_by_name:
        raise CompactOfficeSourceError("Custom office column shape differs")
    has_carriers = False
    if carriers is not None:
        if carriers.target != copy_target or carriers.address_relation != custom:
            raise CompactOfficeSourceError("Compact carrier logical scope differs")
        has_carriers = carriers.materialized_address_rows > 0
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {table} custom LEFT JOIN {base_table} base USING(location_key) "
        "WHERE (NOT $1 AND custom.row_origin IS DISTINCT FROM 'network_custom') OR base.row_origin<>'network_custom')",
        has_carriers,
    ):
        raise CompactOfficeSourceError("Custom contribution contains a public row or key collision")
    extras = (
        *(("is_telehealth_only",) if has_telehealth else ()),
        *(("payer_positive_logits",) if has_payer_weights else ()),
    )
    return (*base_shape_by_name, *extras)


class OfficeRepin:
    """Commit between bounded pages of a phased owner and follow the pinned heap to its retained name."""

    def __init__(self, connection, office_sources):
        self.connection = connection
        self.office_sources = office_sources

    @property
    def sql(self):
        """Bound office lookup over the heap this transaction reads."""
        return compact_bound_office_sql(self.office_sources)

    async def release(self, *, needs_addresses):
        """Commit after the last address page; re-pin only for a caller that reads addresses again."""
        from process.network_phase_transactions import commit_phase, phase_address_heap

        await commit_phase(self.connection)
        if needs_addresses:
            physical = await phase_address_heap(self.connection, self.office_sources.physical_base)
            self.office_sources = replace(self.office_sources, physical_base=physical)
        return self.office_sources

    async def __call__(self):
        """Return new lookup SQL when the heap was renamed across the commit, otherwise None."""
        from process.network_phase_transactions import PAGE_COMMIT_SECONDS, commit_phase, phase_address_heap

        await commit_phase(self.connection, after_seconds=PAGE_COMMIT_SECONDS)
        current = self.office_sources.physical_base
        physical = await phase_address_heap(self.connection, current)
        if physical == current:
            return None
        self.office_sources = replace(self.office_sources, physical_base=physical)
        return self.sql
