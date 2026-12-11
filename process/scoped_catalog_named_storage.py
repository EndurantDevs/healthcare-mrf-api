# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named catalog candidates using existing model, COPY and set-validation primitives."""

from __future__ import annotations

from itertools import count
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from db.models import CodeCatalog, CodeRelationship, CodeSynonym
from process import reference_family_archive as native
from process import scoped_catalog_binding as binding
from process.entity_address_cutover_contract import wait_for_publication_lock
from process.entity_address_snapshot_receipt import _projected_row_identity
from process.mrf_address_publication import _require_native_read_structure

MODELS = (CodeCatalog, CodeSynonym, CodeRelationship)


def qualified(schema, table):
    """Quote schema and relation names independently for native SQL."""
    return native._quoted(schema) + "." + native._quoted(table)


async def run_cutover(session, families, operation):
    """Retry the complete physical switch after releasing partial locks and DDL on contention."""
    families = tuple((schema, tuple(sorted(names))) for schema, names in families)
    previous = await native._timeout_value(session, "lock_timeout")
    for attempt in count(1):
        try:
            async with session.begin_nested():
                await session.execute(text("SET LOCAL lock_timeout='75ms'"))
                for schema, names in families:
                    await native._lock_family(session, schema, names, "ACCESS EXCLUSIVE", nowait=True)
                result = await operation()
                await native._set_local_timeout(session, "lock_timeout", previous)
            return result
        except DBAPIError as error:
            await wait_for_publication_lock(error, attempt, max_attempts=30)


async def swap_tables(session, live, candidate, retained, names):
    """Move prelocked complete tables with their indexes under stable serving names."""
    for name in names:
        await session.execute(text(f"ALTER TABLE {qualified(live, name)} SET SCHEMA {native._quoted(retained)}"))
        await session.execute(text(f"ALTER TABLE {qualified(candidate, name)} SET SCHEMA {native._quoted(live)}"))


async def require_tables(session, schema, models, *, lock="ACCESS SHARE"):
    """Lock names and validate native heap/model structure without owner or ACL acceptance."""
    native._require_transaction(session)
    names = tuple(sorted(model.__tablename__ for model in models))
    await native._lock_family(session, schema, names, lock, nowait=True)
    pairs = tuple([(name, await native._relation_oid(session, schema, name)) for name in names])
    if any(type(oid) is not int or oid <= 0 for _, oid in pairs):
        raise RuntimeError("code-set catalog relation is unavailable")
    safe = await session.scalar(
        text(
            "SELECT count(*)=:count AND bool_and(NOT EXISTS(SELECT FROM pg_catalog.pg_rewrite WHERE ev_class=c.oid) "
            "AND NOT EXISTS(SELECT FROM pg_catalog.pg_trigger WHERE tgrelid=c.oid AND NOT tgisinternal) "
            "AND NOT EXISTS(SELECT FROM pg_catalog.pg_constraint WHERE conrelid=c.oid AND contype='f')) "
            "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=:schema AND c.relname=ANY(CAST(:names AS text[]))"
        ),
        {"schema": schema, "names": list(names), "count": len(names)},
    )
    if safe is not True:
        raise RuntimeError("code-set catalog executable structure differs")
    await _require_native_read_structure(session, tuple(oid for _, oid in pairs), ())
    model_by_name = {model.__tablename__: model for model in models}
    for name, oid in pairs:
        await binding._require_model_columns(session, oid, model_by_name[name])
    return pairs


async def current_models(session, schema):
    """Require either the code-only catalog or the complete installed shared family."""
    present_list = [await native._relation_oid(session, schema, model.__tablename__) for model in MODELS[1:]]
    if any(present_list) and not all(present_list):
        raise RuntimeError("shared code-set family is incomplete")
    return MODELS if all(present_list) else MODELS[:1]


async def require_inventory(session, schema, names):
    """Private candidates contain exactly the compiled heap set and its native indexes."""
    actual_list = list(
        (
            await session.execute(
                text(
                    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                    "WHERE n.nspname=:schema AND c.relkind<>'i' ORDER BY c.relname"
                ),
                {"schema": schema},
            )
        ).scalars()
    )
    functions = await session.scalar(
        text(
            "SELECT EXISTS(SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=:schema)"
        ),
        {"schema": schema},
    )
    if actual_list != sorted(names) or functions is not False:
        raise RuntimeError("catalog candidate object inventory differs")


async def create_stage(session, destination, models, dataset_id):
    """Create a unique candidate with the existing model DDL; namespace collisions refuse."""
    schema = native.reference_family_stage_schema(UUID(str(dataset_id)))
    await session.execute(text(f"CREATE SCHEMA {native._quoted(schema)}"))
    spec = native.ReferenceFamilySpec("scoped-catalog", models)
    await native._create_model_heaps(session, spec, schema, create_indexes=False, ordinary_heaps=True)
    await binding.match_catalog_text_columns(session, destination, schema, "code_catalog")
    return schema


async def _installed_indexes(session, schema, name):
    """Read each native index definition with the table reference separated from its SQL."""
    indexes = await session.execute(
        text(
            "SELECT ix.relname, quote_ident(ix.relname), i.indisunique, i.indisprimary, pg_get_indexdef(i.indexrelid) AS definition, "
            "format('CREATE %sINDEX %I ON %I.%I ', CASE WHEN i.indisunique THEN 'UNIQUE ' ELSE '' END, "
            "ix.relname, n.nspname, t.relname) AS prefix FROM pg_index i "
            "JOIN pg_class ix ON ix.oid=i.indexrelid JOIN pg_class t ON t.oid=i.indrelid "
            "JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=:schema AND t.relname=:table "
            "ORDER BY ix.relname"
        ),
        {"schema": schema, "table": name},
    )
    by_definition = {}
    for index_name, quoted_name, unique, primary, definition, prefix in indexes:
        if not definition.startswith(prefix + "USING "):
            raise RuntimeError("unsupported installed catalog index definition")
        by_definition.setdefault((unique, primary, definition[len(prefix) :]), (index_name, quoted_name))
    return by_definition


async def _build_remaining_indexes(session, live, stage, models):
    """Build any extra serving index on the filled private heap using PostgreSQL's own definition."""
    from uuid import uuid4

    connection = await session.connection()
    for model in models:
        name = model.__tablename__
        before = await _installed_indexes(session, live, name)
        built = await _installed_indexes(session, stage, name)
        for signature in before.keys() - built.keys():
            unique, primary, definition = signature
            if primary:
                raise RuntimeError("catalog candidate primary key differs")
            index_name, quoted_name = before[signature]
            occupied = await session.scalar(
                text("SELECT to_regclass(format('%I.%I', CAST(:schema AS text), CAST(:name AS text))) IS NOT NULL"),
                {"schema": stage, "name": index_name},
            )
            if occupied:
                quoted_name = "catalog_idx_" + uuid4().hex
            kind = "UNIQUE " if unique else ""
            await connection.exec_driver_sql(
                f"CREATE {kind}INDEX {quoted_name} ON {qualified(stage, name)} {definition}"
            )


async def complete_stage(session, schema, models, *, preserve_from=None):
    """Build native model indexes, constraints and planner statistics before accepting a candidate."""
    await native._create_model_indexes(
        session, native.ReferenceFamilySpec("scoped-catalog", models), schema, create_constraints=True
    )
    if preserve_from is not None:
        await _build_remaining_indexes(session, preserve_from, schema, models)
    for model in models:
        # Without statistics the row comparison can join on a skewed code index and never finish.
        await session.execute(text(f"ANALYZE {qualified(schema, model.__tablename__)}"))
    return await require_tables(session, schema, models, lock="ACCESS EXCLUSIVE")


async def table_receipts(session, schema, models):
    """Record data and logical model shape, never database-local relation identities."""
    pairs_by_field = dict(await require_tables(session, schema, models))
    receipts = []
    for model in models:
        name = model.__tablename__
        count, digest = await _projected_row_identity(
            session, schema, name, row_json_sql="pg_catalog.to_jsonb(row_value)"
        )
        receipts.append(
            {
                "table": name,
                "row_count": count,
                "row_sha256": digest,
                "schema_sha256": await native._family_schema_identity(
                    session, "scoped-catalog", pairs_by_field[name], schema, name
                ),
            }
        )
    return receipts


async def _acl_grantees(session, schema, names, *, namespace=False):
    """Enumerate native REVOKE destinations; this is no catalog acceptance or receipt."""
    if namespace:
        grant_source_sql = "pg_namespace object"
        acl = "object.nspacl"
        predicate = "object.nspname=:schema"
    else:
        grant_source_sql = "pg_class object JOIN pg_namespace home ON home.oid=object.relnamespace"
        acl = "object.relacl"
        predicate = "home.nspname=:schema AND object.relname=ANY(CAST(:names AS text[]))"
    grantees = (
        "SELECT grant_row.grantee FROM "
        + grant_source_sql
        + " CROSS JOIN LATERAL aclexplode("
        + acl
        + ") grant_row WHERE "
        + predicate
    )
    if not namespace:
        grantees += (
            " UNION SELECT grant_row.grantee FROM pg_attribute attribute JOIN pg_class object ON object.oid=attribute.attrelid "
            "JOIN pg_namespace home ON home.oid=object.relnamespace CROSS JOIN LATERAL aclexplode(attribute.attacl) grant_row "
            "WHERE home.nspname=:schema AND object.relname=ANY(CAST(:names AS text[]))"
        )
    statement = (
        "SELECT DISTINCT principal.rolname FROM ("
        + grantees
        + ") grants JOIN pg_roles principal ON principal.oid=grants.grantee ORDER BY 1 LIMIT 2049"
    )
    principals = list((await session.execute(text(statement), {"schema": schema, "names": list(names)})).scalars())
    if len(principals) > 2048:
        raise RuntimeError("code-set native privilege destinations exceed the bound")
    return principals


async def _revoke_targets(session, schema, names, owner_role, *, namespace=False):
    """Quote every non-owner grantee for one native privilege change."""
    roles = await _acl_grantees(session, schema, names, namespace=namespace)
    return ", ".join(["PUBLIC", *(native._quoted(role) for role in roles if role != owner_role)])


async def protect_tables(session, schema, models, settings, *, candidate=False, nowait=True):
    """Apply native ownership and batch grants so the cutover cost stays bounded per table."""
    names = tuple(model.__tablename__ for model in models)
    await native._lock_family(session, schema, tuple(sorted(names)), "ACCESS EXCLUSIVE", nowait=nowait)
    owner = native._quoted(settings.owner_role)
    namespace = native._quoted(schema)
    if candidate:
        grantees_sql = await _revoke_targets(session, schema, (), settings.owner_role, namespace=True)
        await session.execute(text(f"ALTER SCHEMA {namespace} OWNER TO {owner}"))
        await session.execute(text(f"REVOKE ALL ON SCHEMA {namespace} FROM {grantees_sql}"))
    await grant_read_access(session, schema, names, settings)


async def grant_read_access(session, schema, names, settings):
    """Apply current native grants to a complete, already locked group of tables."""
    owner = native._quoted(settings.owner_role)
    readers = ", ".join(native._quoted(reader) for reader in settings.reader_roles)
    grantees_sql = await _revoke_targets(session, schema, names, settings.owner_role)
    relations = [qualified(schema, name) for name in names]
    for relation in relations:
        await session.execute(text(f"ALTER TABLE {relation} OWNER TO {owner}"))
    tables = ", ".join(relations)
    # PostgreSQL revokes corresponding column grants with each table privilege.
    await session.execute(text(f"REVOKE ALL ON TABLE {tables} FROM {grantees_sql}"))
    # The login that switches a published heap inherits its owner's table privileges.
    # MAINTAIN allows native NOWAIT locks while keeping every data row read-only.
    from process.scoped_catalog_named_generation import TABLES as generation_tables

    immutable = ", ".join(
        qualified(schema, name) for name in names if schema != settings.schema or name not in generation_tables.values()
    )
    if immutable:
        await session.execute(text(f"REVOKE ALL ON TABLE {immutable} FROM {owner}"))
        await session.execute(text(f"GRANT SELECT, MAINTAIN ON TABLE {immutable} TO {owner}"))
    if readers:
        await session.execute(text(f"GRANT SELECT ON TABLE {tables} TO {readers}"))
        await session.execute(text(f"GRANT USAGE ON SCHEMA {native._quoted(schema)} TO {readers}"))
