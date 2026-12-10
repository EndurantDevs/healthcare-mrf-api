# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compiled terminal dictionary domains and native key-scoped effects.

COPY, admission, retention and publication remain in the shared family pipeline.
"""

from dataclasses import dataclass, replace

from sqlalchemy import Column, MetaData, String, Table, text
from sqlalchemy.dialects import postgresql

from db import models

_CLAIMS_DICTIONARY_SOURCE = "cms_physician_provider_service"
_CODE_CATALOG_ARCHIVE_INDEXES = tuple(
    index for index in models.CodeCatalog.__my_additional_indexes__ if index.get("name") != "code_catalog_type_page_idx"
)


def is_code_catalog_page_index(index):
    """Keep the shared API page index outside the scoped dictionary archive format."""
    return (
        index["keys"] == ["code_type", "code_system", "code"]
        and index["method"] == "btree"
        and index["indnkeyatts"] == index["indnatts"] == 3
        and index["indisvalid"]
        and index["indimmediate"]
        and not index["indisunique"]
        and not index["indisprimary"]
        and index["predicate"] is None
        and index["expressions"] is None
        and index["options"] == "0 0 0"
        and all(
            (
                attribute["opclass_schema"],
                attribute["opclass_name"],
                attribute["collation_schema"],
                attribute["collation_name"],
            )
            == ("pg_catalog", "text_ops", "pg_catalog", "default")
            for attribute in index["key_attributes"]
        )
    )


async def validate_claims_dictionary_closure(session, schema_name):
    """Require the complete current procedure/code slice through indexed set checks."""
    from process import reference_family_archive as native

    native._require_transaction(session)
    schema = native._quoted(native._schema_name(schema_name))
    catalog = f"{schema}.claims_code_catalog"
    crosswalk = f"{schema}.claims_code_crosswalk"
    for model in _CLAIMS_SCOPED_MODELS:
        if await session.scalar(text(f"SELECT count(*)>100000 FROM {schema}.{native._quoted(model.__tablename__)}")):
            raise native.ReferenceFamilyArchiveError("claims dictionary publication bound is exceeded")
        if await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {schema}.{native._quoted(model.__tablename__)} WHERE source IS DISTINCT FROM :source)"
            ),
            {"source": _CLAIMS_DICTIONARY_SOURCE},
        ):
            raise native.ReferenceFamilyArchiveError("claims dictionary contains a foreign source")
    for system, code in (("from_system", "from_code"), ("to_system", "to_code")):
        if await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {crosswalk} edge WHERE NOT EXISTS(SELECT 1 FROM {catalog} code WHERE code.code_system=edge.{system} AND code.code=edge.{code}))"
            )
        ):
            raise native.ReferenceFamilyArchiveError("claims crosswalk endpoint is missing")
    await _validate_claims_procedures(session, schema, catalog, crosswalk)


async def _validate_claims_procedures(session, schema, catalog, crosswalk):
    """Preserve the producer's exact six procedure-edge forms independently of Rx closure."""
    from api.code_systems import INTERNAL_PROCEDURE_CODE_SYSTEM
    from process import reference_family_archive as native

    if await session.scalar(
        text(f"""
        SELECT EXISTS(SELECT 1 FROM {schema}.pricing_procedure procedure
        WHERE UPPER(BTRIM(procedure.reported_code)) ~ '^[A-Z0-9]{{5}}$'
          AND UPPER(BTRIM(procedure.reported_code)) ~ '[0-9]'
          AND NOT EXISTS(SELECT 1 FROM {catalog} code WHERE code.code_system=:internal
                         AND code.code=procedure.procedure_code::text))
    """),
        {"internal": INTERNAL_PROCEDURE_CODE_SYSTEM},
    ):
        raise native.ReferenceFamilyArchiveError("claims procedure catalog closure is missing")
    if await session.scalar(
        text(f"""
        WITH src AS (
          SELECT procedure_code::text internal_code,UPPER(BTRIM(reported_code)) code,
            CASE WHEN UPPER(BTRIM(reported_code)) ~ '^[0-9]{{5}}$' THEN 'CPT'
                 WHEN UPPER(BTRIM(reported_code)) ~ '^D[0-9]{{4}}$' THEN 'CDT' ELSE 'HCPCS' END system
          FROM {schema}.pricing_procedure
          WHERE UPPER(BTRIM(reported_code)) ~ '^[A-Z0-9]{{5}}$' AND UPPER(BTRIM(reported_code)) ~ '[0-9]'
        ), expected AS (
          SELECT system from_system,code from_code,:internal to_system,internal_code to_code FROM src
          UNION ALL SELECT :internal,internal_code,system,code FROM src
          UNION ALL SELECT system,code,'HCPCS',code FROM src WHERE system IN ('CPT','CDT')
          UNION ALL SELECT 'HCPCS',code,system,code FROM src WHERE system IN ('CPT','CDT')
          UNION ALL SELECT 'HCPCS',code,:internal,internal_code FROM src WHERE system IN ('CPT','CDT')
          UNION ALL SELECT :internal,internal_code,'HCPCS',code FROM src WHERE system IN ('CPT','CDT')
        ) SELECT EXISTS(SELECT 1 FROM expected e WHERE NOT EXISTS(
          SELECT 1 FROM {crosswalk} edge WHERE
            (edge.from_system,edge.from_code,edge.to_system,edge.to_code)=
            (e.from_system,e.from_code,e.to_system,e.to_code)))
    """),
        {"internal": INTERNAL_PROCEDURE_CODE_SYSTEM},
    ):
        raise native.ReferenceFamilyArchiveError("claims procedure crosswalk closure is missing")


async def prepare_archive_dictionary(
    session,
    importer,
    *,
    incoming_schema,
    current_schema,
    destination_schema,
    catalog_publication,
    source_copy,
    rollback=False,
):
    """Build and check the two shared dictionary heaps without mutating serving rows."""
    from process import reference_family_archive as native
    from process.scoped_catalog_publication import CatalogPublicationPolicy
    from process.shared_catalog_writer import finish_catalog_copy, prepare_catalog_copy

    if not isinstance(catalog_publication, CatalogPublicationPolicy) or not isinstance(
        source_copy, native.ReferenceFamilySourceCopy
    ):
        raise native.ReferenceFamilyArchiveError(
            "archive dictionary publication requires configured grants and bounded COPY"
        )
    if importer not in ("claims-pricing", "drug-claims") or catalog_publication.schema != destination_schema:
        raise native.ReferenceFamilyArchiveError("archive dictionary publication scope differs")
    if rollback and current_schema is None:
        raise native.ReferenceFamilyArchiveError("reference dictionary rollback scope is invalid")
    candidate = await prepare_catalog_copy(
        session, destination_schema, (models.CodeCatalog, models.CodeCrosswalk), catalog_publication, source_copy
    )
    await _lock_reference_dictionary(session, destination_schema)
    schemas_by_input = dict(
        incoming_schema=incoming_schema,
        current_schema=current_schema,
        destination_schema=destination_schema,
        candidate_schema=candidate.schema,
    )
    if importer == "claims-pricing":
        await _replace_claims_slice(session, **schemas_by_input)
    else:
        await _apply_drug_effects(session, **schemas_by_input, rollback=rollback)
    await finish_catalog_copy(session, candidate)
    return candidate


def _require_terminal_manual_cutover(spec, manifest, cutover):
    """Terminal history never authorizes an automatic producer-generation cutover."""
    from process import reference_family_archive as native

    if spec.importer_id in native.TERMINAL_CAPTURE_IMPORTERS and (
        cutover.authority != "manual"
        or manifest.publication_authority != "manual-only"
        or manifest.source_serving_generation is not None
    ):
        raise native.ReferenceFamilyArchiveError("terminal reference captures require explicit manual activation")


async def archive_companion_generation(session, schema, importer):
    """Read the installed logical slot when the archive target supports coordinated writers."""
    from process import reference_family_archive as native
    from process.shared_catalog_writer_handoff import companion_generation

    if await native._relation_oid(session, schema, "catalog_writer_generation") is None:
        return None
    return await companion_generation(session, schema, importer)


async def _advance_archive_companions(session, incumbent, publication_id):
    """Compare the captured target generation before a protected terminal archive swap."""
    from process import reference_family_archive as native
    from process.shared_catalog_writer_publication import _set_companion_generation

    schema = incumbent.schema_name
    if await native._relation_oid(session, schema, "catalog_writer_generation") is None:
        if incumbent.companion_generation is not None:
            raise native.ReferenceFamilyArchiveError("archive companion generation is unavailable")
        return None
    published = str(publication_id)
    await _set_companion_generation(session, schema, incumbent.importer_id, incumbent.companion_generation, published)
    return published


def _current_mirror_schema(importer, live, installed_names):
    from process import reference_family_archive as native

    if importer != "claims-pricing":
        return live
    mirror_names = {model.__tablename__ for model in _CLAIMS_SCOPED_MODELS}
    if not mirror_names.intersection(installed_names):
        return None
    if not mirror_names.issubset(installed_names):
        raise native.ReferenceFamilyArchiveError("claims dictionary predecessor is incomplete")
    return live


async def grant_claims_taxonomy_inputs(session, stage_schema, live_schema):
    """Grant the configured taxonomy builder access to its two staged claims inputs."""
    from process import reference_family_archive as native
    from process.procedure_taxonomy_signals import procedure_taxonomy_publisher_role
    from process.scoped_catalog_named_storage import qualified

    reader = procedure_taxonomy_publisher_role(live_schema)
    if reader:
        tables = ", ".join(qualified(stage_schema, name) for name in ("pricing_provider", "pricing_provider_procedure"))
        await session.execute(text(f"GRANT SELECT ON TABLE {tables} TO {native._quoted(reader)}"))


async def _prepare_companion_grants(session, spec, stage, live, predecessor, policy):
    """Prepare native owner and SELECT grants on privately loaded archive tables before publication."""
    from process import reference_family_archive as native
    from process import scoped_catalog_named_storage as storage

    if predecessor:
        await native.create_model_family_predecessor_schema(session, spec.importer_id, predecessor)
    readers = ", ".join(native._quoted(reader) for reader in policy.reader_roles)
    if policy.companion_owner is not None:
        owner = native._quoted(policy.companion_owner)
        await session.execute(text(f"GRANT CREATE ON SCHEMA {native._quoted(stage)} TO {owner}"))
        await storage.grant_read_access(
            session, stage, spec.table_names, replace(policy, owner_role=policy.companion_owner)
        )
        await session.execute(text(f"REVOKE CREATE ON SCHEMA {native._quoted(stage)} FROM {owner}"))
    else:
        if await native._relation_oid(session, live, "catalog_writer_generation") is not None:
            raise native.ReferenceFamilyArchiveError("archive publication requires the configured companion owner")
        stage_tables = ", ".join(storage.qualified(stage, name) for name in spec.table_names)
        await session.execute(text(f"GRANT SELECT ON TABLE {stage_tables} TO {readers}"))
    if spec.importer_id == "claims-pricing":
        await grant_claims_taxonomy_inputs(session, stage, live)
    await session.execute(text(f"GRANT USAGE ON SCHEMA {native._quoted(live)} TO {readers}"))
    if predecessor:
        from process.reference_family_terminal_rollback import grant_retained_usage

        await grant_retained_usage(session, predecessor, policy, spec.importer_id)


async def _exchange_archive_companions(session, spec, stage, live, predecessor, installed_names):
    from process import reference_family_archive as native
    from process.scoped_catalog_named_storage import qualified

    for name in spec.table_names:
        if name in installed_names:
            await session.execute(text(f"ALTER TABLE {qualified(live, name)} SET SCHEMA {native._quoted(predecessor)}"))
        await session.execute(text(f"ALTER TABLE {qualified(stage, name)} SET SCHEMA {native._quoted(live)}"))
    await session.execute(text(f"DROP SCHEMA {native._quoted(stage)} RESTRICT"))


async def activate_terminal_archive(session, spec, ownership, incumbent, manifest, validation, cutover):
    """Prepare dictionary changes and atomically swap them with the already loaded archive tables."""
    from process import reference_family_archive as native
    from process.reference_family_terminal_rollback import publish_with_rollback, require_managed_generations

    live = incumbent.schema_name
    installed_names = tuple(name for name, installed in incumbent.relation_oids if installed is not None)
    if installed_names:
        await native._lock_family(session, live, tuple(sorted(installed_names)), "SHARE", nowait=True)
    await native._lock_family(session, ownership.schema_name, tuple(sorted(spec.archive_names)), "SHARE", nowait=True)
    ownership = await native.verify_reference_family_stage_ownership(session, ownership)
    await native._verify_incumbent(session, incumbent)
    candidate = await prepare_archive_dictionary(
        session,
        spec.importer_id,
        incoming_schema=ownership.schema_name,
        current_schema=_current_mirror_schema(spec.importer_id, live, installed_names),
        destination_schema=live,
        catalog_publication=cutover.catalog_publication,
        source_copy=cutover.source_copy,
    )
    await require_managed_generations(session, candidate, cutover.catalog_publication)
    predecessor = native.reference_family_predecessor_schema(ownership.dataset_id) if installed_names else None
    await _prepare_companion_grants(
        session, spec, ownership.schema_name, live, predecessor, cutover.catalog_publication
    )

    async def swap_companions():
        """Move the completely locked family without copying its data."""
        await _exchange_archive_companions(session, spec, ownership.schema_name, live, predecessor, installed_names)

    # Both sides must be available before the first move; pinned source and destination readers keep serving between retries.
    families = ((ownership.schema_name, spec.table_names),)
    if installed_names:
        families += ((live, installed_names),)
    published = await _advance_archive_companions(session, incumbent, ownership.dataset_id)
    if spec.importer_id == "claims-pricing":
        from process.procedure_taxonomy_signals import mark_procedure_taxonomy_inputs_changed

        await mark_procedure_taxonomy_inputs_changed(live, lambda statement: session.execute(text(statement)))
    retained, rollback = await publish_with_rollback(
        session, candidate, installed_names, published, families, swap_companions
    )
    return native.ReferenceFamilyActivationReceipt(
        spec.importer_id,
        manifest.source_metadata_sha256,
        ownership.relation_oids,
        incumbent.relation_oids,
        predecessor,
        validation.tables,
        dictionary_predecessor_schema=retained,
        previous_companion_generation=incumbent.companion_generation,
        published_companion_generation=published,
        terminal_rollback=rollback,
    )


async def replace_claims_dictionary_slice(
    session, *, incoming_schema, current_schema, destination_schema, catalog_publication=None, source_copy=None
):
    """Apply a retained claims slice through an isolated dictionary copy and a short table swap."""
    from process.shared_catalog_writer import activate_catalog_copy

    candidate = await prepare_archive_dictionary(
        session,
        "claims-pricing",
        incoming_schema=incoming_schema,
        current_schema=current_schema,
        destination_schema=destination_schema,
        catalog_publication=catalog_publication,
        source_copy=source_copy,
    )
    return await activate_catalog_copy(session, candidate)


async def apply_reference_dictionary_effects(
    session,
    *,
    incoming_schema,
    current_schema,
    destination_schema="mrf",
    rollback=False,
    catalog_publication=None,
    source_copy=None,
):
    """Publish or restore the exact drug dictionary effects without writing through serving names."""
    from process.shared_catalog_writer import activate_catalog_copy

    candidate = await prepare_archive_dictionary(
        session,
        "drug-claims",
        incoming_schema=incoming_schema,
        current_schema=current_schema,
        destination_schema=destination_schema,
        rollback=rollback,
        catalog_publication=catalog_publication,
        source_copy=source_copy,
    )
    return await activate_catalog_copy(session, candidate)


async def _replace_claims_slice(session, *, incoming_schema, current_schema, destination_schema, candidate_schema):
    """CAS an exact owned slice while preserving every unrelated key and payload."""
    from process import reference_family_archive as native

    native._require_transaction(session)
    incoming_schema = native._schema_name(incoming_schema)
    destination_schema = native._schema_name(destination_schema)
    current_schema = None if current_schema is None else native._schema_name(current_schema)
    await native.validate_claims_dictionary_closure(session, incoming_schema)
    for model in _CLAIMS_SCOPED_MODELS:
        live = f"{native._quoted(destination_schema)}.{native._quoted(model.__source_table__)}"
        incoming = f"{native._quoted(incoming_schema)}.{native._quoted(model.__tablename__)}"
        if current_schema is None:
            if await session.scalar(
                text(f"SELECT EXISTS(SELECT 1 FROM {live} WHERE source=:source)"), {"source": _CLAIMS_DICTIONARY_SOURCE}
            ):
                raise native.ReferenceFamilyArchiveError("unregistered claims dictionary predecessor")
        elif not await native._is_model_table_equal(
            session,
            model,
            left_schema=destination_schema,
            left_name=model.__source_table__,
            right_schema=current_schema,
            right_name=model.__tablename__,
            left_predicate=_source_model_predicate(model),
        ):
            raise native.ReferenceFamilyArchiveError("claims dictionary predecessor changed")
        join = " AND ".join(
            f"live.{native._quoted(column.name)}=incoming.{native._quoted(column.name)}"
            for column in model.__table__.primary_key.columns
        )
        if await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {incoming} incoming JOIN {live} live ON {join} WHERE live.source IS DISTINCT FROM :source)"
            ),
            {"source": _CLAIMS_DICTIONARY_SOURCE},
        ):
            raise native.ReferenceFamilyArchiveError("claims dictionary key belongs to another source")
    # Both collision sets must pass before changing either private table.
    for model in _CLAIMS_SCOPED_MODELS:
        live = f"{native._quoted(candidate_schema)}.{native._quoted(model.__source_table__)}"
        incoming = f"{native._quoted(incoming_schema)}.{native._quoted(model.__tablename__)}"
        columns = ",".join(native._quoted(column.name) for column in model.__table__.columns)
        await session.execute(text(f"DELETE FROM {live} WHERE source=:source"), {"source": _CLAIMS_DICTIONARY_SOURCE})
        await session.execute(text(f"INSERT INTO {live} ({columns}) SELECT {columns} FROM {incoming}"))
        if not await native._is_model_table_equal(
            session,
            model,
            left_schema=candidate_schema,
            left_name=model.__source_table__,
            right_schema=incoming_schema,
            right_name=model.__tablename__,
            left_predicate=_source_model_predicate(model),
        ):
            raise native.ReferenceFamilyArchiveError("claims dictionary publication differs")


class ClaimsCodeCatalog:
    """Immutable native copy of the exact claims-owned shared catalog slice."""

    __tablename__ = "claims_code_catalog"
    __source_table__ = "code_catalog"
    __table__ = models.CodeCatalog.__table__.to_metadata(MetaData(), name=__tablename__)
    __my_additional_indexes__ = _CODE_CATALOG_ARCHIVE_INDEXES


class ClaimsCodeCrosswalk:
    """Immutable native copy of the exact claims-owned shared crosswalk slice."""

    __tablename__ = "claims_code_crosswalk"
    __source_table__ = "code_crosswalk"
    __table__ = models.CodeCrosswalk.__table__.to_metadata(MetaData(), name=__tablename__)
    __my_additional_indexes__ = models.CodeCrosswalk.__my_additional_indexes__


_CLAIMS_SCOPED_MODELS = (ClaimsCodeCatalog, ClaimsCodeCrosswalk)


class DrugClaimsCodeCatalog:
    """Complete native payloads for the prescription family's referenced codes."""

    __tablename__ = "drug_claims_code_catalog"
    __source_table__ = "code_catalog"
    __table__ = models.CodeCatalog.__table__.to_metadata(MetaData(), name=__tablename__)
    __my_additional_indexes__ = _CODE_CATALOG_ARCHIVE_INDEXES


class DrugClaimsCodeCrosswalk:
    """Complete native edges touching the prescription family's internal keys."""

    __tablename__ = "drug_claims_code_crosswalk"
    __source_table__ = "code_crosswalk"
    __table__ = models.CodeCrosswalk.__table__.to_metadata(MetaData(), name=__tablename__)
    __my_additional_indexes__ = models.CodeCrosswalk.__my_additional_indexes__


def _dictionary_effect_model(name, model, *, legacy=False):
    """Compile native key/preimage heaps; no executable expressions or row hooks."""
    table = Table(
        name,
        MetaData(),
        *(Column(column.name, column.type, primary_key=True) for column in model.__table__.primary_key.columns),
        Column("baseline_image", postgresql.JSONB),
        Column("before_image", postgresql.JSONB),
        Column("after_image", postgresql.JSONB),
        *(
            (Column("destination_oid", postgresql.OID, nullable=False),)
            if legacy
            else (
                Column("destination_schema", String(63), nullable=False),
                Column("destination_name", String(63), nullable=False),
            )
        ),
    )
    return type(name.title().replace("_", ""), (), {"__tablename__": name, "__table__": table})


_DRUG_SCOPED_MODELS = (DrugClaimsCodeCatalog, DrugClaimsCodeCrosswalk)
_DRUG_EFFECT_MODELS = tuple(
    _dictionary_effect_model(name, model)
    for name, model in zip(
        ("drug_claims_catalog_effect", "drug_claims_crosswalk_effect"), _DRUG_SCOPED_MODELS, strict=True
    )
)


_LEGACY_DRUG_EFFECT_MODELS = tuple(
    _dictionary_effect_model(effect.__tablename__, mirror, legacy=True)
    for mirror, effect in zip(_DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS, strict=True)
)


class LegacyDictionaryEffectWriteRequired(RuntimeError):
    """Keep an unfinished old operation intact until its named-table transition is approved."""

    action = "transition-legacy-dictionary-effect-tables"

    def __init__(self, relations):
        self.relations = tuple(relations)
        super().__init__("reference_dictionary_legacy_writer_requires_named_preparation")


async def _effect_edition(session, mirror, effect, schema_name):
    """Admit complete named or original column editions without interpreting stored IDs."""
    from process import reference_family_archive as native

    relation = f"{native._quoted(native._schema_name(schema_name))}.{native._quoted(effect.__tablename__)}"
    column_rows = (
        await session.execute(
            text("""SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
        a.attgenerated::text,a.attidentity::text,d.oid IS NOT NULL,
        EXISTS(SELECT 1 FROM pg_constraint c WHERE c.conrelid=a.attrelid AND c.contype='p'
          AND a.attnum=ANY(c.conkey))
        FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
        WHERE a.attrelid=to_regclass(:relation) AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum"""),
            {"relation": relation},
        )
    ).all()

    def normalized(type_name):
        """Normalize native and model column type spelling for edition comparison."""
        return type_name.upper().replace("CHARACTER VARYING", "VARCHAR").replace(" ", "")

    observed_columns_by_name = {
        column_record[0]: (normalized(column_record[1]), *column_record[2:]) for column_record in column_rows
    }
    if len(observed_columns_by_name) != len(column_rows):
        raise native.ReferenceFamilyArchiveError("reference dictionary effect column edition differs")
    for edition, model in (
        ("named", effect),
        ("legacy", _LEGACY_DRUG_EFFECT_MODELS[_DRUG_SCOPED_MODELS.index(mirror)]),
    ):
        expected_columns_by_name = {
            column.name: (
                normalized(str(column.type.compile(dialect=postgresql.dialect()))),
                not column.nullable,
                "",
                "",
                False,
                column.primary_key,
            )
            for column in model.__table__.columns
        }
        if observed_columns_by_name == expected_columns_by_name:
            return edition
    raise native.ReferenceFamilyArchiveError("reference dictionary effect column edition differs")


async def _require_named_effect_writer(session, stage_schema):
    legacy_relations = []
    for mirror, effect in zip(_DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS, strict=True):
        if await _effect_edition(session, mirror, effect, stage_schema) == "legacy":
            legacy_relations.append((stage_schema, effect.__tablename__))
    if legacy_relations:
        raise LegacyDictionaryEffectWriteRequired(legacy_relations)


@dataclass(frozen=True)
class TerminalReferenceCapability:
    """Two genuine producer domains sharing the same protected native mechanics."""

    importers: tuple[str, ...]
    phase: str
    dictionary_models: tuple[type, ...]
    effect_models: tuple[type, ...] = ()


TERMINAL_CAPABILITIES = {
    "claims-pricing": TerminalReferenceCapability(
        ("claims-pricing", "claims-procedures"), "claims-pricing finalized", _CLAIMS_SCOPED_MODELS
    ),
    "drug-claims": TerminalReferenceCapability(
        ("drug-claims",), "drug-claims finalized", _DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS
    ),
}


def _ownership_spec(ownership):
    from process import reference_family_archive as native

    spec = native.reference_family_spec(
        ownership.importer_id,
        canonical=ownership.importer_id == "mrf" and native.STAGE_TABLE in dict(ownership.relation_oids),
    )
    if ownership.importer_id == "drug-claims" and any(
        name in dict(ownership.relation_oids)
        for name in reference_family_receive_spec("drug-claims").table_names
        if name not in spec.table_names
    ):
        spec = reference_family_receive_spec("drug-claims")
    return spec


def reference_family_receive_spec(importer_id):
    """Receive keeps exact destination effects; portable SOURCE contains only genuine result models."""
    from process import reference_family_archive as native

    spec = native.reference_family_spec(importer_id)
    capability = TERMINAL_CAPABILITIES.get(importer_id)
    return replace(spec, model_types=(*spec.model_types, *capability.effect_models)) if capability else spec


def terminal_incumbent_presence(importer_id, pairs):
    """Allow complete ordinary serving heaps only while every scoped heap remains absent."""
    from process import reference_family_archive as native

    capability = TERMINAL_CAPABILITIES[importer_id]
    scoped_names = {model.__tablename__ for model in (*capability.dictionary_models, *capability.effect_models)}
    scoped_flags = [oid is not None for name, oid in pairs if name in scoped_names]
    if any(scoped_flags) and not all(scoped_flags):
        raise native.ReferenceFamilyArchiveError("terminal reference dictionary family is incomplete")
    return [oid is not None for name, oid in pairs if all(scoped_flags) or name not in scoped_names]


async def require_terminal_empty_incumbent(session, incumbent):
    """An unregistered ordinary predecessor must be native and entirely empty, not adopted data."""
    from process import reference_family_archive as native

    pairs = [(name, oid) for name, oid in incumbent.relation_oids if oid is not None]
    if not pairs:
        return
    await native.require_native_read_catalog(session, tuple(oid for _name, oid in pairs))
    expression = " OR ".join(
        f"EXISTS(SELECT 1 FROM {native._quoted(incumbent.schema_name)}.{native._quoted(name)})" for name, _oid in pairs
    )
    if await session.scalar(text("SELECT " + expression)) is not False:
        raise native.ReferenceFamilyArchiveError("unregistered terminal reference predecessor is not empty")


def _source_model_name(model):
    """Use only a compiled reviewed source name, never a request selector."""
    return getattr(model, "__source_table__", model.__tablename__)


def _source_model_predicate(model, schema_name="mrf"):
    """Select the exact fixed claims producer slice for native acquisition."""
    from process import reference_family_archive as native

    if model in _CLAIMS_SCOPED_MODELS:
        return f"WHERE canonical.source='{_CLAIMS_DICTIONARY_SOURCE}'"
    if model in _DRUG_SCOPED_MODELS:
        schema = native._quoted(native._schema_name(schema_name))
        keys = f"{schema}.pricing_prescription"

        def internal(system, code):
            """Match only a compiled internal prescription key."""
            return f"EXISTS(SELECT 1 FROM {keys} rx WHERE rx.rx_code_system={system} AND rx.rx_code={code})"

        if model is DrugClaimsCodeCrosswalk:
            return (
                "WHERE "
                + internal("canonical.from_system", "canonical.from_code")
                + " OR "
                + internal("canonical.to_system", "canonical.to_code")
            )
        crosswalk_ref = f"{schema}.code_crosswalk"
        return (
            "WHERE "
            + internal("canonical.code_system", "canonical.code")
            + f" OR EXISTS(SELECT 1 FROM {crosswalk_ref} edge WHERE ("
            + internal("edge.from_system", "edge.from_code")
            + " OR "
            + internal("edge.to_system", "edge.to_code")
            + ") AND ("
            + "(canonical.code_system,canonical.code)=(edge.from_system,edge.from_code) OR "
            + "(canonical.code_system,canonical.code)=(edge.to_system,edge.to_code)))"
        )
    return ""


async def validate_prescription_dictionary_closure(session, schema_name):
    """Require exact internal/endpoint closure and symmetric optional Rx mappings."""
    from process import reference_family_archive as native

    native._require_transaction(session)
    schema = native._quoted(native._schema_name(schema_name))
    catalog = f"{schema}.{native._quoted(DrugClaimsCodeCatalog.__tablename__)}"
    crosswalk_ref = f"{schema}.{native._quoted(DrugClaimsCodeCrosswalk.__tablename__)}"
    prescription_ref = f"{schema}.pricing_prescription"
    for model in _DRUG_SCOPED_MODELS:
        if await session.scalar(text(f"SELECT count(*)>100000 FROM {schema}.{native._quoted(model.__tablename__)}")):
            raise native.ReferenceFamilyArchiveError("claims dictionary publication bound is exceeded")
    for system, code in (("from_system", "from_code"), ("to_system", "to_code")):
        if await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {crosswalk_ref} edge WHERE NOT EXISTS(SELECT 1 FROM {catalog} code WHERE (code.code_system,code.code)=(edge.{system},edge.{code})))"
            )
        ):
            raise native.ReferenceFamilyArchiveError("prescription crosswalk endpoint is missing")
    if await session.scalar(
        text(f"""
        SELECT EXISTS(SELECT 1 FROM {prescription_ref} rx WHERE rx.rx_code_system<>'HP_RX_CODE'
          OR NOT EXISTS(SELECT 1 FROM {catalog} code WHERE (code.code_system,code.code)=(rx.rx_code_system,rx.rx_code))
          OR NOT EXISTS(SELECT 1 FROM {crosswalk_ref} edge WHERE
             (edge.from_system,edge.from_code,edge.to_system,edge.to_code)=
             (rx.rx_code_system,rx.rx_code,rx.rx_code_system,rx.rx_code)
             AND edge.match_type='exact' AND edge.confidence=1))
    """)
    ):
        raise native.ReferenceFamilyArchiveError("prescription internal identity closure is missing")
    for name in ("pricing_provider_prescription", "pricing_provider_rx_rollup"):
        if await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {schema}.{name} provider WHERE NOT EXISTS(SELECT 1 FROM {prescription_ref} rx WHERE (rx.rx_code_system,rx.rx_code)=(provider.rx_code_system,provider.rx_code)))"
            )
        ):
            raise native.ReferenceFamilyArchiveError("prescription serving dimension closure is missing")
    await _validate_prescription_edges(session, prescription_ref, catalog, crosswalk_ref)
    await validate_prescription_rollup(session, schema_name)


async def _validate_prescription_edges(session, prescription_ref, catalog, crosswalk_ref):
    """Reject unrelated endpoints, asymmetric mappings and non-native external systems."""
    from process import reference_family_archive as native

    if await session.scalar(
        text(f"""
        SELECT EXISTS(SELECT 1 FROM {crosswalk_ref} edge WHERE NOT (
          EXISTS(SELECT 1 FROM {prescription_ref} rx WHERE
            (rx.rx_code_system,rx.rx_code)=(edge.from_system,edge.from_code)) OR
          EXISTS(SELECT 1 FROM {prescription_ref} rx WHERE
            (rx.rx_code_system,rx.rx_code)=(edge.to_system,edge.to_code))) OR
          NOT EXISTS(SELECT 1 FROM {crosswalk_ref} reverse WHERE
            (reverse.from_system,reverse.from_code,reverse.to_system,reverse.to_code)=
            (edge.to_system,edge.to_code,edge.from_system,edge.from_code)
            AND (reverse.match_type,reverse.confidence) IS NOT DISTINCT FROM (edge.match_type,edge.confidence)))
    """)
    ):
        raise native.ReferenceFamilyArchiveError("prescription symmetric crosswalk closure is missing")
    if await session.scalar(
        text(f"""
        SELECT EXISTS(SELECT 1 FROM {catalog} code WHERE NOT (
          EXISTS(SELECT 1 FROM {prescription_ref} rx WHERE (rx.rx_code_system,rx.rx_code)=(code.code_system,code.code)) OR
          EXISTS(SELECT 1 FROM {crosswalk_ref} edge WHERE (code.code_system,code.code)=(edge.from_system,edge.from_code)
             OR (code.code_system,code.code)=(edge.to_system,edge.to_code))))
    """)
    ):
        raise native.ReferenceFamilyArchiveError("prescription catalog contains an unrelated key")
    if await session.scalar(
        text(f"""
        SELECT EXISTS(SELECT 1 FROM {crosswalk_ref} edge WHERE NOT (
          (edge.from_system='HP_RX_CODE' AND edge.to_system IN ('NDC','RXNORM')) OR
          (edge.to_system='HP_RX_CODE' AND edge.from_system IN ('NDC','RXNORM')) OR
          (edge.from_system='HP_RX_CODE' AND edge.to_system='HP_RX_CODE' AND edge.from_code=edge.to_code))
          OR edge.match_type IS NULL OR edge.match_type NOT IN ('exact','normalized')
          OR edge.confidence IS NULL OR edge.confidence<0 OR edge.confidence>1)
    """)
    ):
        raise native.ReferenceFamilyArchiveError("prescription crosswalk domain is invalid")


async def validate_prescription_rollup(session, schema_name, *, require_binding=False, provider_schema="mrf"):
    """Compare the full aggregate and declared provider name, preserving old numeric editions."""
    from db.prescription_autocomplete_rollup_sql import prescription_autocomplete_rollup_insert_sql
    from process import reference_family_archive as native

    schema = native._schema_name(schema_name)
    model = models.PricingProviderPrescriptionAutocomplete
    columns = ",".join(
        native._quoted(column.name)
        for column in model.__table__.columns
        if column.name != "source_relation_fingerprint"
    )
    expected = prescription_autocomplete_rollup_insert_sql(
        schema=schema,
        rollup_table=model.__tablename__,
        provider_table="pricing_provider_prescription",
        select_only=True,
    )
    actual = f"SELECT {columns} FROM {native._quoted(schema)}.{native._quoted(model.__tablename__)}"
    if await session.scalar(
        text(f"""
        WITH expected AS ({expected}), differences AS (
          ({actual} EXCEPT ALL SELECT {columns} FROM expected) UNION ALL
          (SELECT {columns} FROM expected EXCEPT ALL {actual}))
        SELECT EXISTS(SELECT 1 FROM differences)
    """)
    ):
        raise native.ReferenceFamilyArchiveError("prescription autocomplete aggregate differs")
    if require_binding and await session.scalar(
        text(f"""
        SELECT EXISTS(SELECT 1 FROM {native._quoted(schema)}.{native._quoted(model.__tablename__)}
          WHERE source_relation_fingerprint IS NULL OR (source_relation_fingerprint !~ '^[0-9]+$'
            AND source_relation_fingerprint IS DISTINCT FROM :provider))
    """),
        {"provider": native._schema_name(provider_schema) + ".pricing_provider_prescription"},
    ):
        raise native.ReferenceFamilyArchiveError("prescription autocomplete binding differs")


def _dictionary_key_join(model, left, right):
    from process import reference_family_archive as native

    return " AND ".join(
        f"{left}.{native._quoted(column.name)}={right}.{native._quoted(column.name)}"
        for column in model.__table__.primary_key.columns
    )


async def _lock_reference_dictionary(session, schema_name):
    """Lock the two declared global heaps before observing their native catalog shape."""
    from process import reference_family_archive as native

    native._require_transaction(session)
    schema_name = native._schema_name(schema_name)
    names = ("code_catalog", "code_crosswalk")
    await native._lock_family(session, schema_name, names, "SHARE", nowait=True)
    addresses = tuple([await native._relation_oid(session, schema_name, name) for name in names])
    if any(address is None for address in addresses):
        raise native.ReferenceFamilyArchiveError("claims shared dictionary is unavailable")
    await native.require_native_read_catalog(session, addresses)
    return tuple((schema_name, name) for name in names)


async def prepare_reference_dictionary_effects(session, ownership, *, destination_schema="mrf", max_bytes):
    """Capture bounded native preimages before receive writes close; never change shared rows."""
    from process import reference_family_archive as native

    native._require_transaction(session)
    if ownership.importer_id != "drug-claims" or type(max_bytes) is not int or max_bytes <= 0:
        raise native.ReferenceFamilyArchiveError("reference dictionary effect scope is invalid")
    await native.verify_reference_family_stage_ownership(session, ownership)
    await validate_prescription_dictionary_closure(session, ownership.schema_name)
    await _require_named_effect_writer(session, ownership.schema_name)
    destination_schema = native._schema_name(destination_schema)
    await session.execute(
        text(f"""
        UPDATE {native._quoted(ownership.schema_name)}.pricing_provider_rx_rollup
        SET source_relation_fingerprint=:provider
    """),
        {"provider": destination_schema + ".pricing_provider_prescription"},
    )
    current = await native.capture_reference_family_incumbent(
        session, importer_id="drug-claims", schema_name=destination_schema
    )
    scoped_names = {model.__tablename__ for model in (*_DRUG_SCOPED_MODELS, *_DRUG_EFFECT_MODELS)}
    current_present = any(oid is not None for name, oid in current.relation_oids if name in scoped_names)
    if current_present:
        await _require_terminal_current_binding(session, current)
    else:
        await require_terminal_empty_incumbent(session, current)
    await _lock_reference_dictionary(session, destination_schema)
    for mirror, effect in zip(_DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS, strict=True):
        await _capture_dictionary_effect_table(
            session, ownership.schema_name, destination_schema, mirror, effect, current_present
        )
    size = await session.scalar(
        text(
            "SELECT "
            + " + ".join(
                f"COALESCE((SELECT sum(pg_column_size(row_value))::bigint FROM {native._quoted(ownership.schema_name)}.{native._quoted(model.__tablename__)} row_value),0)"
                for model in native.reference_family_receive_spec("drug-claims").model_types
            )
        )
    )
    if type(size) is not int or size > max_bytes:
        raise native.ReferenceFamilyArchiveError("reference dictionary effect byte bound is exceeded")


async def _require_terminal_current_binding(session, incumbent):
    """A fabricated mirror/effect heap is not an installed predecessor."""
    from process import reference_family_archive as native

    metadata = tuple(
        [
            await native._relation_oid(session, "hp_snapshot_retention", name)
            for name in ("current_generation", "relation")
        ]
    )
    await native.require_native_read_catalog(session, metadata)
    rows = (
        await session.execute(
            text("""
        SELECT c.generation_id::text,r.schema_name,r.relation_name
        FROM hp_snapshot_retention.current_generation c JOIN hp_snapshot_retention.relation r USING(generation_id)
        WHERE c.importer_id=:importer AND c.dataset_key=:importer ORDER BY r.schema_name,r.relation_name
    """),
            {"importer": incumbent.importer_id},
        )
    ).all()
    expected_relations = tuple(
        sorted((incumbent.schema_name, name) for name, present in incumbent.relation_oids if present is not None)
    )
    if len({row[0] for row in rows}) != 1 or tuple((row[1], row[2]) for row in rows) != expected_relations:
        raise native.ReferenceFamilyArchiveError("reference dictionary predecessor is unregistered")


async def _capture_dictionary_effect_table(session, stage_schema, destination_schema, mirror, effect, current_present):
    from process import reference_family_archive as native

    stage, destination = native._quoted(stage_schema), native._quoted(destination_schema)
    effect_ref, incoming, live = (
        f"{stage}.{native._quoted(effect.__tablename__)}",
        f"{stage}.{native._quoted(mirror.__tablename__)}",
        f"{destination}.{native._quoted(mirror.__source_table__)}",
    )
    if await session.scalar(text(f"SELECT EXISTS(SELECT 1 FROM {effect_ref})")):
        raise native.ReferenceFamilyArchiveError("reference dictionary effects already exist")
    keys = ",".join(native._quoted(column.name) for column in mirror.__table__.primary_key.columns)
    current_ref = f"{destination}.{native._quoted(effect.__tablename__)}"
    if current_present:
        await _require_effect_destination(session, mirror, effect, destination_schema, destination_schema)
        key_query = f"SELECT {keys} FROM {incoming} UNION SELECT {keys} FROM {current_ref}"
        marker = "current_row." + native._quoted(next(iter(mirror.__table__.primary_key.columns)).name)
        baseline = f"CASE WHEN {marker} IS NULL THEN to_jsonb(live) ELSE current_row.baseline_image END"
        current_join = f"LEFT JOIN {current_ref} current_row ON {_dictionary_key_join(mirror, 'keys', 'current_row')}"
    else:
        key_query, baseline, current_join = f"SELECT {keys} FROM {incoming}", "to_jsonb(live)", ""
    collision = (
        (
            f"{marker} IS NOT NULL AND current_row.after_image IS DISTINCT FROM to_jsonb(live) OR {marker} IS NULL AND "
            if current_present
            else ""
        )
        + "to_jsonb(live) IS NOT NULL AND to_jsonb(incoming) IS NOT NULL AND to_jsonb(live) IS DISTINCT FROM to_jsonb(incoming)"
    )
    joins = f"FROM ({key_query}) keys LEFT JOIN {live} live ON {_dictionary_key_join(mirror, 'keys', 'live')} LEFT JOIN {incoming} incoming ON {_dictionary_key_join(mirror, 'keys', 'incoming')} {current_join}"
    if await session.scalar(text(f"SELECT EXISTS(SELECT 1 {joins} WHERE {collision})")):
        raise native.ReferenceFamilyArchiveError("reference dictionary predecessor or foreign key changed")
    await session.execute(
        text(f"""
        INSERT INTO {effect_ref}({keys},baseline_image,before_image,after_image,destination_schema,destination_name)
        SELECT {",".join("keys." + native._quoted(column.name) for column in mirror.__table__.primary_key.columns)},
          {baseline},to_jsonb(live),CASE WHEN to_jsonb(incoming) IS NULL THEN {baseline} ELSE to_jsonb(incoming) END,:destination_schema,:destination_name
        {joins}
    """),
        {"destination_schema": destination_schema, "destination_name": mirror.__source_table__},
    )
    if await session.scalar(text(f"SELECT count(*)>100000 FROM {effect_ref}")):
        raise native.ReferenceFamilyArchiveError("claims dictionary publication bound is exceeded")


async def validate_reference_dictionary_effects(session, ownership, *, destination_schema="mrf"):
    """Validate the closed local effect domain, including absent and removed keys."""
    from process import reference_family_archive as native

    if native._ownership_spec(ownership) != native.reference_family_receive_spec("drug-claims"):
        raise native.ReferenceFamilyArchiveError("reference dictionary effect inventory is incomplete")
    destination_schema = native._schema_name(destination_schema)
    await validate_prescription_rollup(
        session, ownership.schema_name, require_binding=True, provider_schema=destination_schema
    )
    schema = native._quoted(ownership.schema_name)
    for mirror, effect in zip(_DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS, strict=True):
        incoming, effects = (
            f"{schema}.{native._quoted(mirror.__tablename__)}",
            f"{schema}.{native._quoted(effect.__tablename__)}",
        )
        edition = await _effect_edition(session, mirror, effect, ownership.schema_name)
        marker = "effect." + native._quoted(next(iter(mirror.__table__.primary_key.columns)).name)
        destination = (
            "effect.destination_schema IS DISTINCT FROM :destination_schema "
            "OR effect.destination_name IS DISTINCT FROM :destination_name OR "
            if edition == "named"
            else ""
        )
        vector = " OR count(DISTINCT (destination_schema,destination_name))>1" if edition == "named" else ""
        join = _dictionary_key_join(mirror, "incoming", "effect")
        images = " OR ".join(
            f"(effect.{image} IS NOT NULL AND (jsonb_typeof(effect.{image})<>'object' OR "
            + " OR ".join(
                f"effect.{image}->>'{column.name}' IS DISTINCT FROM effect.{native._quoted(column.name)}::text"
                for column in mirror.__table__.primary_key.columns
            )
            + f" OR to_jsonb(jsonb_populate_record(NULL::{incoming},effect.{image})) IS DISTINCT FROM effect.{image}))"
            for image in ("baseline_image", "before_image", "after_image")
        )
        if await session.scalar(
            text(f"""
            SELECT EXISTS(SELECT 1 FROM {incoming} incoming LEFT JOIN {effects} effect ON {join}
              WHERE {marker} IS NULL OR effect.after_image IS DISTINCT FROM to_jsonb(incoming))
              OR EXISTS(SELECT 1 FROM {effects} effect LEFT JOIN {incoming} incoming ON {join}
              WHERE {marker} IS NULL OR {destination}{images}
              OR (to_jsonb(incoming) IS NULL AND effect.after_image IS DISTINCT FROM effect.baseline_image))
              OR (SELECT count(*)>100000{vector} FROM {effects})
        """),
            {"destination_schema": destination_schema, "destination_name": mirror.__source_table__}
            if edition == "named"
            else {},
        ):
            raise native.ReferenceFamilyArchiveError("reference dictionary effect closure differs")


async def _apply_drug_effects(
    session, *, incoming_schema, current_schema, destination_schema, candidate_schema, rollback=False
):
    """CAS all exact key preimages, then publish or restore in the owning transaction."""
    from process import reference_family_archive as native

    native._require_transaction(session)
    incoming_schema = native._schema_name(incoming_schema)
    destination_schema = native._schema_name(destination_schema)
    current_schema = None if current_schema is None else native._schema_name(current_schema)
    if rollback and current_schema is None:
        raise native.ReferenceFamilyArchiveError("reference dictionary rollback scope is invalid")
    for mirror, effect in zip(_DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS, strict=True):
        effects = f"{native._quoted(incoming_schema)}.{native._quoted(effect.__tablename__)}"
        live = f"{native._quoted(destination_schema)}.{native._quoted(mirror.__source_table__)}"
        fence = f"{native._quoted(current_schema)}.{native._quoted(effect.__tablename__)}" if rollback else effects
        image = "after_image" if rollback else "before_image"
        await _require_effect_destination(
            session, mirror, effect, current_schema if rollback else incoming_schema, destination_schema
        )
        if await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {fence} effect LEFT JOIN {live} live ON {_dictionary_key_join(mirror, 'effect', 'live')} WHERE effect.{image} IS DISTINCT FROM to_jsonb(live))"
            ),
        ):
            raise native.ReferenceFamilyArchiveError("reference dictionary destination changed")
        if rollback:
            await _require_effect_destination(session, mirror, effect, incoming_schema, destination_schema)
        if rollback and await session.scalar(
            text(
                f"SELECT EXISTS(SELECT 1 FROM {effects} effect LEFT JOIN {live} live ON {_dictionary_key_join(mirror, 'effect', 'live')} WHERE NOT EXISTS(SELECT 1 FROM {fence} current_row WHERE {_dictionary_key_join(mirror, 'effect', 'current_row')}) AND effect.baseline_image IS DISTINCT FROM to_jsonb(live))"
            ),
        ):
            raise native.ReferenceFamilyArchiveError("reference dictionary rollback key changed")
    for mirror, effect in zip(_DRUG_SCOPED_MODELS, _DRUG_EFFECT_MODELS, strict=True):
        await _write_dictionary_effects(
            session, mirror, effect, incoming_schema, current_schema, candidate_schema, rollback
        )


async def _require_effect_destination(session, mirror, effect, effect_schema, destination_schema):
    """Bind named rows exactly; original editions use only the declared compiled target."""
    from process import reference_family_archive as native

    destination_schema = native._schema_name(destination_schema)
    edition = await _effect_edition(session, mirror, effect, effect_schema)
    if edition == "legacy":
        return
    effects = f"{native._quoted(effect_schema)}.{native._quoted(effect.__tablename__)}"
    changed = await session.scalar(
        text(
            f"SELECT EXISTS(SELECT 1 FROM {effects} WHERE "
            "destination_schema IS DISTINCT FROM :destination_schema OR destination_name IS DISTINCT FROM :destination_name)"
        ),
        {"destination_schema": destination_schema, "destination_name": mirror.__source_table__},
    )
    if changed is not False:
        raise native.ReferenceFamilyArchiveError("reference dictionary destination changed")


async def _write_dictionary_effects(
    session, mirror, effect, incoming_schema, current_schema, destination_schema, rollback
):
    from process import reference_family_archive as native

    effects = f"{native._quoted(incoming_schema)}.{native._quoted(effect.__tablename__)}"
    live = f"{native._quoted(destination_schema)}.{native._quoted(mirror.__source_table__)}"
    if rollback:
        current = f"{native._quoted(current_schema)}.{native._quoted(effect.__tablename__)}"
        keys = ",".join(native._quoted(column.name) for column in mirror.__table__.primary_key.columns)
        projection = f"SELECT {keys},after_image image FROM {effects} UNION ALL SELECT {','.join('current.' + native._quoted(column.name) for column in mirror.__table__.primary_key.columns)},current.baseline_image FROM {current} current WHERE NOT EXISTS(SELECT 1 FROM {effects} target WHERE {_dictionary_key_join(mirror, 'current', 'target')})"
    else:
        projection = f"SELECT *,after_image image FROM {effects}"
    columns = ",".join(native._quoted(column.name) for column in mirror.__table__.columns)
    await session.execute(
        text(
            f"DELETE FROM {live} live USING ({projection}) effect WHERE {_dictionary_key_join(mirror, 'live', 'effect')} AND to_jsonb(live) IS DISTINCT FROM effect.image"
        )
    )
    await session.execute(
        text(
            f"INSERT INTO {live}({columns}) SELECT {','.join('row_value.' + native._quoted(column.name) for column in mirror.__table__.columns)} FROM ({projection}) effect CROSS JOIN LATERAL jsonb_populate_record(NULL::{live},effect.image) row_value WHERE effect.image IS NOT NULL AND NOT EXISTS(SELECT 1 FROM {live} live WHERE {_dictionary_key_join(mirror, 'live', 'effect')})"
        )
    )
    if await session.scalar(
        text(
            f"SELECT EXISTS(SELECT 1 FROM ({projection}) effect LEFT JOIN {live} live ON {_dictionary_key_join(mirror, 'live', 'effect')} WHERE effect.image IS DISTINCT FROM to_jsonb(live))"
        )
    ):
        raise native.ReferenceFamilyArchiveError("reference dictionary publication differs")
