# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import importlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

entity_address_unified = importlib.import_module("process.entity_address_unified")


class _GenerationAuthority:
    def as_dict(self):
        return {
            "local_lineage_id": "c8f27af1-56ba-4cda-82d8-0fc67650918f",
            "local_generation": 1,
            "serving_generation": {
                "origin_lineage_id": "c8f27af1-56ba-4cda-82d8-0fc67650918f",
                "origin_generation": 1,
                "published_at": "2026-09-14T08:30:00Z",
            },
            "relation_oids": list(range(10, 17)),
        }


@pytest.fixture(autouse=True)
def _stub_generation_publication(monkeypatch):
    from process import entity_address_snapshot_adoption as adoption
    from process import provider_directory_artifact_read_access as read_access

    ordinary_rotation = adoption._prepare_protected_ordinary_rotation
    monkeypatch.setattr(adoption, "_prepare_protected_ordinary_rotation", AsyncMock(return_value=None))

    async def rotate(schema, live, stage, *, serving_generation):
        assert serving_generation is None
        await entity_address_unified._swap_stage_table(schema, live, stage)

    monkeypatch.setattr(adoption, "_swap_sealed_stage_table", rotate)

    # These SQL recorders have no native actor; separate tests verify ACL custody.
    monkeypatch.setattr(
        read_access,
        "prepare_ordinary_read_access",
        AsyncMock(side_effect=lambda _database, _schema, swaps: (object(),) * len(swaps)),
    )
    monkeypatch.setattr(read_access, "recheck_ordinary_read_access", AsyncMock())

    async def publish(database, *, schema_name):
        assert schema_name == "mrf"
        database.events.append("result generation published")
        return _GenerationAuthority()

    monkeypatch.setattr(
        entity_address_unified.result_generation,
        "publish_local_entity_address_generation",
        AsyncMock(side_effect=publish),
    )
    return ordinary_rotation


class _LiveTable:
    __main_table__ = "entity_address_unified"
    __my_additional_indexes__ = []


class _StageTable:
    __tablename__ = "entity_address_unified_stage"
    __my_additional_indexes__ = []


def _candidate_context():
    """Describe the already materialized main stage used by these SQL fixtures."""
    return {"geo_assurance_candidate_relation": {"schema_name": "mrf", "relation_name": _StageTable.__tablename__}}


class _SupportLiveTable:
    __main_table__ = "entity_address_evidence"
    __my_additional_indexes__ = []


class _SupportStageTable:
    __tablename__ = "entity_address_evidence_stage"
    __my_additional_indexes__ = []


class _RecordingDB:
    def __init__(
        self,
        persistence_values=("p",),
        advisory_values=(True,),
        existing_names=None,
        dependent_views=(),
        long_blockers=(),
    ):
        self.long_blockers = list(long_blockers)
        self.persistence_values = list(persistence_values)
        self.advisory_values = list(advisory_values)
        self.statements = []
        self.events = []
        self.transaction_events = []
        self.existing_names = set(
            existing_names
            or {
                "entity_address_unified",
                "entity_address_unified_stage",
            }
        )
        self.dependent_views = list(dependent_views)

    async def scalar(self, statement, **_params):
        self.events.append(statement)
        if statement == "SELECT pg_catalog.to_regnamespace('hp_snapshot_retention') IS NULL":
            return True
        if "SELECT c.relowner FROM pg_class" in statement and "hp_snapshot_retention" in statement:
            return None
        if "SELECT EXISTS(SELECT 1 FROM pg_class" in statement and "hp_snapshot_retention" in statement:
            return False
        if "to_regclass(:relation) IS NOT NULL" in statement:
            return False
        if "SELECT c.relpersistence::text" in statement:
            return self.persistence_values.pop(0)
        if "address_numeric_grid_alias_v1" in statement:
            return 1
        if "pg_try_advisory_xact_lock" in statement:
            return self.advisory_values.pop(0)
        if statement.startswith("SELECT candidate_dependency_bindings FROM"):
            return {
                f"{namespace or 'mrf'}.{name}": {"schema_name": namespace or "mrf", "table_name": name}
                for namespace, name in entity_address_unified.geo_projection._PROJECTION_DEPENDENCIES
            }
        if "entity_address_geo_assurance_state" in statement:
            return entity_address_unified.geo_projection.GEO_ASSURANCE_VERSION
        raise AssertionError(f"unexpected scalar SQL: {statement}")

    async def all(self, statement, **params):
        self.events.append(statement)
        if "pg_depend AS dependency" in statement:
            return self.dependent_views
        if "FROM pg_locks AS held" in statement:
            return self.long_blockers
        assert "ORDER BY c.relname" in statement
        return [(name,) for name in sorted(set(params["relation_names"]) & self.existing_names)]

    async def first(self, statement, **_params):
        if "address_alias_state_v1" in statement:
            return SimpleNamespace(
                schema_version=2,
                active_ruleset_version=1,
                generation=0,
            )
        raise AssertionError(f"unexpected first SQL: {statement}")

    async def status(self, statement, **_params):
        self.statements.append(statement)
        self.events.append(statement)
        return 0

    @asynccontextmanager
    async def transaction(self):
        self.transaction_events.append("BEGIN")
        try:
            yield
        except Exception:
            self.transaction_events.append("ROLLBACK")
            raise
        else:
            self.transaction_events.append("COMMIT")


def _event_position(events, fragment):
    return next(index for index, statement in enumerate(events) if fragment in statement)


@pytest.mark.asyncio
async def test_entity_address_cutover_uses_one_fail_fast_transaction(monkeypatch):
    """Keep semantic checks, callbacks and the complete swap inside one bounded transaction."""
    recording_db = _RecordingDB()
    monkeypatch.setattr(entity_address_unified, "db", recording_db)
    monkeypatch.delenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_LOCK_TIMEOUT", raising=False)

    cutover_context_map = _candidate_context()
    await entity_address_unified._publish_staged_entity_address_tables(
        "mrf",
        _StageTable,
        {},
        partial_support_patch=False,
        affected_group_table="",
        context=cutover_context_map,
    )

    assert recording_db.transaction_events == ["BEGIN", "COMMIT"]
    assert recording_db.statements[0] == "ANALYZE mrf.entity_address_unified_stage;"
    assert recording_db.statements[1] == "SET LOCAL lock_timeout = '50ms';"
    assert recording_db.statements[2] == (
        "LOCK TABLE mrf.entity_address_unified, mrf.entity_address_unified_stage IN ACCESS EXCLUSIVE MODE NOWAIT;"
    )
    assert recording_db.statements[3:6] == [
        "DROP TABLE IF EXISTS mrf.entity_address_unified_old;",
        "ALTER TABLE IF EXISTS mrf.entity_address_unified RENAME TO entity_address_unified_old;",
        "ALTER TABLE mrf.entity_address_unified_stage RENAME TO entity_address_unified;",
    ]
    assert cutover_context_map["cutover_attempts"] == 1
    assert cutover_context_map["stage_persistence"] == "p"
    assert (
        cutover_context_map["geo_assurance_active_version"]
        == entity_address_unified.geo_projection.GEO_ASSURANCE_VERSION
    )
    assert cutover_context_map["geo_assurance_active_relation"] == {
        "schema_name": "mrf",
        "relation_name": "entity_address_unified",
    }
    assert cutover_context_map["result_generation_mode"] == "ordinary"
    assert cutover_context_map["result_generation"]["local_generation"] == 1
    entity_address_unified.result_generation.publish_local_entity_address_generation.assert_awaited_once_with(
        recording_db,
        schema_name="mrf",
    )
    stage_rename_at = recording_db.events.index(
        "ALTER TABLE mrf.entity_address_unified_stage RENAME TO entity_address_unified;"
    )
    activation_at = _event_position(recording_db.events, "entity_address_geo_assurance_state")
    generation_at = recording_db.events.index("result generation published")
    assert stage_rename_at < activation_at < generation_at
    dependency_check_at = _event_position(recording_db.events, "pg_depend AS dependency")
    lock_at = recording_db.events.index(
        "LOCK TABLE mrf.entity_address_unified, mrf.entity_address_unified_stage IN ACCESS EXCLUSIVE MODE NOWAIT;"
    )
    drop_at = recording_db.events.index("DROP TABLE IF EXISTS mrf.entity_address_unified_old;")
    assert lock_at < dependency_check_at < drop_at


@pytest.mark.asyncio
async def test_partial_evidence_patch_refuses_before_any_swap_or_patch(monkeypatch, _stub_generation_publication):
    from process import entity_address_snapshot_adoption as adoption

    recording_db = _RecordingDB(
        existing_names={
            "entity_address_unified",
            "entity_address_unified_stage",
            "entity_address_evidence",
            "entity_address_evidence_stage",
            "affected_groups",
        }
    )
    monkeypatch.setattr(entity_address_unified, "db", recording_db)

    async def require_ordinary(*args):
        with monkeypatch.context() as binding:
            binding.setattr(
                recording_db, "_transaction_binding", lambda: SimpleNamespace(session=object()), raising=False
            )
            return await _stub_generation_publication(*args)

    monkeypatch.setattr(adoption, "_prepare_protected_ordinary_rotation", require_ordinary)
    monkeypatch.setattr(adoption, "_retained_serving_generation", AsyncMock(return_value={"logical": "generation"}))
    rotate = AsyncMock()
    monkeypatch.setattr(adoption, "_swap_sealed_stage_table", rotate)
    monkeypatch.setattr(
        entity_address_unified,
        "_partial_support_patch_sql",
        lambda *_args, **_kwargs: [
            ("delete affected evidence", "DELETE FROM mrf.entity_address_evidence;"),
            ("insert affected evidence", "INSERT INTO mrf.entity_address_evidence SELECT 1;"),
        ],
    )

    with pytest.raises(RuntimeError, match="full isolated replacement"):
        await entity_address_unified._publish_staged_entity_address_tables(
            "mrf",
            _StageTable,
            {_SupportLiveTable: _SupportStageTable},
            partial_support_patch=True,
            affected_group_table="affected_groups",
            context=_candidate_context(),
        )
    rotate.assert_not_awaited()
    assert recording_db.transaction_events == ["BEGIN", "ROLLBACK"]
    assert not any(
        "RENAME TO" in statement or statement.startswith(("DROP ", "INSERT ", "DELETE "))
        for statement in recording_db.events
    )


@pytest.mark.asyncio
async def test_entity_address_cutover_converts_unlogged_stage_before_transaction(monkeypatch):
    recording_db = _RecordingDB(persistence_values=("u", "p"))
    monkeypatch.setattr(entity_address_unified, "db", recording_db)

    await entity_address_unified._publish_staged_entity_address_tables(
        "mrf",
        _StageTable,
        {},
        partial_support_patch=False,
        affected_group_table="",
        context=_candidate_context(),
    )

    assert recording_db.statements[0] == "ALTER TABLE mrf.entity_address_unified_stage SET LOGGED;"
    assert recording_db.statements[1] == "ANALYZE mrf.entity_address_unified_stage;"
    assert recording_db.transaction_events == ["BEGIN", "COMMIT"]


@pytest.mark.asyncio
async def test_entity_address_cutover_converts_every_promoted_stage_to_logged(monkeypatch):
    recording_db = _RecordingDB(
        persistence_values=("u", "p", "u", "p"),
        existing_names={
            "entity_address_unified",
            "entity_address_unified_stage",
            "entity_address_evidence",
            "entity_address_evidence_stage",
        },
    )
    monkeypatch.setattr(entity_address_unified, "db", recording_db)

    await entity_address_unified._publish_staged_entity_address_tables(
        "mrf",
        _StageTable,
        {_SupportLiveTable: _SupportStageTable},
        partial_support_patch=False,
        affected_group_table="",
        context=_candidate_context(),
    )

    assert recording_db.statements[:3] == [
        "ALTER TABLE mrf.entity_address_unified_stage SET LOGGED;",
        "ALTER TABLE mrf.entity_address_evidence_stage SET LOGGED;",
        "ANALYZE mrf.entity_address_unified_stage;",
    ]
    assert recording_db.transaction_events == ["BEGIN", "COMMIT"]


@pytest.mark.asyncio
async def test_entity_address_cutover_stops_when_stage_analyze_fails(monkeypatch):
    recording_db = _RecordingDB()

    async def fail_analyze(statement, **_params):
        recording_db.statements.append(statement)
        if statement == "ANALYZE mrf.entity_address_unified_stage;":
            raise RuntimeError("analyze failed")
        return 0

    recording_db.status = fail_analyze
    monkeypatch.setattr(entity_address_unified, "db", recording_db)

    with pytest.raises(RuntimeError, match="analyze failed"):
        await entity_address_unified._publish_staged_entity_address_tables(
            "mrf",
            _StageTable,
            {},
            partial_support_patch=False,
            affected_group_table="",
            context=_candidate_context(),
        )

    assert recording_db.statements == ["ANALYZE mrf.entity_address_unified_stage;"]
    assert recording_db.transaction_events == []


@pytest.mark.asyncio
async def test_entity_address_cutover_retries_only_within_bound(monkeypatch):
    recording_db = _RecordingDB(advisory_values=(False, False, True))
    monkeypatch.setattr(entity_address_unified, "db", recording_db)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_ATTEMPTS", "3")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_BACKOFF_MS", "0")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_MAX_BACKOFF_MS", "0")

    cutover_context_map = _candidate_context()
    await entity_address_unified._publish_staged_entity_address_tables(
        "mrf",
        _StageTable,
        {},
        partial_support_patch=False,
        affected_group_table="",
        context=cutover_context_map,
    )

    assert recording_db.transaction_events == [
        "BEGIN",
        "ROLLBACK",
        "BEGIN",
        "ROLLBACK",
        "BEGIN",
        "COMMIT",
    ]
    assert cutover_context_map["cutover_attempts"] == 3


@pytest.mark.asyncio
async def test_entity_address_cutover_stops_when_one_holder_outlasts_the_bound(monkeypatch):
    from process import entity_address_cutover_blockers as cutover_blockers

    recording_db = _RecordingDB(advisory_values=(False, False, True), long_blockers=[(4242, "network_role")])
    monkeypatch.setattr(entity_address_unified, "db", recording_db)
    monkeypatch.setattr(cutover_blockers, "monotonic", iter((0.0, 400.0)).__next__)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_ATTEMPTS", "4800")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_BACKOFF_MS", "0")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_MAX_BACKOFF_MS", "0")
    cutover_context_map = _candidate_context()

    with pytest.raises(RuntimeError, match="blocked for 400s by pid=4242 role=network_role"):
        await entity_address_unified._publish_staged_entity_address_tables(
            "mrf",
            _StageTable,
            {},
            partial_support_patch=False,
            affected_group_table="",
            context=cutover_context_map,
        )

    assert recording_db.transaction_events == ["BEGIN", "ROLLBACK", "BEGIN", "ROLLBACK"]
    assert cutover_context_map["cutover_attempts"] == 2


@pytest.mark.asyncio
async def test_entity_address_cutover_does_not_retry_non_lock_failure(monkeypatch):
    recording_db = _RecordingDB()

    async def fail_catalog_query(_statement, **_params):
        raise RuntimeError("catalog failure")

    recording_db.all = fail_catalog_query
    monkeypatch.setattr(entity_address_unified, "db", recording_db)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CUTOVER_RETRY_ATTEMPTS", "4")

    with pytest.raises(RuntimeError, match="catalog failure"):
        await entity_address_unified._publish_staged_entity_address_tables(
            "mrf",
            _StageTable,
            {},
            partial_support_patch=False,
            affected_group_table="",
            context=_candidate_context(),
        )

    assert recording_db.transaction_events == ["BEGIN", "ROLLBACK"]
