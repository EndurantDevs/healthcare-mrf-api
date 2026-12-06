# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""REST artifact lifecycle boundaries; native authority is tested separately."""

import asyncio
import hashlib
import importlib
from contextlib import asynccontextmanager, nullcontext
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import provider_directory_generic_source_artifacts as artifacts


@pytest.fixture
def case(monkeypatch):
    fence = SimpleNamespace(
        datasets=(SimpleNamespace(source_id="source_a", status="published", is_current=True),),
        promotion_datasets=(),
        should_select_validated_candidates=False,
        source_ids=["source_a"],
    )
    factory = SimpleNamespace(artifact_fence=object())
    directory = SimpleNamespace(db=object())
    directory.UHC_RETAINED_SOURCE_ID = "uhc"
    directory.is_uhc_flex_profile_source = lambda _source_id: False
    directory._uses_alohr_graphql_connector = lambda _record: False
    directory._uses_uhc_official_file_connector = lambda _record: False
    directory.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT = "500ms"
    directory.PROVIDER_DIRECTORY_ARTIFACT_FENCE_STATEMENT_TIMEOUT = "8s"
    monkeypatch.setattr(artifacts.source, "source_producer_identity", lambda: ("a" * 40, "sha256:" + "b" * 64))
    monkeypatch.setattr(artifacts, "desired_fence_hash", lambda selected: repr(vars(selected)))
    token = artifacts.source._FACTORY.set(factory)
    admission = artifacts._Admission(
        directory,
        factory,
        None,
        fence,
        artifacts.desired_fence_hash(fence),
        frozenset({"Location"}),
        artifacts.source.source_producer_identity(),
    )
    try:
        yield SimpleNamespace(directory=directory, factory=factory, fence=fence, admission=admission)
    finally:
        artifacts.source._FACTORY.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["task", "factory", "producer", "fence"])
async def test_admission_cannot_be_borrowed_or_rebound(case, damage):
    admission = replace(case.admission, task=asyncio.current_task())
    match damage:
        case "task":
            admission = replace(admission, task=object())
        case "factory":
            admission = replace(admission, factory=object())
        case "producer":
            admission = replace(admission, producer=("c" * 40, "sha256:" + "d" * 64))
        case "fence":
            admission = replace(admission, fence_hash="changed")
    token = artifacts._ACTIVE.set(admission)
    try:
        with pytest.raises(RuntimeError, match="rest_artifact_admission_changed"):
            artifacts.current(case.directory)
    finally:
        artifacts._ACTIVE.reset(token)


@pytest.mark.asyncio
async def test_only_exact_prepared_fence_and_resource_set_are_reused(case):
    case.admission = replace(case.admission, task=asyncio.current_task())
    token = artifacts._ACTIVE.set(case.admission)
    try:
        assert artifacts.reuse_scope(case.directory, case.fence, None, {"Location"}) is case.fence
        with pytest.raises(RuntimeError, match="rest_artifact_scope_changed"):
            artifacts.reuse_scope(case.directory, case.fence, None, {"Practitioner"})
        assert artifacts.is_fence_held(case.directory, case.fence, None) is False
    finally:
        artifacts._ACTIVE.reset(token)


def _configure_terminal_case(case, monkeypatch, fault, events):
    case.admission = replace(case.admission, task=asyncio.current_task())
    executor = SimpleNamespace(status=AsyncMock())
    session = SimpleNamespace(in_transaction=lambda: True)
    binding = SimpleNamespace(session=session)

    @asynccontextmanager
    async def transaction():
        events.append("ordinary opened")
        try:
            yield
        except BaseException:
            events.append("ordinary rolled back")
            raise
        else:
            events.append("ordinary committed")

    @asynccontextmanager
    async def control_transaction(_directory, owner, **_options):
        async with owner:
            yield

    case.directory.db = SimpleNamespace(
        _transaction_binding=lambda: binding, transaction=transaction, status=AsyncMock()
    )
    case.directory.profile_control_custody = SimpleNamespace(transaction=control_transaction)
    case.directory._provider_directory_profile_capacity_admission = lambda: None
    case.directory._PROVIDER_DIRECTORY_ARTIFACT_DATASET_FENCE = SimpleNamespace(get=lambda: case.fence)

    @asynccontextmanager
    async def fence(database):
        assert database is case.directory.db
        events.append("Source opened")
        try:
            yield executor
            events.append("Source verified")
            if fault == "Source verification":
                raise ValueError("Source verification failure")
        finally:
            events.append("Source rolled back")

    async def lock(_directory, selected, actual_executor, *, for_update):
        assert selected is case.fence and actual_executor is executor
        assert for_update is True
        assert artifacts.is_fence_held(case.directory, selected, actual_executor) is False
        events.append("Source locked")

    async def ordinary_locks(_directory, selected, database):
        assert selected is case.fence and database is case.directory.db
        events.append("ordinary locked")

    case.factory.artifact_fence = fence
    monkeypatch.setattr(artifacts, "_verify_header", lock)
    monkeypatch.setattr(artifacts, "_lock_ordinary_controls", ordinary_locks)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [None, "body", "Source verification"])
async def test_source_verification_settles_before_ordinary_commit(case, monkeypatch, fault):
    from process import provider_directory_profile_artifact_custody as custody

    events = []
    _configure_terminal_case(case, monkeypatch, fault, events)
    token = artifacts._ACTIVE.set(case.admission)
    try:
        try:
            async with custody.cutover_transaction(case.directory, "bundle", object()):
                assert artifacts.is_fence_held(case.directory, case.fence, case.directory.db)
                events.append("ordinary swapped")
                if fault == "body":
                    raise ValueError("ordinary publication failure")
        except ValueError as error:
            assert fault is not None and "failure" in str(error)
        assert artifacts._TERMINAL.get() is None
    finally:
        artifacts._ACTIVE.reset(token)
    assert events == [
        "ordinary opened",
        "ordinary locked",
        "Source opened",
        "Source locked",
        "ordinary swapped",
        *([] if fault == "body" else ["Source verified"]),
        "Source rolled back",
        "ordinary rolled back" if fault else "ordinary committed",
    ]


@pytest.mark.asyncio
async def test_terminal_capability_cannot_replace_another_fence(case):
    case.admission = replace(case.admission, task=asyncio.current_task())
    active = artifacts._ACTIVE.set(case.admission)
    session = SimpleNamespace(in_transaction=lambda: True)
    case.directory.db = SimpleNamespace(_transaction_binding=lambda: SimpleNamespace(session=session))
    held = artifacts._TERMINAL.set((case.admission, session))
    try:
        with pytest.raises(RuntimeError, match="rest_artifact_terminal_changed"):
            artifacts.is_fence_held(case.directory, SimpleNamespace(datasets=()), None)
        case.directory.db._transaction_binding = lambda: SimpleNamespace(
            session=SimpleNamespace(in_transaction=lambda: True)
        )
        with pytest.raises(RuntimeError, match="rest_artifact_terminal_changed"):
            artifacts.is_fence_held(case.directory, case.fence, None)
    finally:
        artifacts._TERMINAL.reset(held)
        artifacts._ACTIVE.reset(active)


@pytest.mark.asyncio
async def test_cleanup_refuses_changed_scratch_layout(case, monkeypatch):
    @asynccontextmanager
    async def transaction():
        yield

    case.directory.db = SimpleNamespace(transaction=transaction, status=AsyncMock())
    catalog = AsyncMock(return_value=("v", "p"))
    monkeypatch.setattr(artifacts, "_catalog", catalog)
    with pytest.raises(RuntimeError, match="rest_artifact_cleanup_layout_changed"):
        await artifacts._cleanup(case.directory, {"pdra_owned": ("r", "u")})
    case.directory.db.status.assert_not_awaited()

    case.directory._schema = lambda: "sample"
    case.directory._unscoped_qt = lambda schema, name: f'"{schema}"."{name}"'
    catalog.return_value = ("r", "u")
    await artifacts._cleanup(case.directory, {"pdra_owned": ("r", "u")})
    case.directory.db.status.assert_awaited_once_with('DROP TABLE "sample"."pdra_owned" RESTRICT')
    catalog.return_value = None
    await artifacts._cleanup(case.directory, {"already_absent": ("r", "u")})
    assert case.directory.db.status.await_count == 1


@pytest.mark.asyncio
async def test_scratch_reclaim_is_best_effort_and_names_only_active_runs(case):
    @asynccontextmanager
    async def transaction():
        yield

    async def status(statement):
        if "pdra_locked" in statement:
            raise RuntimeError("lock timeout")

    database = SimpleNamespace(
        transaction=transaction,
        all=AsyncMock(return_value=[("pdra_locked",), ("pdra_dead",)]),
        scalar=AsyncMock(return_value=True),
        status=AsyncMock(side_effect=status),
    )
    case.directory.db = database
    case.directory._schema = lambda: "sample"
    case.directory._unscoped_qt = lambda schema, name: f'"{schema}"."{name}"'

    owner = await artifacts._reclaim_scratch(case.directory, "run_a")
    assert owner == hashlib.sha256(b"run:run_a").hexdigest()[:12]
    assert artifacts._scratch_name(owner).startswith("pdra_" + owner)
    assert len(artifacts._scratch_name(owner)) == len(artifacts._scratch_name(None)) == 37
    database.status.assert_awaited_with('DROP TABLE "sample"."pdra_dead" RESTRICT')

    database.scalar.return_value = None
    assert await artifacts._reclaim_scratch(case.directory, "unregistered") is None
    database.all.side_effect = RuntimeError("run table unavailable")
    database.status.reset_mock()
    assert await artifacts._reclaim_scratch(case.directory, "run_a") is None
    database.status.assert_not_awaited()


@pytest.mark.asyncio
async def test_scope_reclaims_then_names_scratch_after_its_run(case, monkeypatch):
    name_by_table = {}

    async def prepare(_directory, _admission, relation_by_table, _created_by_relation):
        name_by_table.update(relation_by_table)
        raise RuntimeError("stop after naming")

    reclaim = AsyncMock(return_value="a" * 12)
    monkeypatch.setattr(artifacts, "_publication_admission", lambda *_: case.admission)
    monkeypatch.setattr(artifacts, "_reclaim_scratch", reclaim)
    monkeypatch.setattr(artifacts, "_prepare", prepare)
    monkeypatch.setattr(artifacts, "_drain_cleanup", AsyncMock())
    monkeypatch.setattr(artifacts.inputs, "profile_source_input_scope", lambda *_: nullcontext())
    case.directory.ProviderDirectorySource = SimpleNamespace(__tablename__="source")
    case.directory.RESOURCE_MODELS = ()
    with pytest.raises(RuntimeError, match="stop after naming"):
        async with artifacts.publication_scope(
            case.directory, case.fence, SimpleNamespace(run_id="run_a"), {"Location"}
        ):
            pytest.fail("preparation must stop the scope before its body")
    reclaim.assert_awaited_once_with(case.directory, "run_a")
    assert name_by_table["source"].startswith("pdra_" + "a" * 12)


@pytest.mark.asyncio
async def test_typed_copy_retains_native_scalar_encoders_and_fixed_reader(case, monkeypatch):
    copied_records = []
    model = SimpleNamespace(__table__=SimpleNamespace(columns=[SimpleNamespace(name=name) for name in ("time", "n")]))
    values_by_column = dict(time=datetime(2026, 1, 1), n=Decimal("1.25"))

    async def pinned_pages(database, statement, params, actual_model):
        assert database is case.directory.db and statement == "SELECT" and params == {}
        assert actual_model is model
        yield [values_by_column]

    async def copy(_name, **options):
        copied_records.extend(options["records"])
        return "COPY 1"

    case.directory.ProviderDirectorySource = object()
    case.directory._schema = lambda: "sample"
    case.directory._json_columns = lambda _table: set()
    case.directory._copy_record = lambda row, columns, _json: tuple(row[column] for column in columns)
    monkeypatch.setattr(artifacts, "projected_pages", pinned_pages)
    admission = SimpleNamespace(factory=object(), fence=SimpleNamespace(datasets=(None,)), prepared=None)
    assert (
        await artifacts._copy(
            case.directory,
            SimpleNamespace(copy_records_to_table=copy),
            model,
            "private_stage",
            "SELECT",
            {},
            admission=admission,
        )
        == 1
    )
    assert copied_records == [(values_by_column["time"], values_by_column["n"])]


@pytest.mark.asyncio
@pytest.mark.parametrize("ordinary", [False, True])
async def test_prepared_npi_metrics_require_original_native_stages_and_selector(case, monkeypatch, ordinary):
    counts_by_resource = dict(Organization=2, Practitioner=3)
    case.admission = replace(
        case.admission,
        factory=None if ordinary else case.factory,
        producer=None if ordinary else case.admission.producer,
        task=asyncio.current_task(),
        prepared=dict(
            relations={"typed": ("private_stage", "r", "u")},
            metrics=dict(resource_id_npis_backfilled=counts_by_resource),
        ),
    )
    case.directory._schema = lambda: "sample"
    case.directory._clean_source_id_list = list
    case.directory._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES = SimpleNamespace(
        get=lambda: {"typed": "private_stage"}
    )
    catalog = AsyncMock(return_value=("r", "u"))
    monkeypatch.setattr(artifacts, "_catalog", catalog)
    factory_token = artifacts.source._FACTORY.set(None if ordinary else case.factory)
    token = artifacts._ACTIVE.set(case.admission)
    try:
        prepared_counts = await artifacts.prepared_npi_backfill(
            case.directory, None, run_id=None, source_ids=["source_a"], seen_table=None
        )
        assert prepared_counts == counts_by_resource and prepared_counts is not counts_by_resource
        with pytest.raises(RuntimeError, match="npi_selector_changed"):
            await artifacts.prepared_npi_backfill(
                case.directory, None, run_id="other", source_ids=["source_a"], seen_table=None
            )
        catalog.return_value = ("r", "p")
        with pytest.raises(RuntimeError, match="stage_changed"):
            await artifacts.prepared_npi_backfill(
                case.directory, None, run_id=None, source_ids=["source_a"], seen_table=None
            )
    finally:
        artifacts._ACTIVE.reset(token)
        artifacts.source._FACTORY.reset(factory_token)


@pytest.mark.asyncio
@pytest.mark.parametrize("storage_schema", [None, "published_edition"])
async def test_ordinary_preparation_inserts_the_repaired_projection_in_the_database(monkeypatch, storage_schema):
    import importlib

    directory = importlib.import_module("process.provider_directory_fhir")
    dataset = SimpleNamespace(
        source_id="source_a",
        dataset_id="dataset_a",
        evidence_run_id="root_a",
        storage_schema=storage_schema,
    )
    admission = SimpleNamespace(
        factory=None,
        fence=SimpleNamespace(datasets=(dataset,)),
        resource_types={"Practitioner"},
        prepared=dict(
            plan=dict(publish_targets=["address_overlay"], decision_at="2026-01-01T00:00:00"),
            metrics=dict(resource_id_npis_backfilled=dict(Practitioner=0)),
        ),
    )

    @asynccontextmanager
    async def transaction():
        yield object()

    status = AsyncMock()
    monkeypatch.setattr(directory.db, "transaction", transaction)
    monkeypatch.setattr(directory.db, "status", status)
    monkeypatch.setattr(directory.db, "scalar", AsyncMock(return_value=3))
    monkeypatch.setattr(directory, "_create_provider_directory_artifact_scope_layout", AsyncMock())
    monkeypatch.setattr(directory, "_build_artifact_scope_pk", AsyncMock())
    monkeypatch.setattr(artifacts, "_catalog", AsyncMock(side_effect=[None, ("r", "u")]))
    copy = AsyncMock()
    parity = AsyncMock()
    monkeypatch.setattr(artifacts, "_copy", copy)
    monkeypatch.setattr(artifacts, "_verify_set_parity", parity)
    created_by_relation = {}
    await artifacts._prepare_model(
        directory, admission, directory.ProviderDirectoryPractitioner, "private_stage", created_by_relation
    )
    assert created_by_relation == {"private_stage": ("r", "u")}
    insert_sql, params = status.await_args_list[0].args[0], status.await_args_list[0].kwargs
    assert insert_sql.startswith('INSERT INTO "mrf"."private_stage" (')
    assert "provider_directory_dataset_resource" in insert_sql and "i.resource_id::bigint" in insert_sql
    assert ":update_timestamp" in insert_sql
    if storage_schema is not None:
        assert '"published_edition"."provider_directory_dataset_resource"' in insert_sql
        assert '"published_edition"."provider_directory_endpoint_dataset"' in insert_sql
    assert params["source_ids"] == ["source_a"] and params["dataset_ids"] == ["dataset_a"]
    assert params["evidence_run_ids"] == ["root_a"] and params["resource_type"] == "Practitioner"
    assert "repair_eligible" in directory.db.scalar.await_args.args[0]
    assert admission.prepared["metrics"]["resource_id_npis_backfilled"] == {"Practitioner": 3}
    copy.assert_not_awaited()
    parity.assert_not_awaited()


@pytest.mark.asyncio
async def test_ordinary_scope_retains_normal_terminal_fences_and_rejects_factory_rebinding(case, monkeypatch):
    events = []
    _ordinary_terminal_case(case, monkeypatch, events, profile=False)
    factory_token = artifacts.source._FACTORY.set(None)
    admission = replace(case.admission, factory=None, producer=None, task=asyncio.current_task())
    token = artifacts._ACTIVE.set(admission)
    try:
        assert artifacts.current(case.directory) is admission
        async with artifacts.terminal_fence(case.directory):
            assert artifacts.is_fence_held(case.directory, case.fence, None) is True
            rebound = artifacts.source._FACTORY.set(case.factory)
            try:
                with pytest.raises(RuntimeError, match="rest_artifact_admission_changed"):
                    artifacts.current(case.directory)
            finally:
                artifacts.source._FACTORY.reset(rebound)
    finally:
        artifacts._ACTIVE.reset(token)
        artifacts.source._FACTORY.reset(factory_token)
    assert events.count("header read") == 2 and "profile locked" not in events
    assert artifacts._TERMINAL.get() is None


def _ordinary_terminal_case(case, monkeypatch, events, *, profile=True, drift=False):
    """Exercise real control ordering and the complete read-only header verification chain."""
    controls, verify = artifacts._lock_ordinary_controls, artifacts._verify_header
    _configure_terminal_case(case, monkeypatch, None, events)
    monkeypatch.setattr(artifacts, "_lock_ordinary_controls", controls)
    monkeypatch.setattr(artifacts, "_verify_header", verify)
    directory = case.directory
    directory.is_uhc_flex_profile_source = lambda _source_id: profile

    def step(name, result=None):
        return AsyncMock(side_effect=lambda *_args, **_kwargs: (events.append(name), result)[1])

    async def header(_fence, executor, *, for_update):
        assert executor is directory.db and for_update is False
        events.append("header read")
        return ("changed" if drift and events.count("header read") == 2 else "current",)

    def assert_header(_fence, rows, eligible):
        assert eligible == {}
        events.append("header checked")
        if rows != ("current",):
            raise ValueError("header changed")

    directory.lock_uhc_flex_profile_publication = step("profile locked")
    directory._lock_artifact_fence_endpoint_advisories = step("endpoint advisory")
    directory._lock_artifact_fence_endpoints = step("endpoint rows")
    directory._lock_artifact_fence_aliases = step("alias rows", [])
    directory._assert_locked_artifact_fence_aliases = Mock(side_effect=lambda *_args: events.append("aliases checked"))
    directory._artifact_fence_dataset_rows = header
    directory._artifact_eligible_validated_ids = step("eligibility checked", {})
    directory._assert_locked_artifact_fence_datasets = assert_header
    directory._assert_reviewed_activation_ready = step("activation checked")
    directory._assert_uhc_flex_profile_fence_ready = step("readiness checked")
    monkeypatch.setattr(artifacts.replacement, "verify_locked", step("replacement checked"))


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [None, "header", "body", "cancel"])
async def test_ordinary_terminal_fence_rechecks_before_commit(case, monkeypatch, fault):
    from process import provider_directory_profile_artifact_custody as custody

    events = []
    _ordinary_terminal_case(case, monkeypatch, events, drift=fault == "header")
    factory_token = artifacts.source._FACTORY.set(None)
    admission = replace(case.admission, factory=None, producer=None, task=asyncio.current_task())
    token = artifacts._ACTIVE.set(admission)
    original = asyncio.CancelledError() if fault == "cancel" else ValueError("publication failed")
    try:
        try:
            async with custody.cutover_transaction(case.directory, "bundle", object()):
                assert artifacts.is_fence_held(case.directory, case.fence, case.directory.db)
                events.append("swapped")
                if fault in {"body", "cancel"}:
                    raise original
        except (ValueError, asyncio.CancelledError) as error:
            assert fault is not None
            assert error is original if fault in {"body", "cancel"} else str(error) == "header changed"
    finally:
        artifacts._ACTIVE.reset(token)
        artifacts.source._FACTORY.reset(factory_token)
    assert events[:6] == [
        "ordinary opened",
        "profile locked",
        "endpoint advisory",
        "endpoint rows",
        "alias rows",
        "aliases checked",
    ]
    assert events.count("header read") == (1 if fault in {"body", "cancel"} else 2)
    assert events.count("readiness checked") == (2 if fault is None else 1)
    assert events[-1] == ("ordinary committed" if fault is None else "ordinary rolled back")
    assert "Source opened" not in events and artifacts._TERMINAL.get() is None


@pytest.mark.asyncio
async def test_replacement_keeps_its_default_terminal_fence(case, monkeypatch):
    scope = object()
    factory_token = artifacts.source._FACTORY.set(None)
    admission = replace(
        case.admission, factory=None, producer=None, replacement_scope=scope, task=asyncio.current_task()
    )
    monkeypatch.setattr(artifacts.replacement, "selected", lambda *_args: scope)
    token = artifacts._ACTIVE.set(admission)
    try:
        async with artifacts.terminal_fence(case.directory):
            assert artifacts.is_fence_held(case.directory, case.fence, None) is False
        assert artifacts._TERMINAL.get() is None
    finally:
        artifacts._ACTIVE.reset(token)
        artifacts.source._FACTORY.reset(factory_token)


@pytest.mark.asyncio
async def test_partial_address_pins_source_on_its_own_transaction(case, monkeypatch):
    session = SimpleNamespace(in_transaction=lambda: True)
    case.directory.db = SimpleNamespace(_transaction_binding=lambda: SimpleNamespace(session=session))
    case.directory._schema = lambda: "sample"
    selected = replace(case.admission, task=asyncio.current_task()).fence
    selected.datasets[0].dataset_id = "dataset"
    selected.datasets[0].evidence_run_id = "root"
    named = importlib.import_module("process.provider_directory_named_edition")
    resolve = AsyncMock(return_value=selected)
    held_editions = (SimpleNamespace(endpoint_id="endpoint"),)
    hold = AsyncMock(return_value=held_editions)
    monkeypatch.setattr(named, "resolve_artifact_datasets", resolve)
    monkeypatch.setattr(named, "locked_source_editions", hold)
    lock = AsyncMock()
    verify = AsyncMock()
    monkeypatch.setattr(artifacts, "_lock_ordinary_controls", lock)
    monkeypatch.setattr(artifacts, "_verify_header", verify)
    context_by_field = dict(
        partial_provider_directory_dataset_id="dataset",
        partial_provider_directory_run_id="root",
        partial_provider_directory_source_ids=["source_a"],
    )
    await artifacts.lock_address_source_fence(case.directory, case.directory.db, "sample", context_by_field)
    hold.assert_awaited_once_with(case.directory, ["source_a"])
    resolve.assert_awaited_once_with(case.directory, ["source_a"], named_editions=held_editions)
    lock.assert_awaited_once_with(case.directory, selected, case.directory.db)
    verify.assert_awaited_once_with(case.directory, selected, case.directory.db, for_update=False)
    with pytest.raises(RuntimeError, match="address_source_fence_changed"):
        await artifacts.lock_address_source_fence(
            case.directory,
            case.directory.db,
            "sample",
            {**context_by_field, "partial_provider_directory_run_id": "other"},
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("storage_schema", [None, "selected_edition"])
async def test_resource_input_scope_keeps_the_selected_named_or_catalog_route(monkeypatch, storage_schema):
    from process import provider_directory_named_edition as named
    from process import provider_directory_source_storage_binding as storage

    directory = importlib.import_module("process.provider_directory_fhir")
    dataset = SimpleNamespace(dataset_id="dataset", storage_schema=storage_schema)
    admission = SimpleNamespace(factory=None, fence=SimpleNamespace(datasets=(dataset,)))
    root = directory.ProviderDirectoryDatasetResource.__tablename__
    resolve = AsyncMock(return_value={root: {"schema": "candidate", "name": "selected_resources"}})
    monkeypatch.setattr(storage, "dataset_source_relations", resolve)
    monkeypatch.setattr(directory, "_schema", lambda: "catalog")
    original_by_relation = dict(directory._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.get())
    async with artifacts._resource_input_scope(directory, admission):
        resource = named.artifact_resource_input_relation(directory, "catalog", dataset)
        header = named.artifact_resource_header_relation(directory, "catalog", dataset)
        if storage_schema is None:
            assert resource == '"candidate"."selected_resources"'
            assert header == '"catalog"."provider_directory_endpoint_dataset"'
        else:
            assert resource == '"selected_edition"."provider_directory_dataset_resource"'
            assert header == '"selected_edition"."provider_directory_endpoint_dataset"'
    assert directory._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.get() == original_by_relation
    if storage_schema is None:
        resolve.assert_awaited_once_with(directory.db, "catalog", "dataset", (root,))
    else:
        resolve.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"publish_artifacts": True},
        {"publish_after_acquisition": True},
        {"publish_artifacts_only": True},
        {"defer_typed_materialization": False},
        {"import_resources": False},
        {"publish_corroboration": True},
        {"seed_only": True},
        {"publish_source_dataset_only": 1},
    ],
)
async def test_source_only_opt_in_rejects_incompatible_work_before_io(case, change):
    task_by_field = dict(
        publish_source_dataset_only=True,
        defer_typed_materialization=True,
        import_resources=True,
        publish_artifacts=False,
    )
    artifacts.validate_source_only_task(case.directory, task_by_field, ["source_a"], None)
    with pytest.raises((ValueError, RuntimeError), match="invalid"):
        artifacts.validate_source_only_task(case.directory, {**task_by_field, **change}, ["source_a"], None)
    with pytest.raises(RuntimeError, match="invalid"):
        artifacts.validate_source_only_task(case.directory, task_by_field, ["source_a"], object())
    artifacts.validate_source_only_task(case.directory, {}, [], None)


def test_special_profile_source_is_not_generic_rest(case):
    case.directory.is_uhc_flex_profile_source = lambda _source_id: True
    task_by_field = dict(
        publish_source_dataset_only=True,
        import_resources=True,
        defer_typed_materialization=True,
        publish_artifacts=False,
    )
    with pytest.raises(RuntimeError, match="rest_source_publication_task_invalid"):
        artifacts.validate_source_only_task(case.directory, task_by_field, ["source_a"], None)
    with pytest.raises(RuntimeError, match="rest_source_publication_source_invalid"):
        with artifacts.source_publication_request(case.directory, [{"source_id": "source_a"}], True):
            pytest.fail("special profile entered the REST scope")


def test_source_publication_requires_genuine_followup():
    metrics_by_key = {}
    artifacts.record_dataset_followup({}, metrics_by_key, None)
    assert metrics_by_key == {}
    with pytest.raises(RuntimeError, match="rest_source_publication_incomplete"):
        artifacts.record_dataset_followup({"publish_source_dataset_only": True}, metrics_by_key, None)
    descriptor_by_field = {
        "source_id": "source_a",
        "endpoint_id": "endpoint_a",
        "dataset_id": "dataset",
        "dataset_hash": "a" * 64,
        "parent_run_id": "root",
    }
    artifacts.record_dataset_followup({"publish_source_dataset_only": True}, metrics_by_key, descriptor_by_field)
    assert metrics_by_key["dataset_followup"] == {
        **descriptor_by_field,
        artifacts.recovery.DESCRIPTOR_FIELD: artifacts.recovery.publication_generation(descriptor_by_field),
    }
    assert artifacts.recovery.DESCRIPTOR_FIELD not in descriptor_by_field


@pytest.mark.asyncio
async def test_network_snapshot_requires_scope_even_when_both_diagnostics_omit_it(case):
    candidate = SimpleNamespace(dataset_id="dataset", source_ids=("source_a",))
    case.directory._is_endpoint_dataset_publishable = lambda *_: True
    case.directory._validate_endpoint_dataset_candidate = AsyncMock(return_value={"validated": True})
    source_by_field = {
        "source_id": "source_a",
        "metadata_json": {
            artifacts.network_scope.SOURCE_CONFIG_KEY: {"name": "Example", "owner_reference": "Organization/owner"}
        },
    }
    with artifacts.source_publication_request(case.directory, [source_by_field], True):
        with pytest.raises(RuntimeError, match="network_snapshot_scope_invalid"):
            await artifacts.finalize_candidate(case.directory, candidate, {})
    case.directory._validate_endpoint_dataset_candidate.assert_not_awaited()


@pytest.mark.asyncio
async def test_source_only_publication_uses_validated_candidate_and_closes_inherited_scope(case, monkeypatch):
    from process import provider_directory_source_local_publication as publication

    candidate = SimpleNamespace(dataset_id="dataset", source_ids=("source_a",))
    case.directory._is_endpoint_dataset_publishable = lambda *_: True
    case.directory._validate_endpoint_dataset_candidate = AsyncMock(return_value={"validated": True})
    case.directory.ENDPOINT_DATASET_PUBLISHED = "published"
    publish = AsyncMock()
    monkeypatch.setattr(publication, "publish_validated_source_local_dataset", publish)
    assert await artifacts.finalize_candidate(case.directory, candidate, {}) == {"validated": True}
    publish.assert_not_awaited()
    with artifacts.source_publication_request(case.directory, [{"source_id": "source_a"}], True):
        result = await asyncio.create_task(artifacts.finalize_candidate(case.directory, candidate, {}))
        assert result == {"validated": True, "published": True, "is_current": True, "status": "published"}
        publish.assert_awaited_once_with(case.directory, candidate, "source_a")
        stale = artifacts._SOURCE_ONLY.get()
    token = artifacts._SOURCE_ONLY.set(stale)
    try:
        with pytest.raises(RuntimeError, match="scope_changed"):
            await artifacts.finalize_candidate(case.directory, candidate, {})
    finally:
        artifacts._SOURCE_ONLY.reset(token)
