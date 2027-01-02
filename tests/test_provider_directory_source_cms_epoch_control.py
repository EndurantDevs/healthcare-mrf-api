# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fixed epoch controls retain their reviewed layout, FK actions, and mutation guards."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import provider_directory_source_cms_epoch_control as control
from process.provider_directory_generic_candidate import GenericCandidateError
from process.provider_directory_generic_source_policy import GenericSourcePolicy


def _relation(root, oid):
    return dict(
        oid=oid,
        nspname="source_schema",
        relname=root,
        relkind="r",
        relpersistence="p",
        relispartition=False,
        parents=[],
        native_checks=True,
        columns=[list(column) for column in control._LAYOUTS[root]],
        constraints=[dict(type="c", definition=sql, valid=valid) for sql, valid in control._CHECKS[root].items()]
        + [dict(type=kind, definition=kind, valid=True) for kind in ("p", "f")],
        indexes=[
            dict(
                oid=oid + 2,
                primary=True,
                unique=True,
                valid=True,
                method="btree",
                predicate=None,
                expression=None,
                keys=list(control._KEYS[root]),
            )
        ],
    )


@pytest.fixture
def catalog(monkeypatch):
    from process import network_fhir_source_custody as custody

    policy = GenericSourcePolicy(
        "source_schema", "source_owner", "source_publisher", ("source_reader", "legacy_builder"), ("legacy_builder",)
    )
    relation_rows = [_relation(root, oid) for root, oid in zip(control.EPOCH_CONTROL_ROOTS, (42, 43), strict=True)]
    guards_by_oid = {
        relation["oid"]: [dict(tgname=name, provolatile="v") for name in custody._GUARDS[relation["relname"]]]
        for relation in relation_rows
    }
    driver = SimpleNamespace(
        fetch=AsyncMock(
            side_effect=lambda sql, *args: relation_rows if sql == control.CATALOG_SQL else guards_by_oid[args[0]]
        ),
        fetchval=AsyncMock(return_value=True),
    )
    guard_check = Mock()
    monkeypatch.setattr(custody, "_require_guard", guard_check)
    return SimpleNamespace(
        policy=policy, rows=relation_rows, guards=guards_by_oid, driver=driver, guard_check=guard_check
    )


@pytest.mark.asyncio
async def test_exact_two_native_controls_keep_guards_and_distinct_fk_actions(catalog):
    captured = await control.capture_source_cms_epoch_controls(catalog.driver, catalog.policy)
    assert set(captured) == set(control.EPOCH_CONTROL_ROOTS)
    assert all(
        set(entry) == {"schema", "name", "columns", "constraints", "indexes", "guards"} for entry in captured.values()
    )
    assert catalog.guard_check.call_count == 5
    assert [call.args[-1] for call in catalog.driver.fetchval.await_args_list] == ["a", "r"]


@pytest.mark.asyncio
async def test_raw_driver_and_session_json_codecs_produce_the_same_capture(catalog):
    decoded = await control.capture_source_cms_epoch_controls(catalog.driver, catalog.policy)
    for relation in catalog.rows:
        for field in ("columns", "constraints", "indexes"):
            relation[field] = json.dumps(relation[field])
    encoded = await control.capture_source_cms_epoch_controls(catalog.driver, catalog.policy)
    assert encoded == decoded


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["persistence", "partition", "native_checks", "layout", "fk", "volatility"])
async def test_changed_layout_fk_or_guard_cannot_pass_epoch_control_checks(catalog, mutation):
    relation = catalog.rows[0]
    match mutation:
        case "persistence":
            relation["relpersistence"] = "u"
        case "partition":
            relation["relispartition"] = True
        case "native_checks":
            relation["native_checks"] = False
        case "layout":
            relation["columns"][0][1] = "text"
        case "fk":
            catalog.driver.fetchval.return_value = False
        case _:
            catalog.guards[relation["oid"]][0]["provolatile"] = "i"
    with pytest.raises(GenericCandidateError, match="cms_epoch_control_.*changed"):
        await control.capture_source_cms_epoch_controls(catalog.driver, catalog.policy)
