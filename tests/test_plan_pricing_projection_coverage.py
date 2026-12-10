# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused branch coverage for immutable pricing projection contracts."""

from __future__ import annotations

import hashlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import plan_pricing_projection_build as projection_build
from api import plan_pricing_projection_contract as projection_contract

from .test_plan_pricing_projection import PROJECTION_ID


class _Result:
    def __init__(self, rows=()):
        self.rows = list(rows)

    def mappings(self):
        return self

    def one_or_none(self):
        return self.rows[0] if self.rows else None

    def one(self):
        return self.rows[0]


class _ResultSession:
    def __init__(self, *results):
        self.results = list(results)
        self.statements = []

    async def execute(self, statement, params=None):
        self.statements.append((str(statement), params))
        return self.results.pop(0) if self.results else _Result()


def _candidate(**updates):
    candidate_by_field = {
        "projection_id": PROJECTION_ID,
        "binding_manifest_digest": "b" * 64,
        "binding_manifest": [{"snapshot_id": "snapshot"}],
        "provider_signature": "c" * 64,
        "content_digest": "d" * 64,
        "contract_version": projection_contract.PROJECTION_CONTRACT,
        "provider_membership_count": 3,
        "provider_cell_count": 2,
        "provider_fragment_byte_count": 80,
        "rate_profile_count": 4,
        "aggregate_entry_count": 1,
        "aggregate_pack_count": 1,
        "aggregate_raw_byte_count": 70,
        "aggregate_stored_byte_count": 60,
        "prewarm_shape_count": 1,
        "provider_state_count": 2,
        "rate_occurrence_count": 3,
        "build_seconds": 1.5,
        "state": "ready",
    }
    candidate_by_field.update(updates)
    return candidate_by_field


def _binding(**updates):
    return {
        "ordinal": 0,
        "role": "in_network",
        "snapshot_id": "snapshot",
        "source_key": "source",
        "plan_id": "plan",
        "market_type": "group",
        **updates,
    }


def test_factorized_v3_receipt_omits_v4_counts():
    built_receipt = projection_build.receipt(
        _candidate(contract_version=projection_build.FACTORIZED_V3_PROJECTION_CONTRACT)
    )

    assert "provider_state_count" not in built_receipt
    assert "rate_occurrence_count" not in built_receipt


@pytest.mark.asyncio
async def test_existing_projection_candidates_are_reused_or_replaced():
    binding_manifest_list = [{"snapshot_id": "snapshot"}]
    assert (
        await projection_build._existing_candidate_receipt(
            _ResultSession(_Result()),
            PROJECTION_ID,
            binding_manifest_list,
            "b" * 64,
            "c" * 64,
        )
        is None
    )

    ready = await projection_build._existing_candidate_receipt(
        _ResultSession(_Result([_candidate()])),
        PROJECTION_ID,
        binding_manifest_list,
        "b" * 64,
        "c" * 64,
    )
    assert ready["state"] == "ready"
    assert ready["provider_cell_count"] == 2

    with pytest.raises(ValueError, match="identity collision"):
        await projection_build._existing_candidate_receipt(
            _ResultSession(_Result([_candidate(provider_signature="e" * 64)])),
            PROJECTION_ID,
            binding_manifest_list,
            "b" * 64,
            "c" * 64,
        )

    stale_session = _ResultSession(_Result([_candidate(state="building")]))
    assert (
        await projection_build._existing_candidate_receipt(
            stale_session,
            PROJECTION_ID,
            binding_manifest_list,
            "b" * 64,
            "c" * 64,
        )
        is None
    )
    assert "DELETE FROM" in stale_session.statements[-1][0]


@pytest.mark.asyncio
async def test_projection_candidate_insert_and_seal_keep_receipt_counts():
    session = _ResultSession(
        _Result(),
        _Result([_candidate()]),
    )
    await projection_build._insert_candidate(
        session,
        PROJECTION_ID,
        [{"snapshot_id": "snapshot"}],
        "b" * 64,
        "c" * 64,
    )
    receipt = await projection_build._seal_candidate(
        session,
        PROJECTION_ID,
        hashlib.sha256(b"content"),
        projection_build.ProjectionV3Counts(3, 2, 80, 1, 1, 70, 60, 1, 4, 2, 3),
        1.5,
    )
    assert "INSERT INTO" in session.statements[0][0]
    assert session.statements[0][1]["binding_manifest"] == ('[{"snapshot_id":"snapshot"}]')
    assert receipt["aggregate_entry_count"] == 1
    assert receipt["rate_profile_count"] == 4
    assert receipt["provider_state_count"] == 2
    assert receipt["rate_occurrence_count"] == 3
    assert session.statements[1][1] == {
        "projection_id": PROJECTION_ID,
        "content_digest": hashlib.sha256(b"content").hexdigest(),
        "provider_membership_count": 3,
        "provider_cell_count": 2,
        "provider_fragment_byte_count": 80,
        "rate_profile_count": 4,
        "aggregate_entry_count": 1,
        "aggregate_pack_count": 1,
        "aggregate_raw_byte_count": 70,
        "aggregate_stored_byte_count": 60,
        "prewarm_shape_count": 1,
        "provider_state_count": 2,
        "rate_occurrence_count": 3,
        "build_seconds": 1.5,
    }


def _install_binding_sources(monkeypatch):
    async def binding_source(_session, binding):
        return object(), (binding["source_key"], binding["snapshot_id"])

    monkeypatch.setattr(projection_build, "binding_source", binding_source)


@pytest.mark.asyncio
async def test_materialize_all_codes_requires_in_network_binding():
    with pytest.raises(ValueError, match="in-network binding"):
        await projection_build._materialize_all_codes(object(), PROJECTION_ID, [_binding(role="allowed_amounts")])


@pytest.mark.asyncio
async def test_materialize_all_codes_delegates_to_v3(monkeypatch):
    _install_binding_sources(monkeypatch)

    async def binding_projection(_session, binding, *, maximum_code_rows, serving_tables):
        assert maximum_code_rows == (projection_build.MAX_PROJECTION_CODE_ROWS)
        return SimpleNamespace(
            binding=binding,
            raw_code_row_count=2,
            code_rows_by_identity={
                ("HCPCS", "G0439"): [{}],
                ("CPT", "27447"): [{}],
            },
        )

    calls = []
    expected_counts = projection_build.ProjectionV3Counts(3, 2, 80, 1, 1, 70, 60, 1)

    async def materialize(_session, candidate_id, bindings, content_digest):
        calls.append((candidate_id, bindings, content_digest))
        return expected_counts

    monkeypatch.setattr(projection_build, "binding_projection", binding_projection)
    monkeypatch.setattr(projection_build, "materialize_factorized_projection", materialize)
    digest, counts = await projection_build._materialize_all_codes(object(), PROJECTION_ID, [_binding()])
    assert calls[0][0] == PROJECTION_ID
    assert len(calls[0][1]) == 1
    assert calls[0][2] is digest
    assert counts == expected_counts


@pytest.mark.asyncio
async def test_materialize_all_codes_enforces_release_bounds(monkeypatch):
    _install_binding_sources(monkeypatch)
    too_many_bindings = [_binding(ordinal=ordinal) for ordinal in range(projection_build.MAX_PROJECTION_BINDINGS + 1)]
    with pytest.raises(ValueError, match="binding bound exceeded"):
        await projection_build._materialize_all_codes(object(), PROJECTION_ID, too_many_bindings)

    async def oversized_projection(_session, binding, *, maximum_code_rows, serving_tables):
        return SimpleNamespace(
            binding=binding,
            raw_code_row_count=maximum_code_rows + 1,
            code_rows_by_identity={("CPT", "27447"): [{}]},
        )

    monkeypatch.setattr(projection_build, "binding_projection", oversized_projection)
    with pytest.raises(ValueError, match="code-row bound exceeded"):
        await projection_build._materialize_all_codes(object(), PROJECTION_ID, [_binding()])

    binding_calls = []

    async def exactly_full_projection(_session, binding, *, maximum_code_rows, serving_tables):
        binding_calls.append(binding)
        assert len(binding_calls) == 1
        return SimpleNamespace(
            binding=binding,
            raw_code_row_count=maximum_code_rows,
            code_rows_by_identity={("CPT", "27447"): [{}]},
        )

    monkeypatch.setattr(projection_build, "binding_projection", exactly_full_projection)
    with pytest.raises(ValueError, match="code-row bound exceeded"):
        await projection_build._materialize_all_codes(
            object(),
            PROJECTION_ID,
            [_binding(), _binding(ordinal=1, source_key="another-source")],
        )
    assert len(binding_calls) == 1


@pytest.mark.asyncio
async def test_materialize_all_codes_accepts_large_distinct_sources_within_bound(
    monkeypatch,
):
    _install_binding_sources(monkeypatch)
    bindings = [
        _binding(),
        _binding(ordinal=1, source_key="another-source"),
    ]
    remaining_limits = []

    async def large_projection(
        _session,
        binding,
        *,
        maximum_code_rows,
        serving_tables,
    ):
        remaining_limits.append(maximum_code_rows)
        return SimpleNamespace(
            binding=binding,
            raw_code_row_count=projection_build.MAX_PROJECTION_CODE_ROWS // 2,
            code_rows_by_identity={("CPT", str(binding["ordinal"])): [{}]},
        )

    materialize = AsyncMock(return_value=SimpleNamespace())
    monkeypatch.setattr(
        projection_build,
        "binding_projection",
        large_projection,
    )
    monkeypatch.setattr(
        projection_build,
        "materialize_factorized_projection",
        materialize,
    )

    await projection_build._materialize_all_codes(
        object(),
        PROJECTION_ID,
        bindings,
    )

    assert remaining_limits == [262_144, 131_072]
    assert [projection.binding for projection in materialize.call_args.args[2]] == bindings


@pytest.mark.asyncio
async def test_materialize_all_codes_rejects_distinct_sources_over_shared_bound(
    monkeypatch,
):
    _install_binding_sources(monkeypatch)
    bindings = [
        _binding(),
        _binding(ordinal=1, source_key="another-source"),
    ]
    remaining_limits = []

    async def overflowing_projection(
        _session,
        binding,
        *,
        maximum_code_rows,
        serving_tables,
    ):
        remaining_limits.append(maximum_code_rows)
        return SimpleNamespace(
            binding=binding,
            raw_code_row_count=(projection_build.MAX_PROJECTION_CODE_ROWS // 2 + int(binding["ordinal"])),
            code_rows_by_identity={("CPT", str(binding["ordinal"])): [{}]},
        )

    materialize = AsyncMock(return_value=SimpleNamespace())
    monkeypatch.setattr(
        projection_build,
        "binding_projection",
        overflowing_projection,
    )
    monkeypatch.setattr(
        projection_build,
        "materialize_factorized_projection",
        materialize,
    )

    with pytest.raises(ValueError, match="code-row bound"):
        await projection_build._materialize_all_codes(
            object(),
            PROJECTION_ID,
            bindings,
        )

    assert remaining_limits == [262_144, 131_072]
    materialize.assert_not_awaited()


@pytest.mark.asyncio
async def test_session_builder_reuses_authority_bound_candidate_under_lock(monkeypatch):
    with pytest.raises(ValueError, match="contract is unsupported"):
        await projection_build.build_in_session(
            object(),
            binding_manifest_digest="b" * 64,
            bindings=[],
            projection_contract="unknown",
        )

    with pytest.raises(ValueError, match="digest is invalid"):
        await projection_build.build_in_session(object(), binding_manifest_digest="bad", bindings=[])

    binding_by_field = {
        "snapshot_id": "snapshot",
        "source_key": "source",
        "plan_id": "plan",
        "role": "in_network",
        "ordinal": 0,
    }
    binding_digest = "b" * 64

    async def provider_signature(_session):
        return "c" * 64

    async def existing(*_args):
        return {"state": "ready"}

    monkeypatch.setattr(projection_build, "provider_signature", provider_signature)
    monkeypatch.setattr(projection_build, "_existing_candidate_receipt", existing)
    candidate_id = projection_contract.projection_id(binding_digest, "c" * 64)
    reuse_session = _ResultSession()
    assert await projection_build.build_in_session(
        reuse_session,
        binding_manifest_digest=binding_digest,
        bindings=[binding_by_field],
    ) == {"state": "ready"}
    assert "pg_advisory_xact_lock" in reuse_session.statements[0][0]
    assert reuse_session.statements[0][1] == {"key": candidate_id}


@pytest.mark.asyncio
async def test_session_builder_builds_exact_candidate_under_lock(monkeypatch):
    binding_by_field = {
        "snapshot_id": "snapshot",
        "source_key": "source",
        "plan_id": "plan",
        "role": "in_network",
        "ordinal": 0,
    }
    binding_digest = "b" * 64
    calls = []

    async def provider_signature(_session):
        return "c" * 64

    async def absent(*_args):
        return None

    async def insert(*_args):
        calls.append("insert")

    async def materialize(*_args):
        calls.append("materialize")
        return (
            hashlib.sha256(),
            projection_build.ProjectionV3Counts(3, 2, 80, 1, 1, 70, 60, 1),
        )

    async def seal(*_args):
        calls.append("seal")
        return {"state": "ready"}

    async def validate(*_args):
        calls.append("validate")

    monkeypatch.setattr(projection_build, "provider_signature", provider_signature)
    monkeypatch.setattr(projection_build, "_existing_candidate_receipt", absent)
    monkeypatch.setattr(projection_build, "_insert_candidate", insert)
    monkeypatch.setattr(projection_build, "_materialize_all_codes", materialize)
    monkeypatch.setattr(
        projection_build,
        "validate_stored_aggregate_packs",
        validate,
    )
    monkeypatch.setattr(projection_build, "_seal_candidate", seal)
    candidate_id = projection_contract.projection_id(binding_digest, "c" * 64)
    build_session = _ResultSession()
    assert await projection_build.build_in_session(
        build_session,
        binding_manifest_digest=binding_digest,
        bindings=[binding_by_field],
    ) == {"state": "ready"}
    assert "pg_advisory_xact_lock" in build_session.statements[0][0]
    assert build_session.statements[0][1] == {"key": candidate_id}
    assert calls == ["insert", "materialize", "validate", "seal"]


@pytest.mark.asyncio
@pytest.mark.parametrize("contract", [projection_contract.PROJECTION_CONTRACT, projection_contract.FACTOR_CONTRACT])
async def test_public_builder_uses_the_contract_transaction_and_pins_provider_inputs(monkeypatch, contract):
    from api import plan_pricing_projection_completion as completion
    from api import plan_pricing_projection_factor_publisher as publisher
    from process.control_lifecycle import _invoke_control_target

    session = object()
    calls = []
    run_id = "run_" + "1" * 32
    execution_by_field = {"control_run_id": run_id, "context": {}}
    receipt_by_field = {"state": "ready", "projection_id": "c" * 64}

    @asynccontextmanager
    async def transaction():
        yield session
        calls.append(("commit", session))

    async def lock(actual_session, *, factor_run_id=None):
        calls.append(("lock", actual_session, factor_run_id))

    async def build(actual_session, **kwargs):
        calls.append(("build", actual_session, kwargs))
        return receipt_by_field

    async def reserve_commit(execution, receipt):
        calls.append(("reserve", execution, receipt))

    def unexpected_transaction():
        pytest.fail("opened a transaction for another contract")

    uses_factors = contract == projection_contract.FACTOR_CONTRACT
    monkeypatch.setattr(projection_build.db, "transaction", unexpected_transaction if uses_factors else transaction)
    monkeypatch.setattr(publisher, "publication_transaction", transaction if uses_factors else unexpected_transaction)
    monkeypatch.setattr(projection_build, "lock_provider_generation", lock)
    monkeypatch.setattr(projection_build, "build_in_session", build)
    monkeypatch.setattr(completion, "prepare_factor_commit", reserve_commit)
    input_by_field = {"binding_manifest_digest": "b" * 64, "bindings": [], "projection_contract": contract}
    actual_receipt = await _invoke_control_target(
        projection_build,
        target_function="build_plan_pricing_projection",
        call_style="kwargs",
        control_context=execution_by_field,
        target_task_by_field=input_by_field,
    )
    assert actual_receipt == receipt_by_field
    expected_calls = [("lock", session, run_id if uses_factors else None)]
    expected_calls.append(("build", session, input_by_field))
    if uses_factors:
        expected_calls.append(("reserve", execution_by_field, receipt_by_field))
    assert calls == [*expected_calls, ("commit", session)]


@pytest.mark.asyncio
@pytest.mark.parametrize("dsn", [None, "invalid", "sqlite:///local.db", "postgresql:///unnamed"])
async def test_factor_publication_requires_a_postgres_connection(monkeypatch, dsn):
    from api.plan_pricing_projection_factor_publisher import publication_transaction

    name = "HLTHPRT_PLAN_PRICING_PUBLICATION_DSN"
    if dsn is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, dsn)
    with pytest.raises(ValueError, match="^pricing publisher connection is required$"):
        async with publication_transaction():
            pytest.fail("invalid publisher connection accepted")


@pytest.mark.asyncio
async def test_factor_publisher_uses_primary_with_its_own_login_and_tls(monkeypatch):
    from secrets import token_urlsafe
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from sqlalchemy.engine import URL

    from api import plan_pricing_projection_factor_publisher as publisher

    primary = URL.create(
        "postgresql+asyncpg",
        username="primary",
        password=token_urlsafe(16),
        host="primary.example",
        port=5543,
        database="selected",
    )
    login = URL.create(
        "postgresql",
        username="writer@one",
        password=token_urlsafe(16) + ":/?+@%",
        host="another.example",
        port=5511,
        database="other",
        query={"ssl": "verify-full", "sslrootcert": "ca.pem", "host": "unselected.example", "database": "redirect"},
    )
    monkeypatch.setattr(publisher, "db", SimpleNamespace(connect=AsyncMock(), engine=SimpleNamespace(url=primary)))
    monkeypatch.setenv("HLTHPRT_PLAN_PRICING_PUBLICATION_DSN", login.render_as_string(hide_password=False))
    actual = await publisher._publisher_url()
    assert (actual.host, actual.port, actual.database) == (primary.host, primary.port, primary.database)
    assert (actual.username, actual.password) == (login.username, login.password)
    assert actual.query == {"sslmode": "verify-full", "sslrootcert": "ca.pem"}
    publisher.db.engine.url = primary.set(query={"sslmode": "require"})
    assert (await publisher._publisher_url()).query == {"sslmode": "require", "sslrootcert": "ca.pem"}


@pytest.mark.parametrize(
    "bindings",
    (
        None,
        [],
        ["not-an-object"],
        [{"snapshot_id": "s", "source_key": "k", "plan_id": "p"}],
        [
            {
                "snapshot_id": "s",
                "source_key": "k",
                "plan_id": "p",
                "role": "in_network",
                "ordinal": "bad",
            }
        ],
        [
            {
                "snapshot_id": "s",
                "source_key": "k",
                "plan_id": "p",
                "role": "in_network",
                "ordinal": -1,
            }
        ],
    ),
)
def test_projection_bindings_reject_incomplete_identity(bindings):
    with pytest.raises(ValueError, match="pricing projection binding"):
        projection_contract.normalized_bindings(bindings)


def test_projection_contract_identity_and_valid_binding_are_stable():
    binding_by_field = {
        "snapshot_id": "s",
        "source_key": "k",
        "plan_id": "p",
        "role": "in_network",
        "binding_ordinal": 0,
    }
    assert projection_contract.normalized_bindings([binding_by_field]) == [binding_by_field]
    assert len(projection_contract.projection_id("b" * 64, "c" * 64)) == 64
    assert projection_contract.projection_code_identity(None, "27447") is None

    for malformed in ("not-json", "[]"):
        with pytest.raises(ValueError, match="relations are incomplete"):
            projection_contract._validated_provider_signature(malformed)
