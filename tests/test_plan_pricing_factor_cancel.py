# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scope active cancellation to the persisted single-release worker."""

from unittest.mock import AsyncMock, Mock

import pytest

from api import control_imports as control
from api import control_workers as workers
from api import plan_pricing_projection_cancel as cancellation
from api import plan_pricing_worker_policy as policy
from api.plan_pricing_projection_contract import FACTOR_CONTRACT, PROJECTION_CONTRACT
from tests.test_control_workers_admitted_secrets import _admitted
from tests.test_plan_pricing_factor_worker import _GENERIC_IMAGE, PURPOSE, SPEC, _launch_inputs


@pytest.mark.asyncio
@pytest.mark.parametrize("drift", ["none", "name", "uid", "queue", "run-id", "worker-class", "purpose", "target"])
async def test_active_factor_cancel_deletes_only_the_admitted_job_uid(monkeypatch, drift):
    request, native = _launch_inputs(monkeypatch)
    connection = AsyncMock()
    connection.fetchrow.return_value = native
    admitted = _admitted(request, native)
    admitted.factor_publication_job = await policy.admit_pricing_worker(connection, native["run_id"])
    manifest = workers._worker_job_manifest(SPEC, admitted, _GENERIC_IMAGE)
    metadata = manifest["metadata"]
    metadata["uid"] = "synthetic-worker"
    if drift in {"name", "uid"}:
        metadata[drift] = ""
    if drift in {"queue", "run-id", "worker-class"}:
        metadata["annotations"]["healthporta.com/" + drift] = "different"
    if drift == "purpose":
        metadata["labels"][PURPOSE] = "different"
    if drift == "target":
        env = manifest["spec"]["template"]["spec"]["containers"][0]["env"]
        next(entry for entry in env if entry["name"] == "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID")["value"] = "different"
    monkeypatch.setattr(workers, "_launcher_mode", lambda: "kubernetes")
    monkeypatch.setattr(workers, "_kubernetes_namespace", lambda: "example")
    monkeypatch.setattr(workers, "_is_kubernetes_configured", lambda: True)
    monkeypatch.setattr(workers, "_kubernetes_request", lambda *_: manifest)
    delete = Mock()
    monkeypatch.setattr(workers, "_delete_kubernetes_job", delete)
    if drift == "none":
        assert cancellation._delete_exact_factor_job(native, native["worker_job_id"])["deleted"] == 1
        delete.assert_called_once_with("example", metadata["name"], uid="synthetic-worker")
        delete.side_effect = workers._KubernetesApiError(409, "UID precondition failed")
        assert cancellation._delete_exact_factor_job(native, native["worker_job_id"]) == {
            "enabled": False,
            "identity_mismatch": True,
        }
    else:
        observed = cancellation._delete_exact_factor_job(native, native["worker_job_id"])
        assert observed == {"enabled": False, "identity_mismatch": True}
        delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("contract,trigger", [(PROJECTION_CONTRACT, "release"), (FACTOR_CONTRACT, "api")])
async def test_active_projection_cancel_preserves_ordinary_worker_policy(monkeypatch, contract, trigger):
    _, native = _launch_inputs(monkeypatch, contract)
    native.update(status="running", triggered_by=trigger)
    monkeypatch.setattr(control, "get_import_run", AsyncMock(return_value=native))
    monkeypatch.setattr(control, "is_protected_places_publication_enabled", lambda: False)
    with pytest.raises(ValueError, match="does not support canceling active runs"):
        await control.request_cancel(native["run_id"])
