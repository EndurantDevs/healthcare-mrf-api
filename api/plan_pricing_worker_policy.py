# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Select the release reader image and validate release pricing worker launches."""

import os

from db.plan_release_storage import plan_release_schema, storage_relation
from process.plan_pricing_admission import is_reserved_pricing_run, require, require_pricing_admission

FACTOR_PURPOSE = "plan-pricing-factor-publication"
FACTOR_DSN_ENV = "HLTHPRT_PLAN_PRICING_PUBLICATION_DSN"
_FACTOR_IMPORTER = "plan-pricing-projection"
_FACTOR_CLASS = "process.PTGCandidateAudit"
_FACTOR_TIMEOUT = 6 * 60 * 60
_POLICY_ENV = "HLTHPRT_SOURCE_PROFILE_ROLE_POLICY_FILE"
_PURPOSE_LABEL = "healthporta.com/worker-purpose"

RELEASE_IMAGE_ENV = "HLTHPRT_PLAN_RELEASE_WORKER_IMAGE"
_RELEASE_READER_IMPORTERS = frozenset(
    {
        "plan-pricing-prewarm",
        "plan-pricing-code-projection",
        "plan-pricing-em-distance",
        "plan-pricing-em-attribution",
    }
)


def projection_registry_entry(engine):
    """Advertise the release importer and its active V5 cancellation capability."""
    from api.plan_pricing_projection_contract import FACTOR_CONTRACT

    return {
        "name": "plan-pricing-projection",
        "engine": engine,
        "family": "mrf",
        "kind": "control",
        "lifecycle": "single",
        "schedulable": False,
        "cancelable": False,
        "active_cancel_when": {"triggered_by": "release", "params": {"projection_contract": FACTOR_CONTRACT}},
        "retryable": True,
        "enqueue_adapter": "arq_single_job",
        "queue": "arq:PTGCandidateAudit",
        "depends_on": [],
        "params_schema": [
            {
                "name": "projection_contract",
                "opts": ["--projection-contract"],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "string",
                "default": None,
                "help": "Exact plan-pricing projection contract.",
            },
            {
                "name": "binding_manifest_digest",
                "opts": ["--binding-manifest-digest"],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "string",
                "default": None,
                "help": "Exact release binding-manifest digest.",
            },
            {
                "name": "bindings",
                "opts": ["--bindings"],
                "required": True,
                "multiple": False,
                "is_flag": False,
                "type": "array",
                "default": None,
                "help": "Exact release binding array.",
            },
        ],
    }


def _is_release_reader_job(spec, request):
    from api import control_workers as workers

    if type(request) is not workers._AdmittedWorkerRequest:
        return False
    identity = request.admitted_job
    importer = identity[1] if type(identity) is tuple and len(identity) == 5 else None
    if importer not in _RELEASE_READER_IMPORTERS and request.get("importer") not in _RELEASE_READER_IMPORTERS:
        return False
    require(importer in _RELEASE_READER_IMPORTERS, "worker_image_admission_required")
    _require_matching_job(spec, request, identity, importer)
    return not workers._is_code_calibration_job(spec, request)


def _require_matching_job(spec, request, identity, importer):
    from api import control_workers as workers
    from api.control_imports import _SINGLE_JOB_ADAPTERS, _enqueue_job_options

    require(
        all(type(coordinate) is str and coordinate and coordinate == coordinate.strip() for coordinate in identity),
        "worker_image_admission_required",
    )
    adapter = _SINGLE_JOB_ADAPTERS[importer]
    require(
        spec == workers._BY_IMPORTER_ROLE[(importer, "start")]
        and spec.queue == "arq:PTGCandidateAudit"
        and spec.worker_class == "process.PTGCandidateAudit"
        and spec.role == "start"
        and identity
        == (
            request.get("run_id"),
            importer,
            adapter["queue"],
            adapter["function"],
            _enqueue_job_options(adapter, {"run_id": request.get("run_id")})["_job_id"],
        ),
        "worker_image_selection_changed",
    )
    require(
        request.get("importer", importer) == importer
        and all(
            request.get(field) in (None, "", expected)
            for field, expected in (
                ("queue", identity[2]),
                ("job_id", identity[4]),
                ("worker_class", spec.worker_class),
                ("role", "start"),
            )
        )
        and request.get("image") in (None, ""),
        "worker_image_request_changed",
    )


def is_factor_publication(spec, request):
    """Recognize only a native admitted release and its immutable queue coordinates."""
    from api.control_workers import _AdmittedWorkerRequest

    if type(request) is not _AdmittedWorkerRequest or request.factor_publication_job is None:
        return False
    identity = request.factor_publication_job
    require(identity == request.admitted_job, "worker_factor_admission_changed")
    _require_matching_job(spec, request, identity, _FACTOR_IMPORTER)
    require(not request.get("import_id") and not request.get("resource_class"), "worker_factor_request_changed")
    return True


def _is_factor_credential(selection):
    return str(selection.get("name") or "").strip() == FACTOR_DSN_ENV


def is_factor_selector(selection):
    """Recognize the reserved publication credential or its scoped role-policy mount."""
    return _is_factor_credential(selection) or FACTOR_PURPOSE in (selection.get("purposes") or ())


def is_factor_reference_selected(selection, worker_class, request, *, volume=False):
    """Apply identical admission to the dedicated connection and its read-only role policy."""
    from api.control_workers import _BY_WORKER_CLASS

    require(
        selection.get("purposes") == [FACTOR_PURPOSE]
        and selection.get("workerClasses") == [_FACTOR_CLASS]
        and selection.get("importers") == [_FACTOR_IMPORTER]
        and selection.get("optional", False) is False
        and (selection.get("readOnly") is True if volume else _is_factor_credential(selection)),
        "worker_factor_selector_invalid",
    )
    return worker_class == _FACTOR_CLASS and is_factor_publication(_BY_WORKER_CLASS[_FACTOR_CLASS], request)


def factor_environment_selection(selection, worker_class, request):
    """Keep credentials for other worker purposes outside this publication Job."""
    from api.control_workers import _BY_WORKER_CLASS

    if is_factor_selector(selection):
        return is_factor_reference_selected(selection, worker_class, request)
    if "excludedPurposes" in selection:
        require(selection["excludedPurposes"] == [FACTOR_PURPOSE], "worker_factor_selector_invalid")
        if is_factor_publication(_BY_WORKER_CLASS.get(worker_class), request):
            return False
    return None


def configure_factor_job(spec, request, labels, job_spec, volumes):
    """Constrain the exact publication worker and require both configured inputs."""
    from api.control_workers import _is_worker_policy_path_mounted
    from api.reference_source_worker import _IMAGE

    if not is_factor_publication(spec, request):
        return
    container = job_spec["template"]["spec"]["containers"][0]
    environment_by_name = {entry["name"]: entry for entry in container["env"]}
    policy_location = environment_by_name.get(_POLICY_ENV, {}).get("value")
    require(
        _IMAGE.fullmatch(container["image"])
        and container["image"] == os.environ.get("HLTHPRT_WORKER_JOB_IMAGE")
        and environment_by_name.get(FACTOR_DSN_ENV, {}).get("valueFrom", {}).get("secretKeyRef")
        and policy_location
        and _is_worker_policy_path_mounted(policy_location, volumes),
        "worker_factor_configuration_missing",
    )
    labels[_PURPOSE_LABEL] = FACTOR_PURPOSE
    container["env"].append({"name": "HLTHPRT_PTG_CANDIDATE_AUDIT_JOB_TIMEOUT", "value": str(_FACTOR_TIMEOUT)})
    deadline = _FACTOR_TIMEOUT + 30
    job_spec.update(
        activeDeadlineSeconds=min(job_spec.get("activeDeadlineSeconds", deadline), deadline),
        backoffLimit=0,
        parallelism=1,
        completions=1,
    )


def configured_release_worker_image(spec, request):
    """Use a server-configured image only for an exact admitted release reader."""
    from api.reference_source_worker import _IMAGE

    image = os.getenv(RELEASE_IMAGE_ENV, "").strip()
    if not image or not _is_release_reader_job(spec, request):
        return None
    require(_IMAGE.fullmatch(image) is not None, "worker_image_unavailable")
    return image


def release_worker_job_set_matches(spec, request, jobs):
    """Refuse old images or changed execution settings before reusing a Job."""
    is_publisher = is_factor_publication(spec, request)
    image = (
        os.environ.get("HLTHPRT_WORKER_JOB_IMAGE") if is_publisher else configured_release_worker_image(spec, request)
    )
    if not is_publisher and any(_contains_factor_reference(job) for job in jobs):
        return False
    if image is None:
        return not is_publisher
    from api.control_workers import _worker_job_manifest
    from api.worker_job_matching import is_overlay_job_matching

    expected = _worker_job_manifest(spec, request, image)
    return all(
        is_overlay_job_matching(job, expected, purpose=FACTOR_PURPOSE if is_publisher else None)
        and (not is_publisher or _factor_job_limits_match(job, expected))
        and job["spec"].get("activeDeadlineSeconds") == expected["spec"].get("activeDeadlineSeconds")
        and job["spec"]["template"]["spec"].get("activeDeadlineSeconds")
        == expected["spec"]["template"]["spec"].get("activeDeadlineSeconds")
        for job in jobs
    )


def _contains_factor_reference(job):
    template = job.get("spec", {}).get("template", {})
    return any(
        metadata.get("labels", {}).get(_PURPOSE_LABEL) == FACTOR_PURPOSE
        for metadata in (job.get("metadata", {}), template.get("metadata", {}))
    ) or any(
        entry.get("name") == FACTOR_DSN_ENV
        for container in template.get("spec", {}).get("containers", ())
        for entry in container.get("env", ())
    )


def _factor_job_limits_match(job, expected):
    from api.worker_job_matching import has_matching_worker_resources

    actual, desired = job["spec"], expected["spec"]
    return (
        all(actual.get(key) == desired[key] for key in ("parallelism", "completions", "backoffLimit"))
        and has_matching_worker_resources(
            actual["template"]["spec"]["containers"][0], desired["template"]["spec"]["containers"][0]
        )
        and job["metadata"]["name"] == expected["metadata"]["name"]
        and all(
            all(metadata["labels"].get(name) == label for name, label in required["labels"].items())
            for metadata, required in (
                (job["metadata"], expected["metadata"]),
                (actual["template"]["metadata"], desired["template"]["metadata"]),
            )
        )
        and not actual.get("suspend")
        and not actual.get("manualSelector")
        and actual.get("completionMode", "NonIndexed") == "NonIndexed"
    )


async def admit_pricing_worker(connection, run_id):
    """Validate the persisted pricing run on the existing worker-action transaction."""
    from api.plan_pricing_projection_contract import FACTOR_CONTRACT

    run_relation = storage_relation(plan_release_schema(), "import_run")
    native_run = await connection.fetchrow(
        f"""SELECT *, params->>'projection_contract' AS worker_contract,
            metrics->>'queue' AS worker_queue, metrics->>'function' AS worker_function, metrics->>'job_id' AS worker_job_id
            FROM {run_relation} WHERE run_id=$1""",
        run_id,
    )
    require(native_run is not None, "worker_run_missing")
    run_by_field = dict(native_run)
    require_pricing_admission(run_by_field)
    if run_by_field.get("importer") != _FACTOR_IMPORTER or run_by_field.get("worker_contract") != FACTOR_CONTRACT:
        return None
    require(
        is_reserved_pricing_run(run_by_field) and run_by_field.get("triggered_by") == "release",
        "worker_factor_release_required",
    )
    # Keep cancellation of this one run ordered with an already-admitted Job creation.
    # This transaction ends as soon as the worker launch completes.
    launchable_run = await connection.fetchrow(
        f"SELECT status FROM {run_relation} WHERE run_id=$1 AND status IN ('queued','starting','running') FOR SHARE",
        run_id,
    )
    require(
        launchable_run is not None and launchable_run["status"] in {"queued", "starting", "running"},
        "worker_factor_inactive",
    )
    return tuple(
        run_by_field.get(key) for key in ("run_id", "importer", "worker_queue", "worker_function", "worker_job_id")
    )
