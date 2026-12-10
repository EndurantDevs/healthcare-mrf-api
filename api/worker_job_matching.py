# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Check whether an existing worker Job can serve its admitted request."""

import re
from decimal import Decimal, DecimalException, localcontext


def _resource_quantity(value):
    """Compare exact quantities despite Kubernetes canonical suffix changes."""
    if type(value) not in {str, int}:
        raise ValueError("invalid resource quantity")
    value = str(value)
    match = re.fullmatch(r"([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+))([eE][+-]?[0-9]+|[numkMGTPE]|[KMGTPE]i)?", value)
    if match is None:
        raise ValueError("invalid resource quantity")
    number, suffix = match.groups()
    if suffix and len(suffix) > 1 and suffix[0] in "eE" and suffix[-1] != "i":
        return Decimal(number + suffix)
    with localcontext() as context:
        context.prec = len(value) + 20
        if suffix and suffix.endswith("i"):
            return Decimal(number) * (1024 ** ("KMGTPE".index(suffix[0]) + 1))
        exponent_by_suffix = {"n": -9, "u": -6, "m": -3, "": 0, "k": 3, "M": 6, "G": 9, "T": 12, "P": 15, "E": 18}
        return Decimal(number).scaleb(exponent_by_suffix[suffix or ""])


def _normalized_resources(resources):
    """Keep every resource key while normalizing only its numeric quantity."""
    if not isinstance(resources, dict) or set(resources) - {"requests", "limits"}:
        raise ValueError("invalid resource map")
    if any(not isinstance(values, dict) for values in resources.values()):
        raise ValueError("invalid resource section")
    normalized_by_section = {
        section: {name: _resource_quantity(value) for name, value in values.items()}
        for section, values in resources.items()
        if values
    }
    if normalized_by_section.get("limits"):
        normalized_by_section["requests"] = {
            **normalized_by_section["limits"],
            **normalized_by_section.get("requests", {}),
        }
    return normalized_by_section


def has_matching_worker_resources(container, expected):
    """Compare the resource profile after API quantity and request defaults."""
    try:
        return _normalized_resources(container.get("resources", {})) == _normalized_resources(
            expected.get("resources", {})
        )
    except ValueError, DecimalException:
        return False


def secret_volume_defaults(volumes):
    """Retain every binding field while allowing the API's Secret default 0644."""
    return [
        {**volume, "secret": {"defaultMode": 0o644, **volume["secret"]}} if "secret" in volume else volume
        for volume in volumes
    ]


def _environment_with_defaults(container):
    """Kubernetes omits empty EnvVar.value on readback. Keep entry order and valueFrom intact."""
    return [{"value": "", **entry} for entry in container.get("env", ())]


def is_overlay_job_matching(job, expected_job, *, purpose=None):
    """Refuse reuse of a different runtime or native target for an ordinary overlay."""
    try:
        template_by_field = job["spec"]["template"]
        pod_by_field = template_by_field["spec"]
        expected_pod_by_field = expected_job["spec"]["template"]["spec"]
        containers = pod_by_field["containers"]
        expected_container_by_field = expected_pod_by_field["containers"][0]
        return (
            len(containers) == 1
            and all(
                containers[0].get(name) == expected_container_by_field.get(name)
                for name in (
                    "image",
                    "imagePullPolicy",
                    "workingDir",
                    "command",
                    "envFrom",
                    "securityContext",
                    "volumeMounts",
                )
            )
            and _environment_with_defaults(containers[0]) == _environment_with_defaults(expected_container_by_field)
            and not any(containers[0].get(name) for name in ("args", "lifecycle", "volumeDevices"))
            and not any(
                pod_by_field.get(name)
                for name in (
                    "initContainers",
                    "ephemeralContainers",
                    "hostPID",
                    "hostIPC",
                    "hostNetwork",
                )
            )
            and pod_by_field["automountServiceAccountToken"] is False
            and pod_by_field.get("serviceAccountName", "default")
            == expected_pod_by_field.get("serviceAccountName", "default")
            and pod_by_field["securityContext"] == expected_pod_by_field["securityContext"]
            and secret_volume_defaults(pod_by_field.get("volumes", []))
            == secret_volume_defaults(expected_pod_by_field.get("volumes", []))
            and all(
                (
                    metadata.get("labels", {}).get("healthporta.com/worker-purpose") == purpose
                    if purpose is not None
                    else "healthporta.com/worker-purpose" not in metadata.get("labels", {})
                )
                for metadata in (job["metadata"], template_by_field["metadata"])
            )
            and job["metadata"]["annotations"] == expected_job["metadata"]["annotations"]
        )
    except KeyError, TypeError, IndexError:
        return False


def is_fhir_source_job_matching(job, launch, launch_request=None):
    """Refuse changed bootstrap code, native target or process isolation on reuse."""
    from dataclasses import replace

    from api import provider_directory_source_worker as source
    from api.control_workers import (
        _BY_WORKER_CLASS,
        _has_broad_worker_secret_reference,
        _worker_job_container_security_context,
        _worker_job_manifest,
        _worker_job_pod_security_context,
        _worker_job_pvc_volumes,
        _worker_job_secret_volumes,
    )
    from api.provider_directory_source_publication import ROLE

    if type(launch) not in (
        source.FHIRSourceWorkerLaunch,
        source.FHIRSourcePublicationLaunch,
    ) or _has_broad_worker_secret_reference(job, launch):
        return False
    spec = _BY_WORKER_CLASS[source._WORKER_CLASS]
    spec = replace(spec, role=ROLE) if type(launch) is source.FHIRSourcePublicationLaunch else spec
    try:
        template = job["spec"]["template"]
        pod = template["spec"]
        containers = pod["containers"]
        security = pod["securityContext"]
        volumes = [
            *_worker_job_pvc_volumes(launch),
            *_worker_job_secret_volumes(spec, launch, launch_request=launch_request),
        ]
        expected_security = _worker_job_pod_security_context(has_group_read_volume="fsGroup" in security)
        expected_security.update(runAsUser=10001, runAsGroup=10001)
        expected_env = None
        if launch_request is not None:
            expected_job = _worker_job_manifest(spec, launch_request, launch.image)
            expected_env = expected_job["spec"]["template"]["spec"]["containers"][0]["env"]
        return (
            security == expected_security
            and pod["automountServiceAccountToken"] is False
            and all(not pod.get(key, False) for key in ("hostPID", "hostIPC", "hostNetwork"))
            and not any(pod.get(name) for name in ("initContainers", "ephemeralContainers"))
            and len(containers) == 1
            and containers[0]["securityContext"] == _worker_job_container_security_context()
            and containers[0]["image"] == launch.image
            and (expected_env is None or _is_source_job_env_matching(containers[0]["env"], expected_env, launch))
            and (
                not source.uses_isolated_delta_environment(launch)
                or not any("secretRef" in source_ref for source_ref in containers[0].get("envFrom", []))
            )
            and source._is_proxy_job_matching(job, launch)
            and _fhir_source_identity_matches(job, launch)
            and containers[0].get("volumeMounts", []) == [volume["volumeMount"] for volume in volumes]
            and secret_volume_defaults(pod.get("volumes", []))
            == secret_volume_defaults([volume["volume"] for volume in volumes])
        )
    except KeyError, TypeError, IndexError, ValueError:
        return False


def _is_source_job_env_matching(observed, expected, launch):
    """Normalize the API's omitted empty callback value only on isolated Delta workers."""
    from api import provider_directory_source_worker as source

    if not source.uses_isolated_delta_environment(launch) or type(observed) is not list:
        return observed == expected
    callback_by_field = {"name": "HLTHPRT_IMPORT_STATUS_EVENT_URL"}
    return [{**entry, "value": ""} if entry == callback_by_field else entry for entry in observed] == expected


def _fhir_source_identity_matches(job, launch):
    """Match only the fixed acquisition or publication bootstrap and native target."""
    from api import provider_directory_source_worker as source
    from api.provider_directory_source_publication import ROLE, environment

    template = job["spec"]["template"]
    container = template["spec"]["containers"][0]
    is_publication = type(launch) is source.FHIRSourcePublicationLaunch
    route_annotations = source._source_route_annotations(launch)
    return (
        job["metadata"]["labels"]["healthporta.com/worker-purpose"] == source.PURPOSE
        and template["metadata"]["labels"]["healthporta.com/worker-purpose"] == source.PURPOSE
        and job["metadata"]["annotations"].get("healthporta.com/source-root-run-id", "")
        == (launch.root_run_id if launch.retry_of_run_id else "")
        and job["metadata"]["annotations"].get("healthporta.com/source-id", "")
        == route_annotations.get("healthporta.com/source-id", "")
        and job["metadata"]["annotations"].get("healthporta.com/source-endpoint-scope", "")
        == route_annotations.get("healthporta.com/source-endpoint-scope", "")
        and job["metadata"]["annotations"].get("healthporta.com/source-observed-review-id", "")
        == route_annotations.get("healthporta.com/source-observed-review-id", "")
        and container["command"] == source.COMMAND
        and container["workingDir"] == "/app"
        and (container.get("args") == ["publish"] if is_publication else not container.get("args"))
        and not any(container.get(name) for name in ("lifecycle", "volumeDevices"))
        and (
            not is_publication
            or (
                job["metadata"]["labels"]["healthporta.com/role"] == ROLE
                and template["metadata"]["labels"]["healthporta.com/role"] == ROLE
                and all(
                    [entry for entry in container["env"] if entry.get("name") == expected["name"]] == [expected]
                    for expected in environment(launch)
                )
            )
        )
        and all(
            [entry.get("value") for entry in container["env"] if entry.get("name") == name] == [expected]
            for name, expected in (
                ("HLTHPRT_CONTROL_RUN_ID", launch.run_id),
                ("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID", launch.job_id),
            )
        )
    )
