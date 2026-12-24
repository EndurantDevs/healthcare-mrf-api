# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Import an authorized provider-site-network roster from a server-mounted snapshot."""

from __future__ import annotations

import csv
import hashlib
import os
import re
import stat
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date
from io import BufferedReader, RawIOBase, TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import ClassVar

from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_locator_integration as locator
from process.provider_directory_resource_hash import SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
from process.provider_directory_retained_blob_store import ARTIFACT_ROOT_ENV
from process.provider_roster_directory_normalization import RESOURCE_TYPES, normalize_roster
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import VSPDirectoryError
from process.vsp_directory_http import strict_json

INPUT_ROOT_ENV = "HLTHPRT_PROVIDER_ROSTER_INPUT_ROOT"
RELEASES_ENV = "HLTHPRT_PROVIDER_ROSTER_RELEASES_JSON"
ACCEPTED_RELEASES_TABLE_ENV = "HLTHPRT_PROVIDER_ROSTER_ACCEPTED_RELEASES_TABLE"
_RATE_FILE_COVERAGE_MODE = "published_rate_file_provider_network_roster"
_QUALIFIED_TABLE = re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*")
MANIFEST_NAME = "manifest.json"
ROSTER_NAME = "roster.csv"
_MAX_MANIFEST_BYTES = 64 * 1024
_MAX_ROSTER_BYTES = 8 * 1024**3
_MANIFEST_KEYS = {
    "version",
    "source_id",
    "snapshot_date",
    "roster_sha256",
    "row_count",
    "provider_site_count",
    "networks",
}
_REQUIRED_COLUMNS = {"network_id", "provider_type", "npi", "site_id", "address_line1", "city", "state", "postal_code"}
_PERIOD_COLUMNS = {"effective_start", "effective_end"}
_OPTIONAL_COLUMNS = {"address_line2", "first_name", "last_name", "organization_name"} | _PERIOD_COLUMNS
_SHA256 = re.compile(r"[a-f0-9]{64}")


class ProviderRosterDirectoryError(ValueError):
    """Use static error codes that can be recorded without source records or file paths."""


def _require(condition, code):
    if not condition:
        raise ProviderRosterDirectoryError(f"provider_roster_{code}")


@dataclass(frozen=True)
class _RosterAdapter:
    OWNER_ID: str
    ORG_NAME: str
    ENDPOINT_SCOPE: str
    COVERAGE_MODE: str = "authorized_provider_site_network_roster"
    COVERAGE_WARNING: str = "Membership comes from complete authorized provider-site rosters."
    CORROBORATION_ELIGIBLE: bool = True
    PREFIX: ClassVar[str] = "provider_roster"
    ADAPTER_ID: ClassVar[str] = "provider-roster-directory-csv-v1"
    TRANSPORT: ClassVar[str] = "authorized_provider_roster_csv"
    RESOURCE_TYPES: ClassVar[tuple[str, ...]] = RESOURCE_TYPES
    REQUIRES_PROXY: ClassVar[bool] = False

    @property
    def SOURCE_ID(self):
        """Return the stable internal directory source identifier."""
        return f"{self.OWNER_ID}-roster-directory"

    @property
    def ENTRY_ID(self):
        """Return the identifier for explicit catalog selection."""
        return f"{self.OWNER_ID}-roster-provider-directory"

    @property
    def URN(self):
        """Namespace retained normalized resources by source."""
        return self.SOURCE_ID

    @property
    def capture(self):
        """Expose the capture adapter on the shared locator interface."""
        return self

    def is_explicit_selection(self, source_ids):
        """Accept only an explicit selection of this source."""
        return locator.is_explicit_selection(self, source_ids)

    def source_row(self, observed_at):
        """Return the catalog row for this mounted source."""
        return locator.source_row(self, observed_at)

    def is_source(self, record):
        """Check source identity before inspecting shared transport metadata."""
        return record.get("source_id") == self.SOURCE_ID and locator.is_source(self, record)

    def require_task(self, task, *, test_mode):
        """Require an unbounded deferred acquisition of this source."""
        locator.require_task(self, task, test_mode=test_mode)

    def endpoint_contract(self):
        """Describe the fixed roster transport and resource families."""
        return {"adapter": self.ADAPTER_ID, "transport": self.TRANSPORT, "resources": list(self.RESOURCE_TYPES)}

    async def import_group(self, directory, source_record, *, run_id, persist, progress_callback, cancel_check):
        """Stage a complete authorized roster through the named candidate writer."""
        return await _import_group(self, directory, source_record, run_id, persist, progress_callback, cancel_check)


def _rate_file_adapter(owner_id, name, endpoint_scope):
    return _RosterAdapter(
        owner_id,
        name,
        endpoint_scope,
        COVERAGE_MODE="published_rate_file_provider_network_roster",
        COVERAGE_WARNING=(
            "Provider-level membership comes from the published in-network rate file, which lists no service locations."
        ),
        CORROBORATION_ELIGIBLE=False,
    )


ROSTER_ADAPTERS = (
    _RosterAdapter("sentara", "Sentara Health Plans", "https://www.sentara.com"),
    _RosterAdapter("ohio-health-choice", "Ohio Health Choice", "https://www.ohiohealthchoice.com"),
    _rate_file_adapter("imagine-health", "Imagine Health", "https://www.imaginehealth.com"),
    _RosterAdapter("three-rivers-preferred", "Three Rivers Preferred", "https://www.medpartnersonline.com"),
    _RosterAdapter("university-health-alliance", "University Health Alliance", "https://www.uhahealth.com"),
    _RosterAdapter("vision-care-direct", "Vision Care Direct", "https://visioncaredirect.com"),
    _RosterAdapter("sharp-health-plan", "Sharp Health Plan", "https://www.sharphealthplan.com"),
    _RosterAdapter("wps-alliance", "WPS and The Alliance", "https://www.wpshealth.com"),
    _rate_file_adapter("curative", "Curative Health Plan", "https://curative.com"),
    _rate_file_adapter("healthlink", "HealthLink", "https://www.healthlink.com"),
    _rate_file_adapter("medcost", "MedCost", "https://www.medcost.com"),
    _rate_file_adapter("health-new-england", "Health New England", "https://healthnewengland.org"),
    _rate_file_adapter("sentara-commercial", "Sentara Health Plans", "https://www.sentarahealthplans.com"),
    _rate_file_adapter("hmsa", "Hawaii Medical Service Association", "https://hmsa.com"),
    _rate_file_adapter("magnacare", "MagnaCare", "https://www.magnacare.com"),
    _rate_file_adapter("bcbs-il", "Blue Cross and Blue Shield of Illinois", "https://www.bcbsil.com"),
    _rate_file_adapter("uhc-commercial", "UnitedHealthcare", "https://www.uhc.com"),
    _rate_file_adapter(
        "mass-general-brigham", "Mass General Brigham Health Plan", "https://massgeneralbrighamhealthplan.org"
    ),
    _rate_file_adapter("healthsmart", "HealthSmart", "https://www.healthsmart.com"),
    _rate_file_adapter("multiplan-healtheos", "MultiPlan", "https://www.multiplan.com"),
)


def _is_positive_int(value):
    return type(value) is int and value > 0


def _is_canonical_date(value):
    try:
        return date.fromisoformat(value).isoformat() == value
    except TypeError, ValueError:
        return False


def _read_manifest(raw, source_id):
    try:
        manifest = strict_json(raw)
    except VSPDirectoryError:
        raise ProviderRosterDirectoryError("provider_roster_manifest_invalid") from None
    _require(
        isinstance(manifest, dict)
        and manifest.keys() == _MANIFEST_KEYS
        and type(manifest["version"]) is int
        and manifest["version"] == 1
        and manifest["source_id"] == source_id
        and _is_canonical_date(manifest["snapshot_date"])
        and _is_sha256(manifest["roster_sha256"])
        and _is_positive_int(manifest["row_count"])
        and type(manifest["provider_site_count"]) is int
        and 0 <= manifest["provider_site_count"] <= manifest["row_count"],
        "manifest_invalid",
    )
    networks = manifest["networks"]
    _require(isinstance(networks, dict) and networks, "networks_invalid")
    for key, network in networks.items():
        _require(
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", key)
            and isinstance(network, dict)
            and network.keys() == {"name", "row_count"}
            and isinstance(network["name"], str)
            and bool(network["name"].strip())
            and len(network["name"]) <= 200
            and _is_positive_int(network["row_count"]),
            "networks_invalid",
        )
    _require(
        sum(network["row_count"] for network in networks.values()) == manifest["row_count"], "network_totals_invalid"
    )
    return manifest


def _is_sha256(value):
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def _configured_releases(source_id, *, required: bool = True):
    """Resolve immutable release authorizations from worker configuration."""
    encoded = os.getenv(RELEASES_ENV, "").encode()
    if not encoded and not required:
        return []
    _require(0 < len(encoded) <= _MAX_MANIFEST_BYTES, "release_allowlist_required")
    try:
        releases_by_source = strict_json(encoded)
    except VSPDirectoryError:
        raise ProviderRosterDirectoryError("provider_roster_release_allowlist_invalid") from None
    known_sources = {adapter.SOURCE_ID for adapter in ROSTER_ADAPTERS}
    _require(
        isinstance(releases_by_source, dict) and releases_by_source.keys() <= known_sources, "release_allowlist_invalid"
    )
    for digests in releases_by_source.values():
        _require(
            isinstance(digests, list)
            and bool(digests)
            and all(_is_sha256(digest) for digest in digests)
            and len(digests) == len(set(digests)),
            "release_allowlist_invalid",
        )
    if source_id not in releases_by_source:
        if not required:
            return []
        _require(False, "release_allowlist_required")
    return list(releases_by_source[source_id])


def _configured_accepted_releases_table():
    raw = os.getenv(ACCEPTED_RELEASES_TABLE_ENV, "").strip()
    if not raw:
        return None
    _require(_QUALIFIED_TABLE.fullmatch(raw) is not None, "release_allowlist_invalid")
    return raw.split(".", 1)


async def _fetch_db_accepted_release_rows(db, source_id, schema_name, table_name):
    qualified = f"{schema_name}.{table_name}"
    query = (
        f'SELECT manifest_sha256 FROM "{schema_name}"."{table_name}" '
        "WHERE source_id = $1 AND status IN ('accepted', 'superseded') "
        "ORDER BY CASE WHEN status = 'accepted' THEN 0 ELSE 1 END, accepted_at DESC, release_id DESC"
    )
    fetch = getattr(db, "fetch", None)
    if fetch is not None:
        return await fetch(query, source_id)
    if source_policy._FACTORY.get() is None and source_policy._PUBLISHER.get() is None:
        return []
    from process.provider_directory_projection_stage import _copy_driver

    async with source_policy.source_readonly_transaction(db, isolation="read committed") as session:
        driver = await _copy_driver(session)
        if not await driver.fetchval("SELECT to_regclass($1) IS NOT NULL", qualified):
            return []
        return await driver.fetch(query, source_id)


async def _db_accepted_releases(db, adapter):
    """Load DB-backed accepted manifest digests for automated rate-file rosters when configured."""
    if adapter.COVERAGE_MODE != _RATE_FILE_COVERAGE_MODE:
        return []
    table_parts = _configured_accepted_releases_table()
    if table_parts is None:
        return []
    schema_name, table_name = table_parts
    rows = await _fetch_db_accepted_release_rows(db, adapter.SOURCE_ID, schema_name, table_name)
    digests = [str(row["manifest_sha256"]) for row in rows]
    _require(all(_is_sha256(digest) for digest in digests), "release_allowlist_invalid")
    return list(dict.fromkeys(digests))


async def _authorized_releases(adapter, db):
    db_digests = await _db_accepted_releases(db, adapter)
    env_digests = _configured_releases(adapter.SOURCE_ID, required=not db_digests)
    combined_digests = list(dict.fromkeys([*db_digests, *env_digests]))
    _require(bool(combined_digests), "release_allowlist_required")
    return combined_digests


def _read_authorized_manifest(path, allowed_digests):
    raw = _read_small(path, _MAX_MANIFEST_BYTES)
    digest = hashlib.sha256(raw).hexdigest()
    _require(digest in allowed_digests, "release_manifest_unauthorized")
    return raw, digest


def _configured_root(env):
    value = os.getenv(env, "")
    path = Path(value)
    _require(path.is_absolute() and ".." not in path.parts and path != Path(path.anchor), "artifact_root_required")
    return path


@contextmanager
def _open_regular(path):
    """Keep reads within the fixed mounted filenames and reject non-regular inputs."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except OSError:
        raise ProviderRosterDirectoryError("provider_roster_artifact_unavailable") from None
    with os.fdopen(descriptor, "rb") as stream:
        _require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode), "artifact_unavailable")
        yield stream


def _read_small(path, limit):
    with _open_regular(path) as stream:
        data = stream.read(limit + 1)
    _require(len(data) <= limit, "artifact_limit_exceeded")
    return data


def _sync_at(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


async def _copy_verified_roster(path, digest, cancel_check, output):
    checksum = hashlib.sha256()
    size = 0
    with _open_regular(path) as stream:
        while block := stream.read(1024 * 1024):
            size += len(block)
            _require(size <= _MAX_ROSTER_BYTES, "artifact_limit_exceeded")
            checksum.update(block)
            output.write(block)
            await cancel_check()
    _require(checksum.hexdigest() == digest, "roster_digest_changed")


async def _retain_first_capture(incoming, retained, source_id, allowed_digests, cancel_check):
    """Commit the verified manifest and roster together before candidate writes."""
    raw, digest = _read_authorized_manifest(incoming / MANIFEST_NAME, allowed_digests)
    manifest = _read_manifest(raw, source_id)
    with TemporaryDirectory(prefix=".roster-", dir=retained.parent) as temp:
        candidate = Path(temp)
        for name, content in ((MANIFEST_NAME, raw), ("manifest.sha256", digest.encode("ascii"))):
            with (candidate / name).open("xb") as output:
                output.write(content)
                output.flush()
                os.fsync(output.fileno())
        with (candidate / ROSTER_NAME).open("xb") as output:
            await _copy_verified_roster(incoming / ROSTER_NAME, manifest["roster_sha256"], cancel_check, output)
            output.flush()
            os.fsync(output.fileno())
        _sync_at(candidate)
        candidate.rename(retained)
    _sync_at(retained.parent)
    return manifest, digest


async def _load_capture(adapter, retained, retry, cancel_check, *, db=None):
    allowed_digests = await _authorized_releases(adapter, db)
    if not retained.exists():
        _require(not retry, "retained_capture_required")
        incoming = _configured_root(INPUT_ROOT_ENV) / adapter.SOURCE_ID
        return await _retain_first_capture(incoming, retained, adapter.SOURCE_ID, allowed_digests[:1], cancel_check)
    raw, digest = _read_authorized_manifest(retained / MANIFEST_NAME, allowed_digests)
    _require(_read_small(retained / "manifest.sha256", 64) == digest.encode("ascii"), "retained_manifest_changed")
    manifest = _read_manifest(raw, adapter.SOURCE_ID)
    return manifest, digest


class _RosterByteReader(RawIOBase):
    """Hash exactly the bytes passed to the CSV decoder."""

    def __init__(self, stream):
        self._stream = stream
        self._checksum = hashlib.sha256()
        self._size = 0

    def readable(self):
        """Expose the underlying regular-file stream capability."""
        return self._stream.readable()

    def readinto(self, buffer):
        """Read one bounded chunk and include it in the input digest."""
        count = self._stream.readinto(buffer)
        self._size += count
        _require(self._size <= _MAX_ROSTER_BYTES, "artifact_limit_exceeded")
        self._checksum.update(memoryview(buffer)[:count])
        return count

    def require_digest(self, expected):
        """Refuse bytes that differ from the committed manifest."""
        _require(self._checksum.hexdigest() == expected, "roster_digest_changed")


def iter_roster_csv(stream):
    """Stream the strict roster columns from an open UTF-8 text file."""
    try:
        reader = csv.DictReader(stream, strict=True)
        header = reader.fieldnames or []
        fields = set(header)
        _require(
            len(fields) == len(header)
            and _REQUIRED_COLUMNS <= fields <= _REQUIRED_COLUMNS | _OPTIONAL_COLUMNS
            and (not fields & _PERIOD_COLUMNS or _PERIOD_COLUMNS <= fields),
            "columns_invalid",
        )
        for row in reader:
            _require(None not in row and None not in row.values(), "row_invalid")
            yield row
    except UnicodeError, csv.Error:
        raise ProviderRosterDirectoryError("provider_roster_csv_invalid") from None


def _roster_rows(path, expected_count, expected_digest):
    with _open_regular(path) as raw:
        hashed = _RosterByteReader(raw)
        with TextIOWrapper(BufferedReader(hashed), encoding="utf-8", newline="") as stream:
            count = 0
            for count, row in enumerate(iter_roster_csv(stream), 1):
                _require(count <= expected_count, "row_count_changed")
                yield row
            hashed.require_digest(expected_digest)
            _require(count == expected_count, "row_count_changed")


def _require_direct_input(adapter, directory, source_record):
    _require(adapter.is_source(source_record), "source_identity_changed")
    scope = directory.source_proxy.current_run()
    _require(scope is not None, "transport_scope_required")
    _require(
        not scope.enabled(source_record)
        and adapter.SOURCE_ID not in scope.bindings
        and scope.expected_binding is None
        and not scope.credentials.get(adapter.SOURCE_ID)
        and not directory._credential_spec_for_source(source_record),
        "origin_transport_forbidden",
    )


def _verified_resource_counts(adapter, capture, manifest):
    resource_counts = capture.resource_counts
    _require(
        capture.provider_site_count == manifest["provider_site_count"]
        and capture.network_counts == {key: value["row_count"] for key, value in manifest["networks"].items()}
        and resource_counts.keys() == set(adapter.RESOURCE_TYPES)
        and all(type(count) is int and count >= 0 for count in resource_counts.values())
        and resource_counts["Organization"] > 0
        and (resource_counts["Location"] > 0) == (manifest["provider_site_count"] > 0)
        and resource_counts["PractitionerRole"] + resource_counts["OrganizationAffiliation"] == manifest["row_count"],
        "observation_counts_changed",
    )
    return resource_counts


async def _write_capture(adapter, directory, source_record, run_id, persist, cancel_check, retained, manifest):
    roster_rows = _roster_rows(retained / ROSTER_NAME, manifest["row_count"], manifest["roster_sha256"])
    with TemporaryDirectory(prefix=".normalized-", dir=retained.parent) as temp, closing(roster_rows):
        names_by_network = {key: value["name"] for key, value in manifest["networks"].items()}
        with normalize_roster(roster_rows, names_by_network, adapter.ORG_NAME, Path(temp)) as capture:
            expected = _verified_resource_counts(adapter, capture, manifest)
            await cancel_check()
            async with source_policy.source_transaction(directory.db):
                _require(source_policy.current_source_storage_binding() is not None, "isolated_candidate_required")
                written = await locator._persist_capture(
                    adapter,
                    directory,
                    capture,
                    source_record["_semantic_projection_as_of"],
                    run_id,
                    persist,
                    cancel_check,
                )
                _require(written == expected, "resource_counts_changed")
                await cancel_check()
    return written


async def _import_group(adapter, directory, source_record, run_id, persist, progress_callback, cancel_check):
    _require_direct_input(adapter, directory, source_record)
    checkpoint = source_record.get("_pagination_checkpoint_context")
    _require(
        checkpoint is not None
        and checkpoint.acquisition_root_run_id
        and checkpoint.dataset_id
        and source_record.get("_endpoint_dataset_id") == checkpoint.dataset_id
        and source_record.get("_resource_hash_contract") == SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
        and _is_canonical_date(source_record.get("_semantic_projection_as_of"))
        and source_policy.is_source_storage_required(),
        "prepared_candidate_required",
    )
    await cancel_check()
    root = _configured_root(ARTIFACT_ROOT_ENV) / adapter.SOURCE_ID
    identity = f"{adapter.ADAPTER_ID}:{checkpoint.acquisition_root_run_id}".encode()
    retained = root / hashlib.sha256(identity).hexdigest()
    lock = PTG2ArtifactStore(root).named_lock(adapter.SOURCE_ID, retained.name)
    _require(lock.try_acquire(blocking=False) is not None, "capture_active")
    try:
        manifest, digest = await _load_capture(
            adapter, retained, bool(checkpoint.retry_of_run_id), cancel_check, db=directory.db
        )
        await progress_callback({"expected_rows": manifest["row_count"], "network_count": len(manifest["networks"])})
        written = await _write_capture(
            adapter, directory, source_record, run_id, persist, cancel_check, retained, manifest
        )
    finally:
        lock.release()
    proof_by_field = {
        "normalized_output_only": True,
        "adapter_id": adapter.ADAPTER_ID,
        "resource_counts": written,
        "manifest_sha256": digest,
        "roster_sha256": manifest["roster_sha256"],
        "snapshot_date": manifest["snapshot_date"],
        "network_count": len(manifest["networks"]),
        "provider_site_count": manifest["provider_site_count"],
        "provider_site_network_count": manifest["row_count"],
    }
    return locator._capture_results(adapter, written, proof_by_field)
