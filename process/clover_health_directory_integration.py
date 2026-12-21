# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Register separate Clover Health plan years for named directory acquisition."""

from dataclasses import dataclass
from types import MappingProxyType

from process import clover_health_directory_capture as bundles
from process import provider_directory_locator_integration as locator
from process import provider_directory_publisher_shards as publisher


@dataclass(frozen=True)
class _CloverDirectory:
    year: int
    OWNER_ID = "clover-health"
    PREFIX = bundles.PREFIX
    ADAPTER_ID = "clover-health-fhir-bundles-v1"
    TRANSPORT = "clover_health_fhir_bundles"
    RESOURCE_TYPES = bundles.RESOURCE_TYPES
    RESOURCE_PROFILE = "A6"
    REQUIRES_PROXY = False
    COVERAGE_MODE = "medicare_advantage_plan_year_bundles"
    COVERAGE_WARNING = (
        "Clover Health Medicare Advantage contracts H5141 and H8010. "
        "Only explicit network references link providers to plans."
    )
    require = staticmethod(bundles.require)

    @property
    def SOURCE_ID(self):
        """Keep resources isolated when a publisher reuses IDs across years."""
        return f"clover-health-{self.year}"

    @property
    def ENTRY_ID(self):
        """Expose a separate catalog selection for each reviewed publication."""
        return f"{self.SOURCE_ID}-provider-directory"

    @property
    def ORG_NAME(self):
        """Identify the selected plan year in the public directory catalog."""
        return f"Clover Health {self.year}"

    @property
    def ENDPOINT_SCOPE(self):
        """Restrict the publisher indexes and bundles to one reviewed plan year."""
        return f"https://cdn.cloverhealth.com/provider-directory/{self.year}"

    @property
    def URN(self):
        """Namespace the normalized FHIR resource URLs by edition."""
        return self.SOURCE_ID

    @property
    def capture(self):
        """Expose this named adapter to the common acquisition runtime."""
        return self

    def is_explicit_selection(self, source_ids):
        """Require one named edition."""
        return locator.is_explicit_selection(self, source_ids)

    def source_row(self, observed_at):
        """Use the ordinary directory registration metadata."""
        return locator.source_row(self, observed_at)

    def is_source(self, record):
        """Verify source identity before matching the shared transport."""
        return record.get("source_id") == self.SOURCE_ID and locator.is_source(self, record)

    def require_task(self, task, *, test_mode):
        """Allow only complete deferred acquisitions."""
        locator.require_task(self, task, test_mode=test_mode)

    def endpoint_contract(self):
        """Bind retries to the same plan year, contract set and FHIR families."""
        return {
            "adapter": self.ADAPTER_ID,
            "transport": self.TRANSPORT,
            "resources": list(self.RESOURCE_TYPES),
            "year": self.year,
            "contracts": list(bundles.CONTRACTS),
        }

    def acquire_directory(self, root_run_id, **options):
        """Open this edition's resumable bundle capture."""
        return bundles.acquire_directory(self, root_run_id, **options)

    async def import_group(self, directory, source_record, **options):
        """Load the completed collection through the shared FHIR candidate writer."""
        return await publisher.import_group(self, directory, source_record, **options)


CLOVER_BY_YEAR = MappingProxyType({year: _CloverDirectory(year) for year in (2026, 2027)})
CLOVER_ADAPTERS = tuple(CLOVER_BY_YEAR.values())
