# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Request caps, online work budgets, and shared V4 expansion primitives."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
)
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from api.ptg2_db_serving_v3_pages import PTG2_SERVING_BINARY_V3_PAGE_ROWS
from api.ptg2_db_sidecars import ForwardReadBudget
from api.ptg2_online_work import PTG2OnlineWorkBudgetExceeded
from api.ptg2_types import PTG2ServingTables
from api.ptg2_v4_graph import record_v4_provider_expansion_work
from api.ptg_serving.address.corroboration import _ptg2_manifest_id
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.enrichment import _ptg2_manifest_location_match_limit
from api.ptg_serving.v4_graph.sources import _v4_hot_prefix_limits
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_V4_GRAPH_MEMBER_LIMIT_ERRORS = frozenset(
    {
        "PTG V4 graph selection exceeds max_members",
        "PTG2 V4 graph selection exceeds max_members",
    }
)


def _is_v4_member_limit(exc: Exception) -> bool:
    """Recognize only the two exact bounded-reader limit failures."""

    return str(exc) in _V4_GRAPH_MEMBER_LIMIT_ERRORS


_GEO_PROVIDER_SCOPE_ERROR = (
    "Cost-ordered geographic provider search is too broad for exact online "
    "expansion. Narrow the ZIP radius, add an NPI or provider taxonomy filter, "
    "or set order_by=distance."
)


@dataclass(frozen=True)
class _V4ProviderExpansionRequestCaps:
    """Aggregate hot-work ceilings for one provider-expanded CPT request."""

    rate_page_rows: int
    maximum_rate_rows: int
    maximum_provider_sets: int
    maximum_graph_batches: int


def _v4_provider_expansion_request_caps(
    serving_tables: PTG2ServingTables,
    *,
    target_count: int,
) -> _V4ProviderExpansionRequestCaps:
    """Combine sealed per-set graph limits with aggregate request limits."""

    sealed_hot_limits = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables)
    if max(int(target_count), 1) > sealed_hot_limits.target:
        raise PTG2ManifestArtifactError(
            "PTG2 V4 provider expansion exceeds the sealed hot-prefix target; "
            "an explicit exact cold request is required"
        )
    return _V4ProviderExpansionRequestCaps(
        rate_page_rows=sealed_hot_limits.provider_expansion_rate_page_rows,
        maximum_rate_rows=(sealed_hot_limits.maximum_provider_expansion_rate_rows),
        maximum_provider_sets=(sealed_hot_limits.maximum_provider_expansion_provider_sets),
        maximum_graph_batches=(sealed_hot_limits.maximum_provider_expansion_graph_batches),
    )


@dataclass
class _V4ProviderExpansionBudget:
    """Track only rate rows and provider sets actually visited by this request."""

    caps: _V4ProviderExpansionRequestCaps
    rate_rows: int = 0
    graph_batches: int = 0
    provider_set_ids: set[str] = field(default_factory=set)

    @property
    def remaining_rate_rows(self) -> int:
        """Return the sealed logical-rate capacity left in this request."""

        return max(self.caps.maximum_rate_rows - self.rate_rows, 0)

    def require_rate_capacity(self, row_count: int) -> None:
        """Fail before a logical read that cannot fit the sealed request cap."""

        if max(int(row_count), 0) > self.remaining_rate_rows:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its rate-row cap; an explicit exact cold request is required"
            )

    def charge_rate_rows(self, row_count: int) -> None:
        """Charge every logical rate row returned by one physical page."""

        normalized_count = max(int(row_count), 0)
        self.require_rate_capacity(normalized_count)
        self.rate_rows += normalized_count
        record_v4_provider_expansion_work(rate_rows=normalized_count)

    def require_graph_batch_capacity(self) -> None:
        """Fail before a graph traversal that exceeds the sealed batch cap."""

        if self.graph_batches >= self.caps.maximum_graph_batches:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its graph-batch cap; "
                "an explicit exact cold request is required"
            )

    def charge_provider_set_batch(
        self,
        provider_set_ids: tuple[str, ...],
    ) -> None:
        """Charge one graph batch containing only first-seen provider sets."""

        if not provider_set_ids or any(
            provider_set_id in self.provider_set_ids for provider_set_id in provider_set_ids
        ):
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError("PTG2 V4 provider expansion graph batch is empty or repeated")
        if len(self.provider_set_ids) + len(provider_set_ids) > self.caps.maximum_provider_sets:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its distinct-provider-set "
                "cap; an explicit exact cold request is required"
            )
        self.require_graph_batch_capacity()
        self.provider_set_ids.update(provider_set_ids)
        self.graph_batches += 1
        record_v4_provider_expansion_work(
            provider_sets=len(provider_set_ids),
            graph_batches=1,
        )

    def charge_completion_provider_sets(
        self,
        provider_set_ids: tuple[str, ...],
    ) -> None:
        """Charge one scoped reverse traversal and its exact set union."""

        normalized_provider_set_ids = set(provider_set_ids)
        if not normalized_provider_set_ids:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError("PTG2 V4 provider completion returned no provider sets")
        if len(self.provider_set_ids | normalized_provider_set_ids) > self.caps.maximum_provider_sets:
            record_v4_provider_expansion_work(rejections=1)
            raise PTG2ManifestArtifactError(
                "PTG2 V4 hot provider expansion exceeded its distinct-provider-set "
                "cap; an explicit exact cold request is required"
            )
        self.require_graph_batch_capacity()
        new_provider_set_count = len(normalized_provider_set_ids - self.provider_set_ids)
        self.provider_set_ids.update(normalized_provider_set_ids)
        self.graph_batches += 1
        record_v4_provider_expansion_work(
            provider_sets=new_provider_set_count,
            graph_batches=1,
        )


@dataclass(frozen=True)
class _GeoRateSelection:
    """One exact ordered rate prefix after provider-set geo admission."""

    row_data: tuple[dict[str, Any], ...]
    exhausted: bool


@dataclass
class _GeoRateSelectionBudget:
    """Reject aggregate geo work before an oversized graph or SQL read."""

    caps: _V4ProviderExpansionRequestCaps
    maximum_candidate_members: int
    rate_rows: int = 0
    graph_batches: int = 0
    candidate_members: int = 0
    provider_set_ids: set[str] = field(default_factory=set)
    provider_counts_by_id: dict[str, int] = field(default_factory=dict)
    reverse_geo_scope: tuple[tuple[int, ...], bool, int] | None = None
    reverse_provider_set_keys_by_npi: dict[int, tuple[int, ...]] = field(default_factory=dict)

    @property
    def maximum_geo_provider_sets(self) -> int:
        """Return the cumulative set ceiling derived from sealed read caps."""

        return min(
            self.caps.maximum_rate_rows,
            min(
                self.caps.rate_page_rows,
                self.caps.maximum_provider_sets,
            )
            * self.caps.maximum_graph_batches,
        )

    def claim_rate_page(self, row_count: int) -> None:
        """Charge one disjoint ordered-rate page before further work."""

        normalized_count = max(int(row_count), 0)
        if self.rate_rows + normalized_count > self.caps.maximum_rate_rows:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        self.rate_rows += normalized_count

    def claim_provider_sets(
        self,
        provider_counts_by_id: Mapping[str, int],
        *,
        use_reverse_geo_scope: bool = False,
    ) -> int | None:
        """Charge first-seen sets and return permitted forward members."""

        provider_set_ids = set(provider_counts_by_id)
        if not provider_set_ids or provider_set_ids.intersection(self.provider_set_ids):
            raise PTG2ManifestArtifactError("PTG2 geo rate selection repeated a provider-set graph batch")
        candidate_members = sum(max(int(provider_count), 0) for provider_count in provider_counts_by_id.values())
        if (
            len(provider_set_ids) > self.caps.maximum_provider_sets
            or len(self.provider_set_ids) + len(provider_set_ids) > self.maximum_geo_provider_sets
            or self.graph_batches >= self.caps.maximum_graph_batches
        ):
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        claimed_candidate_members = None
        if not use_reverse_geo_scope and self.candidate_members + candidate_members <= self.maximum_candidate_members:
            claimed_candidate_members = candidate_members
        self.provider_set_ids.update(provider_set_ids)
        self.provider_counts_by_id.update(provider_counts_by_id)
        if claimed_candidate_members is not None:
            self.candidate_members += claimed_candidate_members
        self.graph_batches += 1
        return claimed_candidate_members

    def claim_completion_provider_sets(
        self,
        provider_set_ids: Iterable[str],
    ) -> None:
        """Charge bounded batches for selected-NPI reverse completion."""

        new_provider_set_ids = set(provider_set_ids).difference(self.provider_set_ids)
        required_batches = max(
            (len(new_provider_set_ids) + self.caps.maximum_provider_sets - 1) // self.caps.maximum_provider_sets,
            1,
        )
        if (
            len(self.provider_set_ids) + len(new_provider_set_ids) > self.maximum_geo_provider_sets
            or self.graph_batches + required_batches > self.caps.maximum_graph_batches
        ):
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")
        self.provider_set_ids.update(new_provider_set_ids)
        self.graph_batches += required_batches

    def require_graph_batch_capacity(self) -> None:
        """Fail before a graph traversal exceeds the sealed batch cap."""

        if self.graph_batches >= self.caps.maximum_graph_batches:
            raise PTG2OnlineWorkBudgetExceeded("candidate_members")


def _geo_rate_selection_budget(
    serving_tables: PTG2ServingTables,
) -> _GeoRateSelectionBudget:
    """Bind the rate-first geo path to existing sealed and request limits."""

    hot_limits = serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(serving_tables)
    return _GeoRateSelectionBudget(
        _V4ProviderExpansionRequestCaps(
            rate_page_rows=hot_limits.provider_expansion_rate_page_rows,
            maximum_rate_rows=hot_limits.maximum_provider_expansion_rate_rows,
            maximum_provider_sets=(hot_limits.maximum_provider_expansion_provider_sets),
            maximum_graph_batches=(hot_limits.maximum_provider_expansion_graph_batches),
        ),
        maximum_candidate_members=max(
            serving_override("_ptg2_manifest_location_match_limit", _ptg2_manifest_location_match_limit)() * 20,
            1,
        ),
    )


@dataclass(frozen=True)
class _V4GeoRateForwardLimits:
    maximum_retained_memberships: int
    maximum_projection_members: int
    maximum_code_occurrences: int
    maximum_code_sets: int
    maximum_graph_batches: int
    scan_budget: ForwardReadBudget


def _v4_geo_rate_limit(manifest: Mapping[str, Any], field_name: str) -> int:
    try:
        value = int(manifest[field_name])
    except (KeyError, TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 V4 sealed forward-read limits are malformed") from exc
    if value <= 0:
        raise PTG2ManifestArtifactError("PTG2 V4 sealed forward-read limits must be positive")
    return value


def _v4_geo_rate_forward_limits(
    serving_tables: PTG2ServingTables,
) -> _V4GeoRateForwardLimits:
    """Reuse the authenticated V4 physical-read caps for oversized geo rates."""

    projection_manifest = serving_tables.provider_graph_v4_inferred_taxonomy_candidates
    if not isinstance(projection_manifest, Mapping):
        raise PTG2ManifestArtifactError("PTG2 V4 snapshot is missing sealed forward-read limits")
    limits_by_name = {
        field_name: _v4_geo_rate_limit(projection_manifest, field_name)
        for field_name in (
            "max_online_inferred_taxonomy_retained_memberships",
            "max_online_candidate_pattern_projection_members",
            "max_online_inferred_taxonomy_graph_pages",
            "max_online_inferred_taxonomy_graph_bytes",
            "max_online_inferred_taxonomy_graph_batches",
            "max_online_filtered_reverse_code_occurrences",
            "max_online_filtered_reverse_code_sets",
        )
    }
    return _V4GeoRateForwardLimits(
        maximum_retained_memberships=limits_by_name["max_online_inferred_taxonomy_retained_memberships"],
        maximum_projection_members=limits_by_name["max_online_candidate_pattern_projection_members"],
        maximum_code_occurrences=limits_by_name["max_online_filtered_reverse_code_occurrences"],
        maximum_code_sets=limits_by_name["max_online_filtered_reverse_code_sets"],
        maximum_graph_batches=limits_by_name["max_online_inferred_taxonomy_graph_batches"],
        scan_budget=serving_override("ForwardReadBudget", ForwardReadBudget)(
            maximum_fragments=limits_by_name["max_online_inferred_taxonomy_graph_pages"],
            maximum_raw_payload_bytes=limits_by_name["max_online_inferred_taxonomy_graph_bytes"],
            maximum_row_capacity=(limits_by_name["max_online_filtered_reverse_code_occurrences"] + 1),
        ),
    )


def _rate_row_provider_count(serving_row: Mapping[str, Any]) -> int | None:
    """Read an optional authenticated provider count used for safe batching."""

    raw_provider_count = serving_row.get("provider_count")
    if raw_provider_count is None:
        return None
    if isinstance(raw_provider_count, bool):
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate row has an invalid provider count")
    try:
        provider_count = int(raw_provider_count)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate row has an invalid provider count") from exc
    if provider_count < 0:
        raise PTG2ManifestArtifactError("PTG2 V4 incremental rate row has a negative provider count")
    return provider_count


def _next_provider_expansion_rate_window(
    current_window: int,
    *,
    target_count: int,
    distinct_count: int,
    declared_rate_count: int,
) -> int:
    projected = (current_window * target_count + max(distinct_count, 1) - 1) // max(distinct_count, 1)
    return min(
        declared_rate_count,
        max(current_window + PTG2_SERVING_BINARY_V3_PAGE_ROWS, current_window * 2, projected),
    )


def _v4_rate_scope_set_ids(
    serving_rows: Iterable[Mapping[str, Any]],
    expected_provider_set_keys: tuple[int, ...] | None,
) -> dict[int, str]:
    """Recover exact provider-set identities from code-scoped rate rows."""

    manifest_id_fn = serving_override("_ptg2_manifest_id", _ptg2_manifest_id)
    provider_set_id_by_key: dict[int, str] = {}
    for serving_row in serving_rows:
        raw_provider_set_key = serving_row.get("_ptg_provider_set_key")
        provider_set_id = manifest_id_fn(serving_row.get("provider_set_global_id_128"))
        if isinstance(raw_provider_set_key, bool) or not provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row has an invalid provider set")
        if raw_provider_set_key is None:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key")
        try:
            provider_set_key = int(raw_provider_set_key)
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse row is missing its provider-set key") from exc
        existing_provider_set_id = provider_set_id_by_key.setdefault(
            provider_set_key,
            provider_set_id,
        )
        if existing_provider_set_id != provider_set_id:
            raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rows disagree on provider-set identity")
    if expected_provider_set_keys is not None and not set(provider_set_id_by_key).issubset(expected_provider_set_keys):
        raise PTG2ManifestArtifactError("PTG2 V4 filtered reverse rate scope escaped its graph matches")
    return provider_set_id_by_key


_v4_filtered_reverse_provider_set_ids = _v4_rate_scope_set_ids


_PTG2_V4_DIRECT_TAXONOMY_IO_MAX_MULTIPLIER = 5


def _v4_direct_io_multiplier(
    serving_tables: PTG2ServingTables,
) -> int:
    """Bound legacy direct_v1 physical amplification by authenticated limits."""

    multiplier = (
        serving_override("_v4_hot_prefix_limits", _v4_hot_prefix_limits)(
            serving_tables
        ).maximum_group_npi_batches_per_set
        + 1
    )
    if multiplier > _PTG2_V4_DIRECT_TAXONOMY_IO_MAX_MULTIPLIER:
        raise PTG2ManifestArtifactError("PTG2 V4 direct taxonomy compatibility multiplier exceeds its cap")
    return multiplier
