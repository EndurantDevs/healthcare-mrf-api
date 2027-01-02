# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""NPI-prefix and pattern-memo diagnostic validators for V4 graph compilation."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from process.ptg_pipeline.graph_v4.models import _strict_nonnegative_int


def _observe_counter(observe: Mapping[str, Any], name: str) -> int:
    return _strict_nonnegative_int(observe.get(name), label=f"observe.{name}")


@dataclass(frozen=True)
class _PrefixDiagnosticContext:
    provider_set_count: int
    simulated_set_count: int
    override_owner_count: int
    groups_to_target_percentiles: tuple[int, ...]
    source_maxima_by_dimension: Mapping[str, int]
    source_limits_by_dimension: Mapping[str, int]
    group_npi_maxima_by_dimension: Mapping[str, int]
    group_npi_limits_by_dimension: Mapping[str, int]


@dataclass(frozen=True)
class _PrefixCounts:
    provider_sets: int
    group_unsafe_sets: int
    physical_unsafe_sets: int
    simulated_sets: int
    override_owners: int
    override_members: int
    override_raw_bytes: int
    group_merge_visits: int


def _prefix_counts(observe: Mapping[str, Any]) -> _PrefixCounts:
    """Read exact prefix-simulation aggregate counters."""

    return _PrefixCounts(
        provider_sets=_observe_counter(observe, "provider_set_count"),
        group_unsafe_sets=_observe_counter(
            observe,
            "npi_prefix_group_unsafe_set_count",
        ),
        physical_unsafe_sets=_observe_counter(
            observe,
            "npi_prefix_physical_unsafe_set_count",
        ),
        simulated_sets=_observe_counter(
            observe,
            "npi_prefix_simulated_set_count",
        ),
        override_owners=_observe_counter(
            observe,
            "npi_prefix_override_owner_count",
        ),
        override_members=_observe_counter(
            observe,
            "npi_prefix_override_member_count",
        ),
        override_raw_bytes=_observe_counter(
            observe,
            "npi_prefix_override_raw_bytes",
        ),
        group_merge_visits=_observe_counter(
            observe,
            "npi_prefix_group_merge_member_visits",
        ),
    )


def _prefix_source_work(
    observe: Mapping[str, Any],
    options: Mapping[str, int],
) -> tuple[dict[str, int], dict[str, int], bool]:
    source_maxima_by_dimension = {
        dimension: _observe_counter(observe, f"maximum_online_source_{dimension}_work")
        for dimension in ("owner", "member", "page", "byte")
    }
    source_limits_by_dimension = {
        "owner": int(options["max_online_source_owners_per_set"]),
        "member": int(options["max_online_source_members_per_set"]),
        "page": int(options["max_online_source_pages_per_set"]),
        "byte": int(options["max_online_source_bytes_per_set"]),
    }
    has_physical_overflow = any(
        source_maxima_by_dimension[dimension] > source_limits_by_dimension[dimension]
        for dimension in source_limits_by_dimension
    )
    return (
        source_maxima_by_dimension,
        source_limits_by_dimension,
        has_physical_overflow,
    )


def _prefix_group_npi_work(
    observe: Mapping[str, Any],
    options: Mapping[str, int],
) -> tuple[dict[str, int], dict[str, int], bool]:
    dimensions = ("member", "locator_page", "member_page", "byte", "batch")
    group_npi_maxima_by_dimension = {
        dimension: _observe_counter(
            observe,
            f"maximum_online_group_npi_{dimension}_work",
        )
        for dimension in dimensions
    }
    option_name_by_dimension = {
        "member": "max_online_group_npi_members_per_set",
        "locator_page": "max_online_group_npi_locator_pages_per_set",
        "member_page": "max_online_group_npi_member_pages_per_set",
        "byte": "max_online_group_npi_bytes_per_set",
        "batch": "max_online_group_npi_batches_per_set",
    }
    group_npi_limits_by_dimension = {
        dimension: int(options[option_name_by_dimension[dimension]]) for dimension in dimensions
    }
    has_physical_overflow = any(
        group_npi_maxima_by_dimension[dimension] > group_npi_limits_by_dimension[dimension] for dimension in dimensions
    )
    return (
        group_npi_maxima_by_dimension,
        group_npi_limits_by_dimension,
        has_physical_overflow,
    )


def _has_inconsistent_prefix_totals(
    counts: _PrefixCounts,
    options: Mapping[str, int],
    percentiles: tuple[int, ...],
    has_physical_overflow: bool,
    complete_direct_coverage: bool,
) -> bool:
    """Return whether aggregate simulation, override, or cap evidence drifts."""

    unsafe_union_lower_bound = max(
        counts.group_unsafe_sets,
        counts.physical_unsafe_sets,
    )
    unsafe_union_upper_bound = counts.group_unsafe_sets + counts.physical_unsafe_sets
    return (
        unsafe_union_lower_bound > counts.simulated_sets
        or (complete_direct_coverage and counts.override_owners != counts.provider_sets)
        or (
            not complete_direct_coverage
            and (
                counts.override_owners < unsafe_union_lower_bound
                or counts.override_owners > unsafe_union_upper_bound
                or counts.override_owners > int(options["max_npi_prefix_override_owners"])
                or counts.override_raw_bytes > int(options["max_npi_prefix_override_bytes"])
            )
        )
        or counts.simulated_sets != counts.provider_sets
        or counts.override_members > counts.override_owners * int(options["npi_prefix_target"])
        or counts.override_raw_bytes != counts.override_members * 4
        or list(percentiles) != sorted(percentiles)
        or (counts.simulated_sets == 0 and (bool(counts.group_merge_visits) or any(percentiles)))
        or has_physical_overflow != bool(counts.physical_unsafe_sets)
    )


def _validate_prefix_totals(
    observe: Mapping[str, Any],
    options: Mapping[str, int],
    *,
    complete_direct_coverage: bool,
) -> _PrefixDiagnosticContext:
    """Validate aggregate prefix simulations and return their work contract."""

    counts = _prefix_counts(observe)
    percentiles = tuple(
        _observe_counter(observe, f"npi_prefix_groups_to_target_{suffix}") for suffix in ("p50", "p95", "p99", "max")
    )
    (
        source_maxima_by_dimension,
        source_limits_by_dimension,
        has_source_overflow,
    ) = _prefix_source_work(observe, options)
    (
        group_npi_maxima_by_dimension,
        group_npi_limits_by_dimension,
        has_group_npi_overflow,
    ) = _prefix_group_npi_work(observe, options)
    has_physical_overflow = has_source_overflow or has_group_npi_overflow
    if _has_inconsistent_prefix_totals(
        counts,
        options,
        percentiles,
        has_physical_overflow,
        complete_direct_coverage,
    ):
        raise RuntimeError("V4 graph NPI-prefix diagnostics are inconsistent")
    return _PrefixDiagnosticContext(
        provider_set_count=counts.provider_sets,
        simulated_set_count=counts.simulated_sets,
        override_owner_count=counts.override_owners,
        groups_to_target_percentiles=percentiles,
        source_maxima_by_dimension=source_maxima_by_dimension,
        source_limits_by_dimension=source_limits_by_dimension,
        group_npi_maxima_by_dimension=group_npi_maxima_by_dimension,
        group_npi_limits_by_dimension=group_npi_limits_by_dimension,
    )


def _prefix_work_by_dimension(
    observe: Mapping[str, Any],
    field_prefix: str,
) -> dict[str, int]:
    return {
        dimension: _observe_counter(observe, f"{field_prefix}_{dimension}_work")
        for dimension in ("owner", "member", "page", "byte")
    }


def _prefix_group_npi_work_by_dimension(
    observe: Mapping[str, Any],
    field_prefix: str,
) -> dict[str, int]:
    return {
        dimension: _observe_counter(
            observe,
            f"{field_prefix}_{dimension}_work",
        )
        for dimension in (
            "member",
            "locator_page",
            "member_page",
            "byte",
            "batch",
        )
    }


def _has_prefix_owner_values(
    owner_key: Any,
    member_digest: Any,
    mode_flags: tuple[bool, ...],
    counters: tuple[int, ...],
    source_work_by_dimension: Mapping[str, int],
    group_npi_work_by_dimension: Mapping[str, int],
) -> bool:
    """Return whether an optional canary-owner record contains any evidence."""

    return (
        owner_key is not None
        or member_digest is not None
        or any(mode_flags)
        or any(counters)
        or any(source_work_by_dimension.values())
        or any(group_npi_work_by_dimension.values())
    )


def _has_work_overflow(
    work_by_dimension: Mapping[str, int],
    limit_by_dimension: Mapping[str, int],
) -> bool:
    """Return whether any physical-work dimension exceeds its reference."""

    return any(work_by_dimension[dimension] > limit_by_dimension[dimension] for dimension in limit_by_dimension)


@dataclass(frozen=True)
class _WorstPrefixOwner:
    key: Any
    groups_to_target: int
    uses_override: Any
    uses_component: Any
    member_count: int
    member_digest: Any
    source_work: Mapping[str, int]
    group_npi_work: Mapping[str, int]


def _worst_prefix_owner(
    observe: Mapping[str, Any],
) -> _WorstPrefixOwner:
    """Read the highest-risk simulated-owner evidence."""

    return _WorstPrefixOwner(
        key=observe.get("npi_prefix_worst_provider_set_key"),
        groups_to_target=_observe_counter(
            observe,
            "npi_prefix_worst_groups_to_target",
        ),
        uses_override=observe.get("npi_prefix_worst_provider_set_uses_override"),
        uses_component=observe.get("npi_prefix_worst_uses_component_fallback"),
        member_count=_observe_counter(
            observe,
            "npi_prefix_worst_member_count",
        ),
        member_digest=observe.get("npi_prefix_worst_member_digest"),
        source_work=_prefix_work_by_dimension(
            observe,
            "npi_prefix_worst_source",
        ),
        group_npi_work=_prefix_group_npi_work_by_dimension(
            observe,
            "npi_prefix_worst_group_npi",
        ),
    )


def _validate_worst_prefix_owner(
    observe: Mapping[str, Any],
    options: Mapping[str, int],
    context: _PrefixDiagnosticContext,
) -> tuple[int | None, bool]:
    """Validate the highest-risk simulated owner, including override work."""

    worst_owner = _worst_prefix_owner(observe)
    if not isinstance(worst_owner.uses_override, bool) or not isinstance(worst_owner.uses_component, bool):
        raise RuntimeError("V4 graph worst provider-set mode is invalid")
    if context.simulated_set_count == 0:
        if _has_prefix_owner_values(
            worst_owner.key,
            worst_owner.member_digest,
            (worst_owner.uses_override, worst_owner.uses_component),
            (worst_owner.groups_to_target, worst_owner.member_count),
            worst_owner.source_work,
            worst_owner.group_npi_work,
        ):
            raise RuntimeError("V4 graph empty worst-owner diagnostics are inconsistent")
    elif isinstance(worst_owner.key, bool) or not isinstance(
        worst_owner.key,
        int,
    ):
        raise RuntimeError("V4 graph worst provider-set key is invalid")
    elif (
        # Rust ranks this canary across the full online-owner risk tuple. Group
        # count is only one dimension, so the winner may be below the
        # population maximum while still being the highest-risk owner.
        worst_owner.groups_to_target > context.groups_to_target_percentiles[-1]
        or worst_owner.member_count > int(options["npi_prefix_target"])
        or not isinstance(worst_owner.member_digest, str)
        or _has_work_overflow(
            worst_owner.source_work,
            context.source_maxima_by_dimension,
        )
        or _has_work_overflow(
            worst_owner.group_npi_work,
            context.group_npi_maxima_by_dimension,
        )
        or (worst_owner.uses_override and context.override_owner_count == 0)
    ):
        raise RuntimeError("V4 graph worst-owner diagnostics are inconsistent")
    return worst_owner.key, worst_owner.uses_override


@dataclass(frozen=True)
class _OnlinePrefixOwner:
    key: Any
    groups_to_target: int
    is_exact: Any
    uses_component: Any
    member_count: int
    member_digest: Any
    group_work_bound: int
    source_work: Mapping[str, int]
    group_npi_work: Mapping[str, int]


def _online_prefix_owner(
    observe: Mapping[str, Any],
) -> _OnlinePrefixOwner:
    """Read the highest-risk ordinary online-owner evidence."""

    return _OnlinePrefixOwner(
        key=observe.get("npi_prefix_worst_online_provider_set_key"),
        groups_to_target=_observe_counter(
            observe,
            "npi_prefix_worst_online_groups_to_target",
        ),
        is_exact=observe.get("npi_prefix_worst_online_groups_to_target_exact"),
        uses_component=observe.get("npi_prefix_worst_online_uses_component_fallback"),
        member_count=_observe_counter(
            observe,
            "npi_prefix_worst_online_member_count",
        ),
        member_digest=observe.get("npi_prefix_worst_online_member_digest"),
        group_work_bound=_observe_counter(
            observe,
            "npi_prefix_worst_online_group_work_bound",
        ),
        source_work=_prefix_work_by_dimension(
            observe,
            "npi_prefix_worst_online_source",
        ),
        group_npi_work=_prefix_group_npi_work_by_dimension(
            observe,
            "npi_prefix_worst_online_group_npi",
        ),
    )


def _validate_online_prefix_owner(
    observe: Mapping[str, Any],
    options: Mapping[str, int],
    context: _PrefixDiagnosticContext,
) -> int | None:
    """Validate the highest-risk owner that remains on the online graph path."""

    online_owner = _online_prefix_owner(observe)
    has_online_owner = context.override_owner_count < context.provider_set_count
    if not isinstance(online_owner.is_exact, bool) or not isinstance(online_owner.uses_component, bool):
        raise RuntimeError("V4 graph worst-online exactness is invalid")
    if not has_online_owner:
        if _has_prefix_owner_values(
            online_owner.key,
            online_owner.member_digest,
            (online_owner.is_exact, online_owner.uses_component),
            (
                online_owner.groups_to_target,
                online_owner.member_count,
                online_owner.group_work_bound,
            ),
            online_owner.source_work,
            online_owner.group_npi_work,
        ):
            raise RuntimeError("V4 graph empty worst-online diagnostics are inconsistent")
    elif (
        isinstance(online_owner.key, bool)
        or not isinstance(online_owner.key, int)
        or online_owner.groups_to_target > online_owner.group_work_bound
        or online_owner.member_count > int(options["npi_prefix_target"])
        or not isinstance(online_owner.member_digest, str)
        or online_owner.group_work_bound > int(options["max_online_group_keys_per_set"])
        or _has_work_overflow(
            online_owner.source_work,
            context.source_limits_by_dimension,
        )
        or _has_work_overflow(
            online_owner.group_npi_work,
            context.group_npi_limits_by_dimension,
        )
    ):
        raise RuntimeError("V4 graph worst-online diagnostics are inconsistent")
    return online_owner.key


def _validate_prefix_diagnostics(
    observe: Mapping[str, Any],
    options: Mapping[str, int],
    *,
    complete_direct_coverage: bool,
) -> tuple[int | None, int | None, bool]:
    """Cross-check bounded prefix totals and both recorded canary owners."""

    context = _validate_prefix_totals(
        observe,
        options,
        complete_direct_coverage=complete_direct_coverage,
    )
    worst_key, worst_uses_override = _validate_worst_prefix_owner(
        observe,
        options,
        context,
    )
    online_key = _validate_online_prefix_owner(observe, options, context)
    return worst_key, online_key, worst_uses_override


def _validate_npi_pattern_diagnostics(observe: Mapping[str, Any]) -> None:
    percentiles = [_observe_counter(observe, f"npi_patterns_per_npi_{suffix}") for suffix in ("p50", "p95", "p99")]
    maximum = _observe_counter(observe, "maximum_patterns_per_npi")
    actual_pattern_visits = _observe_counter(observe, "group_set_expansion_edge_visits")
    logical_pattern_visits = _observe_counter(observe, "group_set_incidence_count")
    if (
        percentiles != sorted(percentiles)
        or (percentiles and percentiles[-1] > maximum)
        or actual_pattern_visits > logical_pattern_visits
    ):
        raise RuntimeError("V4 graph pattern-memo diagnostics are inconsistent")
