# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic TiC TIN co-location and location qualification for rate-file rosters.

Rate-file rosters remain strictly site-less (``Location = 0`` in normalized Plan-Net
resources and ``corroboration_eligible = false`` on roster directory sources) so
derived locations never enter ``entity_address_unified`` or inflate ``address_score``.

This module reads public candidate premises from ``entity_address_unified`` and
combines them with hashed TiC ``provider_group`` TIN peer clusters and network
policies to emit qualified ``(network_id, npi, premise_key)`` records under the
five-rule qualification stack:

1. Hard regional ``service_area_states`` fence.
2. Same-payer FHIR corroboration (``payer_positive_logits``) + moved-provider guard.
3. TiC TIN-peer co-location (``>= 2`` NPIs under the same hashed TIN sharing an exact
   ``premise_key``, or a Type-2 Organization NPI under that TIN at that ``premise_key``).
4. Relative-to-best score band (``max_score - band``) for solo-TIN fallback NPIs.
5. Exact ``premise_key`` deduplication.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from typing import Any

from api.network_provider_only_location_policy import (
    DEFAULT_PROVIDER_ONLY_LOCATION_POLICY,
    ProviderOnlyLocationPolicy,
    has_payer_corroboration,
)

_SCHEMA_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")
_LOAD_CHUNK_SIZE = 25_000


@dataclass(frozen=True, slots=True)
class CandidatePremise:
    """One read-only public candidate premise row observed for an NPI."""

    npi: str
    premise_key: str
    state_code: str | None
    confidence_score: int | None
    payer_positive_logits: Mapping[str, Any] | None = None
    entity_type_code: int | None = None


@dataclass(frozen=True, slots=True)
class QualifiedNpiPremise:
    """One qualified rate-file network-to-premise association (never written to address scoring)."""

    network_id: str
    npi: str
    premise_key: str
    qualification_basis: str
    confidence_score: int | None = None
    state_code: str | None = None


@dataclass(frozen=True, slots=True)
class RosterLocationQualificationReport:
    """Audit metrics for one qualified rate-file roster network."""

    network_id: str
    total_npis: int
    qualified_npis: int
    moved_provider_suppressed_npis: int
    premises_before: int
    premises_after: int
    out_of_region_premises_pruned: int
    same_payer_matched_npis: int
    tin_peer_matched_npis: int
    org_npi_matched_npis: int
    score_band_fallback_npis: int


@dataclass(slots=True)
class _AggregatedPremise:
    premise_key: str
    state_code: str | None
    confidence_score: int | None
    logits_by_payer: dict[str, Any]
    entity_type_code: int | None


@dataclass(slots=True)
class _PreparedNetworkPremises:
    aggregated_by_npi: dict[str, list[_AggregatedPremise]]
    active_in_region_by_npi: dict[str, list[_AggregatedPremise]]
    entity_type_by_npi: dict[str, int | None]
    premises_before: int
    out_of_region_pruned: int


def _clean_state(raw_state: Any, fallback_state: Any = None) -> str | None:
    for candidate in (raw_state, fallback_state):
        if isinstance(candidate, str):
            cleaned = candidate.strip().upper()
            if _STATE_CODE_RE.fullmatch(cleaned):
                return cleaned
    return None


def _decode_payer_logits(raw_logits: Any) -> Mapping[str, Any] | None:
    if isinstance(raw_logits, Mapping):
        return raw_logits
    if isinstance(raw_logits, str):
        try:
            decoded = json.loads(raw_logits)
        except ValueError:
            return None
        return decoded if isinstance(decoded, Mapping) else None
    return None


def _merge_logit_value(previous: Any, incoming: Any) -> Any:
    is_inc_num = isinstance(incoming, (int, float)) and not isinstance(incoming, bool)
    is_prev_num = isinstance(previous, (int, float)) and not isinstance(previous, bool)
    if is_inc_num and is_prev_num:
        return max(float(previous), float(incoming))
    if incoming is True:
        return previous if (is_prev_num and float(previous) > 0.0) else True
    if previous is True:
        return incoming if (is_inc_num and float(incoming) > 0.0) else True
    if previous is None:
        return incoming
    return incoming if (is_inc_num and float(incoming) > 0.0) else previous


def _merge_premise_logits(existing_by_payer: dict[str, Any], incoming_by_payer: Mapping[str, Any]) -> None:
    for payer_key, logit_val in incoming_by_payer.items():
        existing_by_payer[payer_key] = _merge_logit_value(existing_by_payer.get(payer_key), logit_val)


def _aggregate_npi_premises(candidate_rows: Sequence[CandidatePremise]) -> list[_AggregatedPremise]:
    """Collapse raw address variants for one NPI into distinct premises with max score and unioned payer logits."""
    premises_by_key: dict[str, _AggregatedPremise] = {}
    for candidate_row in candidate_rows:
        premise_key = str(candidate_row.premise_key or "").strip().lower()
        if not premise_key:
            continue
        state_code = _clean_state(candidate_row.state_code)
        score = int(candidate_row.confidence_score) if candidate_row.confidence_score is not None else None
        incoming_by_payer = (
            dict(candidate_row.payer_positive_logits)
            if isinstance(candidate_row.payer_positive_logits, Mapping)
            else {}
        )
        aggregated_premise = premises_by_key.get(premise_key)
        if aggregated_premise is None:
            premises_by_key[premise_key] = _AggregatedPremise(
                premise_key=premise_key,
                state_code=state_code,
                confidence_score=score,
                logits_by_payer=incoming_by_payer,
                entity_type_code=candidate_row.entity_type_code,
            )
            continue
        if aggregated_premise.state_code is None and state_code is not None:
            aggregated_premise.state_code = state_code
        if score is not None and (
            aggregated_premise.confidence_score is None or score > aggregated_premise.confidence_score
        ):
            aggregated_premise.confidence_score = score
        if aggregated_premise.entity_type_code is None and candidate_row.entity_type_code is not None:
            aggregated_premise.entity_type_code = candidate_row.entity_type_code
        _merge_premise_logits(aggregated_premise.logits_by_payer, incoming_by_payer)
    return sorted(
        premises_by_key.values(),
        key=lambda premise: (
            -(premise.confidence_score if premise.confidence_score is not None else -1),
            premise.premise_key,
        ),
    )


def _is_active_premise(premise: _AggregatedPremise, *, min_score: int, has_any_scored: bool) -> bool:
    if min_score <= 0 or not has_any_scored:
        return True
    return premise.confidence_score is not None and premise.confidence_score >= min_score


def _apply_score_band(
    premises: Sequence[_AggregatedPremise],
    *,
    min_score: int,
    band: int,
) -> list[_AggregatedPremise]:
    if not premises or band <= 0 or min_score <= 0:
        return list(premises)
    scores = [premise.confidence_score for premise in premises if premise.confidence_score is not None]
    if not scores:
        return list(premises)
    cutoff = max(int(min_score), max(scores) - int(band))
    return [
        premise for premise in premises if premise.confidence_score is not None and premise.confidence_score >= cutoff
    ]


def _prepare_network_premises(
    sorted_members: Sequence[str],
    candidates_by_npi: Mapping[str, Sequence[CandidatePremise]],
    entity_type_by_npi: Mapping[str, int | None] | None,
    *,
    policy: ProviderOnlyLocationPolicy,
    min_score: int,
) -> _PreparedNetworkPremises:
    entity_types_by_npi: dict[str, int | None] = dict(entity_type_by_npi or {})
    aggregated_by_npi: dict[str, list[_AggregatedPremise]] = {}
    active_in_region_by_npi: dict[str, list[_AggregatedPremise]] = {}
    premises_before = 0
    out_of_region_pruned = 0
    for npi in sorted_members:
        all_premises = _aggregate_npi_premises(candidates_by_npi.get(npi, ()))
        aggregated_by_npi[npi] = all_premises
        if npi not in entity_types_by_npi:
            entity_types_by_npi[npi] = next(
                (premise.entity_type_code for premise in all_premises if premise.entity_type_code is not None),
                None,
            )
        has_any_scored = any(premise.confidence_score is not None for premise in all_premises)
        active_premises = [
            premise
            for premise in all_premises
            if _is_active_premise(premise, min_score=min_score, has_any_scored=has_any_scored)
        ]
        premises_before += len(active_premises)
        if policy.service_area_states:
            in_region_premises = [
                premise for premise in active_premises if premise.state_code in policy.service_area_states
            ]
            out_of_region_pruned += len(active_premises) - len(in_region_premises)
            active_in_region_by_npi[npi] = in_region_premises
        else:
            active_in_region_by_npi[npi] = active_premises
    return _PreparedNetworkPremises(
        aggregated_by_npi=aggregated_by_npi,
        active_in_region_by_npi=active_in_region_by_npi,
        entity_type_by_npi=entity_types_by_npi,
        premises_before=premises_before,
        out_of_region_pruned=out_of_region_pruned,
    )


def _build_tin_corroborated_premises(
    member_npis: AbstractSet[str],
    npis_by_tin_digest: Mapping[str, AbstractSet[str]],
    active_in_region_by_npi: Mapping[str, Sequence[_AggregatedPremise]],
    entity_type_by_npi: Mapping[str, int | None],
    *,
    min_tin_peers: int,
) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """Index premises corroborated by >= min_tin_peers NPIs or a Type-2 Organization NPI under the same TIN."""
    peer_premises_by_npi: dict[str, set[str]] = {}
    org_premises_by_npi: dict[str, set[str]] = {}
    required_peers = max(2, int(min_tin_peers))
    for tin_npis in npis_by_tin_digest.values():
        scoped_npis = [npi for npi in tin_npis if npi in member_npis]
        if len(scoped_npis) < 2:
            continue
        npis_by_premise: dict[str, set[str]] = {}
        org_premises: set[str] = set()
        for npi in scoped_npis:
            is_org = entity_type_by_npi.get(npi) == 2
            for premise in active_in_region_by_npi.get(npi, ()):
                npis_by_premise.setdefault(premise.premise_key, set()).add(npi)
                if is_org:
                    org_premises.add(premise.premise_key)
        multi_peer_premises = {
            premise_key for premise_key, peer_set in npis_by_premise.items() if len(peer_set) >= required_peers
        }
        if not multi_peer_premises and not org_premises:
            continue
        for npi in scoped_npis:
            npi_keys = {premise.premise_key for premise in active_in_region_by_npi.get(npi, ())}
            matched_peers = npi_keys & multi_peer_premises
            matched_orgs = npi_keys & org_premises
            if matched_peers:
                peer_premises_by_npi.setdefault(npi, set()).update(matched_peers)
            if matched_orgs:
                org_premises_by_npi.setdefault(npi, set()).update(matched_orgs)
    return peer_premises_by_npi, org_premises_by_npi


def _select_npi_qualified_premises(
    active_premises: Sequence[_AggregatedPremise],
    all_premises: Sequence[_AggregatedPremise],
    *,
    policy: ProviderOnlyLocationPolicy,
    tin_peer_keys: AbstractSet[str],
    org_keys: AbstractSet[str],
    min_score: int,
) -> tuple[list[_AggregatedPremise], str]:
    """Select qualified premises and basis tag for one NPI using the 5-rule precedence stack."""
    if not active_premises:
        return [], ""

    if policy.corroboration_payer_keys:
        payer_active_premises = [
            premise
            for premise in active_premises
            if has_payer_corroboration(
                {"payer_positive_logits": premise.logits_by_payer}, policy.corroboration_payer_keys
            )
        ]
        if payer_active_premises:
            return (
                _apply_score_band(payer_active_premises, min_score=min_score, band=policy.relative_score_band),
                "same_payer_fhir",
            )
        if policy.moved_provider_guard and any(
            has_payer_corroboration({"payer_positive_logits": premise.logits_by_payer}, policy.corroboration_payer_keys)
            for premise in all_premises
        ):
            return [], "moved_suppressed"

    tin_matched_premises = [
        premise
        for premise in active_premises
        if premise.premise_key in tin_peer_keys or premise.premise_key in org_keys
    ]
    if tin_matched_premises:
        selected_premises = _apply_score_band(
            tin_matched_premises, min_score=min_score, band=policy.relative_score_band
        )
        has_peer = any(premise.premise_key in tin_peer_keys for premise in selected_premises)
        return selected_premises, ("tin_peer_colocation" if has_peer else "org_npi_premise")

    return (
        _apply_score_band(active_premises, min_score=min_score, band=policy.relative_score_band),
        "score_band_fallback",
    )


def _build_qualification_report(
    network_id: str,
    total_npis: int,
    qualified_npis: int,
    prepared: _PreparedNetworkPremises,
    premises_after: int,
    counts_by_basis: Mapping[str, int],
) -> RosterLocationQualificationReport:
    return RosterLocationQualificationReport(
        network_id=network_id,
        total_npis=total_npis,
        qualified_npis=qualified_npis,
        moved_provider_suppressed_npis=counts_by_basis["moved_suppressed"],
        premises_before=prepared.premises_before,
        premises_after=premises_after,
        out_of_region_premises_pruned=prepared.out_of_region_pruned,
        same_payer_matched_npis=counts_by_basis["same_payer_fhir"],
        tin_peer_matched_npis=counts_by_basis["tin_peer_colocation"],
        org_npi_matched_npis=counts_by_basis["org_npi_premise"],
        score_band_fallback_npis=counts_by_basis["score_band_fallback"],
    )


def _collect_qualified_network_premises(
    network_id: str,
    sorted_members: Sequence[str],
    prepared: _PreparedNetworkPremises,
    tin_corroborated: tuple[Mapping[str, AbstractSet[str]], Mapping[str, AbstractSet[str]]],
    *,
    policy: ProviderOnlyLocationPolicy,
    min_score: int,
) -> tuple[list[QualifiedNpiPremise], int, dict[str, int]]:
    peer_premises_by_npi, org_premises_by_npi = tin_corroborated
    qualified_records: list[QualifiedNpiPremise] = []
    counts_by_basis = {
        "same_payer_fhir": 0,
        "tin_peer_colocation": 0,
        "org_npi_premise": 0,
        "score_band_fallback": 0,
        "moved_suppressed": 0,
    }
    qualified_npis = 0
    for npi in sorted_members:
        selected_premises, basis = _select_npi_qualified_premises(
            prepared.active_in_region_by_npi.get(npi, ()),
            prepared.aggregated_by_npi[npi],
            policy=policy,
            tin_peer_keys=peer_premises_by_npi.get(npi, frozenset()),
            org_keys=org_premises_by_npi.get(npi, frozenset()),
            min_score=min_score,
        )
        if basis in counts_by_basis:
            counts_by_basis[basis] += 1
        if not selected_premises:
            continue
        qualified_npis += 1
        qualified_records.extend(
            QualifiedNpiPremise(
                network_id=network_id,
                npi=npi,
                premise_key=premise.premise_key,
                qualification_basis=basis,
                confidence_score=premise.confidence_score,
                state_code=premise.state_code,
            )
            for premise in selected_premises
        )
    return qualified_records, qualified_npis, counts_by_basis


def qualify_network_roster_premises(
    network_id: str,
    member_npis: AbstractSet[str],
    npis_by_tin_digest: Mapping[str, AbstractSet[str]],
    candidates_by_npi: Mapping[str, Sequence[CandidatePremise]],
    *,
    policy: ProviderOnlyLocationPolicy = DEFAULT_PROVIDER_ONLY_LOCATION_POLICY,
    entity_type_by_npi: Mapping[str, int | None] | None = None,
    min_score: int = 45,
    min_tin_peers: int = 2,
) -> tuple[list[QualifiedNpiPremise], RosterLocationQualificationReport]:
    """Qualify public candidate premises for one rate-file roster network without writing to address scoring."""
    sorted_members = sorted(str(npi) for npi in member_npis)
    prepared = _prepare_network_premises(
        sorted_members, candidates_by_npi, entity_type_by_npi, policy=policy, min_score=min_score
    )
    peer_premises_by_npi, org_premises_by_npi = _build_tin_corroborated_premises(
        set(sorted_members),
        npis_by_tin_digest,
        prepared.active_in_region_by_npi,
        prepared.entity_type_by_npi,
        min_tin_peers=min_tin_peers,
    )
    qualified_records, qualified_npis, counts_by_basis = _collect_qualified_network_premises(
        network_id,
        sorted_members,
        prepared,
        (peer_premises_by_npi, org_premises_by_npi),
        policy=policy,
        min_score=min_score,
    )
    report = _build_qualification_report(
        network_id, len(sorted_members), qualified_npis, prepared, len(qualified_records), counts_by_basis
    )
    return qualified_records, report


async def load_public_candidate_premises(
    connection: Any,
    npis: Sequence[str] | AbstractSet[str],
    *,
    schema: str = "mrf",
    chunk_size: int = _LOAD_CHUNK_SIZE,
) -> tuple[dict[str, list[CandidatePremise]], dict[str, int | None]]:
    """Load read-only public candidate premises and NPPES entity types for a batch of NPIs."""
    if not _SCHEMA_IDENT_RE.fullmatch(schema):
        raise ValueError("tic_roster_qualification_schema_invalid")
    sorted_npis = sorted(
        {npi_text for npi in npis if (npi_text := str(npi)).isascii() and npi_text.isdigit() and len(npi_text) == 10}
    )
    candidates_by_npi: dict[str, list[CandidatePremise]] = {}
    entity_type_by_npi: dict[str, int | None] = {}
    if not sorted_npis:
        return candidates_by_npi, entity_type_by_npi

    has_logits_col = bool(
        await connection.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute "
            "WHERE attrelid = to_regclass($1) AND attname = 'payer_positive_logits' "
            "AND attnum > 0 AND NOT attisdropped)",
            f"{schema}.entity_address_unified",
        )
    )
    logits_expr = "payer_positive_logits" if has_logits_col else "NULL::jsonb AS payer_positive_logits"
    addr_query = (
        f"SELECT npi::text AS npi, premise_key::text AS premise_key, state_code, state_name, "
        f"confidence_score, {logits_expr} "
        f'FROM "{schema}".entity_address_unified '
        "WHERE npi = ANY($1::bigint[]) "
        "AND row_origin IN ('base', 'ptg_overlay') "
        "AND type IN ('primary', 'secondary', 'practice', 'site') "
        "AND premise_key IS NOT NULL"
    )
    npi_query = f'SELECT npi::text AS npi, entity_type_code FROM "{schema}".npi WHERE npi = ANY($1::bigint[])'
    step = max(1, int(chunk_size))
    for offset in range(0, len(sorted_npis), step):
        npi_ints = [int(npi) for npi in sorted_npis[offset : offset + step]]
        for npi_row in await connection.fetch(npi_query, npi_ints):
            npi_key = str(npi_row["npi"])
            raw_etype = npi_row["entity_type_code"]
            entity_type_by_npi[npi_key] = int(raw_etype) if raw_etype is not None else None
        for addr_row in await connection.fetch(addr_query, npi_ints):
            npi_key = str(addr_row["npi"])
            candidates_by_npi.setdefault(npi_key, []).append(
                CandidatePremise(
                    npi=npi_key,
                    premise_key=str(addr_row["premise_key"]),
                    state_code=_clean_state(addr_row["state_code"], addr_row["state_name"]),
                    confidence_score=(
                        int(addr_row["confidence_score"]) if addr_row["confidence_score"] is not None else None
                    ),
                    payer_positive_logits=_decode_payer_logits(addr_row["payer_positive_logits"]),
                    entity_type_code=entity_type_by_npi.get(npi_key),
                )
            )
    return candidates_by_npi, entity_type_by_npi
