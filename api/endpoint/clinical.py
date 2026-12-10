# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import datetime
import os
import time
from collections import OrderedDict
from decimal import Decimal
from typing import Any
from urllib.parse import unquote

import sanic.exceptions
from sanic import Blueprint, response
from sqlalchemy import and_, func, literal, or_, select, true
from sqlalchemy.ext.asyncio import AsyncSession

from api.code_systems import (
    PROCEDURE_CODE_SYSTEMS,
    is_restricted_terminology_public_enabled,
    is_restricted_terminology_system,
    normalize_code,
    normalize_code_system,
)
from api.endpoint.pagination import parse_pagination
from api.serving_epochs import get_domain_serving_epoch
from db.models import (
    ClinicalArea,
    ClinicalAreaCondition,
    ClinicalAreaTreatment,
    CodeCatalog,
    CodeCrosswalk,
    CodeRelationship,
    CodeSynonym,
)

blueprint = Blueprint("clinical", url_prefix="/clinical", version=1)

code_table = CodeCatalog.__table__
crosswalk_table = CodeCrosswalk.__table__
synonym_table = CodeSynonym.__table__
relationship_table = CodeRelationship.__table__
area_table = ClinicalArea.__table__
area_condition_table = ClinicalAreaCondition.__table__
area_treatment_table = ClinicalAreaTreatment.__table__

MAX_LIMIT = 200
_RELATIONSHIP_PAGE_CACHE: OrderedDict[tuple, tuple[float, tuple[int, list[dict]]]] = OrderedDict()
_RELATIONSHIP_PAGE_CACHE_MAX_KEYS = 256
_DEFAULT_RELATIONSHIP_COUNT_CACHE_TTL_SECONDS = 3600.0


def _relationship_count_cache_ttl() -> float:
    raw = os.getenv("HLTHPRT_CLINICAL_RELATIONSHIP_COUNT_CACHE_TTL_SECONDS")
    if raw is None:
        return _DEFAULT_RELATIONSHIP_COUNT_CACHE_TTL_SECONDS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEFAULT_RELATIONSHIP_COUNT_CACHE_TTL_SECONDS


def _relationship_count_bind_id(session) -> int | None:
    if not isinstance(session, AsyncSession):
        return None
    try:
        bind = session.get_bind()
    except Exception:
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved_bind = getattr(engine, "sync_engine", None) or engine
    return id(resolved_bind)


async def _read_relationship_page(session, count_query, page_query) -> tuple[int, list[dict]]:
    """One statement returns a consistent total even when the requested page is empty."""
    count = count_query.subquery()
    items = page_query.subquery()
    query = select(count.c.match_count, items).select_from(count.outerjoin(items, true()))
    rows = [_row_to_dict(row) for row in await session.execute(query)]
    total = int(rows[0]["match_count"])
    for row in rows:
        del row["match_count"]
    return total, [_json_safe_row(row) for row in rows if row["from_system"] is not None]


async def _relationship_page(session, count_query, page_query, pagination, *, filter_key) -> tuple[int, list[dict]]:
    """Cache the count and rows together so a physical switch cannot mix two editions."""
    ttl = _relationship_count_cache_ttl()
    bind_id = _relationship_count_bind_id(session) if ttl > 0 and filter_key is not None else None
    cache_key: tuple | None = None
    if bind_id is not None:
        codes_epoch = await get_domain_serving_epoch(session, "codes")
        cache_key = (
            bind_id,
            codes_epoch,
            is_restricted_terminology_public_enabled(),
            filter_key,
            pagination.limit,
            pagination.offset,
        )
        cached = _RELATIONSHIP_PAGE_CACHE.get(cache_key)
        if cached is not None:
            expires_at, cached_page = cached
            if time.monotonic() < expires_at:
                _RELATIONSHIP_PAGE_CACHE.move_to_end(cache_key)
                return cached_page
            _RELATIONSHIP_PAGE_CACHE.pop(cache_key, None)
    page = await _read_relationship_page(session, count_query, page_query)
    if cache_key is not None:
        _RELATIONSHIP_PAGE_CACHE[cache_key] = (time.monotonic() + ttl, page)
        _RELATIONSHIP_PAGE_CACHE.move_to_end(cache_key)
        while len(_RELATIONSHIP_PAGE_CACHE) > _RELATIONSHIP_PAGE_CACHE_MAX_KEYS:
            _RELATIONSHIP_PAGE_CACHE.popitem(last=False)
    return page


def _session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def _normalize_system(raw: Any) -> str:
    return normalize_code_system(raw)


def _normalize_code(raw: Any) -> str:
    return normalize_code(raw)


def _decode_path_value(raw: Any) -> str:
    return unquote(str(raw or "").strip())


def _restricted_public_filter(column):
    if is_restricted_terminology_public_enabled():
        return None
    return func.upper(column) != literal("SNOMEDCT_US", literal_execute=True)


def _restricted_pair_filters(from_column, to_column):
    if is_restricted_terminology_public_enabled():
        return []
    # Explicit inequality matches the OpExpr predicate on code_relationship_public_type_idx.
    restricted_system = literal("SNOMEDCT_US", literal_execute=True)
    return [
        func.upper(from_column) != restricted_system,
        func.upper(to_column) != restricted_system,
    ]


def _raise_if_restricted_public(system: str) -> None:
    if is_restricted_terminology_system(system) and not is_restricted_terminology_public_enabled():
        raise sanic.exceptions.NotFound


def _row_to_dict(row) -> dict[str, Any]:
    mapping = getattr(row, "_mapping", None)
    return dict(mapping) if mapping is not None else dict(row)


def _json_safe(value: Any) -> Any:
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def _json_safe_row(row: dict[str, Any]) -> dict[str, Any]:
    return {key: _json_safe(value) for key, value in row.items()}


def _code_filters(code_type: str, system: str, query_text: str):
    """Build the terminology-safe filters for one clinical code list."""
    filters = [code_table.c.code_type == code_type]
    restricted_filter = _restricted_public_filter(code_table.c.code_system)
    if restricted_filter is not None:
        filters.append(restricted_filter)
    if system:
        filters.append(func.upper(code_table.c.code_system) == system)
    if query_text:
        query_like = f"%{query_text}%"
        filters.append(
            or_(
                func.lower(code_table.c.code).like(query_like),
                func.lower(code_table.c.display_name).like(query_like),
                func.lower(code_table.c.short_description).like(query_like),
            )
        )
    return filters


async def _resolve_code(session, system: str, code: str, code_type: str | None = None) -> tuple[str, str]:
    _raise_if_restricted_public(system)
    direct_filters = [
        func.upper(code_table.c.code_system) == system,
        func.upper(code_table.c.code) == code,
    ]
    if code_type:
        direct_filters.append(code_table.c.code_type == code_type)
    direct = await session.execute(
        select(code_table.c.code_system, code_table.c.code).where(and_(*direct_filters)).limit(1)
    )
    found = direct.first()
    if found:
        mapped = _row_to_dict(found)
        return mapped["code_system"], mapped["code"]

    mapped = await session.execute(
        select(crosswalk_table.c.to_system, crosswalk_table.c.to_code)
        .where(
            and_(
                func.upper(crosswalk_table.c.from_system) == system,
                func.upper(crosswalk_table.c.from_code) == code,
            )
        )
        .limit(1)
    )
    found = mapped.first()
    if found:
        crosswalk_match = _row_to_dict(found)
        return crosswalk_match["to_system"], crosswalk_match["to_code"]
    return system, code


async def _list_codes(request, code_type: str):
    """Return filtered, paginated concepts for one clinical code type."""

    session = _session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    system = _normalize_system(args.get("system") or args.get("code_system"))
    query_text = str(args.get("q") or "").strip().lower()
    clinical_area_id = str(args.get("clinical_area_id") or "").strip()

    if clinical_area_id and code_type in {"condition", "treatment"}:
        return await _list_area_concepts_response(
            request,
            clinical_area_id=clinical_area_id,
            mapping_kind=code_type,
            system=system,
            query_text=query_text,
            require_area=False,
        )

    filters = _code_filters(code_type, system, query_text)
    where_clause = and_(*filters)
    count_result = await session.execute(select(func.count()).select_from(code_table).where(where_clause))
    total = int(count_result.scalar() or 0)
    code_rows = await session.execute(
        select(code_table)
        .where(where_clause)
        .order_by(code_table.c.code_system, code_table.c.code)
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    return response.json(
        {
            "items": [_json_safe_row(_row_to_dict(code_row)) for code_row in code_rows],
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "code_type": code_type,
                "system": system or None,
                "q": query_text or None,
                "clinical_area_id": clinical_area_id or None,
            },
        }
    )


async def _area_counts(session, clinical_area_id: str) -> tuple[int, int]:
    condition_count_result = await session.execute(
        select(func.count())
        .select_from(area_condition_table)
        .where(area_condition_table.c.clinical_area_id == clinical_area_id)
    )
    treatment_count_result = await session.execute(
        select(func.count())
        .select_from(area_treatment_table)
        .where(area_treatment_table.c.clinical_area_id == clinical_area_id)
    )
    return int(condition_count_result.scalar() or 0), int(treatment_count_result.scalar() or 0)


async def _area_payload(session, area_row) -> dict[str, Any]:
    payload = _json_safe_row(_row_to_dict(area_row))
    condition_count, treatment_count = await _area_counts(session, payload["clinical_area_id"])
    payload["condition_count"] = condition_count
    payload["treatment_count"] = treatment_count
    return payload


def _area_mapping_columns(mapping_kind: str):
    if mapping_kind == "condition":
        return area_condition_table, area_condition_table.c.condition_system, area_condition_table.c.condition_code
    if mapping_kind == "treatment":
        return area_treatment_table, area_treatment_table.c.treatment_system, area_treatment_table.c.treatment_code
    raise ValueError(f"Unsupported clinical area mapping kind: {mapping_kind}")


def _area_concepts_payload(
    concept_rows,
    count_result,
    pagination,
    *,
    clinical_area_id: str,
    mapping_kind: str,
    system: str,
    query_text: str,
) -> dict[str, Any]:
    """Build the stable response contract for one mapped concept page."""
    return {
        "items": [_json_safe_row(_row_to_dict(concept_row)) for concept_row in concept_rows],
        "pagination": {
            "total": int(count_result.scalar() or 0),
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "clinical_area_id": clinical_area_id,
            "mapping_kind": mapping_kind,
            "system": system or None,
            "q": query_text or None,
        },
    }


def _area_concept_filters(
    mapping_table,
    system_col,
    *,
    clinical_area_id: str,
    system: str,
    query_text: str,
):
    """Build the terminology-safe filters for one clinical-area mapping."""
    filters = [mapping_table.c.clinical_area_id == clinical_area_id]
    restricted_filter = _restricted_public_filter(system_col)
    if restricted_filter is not None:
        filters.append(restricted_filter)
    if system:
        filters.append(func.upper(system_col) == system)
    if query_text:
        query_like = f"%{query_text}%"
        filters.append(
            or_(
                func.lower(code_table.c.code).like(query_like),
                func.lower(code_table.c.display_name).like(query_like),
                func.lower(code_table.c.short_description).like(query_like),
            )
        )
    return filters


async def _list_area_concepts_response(
    request,
    *,
    clinical_area_id: str,
    mapping_kind: str,
    system: str,
    query_text: str,
    require_area: bool,
):
    """Return paginated concepts mapped to one clinical area."""

    session = _session(request)
    pagination = parse_pagination(request.args, default_limit=25, max_limit=MAX_LIMIT)
    mapping_table, system_col, code_col = _area_mapping_columns(mapping_kind)

    if require_area:
        area_exists = await session.execute(
            select(area_table.c.clinical_area_id).where(area_table.c.clinical_area_id == clinical_area_id).limit(1)
        )
        if not area_exists.first():
            raise sanic.exceptions.NotFound

    filters = _area_concept_filters(
        mapping_table,
        system_col,
        clinical_area_id=clinical_area_id,
        system=system,
        query_text=query_text,
    )
    where_clause = and_(*filters)
    joined = mapping_table.join(
        code_table,
        and_(
            code_table.c.code_system == system_col,
            code_table.c.code == code_col,
        ),
    )
    count_result = await session.execute(select(func.count()).select_from(joined).where(where_clause))
    concept_rows = await session.execute(
        select(code_table, mapping_table.c.source.label("area_mapping_source"))
        .select_from(joined)
        .where(where_clause)
        .order_by(code_table.c.code_system, code_table.c.code)
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    return response.json(
        _area_concepts_payload(
            concept_rows,
            count_result,
            pagination,
            clinical_area_id=clinical_area_id,
            mapping_kind=mapping_kind,
            system=system,
            query_text=query_text,
        )
    )


@blueprint.get("/concepts")
async def list_concepts(request):
    """List filtered clinical concepts with pagination metadata."""

    session = _session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    system = _normalize_system(args.get("system") or args.get("code_system"))
    code_type = str(args.get("code_type") or "").strip().lower()
    query_text = str(args.get("q") or "").strip().lower()
    filters = []
    restricted_filter = _restricted_public_filter(code_table.c.code_system)
    if restricted_filter is not None:
        filters.append(restricted_filter)
    if system:
        filters.append(func.upper(code_table.c.code_system) == system)
    if code_type:
        filters.append(func.lower(code_table.c.code_type) == code_type)
    if query_text:
        q_like = f"%{query_text}%"
        filters.append(
            or_(
                func.lower(code_table.c.code).like(q_like),
                func.lower(code_table.c.display_name).like(q_like),
                func.lower(code_table.c.short_description).like(q_like),
            )
        )
    where_clause = and_(*filters) if filters else None
    count_query = select(func.count()).select_from(code_table)
    query = (
        select(code_table)
        .order_by(code_table.c.code_system, code_table.c.code)
        .limit(pagination.limit)
        .offset(pagination.offset)
    )
    if where_clause is not None:
        count_query = count_query.where(where_clause)
        query = query.where(where_clause)
    count_result = await session.execute(count_query)
    concept_rows = await session.execute(query)
    return response.json(
        {
            "items": [_json_safe_row(_row_to_dict(concept_row)) for concept_row in concept_rows],
            "pagination": {
                "total": int(count_result.scalar() or 0),
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {"system": system or None, "code_type": code_type or None, "q": query_text or None},
        }
    )


@blueprint.get("/concepts/<system>/<code>")
async def get_concept(request, system: str, code: str):
    """Return one resolved concept with synonyms and outgoing relationships."""

    session = _session(request)
    resolved_system, resolved_code = await _resolve_code(session, _normalize_system(system), _normalize_code(code))
    _raise_if_restricted_public(resolved_system)
    concept_result = await session.execute(
        select(code_table)
        .where(and_(code_table.c.code_system == resolved_system, code_table.c.code == resolved_code))
        .limit(1)
    )
    concept_row = concept_result.first()
    if not concept_row:
        raise sanic.exceptions.NotFound
    concept_payload = _json_safe_row(_row_to_dict(concept_row))
    synonym_rows = await session.execute(
        select(synonym_table)
        .where(and_(synonym_table.c.code_system == resolved_system, synonym_table.c.code == resolved_code))
        .limit(100)
    )
    rel_rows = await session.execute(
        select(relationship_table)
        .where(
            and_(relationship_table.c.from_system == resolved_system, relationship_table.c.from_code == resolved_code)
        )
        .where(*_restricted_pair_filters(relationship_table.c.from_system, relationship_table.c.to_system))
        .limit(100)
    )
    concept_payload["synonyms"] = [_json_safe_row(_row_to_dict(synonym_row)) for synonym_row in synonym_rows]
    concept_payload["relationships"] = [_json_safe_row(_row_to_dict(relationship_row)) for relationship_row in rel_rows]
    return response.json(concept_payload)


async def _get_code(request, code_type: str, system: str, code: str):
    session = _session(request)
    requested_system = _normalize_system(system)
    requested_code = _normalize_code(code)
    _raise_if_restricted_public(requested_system)
    resolved_system, resolved_code = await _resolve_code(
        session,
        requested_system,
        requested_code,
        code_type=code_type,
    )
    filters = [
        code_table.c.code_system == resolved_system,
        code_table.c.code == resolved_code,
    ]
    _raise_if_restricted_public(resolved_system)
    if code_type == "treatment" and resolved_system in PROCEDURE_CODE_SYSTEMS:
        filters.append(or_(code_table.c.code_type == code_type, code_table.c.code_type.is_(None)))
    else:
        filters.append(code_table.c.code_type == code_type)
    code_query_result = await session.execute(select(code_table).where(and_(*filters)).limit(1))
    code_row = code_query_result.first()

    if not code_row and code_type == "treatment" and requested_system in PROCEDURE_CODE_SYSTEMS:
        code_query_result = await session.execute(
            select(code_table)
            .where(
                and_(
                    code_table.c.code_system == requested_system,
                    code_table.c.code == requested_code,
                    or_(code_table.c.code_type == code_type, code_table.c.code_type.is_(None)),
                )
            )
            .limit(1)
        )
        code_row = code_query_result.first()

    if not code_row:
        raise sanic.exceptions.NotFound
    return response.json(_json_safe_row(_row_to_dict(code_row)))


@blueprint.get("/relationships")
async def list_relationships(request):
    """List filtered concept relationships with pagination metadata."""

    session = _session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    from_system = _normalize_system(args.get("from_system"))
    to_system = _normalize_system(args.get("to_system"))
    from_code = _normalize_code(args.get("from_code"))
    to_code = _normalize_code(args.get("to_code"))
    relationship = str(args.get("relationship") or "").strip()
    filters = []
    filters.extend(_restricted_pair_filters(relationship_table.c.from_system, relationship_table.c.to_system))
    if from_system:
        filters.append(func.upper(relationship_table.c.from_system) == from_system)
    if from_code:
        filters.append(func.upper(relationship_table.c.from_code) == from_code)
    if to_system:
        filters.append(func.upper(relationship_table.c.to_system) == to_system)
    if to_code:
        filters.append(func.upper(relationship_table.c.to_code) == to_code)
    if relationship:
        filters.append(relationship_table.c.relationship == relationship)
    where_clause = and_(*filters) if filters else None
    count_query = select(func.count().label("match_count")).select_from(relationship_table)
    query = select(relationship_table).limit(pagination.limit).offset(pagination.offset)
    if where_clause is not None:
        count_query = count_query.where(where_clause)
        query = query.where(where_clause)
    total, relationships = await _relationship_page(
        session,
        count_query,
        query,
        pagination,
        filter_key=None if from_code or to_code else (from_system, to_system, relationship),
    )
    return response.json(
        {
            "items": relationships,
            "pagination": {
                "total": total,
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "from_system": from_system or None,
                "from_code": from_code or None,
                "to_system": to_system or None,
                "to_code": to_code or None,
                "relationship": relationship or None,
            },
        }
    )


@blueprint.get("/conditions")
async def list_conditions(request):
    """List filtered condition concepts with pagination metadata."""

    return await _list_codes(request, "condition")


@blueprint.get("/conditions/<system>/<code>")
async def get_condition(request, system: str, code: str):
    """Return one condition concept after resolving supported crosswalks."""

    return await _get_code(request, "condition", system, code)


@blueprint.get("/treatments")
async def list_treatments(request):
    """List filtered treatment concepts with pagination metadata."""

    return await _list_codes(request, "treatment")


@blueprint.get("/treatments/<system>/<code>")
async def get_treatment(request, system: str, code: str):
    """Return one treatment concept after resolving supported crosswalks."""

    return await _get_code(request, "treatment", system, code)


@blueprint.get("/clinical-areas")
async def list_clinical_areas(request):
    """List searchable clinical areas with mapped concept counts."""

    session = _session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    query_text = str(args.get("q") or "").strip().lower()
    filters = []
    if query_text:
        q_like = f"%{query_text}%"
        filters.append(
            or_(
                func.lower(area_table.c.clinical_area_id).like(q_like),
                func.lower(area_table.c.display_name).like(q_like),
                func.lower(area_table.c.description).like(q_like),
            )
        )
    where_clause = and_(*filters) if filters else None
    count_query = select(func.count()).select_from(area_table)
    query = select(area_table).order_by(area_table.c.display_name).limit(pagination.limit).offset(pagination.offset)
    if where_clause is not None:
        count_query = count_query.where(where_clause)
        query = query.where(where_clause)
    count_result = await session.execute(count_query)
    clinical_area_rows = await session.execute(query)
    clinical_area_items = [await _area_payload(session, clinical_area_row) for clinical_area_row in clinical_area_rows]
    return response.json(
        {
            "items": clinical_area_items,
            "pagination": {
                "total": int(count_result.scalar() or 0),
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {"q": query_text or None},
        }
    )


@blueprint.get("/clinical-areas/<clinical_area_id>")
async def get_clinical_area(request, clinical_area_id: str):
    """Return one clinical area with condition and treatment counts."""

    session = _session(request)
    clinical_area_id = _decode_path_value(clinical_area_id)
    area_result = await session.execute(
        select(area_table).where(area_table.c.clinical_area_id == clinical_area_id).limit(1)
    )
    area = area_result.first()
    if not area:
        raise sanic.exceptions.NotFound
    payload = await _area_payload(session, area)
    return response.json(payload)


@blueprint.get("/clinical-areas/<clinical_area_id>/conditions")
async def list_clinical_area_conditions(request, clinical_area_id: str):
    """List condition concepts mapped to one existing clinical area."""

    args = request.args
    return await _list_area_concepts_response(
        request,
        clinical_area_id=_decode_path_value(clinical_area_id),
        mapping_kind="condition",
        system=_normalize_system(args.get("system") or args.get("code_system")),
        query_text=str(args.get("q") or "").strip().lower(),
        require_area=True,
    )


@blueprint.get("/clinical-areas/<clinical_area_id>/treatments")
async def list_clinical_area_treatments(request, clinical_area_id: str):
    """List treatment concepts mapped to one existing clinical area."""

    args = request.args
    return await _list_area_concepts_response(
        request,
        clinical_area_id=_decode_path_value(clinical_area_id),
        mapping_kind="treatment",
        system=_normalize_system(args.get("system") or args.get("code_system")),
        query_text=str(args.get("q") or "").strip().lower(),
        require_area=True,
    )


@blueprint.get("/crosswalk")
async def list_crosswalk(request):
    """List filtered code-system crosswalks with pagination metadata."""

    session = _session(request)
    args = request.args
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    from_system = _normalize_system(args.get("from_system"))
    to_system = _normalize_system(args.get("to_system"))
    code = _normalize_code(args.get("code"))
    from_code = _normalize_code(args.get("from_code"))
    to_code = _normalize_code(args.get("to_code"))
    filters = _restricted_pair_filters(crosswalk_table.c.from_system, crosswalk_table.c.to_system)
    if from_system:
        filters.append(func.upper(crosswalk_table.c.from_system) == from_system)
    if from_code:
        filters.append(func.upper(crosswalk_table.c.from_code) == from_code)
    if to_system:
        filters.append(func.upper(crosswalk_table.c.to_system) == to_system)
    if to_code:
        filters.append(func.upper(crosswalk_table.c.to_code) == to_code)
    if code:
        filters.append(
            or_(func.upper(crosswalk_table.c.from_code) == code, func.upper(crosswalk_table.c.to_code) == code)
        )
    where_clause = and_(*filters) if filters else None
    count_query = select(func.count()).select_from(crosswalk_table)
    query = select(crosswalk_table).limit(pagination.limit).offset(pagination.offset)
    if where_clause is not None:
        count_query = count_query.where(where_clause)
        query = query.where(where_clause)
    count_result = await session.execute(count_query)
    crosswalk_rows = await session.execute(query)
    return response.json(
        {
            "items": [_json_safe_row(_row_to_dict(crosswalk_row)) for crosswalk_row in crosswalk_rows],
            "pagination": {
                "total": int(count_result.scalar() or 0),
                "limit": pagination.limit,
                "offset": pagination.offset,
                "page": pagination.page,
            },
            "query": {
                "from_system": from_system or None,
                "from_code": from_code or None,
                "to_system": to_system or None,
                "to_code": to_code or None,
                "code": code or None,
            },
        }
    )
