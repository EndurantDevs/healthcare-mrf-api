# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compile a bounded custom-import relation for native SQL composition."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from sqlalchemy import bindparam
from sqlalchemy.dialects.postgresql.base import PGCompiler, PGDialect
from sqlalchemy.engine import BindTyping
from sqlalchemy.sql.elements import BindParameter
from sqlalchemy.sql.selectable import Select

from process.custom_import.read_core import NpiEntityPrefilter, PreparedNpiEntityRelation

_PARAMETER_PREFIX = "__custom_import_"
SECONDARY_ORDER_PARAMETER_PREFIX = "__custom_import_ord_"
PREFILTER_PARAMETER_PREFIX = "__custom_import_pre_"
PREFILTER_ENTITY_PARAMETER_PREFIX = "__custom_import_pre_ent_"


class _CustomImportRelationCompiler(PGCompiler):
    """Rename custom-import bind parameters during compilation without AST cloning."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._custom_bind_by_identity: dict[int, tuple[BindParameter[Any], BindParameter[Any]]] = {}
        super().__init__(*args, **kwargs)

    def visit_bindparam(self, bindparam_obj: BindParameter[Any], *args: Any, **kwargs: Any) -> str:
        """Rewrite each distinct bind parameter to a deterministic custom-import name."""
        if bindparam_obj.literal_execute:
            raise ValueError("literal-execute custom-import parameters are not supported")
        if bindparam_obj.expanding and bindparam_obj.type._is_tuple_type:
            raise ValueError("tuple-expanding custom-import parameters are not supported")
        entry = self._custom_bind_by_identity.get(id(bindparam_obj))
        if entry is None:
            prefix = getattr(self.dialect, "parameter_prefix", _PARAMETER_PREFIX)
            replacement = bindparam(
                f"{prefix}{len(self._custom_bind_by_identity)}",
                value=bindparam_obj.value,
                type_=bindparam_obj.type,
                expanding=bindparam_obj.expanding,
            )
            self._custom_bind_by_identity[id(bindparam_obj)] = (bindparam_obj, replacement)
        else:
            replacement = entry[1]
        return super().visit_bindparam(replacement, *args, **kwargs)


class _CustomImportRelationDialect(PGDialect):
    statement_compiler = _CustomImportRelationCompiler

    def __init__(self, *args: Any, parameter_prefix: str = _PARAMETER_PREFIX, **kwargs: Any) -> None:
        self.parameter_prefix = parameter_prefix
        super().__init__(*args, **kwargs)


@dataclass(frozen=True, slots=True)
class CompiledNpiEntityRelation:
    """One reusable SQL fragment and its exact typed parameters."""

    sql: str
    values: Mapping[str, object]
    typed_binds: tuple[BindParameter[Any], ...]


@dataclass(frozen=True, slots=True)
class CompiledNpiEntityPrefilter:
    """Compiled bounded candidate-NPI prefilter fragments with disjoint bind parameters."""

    binding_rows: CompiledNpiEntityRelation
    entity_lookup: CompiledNpiEntityRelation

    @property
    def typed_binds(self) -> tuple[BindParameter[Any], ...]:
        """Return typed SQL bind parameters for both prefilter fragments."""
        return self.binding_rows.typed_binds + self.entity_lookup.typed_binds


@dataclass(frozen=True, slots=True)
class ComposedOrderTerm:
    """One ordered sort key contributed by either the primary or secondary order import."""

    source: str
    source_ordinal: int
    direction: str
    absent_default: object = None


@dataclass(frozen=True, slots=True)
class ProviderImportQuery:
    """One prepared imported relation (and optional geo secondary order import) for native SQL."""

    prepared: PreparedNpiEntityRelation
    compiled: CompiledNpiEntityRelation
    require_match: bool
    native_npis: tuple[int, ...] | None = None
    has_native_scope: bool = False
    exclude_match: bool = False
    secondary_prepared: PreparedNpiEntityRelation | None = None
    secondary_compiled: CompiledNpiEntityRelation | None = None
    composed_order_terms: tuple[ComposedOrderTerm, ...] = ()
    prefilter_compiled: CompiledNpiEntityPrefilter | None = None

    def __post_init__(self):
        # The normalized grouped or absent-false plan owns membership for native composition.
        effective = self.prepared.effective_require_match
        if effective is not None:
            object.__setattr__(self, "require_match", effective)
        object.__setattr__(self, "exclude_match", bool(self.prepared.exclude_match))
        if self.require_match and self.exclude_match:
            raise ValueError("custom-import provider query cannot require and exclude matches simultaneously")
        if (self.secondary_prepared is None) != (self.secondary_compiled is None):
            raise ValueError("secondary order import requires both prepared and compiled relations")
        if self.secondary_prepared is not None:
            _validate_composed_order_terms(self.prepared, self.secondary_prepared, self.composed_order_terms)
        elif self.composed_order_terms:
            raise ValueError("composed order terms require a secondary order import")

    @property
    def has_secondary_order(self) -> bool:
        """Return True when a secondary order-only import is composed."""
        return self.secondary_prepared is not None

    @property
    def effective_order_terms(self) -> tuple[ComposedOrderTerm, ...]:
        """Return unified ordered sort terms across primary and optional secondary imports."""
        if self.composed_order_terms:
            return self.composed_order_terms
        defaults = getattr(self.prepared, "order_absent_defaults", ())
        return tuple(
            ComposedOrderTerm(
                source="primary",
                source_ordinal=ordinal,
                direction=term.direction,
                absent_default=defaults[ordinal] if ordinal < len(defaults) else None,
            )
            for ordinal, term in enumerate(self.prepared.normalized_order_terms)
        )

    @property
    def all_typed_binds(self) -> tuple[BindParameter[Any], ...]:
        """Return typed SQL bind parameters for primary and any secondary order relation."""
        if self.secondary_compiled is None:
            return self.compiled.typed_binds
        return self.compiled.typed_binds + self.secondary_compiled.typed_binds

    @property
    def is_missing_required_ordering(self) -> bool:
        """Return True when an optional-match provider query lacks imported ordering."""
        return not self.require_match and not self.exclude_match and not self.effective_order_terms


def _validate_composed_order_terms(
    primary: PreparedNpiEntityRelation,
    secondary: PreparedNpiEntityRelation,
    composed_terms: tuple[ComposedOrderTerm, ...],
) -> None:
    """Verify composed order terms map cleanly to normalized primary and secondary sort slots."""
    if not composed_terms or not secondary.normalized_order_terms:
        raise ValueError("secondary order import requires composed order terms")
    has_secondary_term = False
    for term in composed_terms:
        if type(term) is not ComposedOrderTerm or term.direction not in {"asc", "desc"}:
            raise ValueError("composed order term is invalid")
        if term.source == "primary":
            limit = len(primary.normalized_order_terms)
        elif term.source == "order_import":
            limit = len(secondary.normalized_order_terms)
            has_secondary_term = True
        else:
            raise ValueError("composed order term source is invalid")
        if not 0 <= term.source_ordinal < limit:
            raise ValueError("composed order term ordinal is out of range")
    if not has_secondary_term:
        raise ValueError("secondary order import requires at least one secondary order term")


def compile_npi_entity_relation(
    statement: Select,
    *,
    parameter_prefix: str = _PARAMETER_PREFIX,
) -> CompiledNpiEntityRelation:
    """Compile a read-core relation once without interpolating its values."""

    # Compile directly without cloning ORM-aliased subqueries (avoiding duplicate aliases),
    # and apply driver casts only after the typed fragment is composed into native SQL.
    dialect = _CustomImportRelationDialect(paramstyle="named", parameter_prefix=parameter_prefix)
    dialect.bind_typing = BindTyping.NONE
    compiled = statement.compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    expanded = compiled.construct_expanded_state()
    parameter_values_by_name = dict(expanded.parameters)
    types_by_name: dict[str, object] = {}
    for parameter, name in compiled.bind_names.items():
        for expanded_name in expanded.parameter_expansion.get(name, (name,)):
            types_by_name[expanded_name] = parameter.type
    if parameter_values_by_name.keys() != types_by_name.keys():
        raise ValueError("compiled custom-import parameter metadata is incomplete")
    return CompiledNpiEntityRelation(
        sql=expanded.statement,
        values=MappingProxyType(parameter_values_by_name),
        typed_binds=tuple(
            bindparam(
                name,
                value=parameter_value,
                type_=types_by_name[name],
            )
            for name, parameter_value in parameter_values_by_name.items()
        ),
    )


def compile_npi_entity_prefilter(
    prefilter: NpiEntityPrefilter | None,
) -> CompiledNpiEntityPrefilter | None:
    """Compile optional read-core prefilter statements with disjoint parameter prefixes."""
    if prefilter is None:
        return None
    return CompiledNpiEntityPrefilter(
        binding_rows=compile_npi_entity_relation(
            prefilter.binding_rows_statement, parameter_prefix=PREFILTER_PARAMETER_PREFIX
        ),
        entity_lookup=compile_npi_entity_relation(
            prefilter.entity_lookup_statement, parameter_prefix=PREFILTER_ENTITY_PARAMETER_PREFIX
        ),
    )


def merge_native_params(
    native_params: Mapping[str, object],
    relation: CompiledNpiEntityRelation,
) -> dict[str, object]:
    """Return new native and custom-import values, rejecting name collisions."""

    if set(native_params).intersection(relation.values):
        raise ValueError("native and custom-import SQL parameters collide")
    return {**native_params, **relation.values}


__all__ = (
    "CompiledNpiEntityPrefilter",
    "CompiledNpiEntityRelation",
    "ComposedOrderTerm",
    "PREFILTER_ENTITY_PARAMETER_PREFIX",
    "PREFILTER_PARAMETER_PREFIX",
    "ProviderImportQuery",
    "SECONDARY_ORDER_PARAMETER_PREFIX",
    "compile_npi_entity_prefilter",
    "compile_npi_entity_relation",
    "merge_native_params",
)
