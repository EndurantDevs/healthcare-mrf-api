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

from process.custom_import.read_core import PreparedNpiEntityRelation

_PARAMETER_PREFIX = "__custom_import_"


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
            replacement = bindparam(
                f"{_PARAMETER_PREFIX}{len(self._custom_bind_by_identity)}",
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


@dataclass(frozen=True, slots=True)
class CompiledNpiEntityRelation:
    """One reusable SQL fragment and its exact typed parameters."""

    sql: str
    values: Mapping[str, object]
    typed_binds: tuple[BindParameter[Any], ...]


@dataclass(frozen=True, slots=True)
class ProviderImportQuery:
    """One prepared imported relation composed into a native provider query."""

    prepared: PreparedNpiEntityRelation
    compiled: CompiledNpiEntityRelation
    require_match: bool
    native_npis: tuple[int, ...] | None = None
    has_native_scope: bool = False
    exclude_match: bool = False

    def __post_init__(self):
        # The normalized grouped or absent-false plan owns membership for native composition.
        effective = self.prepared.effective_require_match
        if effective is not None:
            object.__setattr__(self, "require_match", effective)
        object.__setattr__(self, "exclude_match", bool(self.prepared.exclude_match))
        if self.require_match and self.exclude_match:
            raise ValueError("custom-import provider query cannot require and exclude matches simultaneously")

    @property
    def is_missing_required_ordering(self) -> bool:
        """Return True when an optional-match provider query lacks imported ordering."""
        return not self.require_match and not self.exclude_match and not self.prepared.normalized_order_terms


def compile_npi_entity_relation(statement: Select) -> CompiledNpiEntityRelation:
    """Compile a read-core relation once without interpolating its values."""

    # Compile directly without cloning ORM-aliased subqueries (avoiding duplicate aliases),
    # and apply driver casts only after the typed fragment is composed into native SQL.
    dialect = _CustomImportRelationDialect(paramstyle="named")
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


def merge_native_params(
    native_params: Mapping[str, object],
    relation: CompiledNpiEntityRelation,
) -> dict[str, object]:
    """Return new native and custom-import values, rejecting name collisions."""

    if set(native_params).intersection(relation.values):
        raise ValueError("native and custom-import SQL parameters collide")
    return {**native_params, **relation.values}


__all__ = (
    "CompiledNpiEntityRelation",
    "ProviderImportQuery",
    "compile_npi_entity_relation",
    "merge_native_params",
)
