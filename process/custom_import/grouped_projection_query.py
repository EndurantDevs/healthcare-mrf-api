# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Read admitted numeric contexts without replacing canonical family membership."""

from dataclasses import replace

from sqlalchemy import Select, and_, case, inspect, literal, select
from sqlalchemy.orm import aliased

from db.models.custom_import import CustomImportChildRevision, CustomImportEntityBinding, CustomImportWinner
from process.custom_import import grouped_query as query
from process.custom_import import read_core as core
from process.custom_import.family_block_read_sql import (
    compact_winner_family_base,
    direct_root_scalar_order_value,
    direct_root_scalar_predicate,
)
from process.custom_import.family_block_scalar_layout import query_scalar_fields
from process.custom_import.query_projection_default_roots import DEFAULT_ROOTS
from process.custom_import.query_projection_sources import field_slots


def _has_required_row(selected, is_present):
    """Fail on absent advertised contexts before metric predicates can hide them."""

    identity = select(selected.c.entity_binding_id).correlate(selected)
    ambiguous = identity.union_all(identity).scalar_subquery()
    return case((is_present, selected.c.entity_binding_id), else_=ambiguous).is_not(None)


def _join_projection(context, selected, statement, fields, *, child_identity=None):
    is_child = fields[0].collection is not None
    name = "custom_import_derived_child" if is_child else "custom_import_derived_root"
    table = context.projection_tables[name]
    ownership_clauses = [
        table.c.entity_binding_id == selected.c.entity_binding_id,
        table.c.selected_value == selected.c.selected_value,
    ]
    if is_child:
        revision = inspect(context.model(CustomImportChildRevision)).selectable.alias("projected_score_child")
        statement = statement.outerjoin(
            revision,
            and_(
                revision.c.child_revision_id == child_identity,
                revision.c.dataset_id == context.target.dataset_id,
                revision.c.schema_revision_id == context.target.schema_revision_id,
                revision.c.root_record_id == selected.c.root_record_id,
                revision.c.collection_slot == context.collection_slots_by_name[fields[0].collection],
            ),
        )
        ownership_clauses.extend(
            (
                table.c.child_key_sha256 == revision.c.child_key_sha256,
                table.c.canonical_child_key.collate("C") == revision.c.canonical_child_key.collate("C"),
            )
        )
    statement = statement.outerjoin(table, and_(*ownership_clauses))
    is_present = table.c.entity_binding_id.is_not(None)
    if is_child:
        # A sibling root without this child still contributes to root projections.
        is_present = child_identity.is_(None) | is_present
    statement = statement.where(_has_required_row(selected, is_present))
    slots = field_slots(context.definition)
    return statement, {field.field_id: table.c[f"field_{slots[field.field_id]}"] for field in fields}


def _source_values(context, plan, entity_values, derived_fields):
    requested_field_ids = {predicate.field.field_id for predicate in (*plan.context_filters, *plan.filters)}
    requested_field_ids.update(term.field_id for term in plan.order_terms)
    fields = [field for field in context.definition.fields if field.field_id in requested_field_ids]
    selectors = [predicate for predicate in plan.context_filters if predicate.field.collection is not None]
    if selectors:
        roots = (
            context.projection_tables.get(DEFAULT_ROOTS)
            if plan.use_default_roots and entity_values is not None
            else None
        )
        scoped = (
            select(roots).where(roots.c.entity_value.in_(entity_values)).cte("selected_score_families")
            if roots is not None
            else None
        )
        if (
            scoped is None
            and isinstance(entity_values, Select)
            and plan.require_match
            and plan.selected_value is None
            and context.profile_context_slot == 0
            and len(selectors) == 1
            and all(field.collection is not None for field in derived_fields)
        ):
            bindings = query._native_child_candidate_ids(context, entity_values, selectors[0])
            scoped = query.selected_identities(context, plan, entity_binding_ids=bindings, include_binding=True)
        selected, statement, values_by_field, states_by_field, _, child_identity = query._derived_child_values(
            context, plan, entity_values, fields, selectors, derived_fields, include_binding=True, selected=scoped
        )
        return selected, statement, values_by_field, states_by_field, child_identity
    selected = query.selected_identities(context, plan, entity_values, include_binding=True)
    statement, values_by_field, states_by_field = query._root_values(context, selected, fields)
    return selected, statement, values_by_field, states_by_field, None


def _compact_root_derived_eligible(context, plan, entity_values, derived_fields):
    binding = getattr(context, "family_block_binding", None)
    selection = getattr(context.definition.query, "entity_selection", None)
    if (
        binding is None
        or selection is None
        or binding.layout.definition.digest != context.definition.digest
        or context.profile_context_slot != 0
        or (plan.selected_value is None and context.default_profile_slot is None)
        or not isinstance(entity_values, Select)
        or not query._derived_only(context, plan)
        or not all(field.collection is None for field in derived_fields)
        or not all(predicate.field.collection is None for predicate in plan.context_filters)
    ):
        return False
    fields_by_id = context.definition.fields_by_id
    root_scalars = set(query_scalar_fields(binding.layout.definition, None))
    required_fields = [
        fields_by_id.get(selection.field_id),
        fields_by_id.get(selection.group_field_id),
        *(predicate.field for predicate in plan.context_filters),
    ]
    return all(
        field is not None and field.projection_slot is not None and field in root_scalars for field in required_fields
    )


def _compact_advertised_family_exists(context, plan, source_cte, *, include_context_filters, alias_suffix):
    """Verify canonical by-value compact family membership for one materialized candidate row."""
    binding = context.family_block_binding
    winner_alias = aliased(
        CustomImportWinner,
        binding.tables_by_role["winner"].alias(f"compact_w_{alias_suffix}"),
        adapt_on_names=True,
    )
    family_alias = binding.tables_by_role["family"].alias(f"compact_f_{alias_suffix}")
    selection = context.definition.query.entity_selection
    fields = context.definition.fields_by_id

    def _pin_winner(stmt, ctx):
        return core._pinned_generation_winner_statement(stmt, ctx, winner_model=winner_alias)

    statement, _ = compact_winner_family_base(context, winner_alias, _pin_winner, family_table=family_alias)
    period_expr = direct_root_scalar_order_value(context, fields[selection.field_id], family_table=family_alias)
    group_expr = direct_root_scalar_order_value(context, fields[selection.group_field_id], family_table=family_alias)
    statement = statement.with_only_columns(literal(1), maintain_column_froms=True).where(
        winner_alias.entity_binding_id == source_cte.c.entity_binding_id,
        period_expr == source_cte.c.selected_value,
        group_expr.in_(selection.group_values),
    )
    if include_context_filters:
        for predicate in plan.context_filters:
            statement = statement.where(
                direct_root_scalar_predicate(context, predicate, core._has_scalar_comparison, family_table=family_alias)
            )
    return statement.correlate(source_cte).offset(0).exists()


def _compact_selected_candidates(context, plan, entity_values, selected_value_type):
    """Resolve candidate bindings and one selected period per NPI on a compact snapshot."""
    from process.custom_import.grouped_read import _profile_context_digest

    entity = context.model(CustomImportEntityBinding)
    bindings = (
        select(entity.entity_binding_id, entity.canonical_value.label("entity_value"))
        .where(
            entity.dataset_id == context.target.dataset_id,
            entity.adapter_id == "npi",
            core._canonical_entity_value_in(context, entity, entity_values),
        )
        .cte("candidate_score_bindings")
        .prefix_with("MATERIALIZED")
    )
    if plan.selected_value is not None:
        selected_expr = literal(plan.selected_value, type_=selected_value_type)
    else:
        selection = context.definition.query.entity_selection
        binding = context.family_block_binding
        helper = replace(
            context,
            target=replace(context.target, profile_id=selection.default_profile),
            profile_slot=context.default_profile_slot,
        )
        helper_winner = aliased(
            CustomImportWinner,
            binding.tables_by_role["winner"].alias("compact_helper_w"),
            adapt_on_names=True,
        )
        helper_family = binding.tables_by_role["family"].alias("compact_helper_f")

        def _pin_helper(stmt, ctx):
            return core._pinned_generation_winner_statement(stmt, ctx, winner_model=helper_winner)

        helper_stmt, _ = compact_winner_family_base(helper, helper_winner, _pin_helper, family_table=helper_family)
        period_expr = direct_root_scalar_order_value(
            helper, context.definition.fields_by_id[selection.field_id], family_table=helper_family
        )
        selected_expr = (
            helper_stmt.with_only_columns(period_expr.label("selected_value"), maintain_column_froms=True)
            .where(
                helper_winner.entity_binding_id == bindings.c.entity_binding_id,
                helper_winner.context_key_sha256 == _profile_context_digest(context, selection.default_profile, {}),
            )
            .correlate(bindings)
            .scalar_subquery()
        )
    return (
        select(
            bindings.c.entity_binding_id,
            bindings.c.entity_value,
            selected_expr.label("selected_value"),
        )
        .cte("candidate_selected_values")
        .prefix_with("MATERIALIZED")
    )


def _compact_root_derived_statement(context, plan, entity_values, derived_fields):
    """Evaluate root-only derived score filters via full-PK query_root lookup and single family verification."""
    projection = context.projection_tables["custom_import_derived_root"]
    selected = _compact_selected_candidates(context, plan, entity_values, projection.c.selected_value.type)
    slots = field_slots(context.definition)
    identity = select(selected.c.entity_binding_id).correlate(selected)
    ambiguous = identity.union_all(identity).scalar_subquery()
    has_advertised_family = _compact_advertised_family_exists(
        context, plan, selected, include_context_filters=False, alias_suffix="missing_guard"
    )
    has_required_projection = case(
        (selected.c.selected_value.is_(None), None),
        (projection.c.entity_binding_id.is_not(None), selected.c.entity_binding_id),
        (has_advertised_family, ambiguous),
        else_=None,
    ).is_not(None)
    projected_columns = [selected.c.entity_binding_id, selected.c.entity_value, selected.c.selected_value]
    for index, field in enumerate(derived_fields):
        col = projection.c[f"field_{slots[field.field_id]}"]
        projected_columns.append(col.label(f"value_{index}"))
    for index, field in enumerate(derived_fields):
        col = projection.c[f"field_{slots[field.field_id]}"]
        projected_columns.append(case((col.is_not(None), "value"), else_="null").label(f"state_{index}"))
    checked = (
        select(*projected_columns)
        .select_from(
            selected.outerjoin(
                projection,
                and_(
                    projection.c.entity_binding_id == selected.c.entity_binding_id,
                    projection.c.selected_value == selected.c.selected_value,
                ),
            )
        )
        .where(selected.c.selected_value.is_not(None), has_required_projection)
        .cte("projected_score_values")
        .prefix_with("MATERIALIZED")
    )
    values_by_field = {field.field_id: checked.c[f"value_{index}"] for index, field in enumerate(derived_fields)}
    states_by_field = {field.field_id: checked.c[f"state_{index}"] for index, field in enumerate(derived_fields)}
    statement = select(checked)
    for predicate in plan.filters:
        statement = statement.where(
            query._comparison(
                predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id]
            )
        )
    statement = statement.where(
        _compact_advertised_family_exists(context, plan, checked, include_context_filters=True, alias_suffix="member")
    )
    return statement.with_only_columns(
        checked.c.entity_value,
        *(values_by_field[term.field_id].label(f"sort_{index}") for index, term in enumerate(plan.order_terms)),
        maintain_column_froms=True,
    ).distinct()


def relation_statement(context, plan, entity_values, derived_fields):
    """Join each requested wide scope once after independent family selection."""

    if _compact_root_derived_eligible(context, plan, entity_values, derived_fields):
        return _compact_root_derived_statement(context, plan, entity_values, derived_fields)
    selected, statement, values_by_field, states_by_field, child_identity = _source_values(
        context, plan, entity_values, derived_fields
    )
    for is_child in (False, True):
        fields = [field for field in derived_fields if (field.collection is not None) == is_child]
        if fields:
            statement, projected = _join_projection(context, selected, statement, fields, child_identity=child_identity)
            values_by_field.update(projected)
            states_by_field.update(
                {
                    field_id: case((typed_value.is_not(None), "value"), else_="null")
                    for field_id, typed_value in projected.items()
                }
            )
    columns = [selected.c.entity_value]
    columns.extend(typed_value.label(f"value_{index}") for index, typed_value in enumerate(values_by_field.values()))
    columns.extend(state.label(f"state_{index}") for index, state in enumerate(states_by_field.values()))
    if child_identity is not None:
        columns.append(child_identity.label("selected_child_revision_id"))
    checked = (
        statement.with_only_columns(*columns, maintain_column_froms=True)
        .cte("projected_score_values")
        .prefix_with("MATERIALIZED")
    )
    values_by_field = {field_id: checked.c[f"value_{index}"] for index, field_id in enumerate(values_by_field)}
    states_by_field = {field_id: checked.c[f"state_{index}"] for index, field_id in enumerate(states_by_field)}
    statement = select(checked)
    if child_identity is not None:
        statement = statement.where(checked.c.selected_child_revision_id.is_not(None))
    for predicate in (*plan.context_filters, *plan.filters):
        statement = statement.where(
            query._comparison(
                predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id]
            )
        )
    return statement.with_only_columns(
        checked.c.entity_value,
        *(values_by_field[term.field_id].label(f"sort_{index}") for index, term in enumerate(plan.order_terms)),
        maintain_column_froms=True,
    ).distinct()
