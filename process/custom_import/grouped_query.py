# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Joined typed values for one selected family set and complete child key."""

from sqlalchemy import and_, case, func, inspect, literal, select, true

from db.models.custom_import import CustomImportChildRevision, CustomImportFamilyChild
from process.custom_import import read_core as core
from process.custom_import.derived_query import reduce_expression

_CHILD_OWNER_KEYS = ("child_revision_id", "dataset_id", "schema_revision_id", "root_record_id", "collection_slot")


def _bindings_with_default_value(context, bindings, entity_values=None):
    """Resolve the guarded default once per binding before expanding families."""
    from process.custom_import.grouped_read import _selected_value_relation

    latest = _selected_value_relation(context, entity_values)
    selected_value = (
        select(latest.c.selected_value)
        .where(latest.c.entity_binding_id == bindings.c.entity_binding_id)
        .correlate(bindings)
        .scalar_subquery()
    )
    return (
        select(bindings.c.entity_binding_id, selected_value.label("selected_value"))
        .cte("candidate_selected_values")
        .prefix_with("MATERIALIZED")
    )


def selected_identities(context, plan, entity_values=None, *, entity_binding_ids=None, include_binding=False):
    """Pin all selected family identities before evaluating score predicates."""
    from process.custom_import.grouped_read import selected_family_statement

    family = context.model(core.CustomImportFamilyRevision)
    winner = context.model(core.CustomImportWinner)
    entity = context.model(core.CustomImportEntityBinding)
    default_selected_value = None
    if entity_binding_ids is not None and plan.selected_value is None:
        if "selected_value" not in entity_binding_ids.c:
            entity_binding_ids = _bindings_with_default_value(context, entity_binding_ids, entity_values)
        default_selected_value = entity_binding_ids.c.selected_value
    statement = selected_family_statement(
        context,
        plan,
        materialize_default=True,
        entity_values=entity_values,
        default_selected_value=default_selected_value,
    )
    if entity_binding_ids is not None:
        statement = statement.where(winner.entity_binding_id == entity_binding_ids.c.entity_binding_id)
    statement = statement.with_only_columns(
        winner.family_revision_id,
        family.root_record_id,
        family.root_revision_id,
        *((winner.entity_binding_id,) if include_binding else ()),
        entity.canonical_value.label("entity_value"),
        *(description["expr"] for description in statement.column_descriptions[-2:]),
        maintain_column_froms=True,
    )
    if entity_binding_ids is not None:
        # Keep complete-key candidates ahead of independent root selection.
        families = statement.correlate(entity_binding_ids).offset(0).lateral("candidate_score_families")
        statement = select(families).select_from(entity_binding_ids.join(families, true()))
    return statement.cte("selected_score_families")


def _root_values(context, selected, fields):
    statement = select(selected).select_from(selected)
    values_by_field, states_by_field = {}, {}
    selection = context.definition.query.entity_selection
    selected_dimensions_by_id = {
        selection.field_id: selected.c.selected_value,
        selection.group_field_id: selected.c.group_value,
    }
    for field in fields:
        if field.field_id in selected_dimensions_by_id:
            values_by_field[field.field_id] = selected_dimensions_by_id[field.field_id]
            states_by_field[field.field_id] = literal("value")
            continue
        scalar = inspect(core._field_scalar_model(context, field)).selectable.alias(f"score_root_{field.field_slot}")
        statement = statement.outerjoin(
            scalar,
            and_(
                scalar.c.root_revision_id == selected.c.root_revision_id,
                scalar.c.dataset_id == context.target.dataset_id,
                scalar.c.schema_revision_id == context.target.schema_revision_id,
                scalar.c.root_record_id == selected.c.root_record_id,
                scalar.c.field_slot == field.field_slot,
            ),
        )
        values_by_field[field.field_id] = getattr(scalar.c, core._SCALAR_COLUMNS[field.value_type])
        states_by_field[field.field_id] = scalar.c.value_state
    return statement, values_by_field, states_by_field


def _keyed_children(context, selectors, *, name="complete_score_child_keys"):
    """Use the complete typed child key before loading sibling metric values."""

    if not selectors:
        return None
    predicate = selectors[0]
    scalar = inspect(core._field_scalar_model(context, predicate.field)).selectable.alias("complete_child_key")
    typed_value = getattr(scalar.c, core._SCALAR_COLUMNS[predicate.field.value_type])
    return (
        select(
            scalar.c.child_revision_id,
            scalar.c.dataset_id,
            scalar.c.schema_revision_id,
            scalar.c.root_record_id,
            scalar.c.collection_slot,
            typed_value.label("selected_key_value"),
        )
        .where(
            scalar.c.dataset_id == context.target.dataset_id,
            scalar.c.schema_revision_id == context.target.schema_revision_id,
            scalar.c.collection_slot == context.collection_slots_by_name[predicate.field.collection],
            scalar.c.field_slot == predicate.field.field_slot,
            _comparison(predicate, typed_value, scalar.c.value_state),
        )
        .cte(name)
    )


def _child_statement(context, selected, keyed_children):
    member = context.model(CustomImportFamilyChild)
    revision = context.model(CustomImportChildRevision)
    statement = select(member.family_revision_id, member.root_record_id, revision.child_revision_id).select_from(member)
    if keyed_children is not None:
        statement = statement.join(
            keyed_children,
            and_(
                keyed_children.c.child_revision_id == member.child_revision_id,
                keyed_children.c.dataset_id == member.dataset_id,
                keyed_children.c.schema_revision_id == member.schema_revision_id,
                keyed_children.c.root_record_id == member.root_record_id,
                keyed_children.c.collection_slot == member.collection_slot,
            ),
        )
    statement = (
        statement.join(
            selected,
            and_(
                selected.c.family_revision_id == member.family_revision_id,
                selected.c.root_record_id == member.root_record_id,
            ),
        )
        .join(
            revision,
            and_(
                revision.child_revision_id == member.child_revision_id,
                revision.dataset_id == member.dataset_id,
                revision.schema_revision_id == member.schema_revision_id,
                revision.root_record_id == member.root_record_id,
                revision.collection_slot == member.collection_slot,
            ),
        )
        .where(
            member.dataset_id == context.target.dataset_id,
            member.schema_revision_id == context.target.schema_revision_id,
            member.collection_slot == context.collection_slots_by_name[context.definition.query.child_collection],
        )
    )
    return statement, member, revision


def _owned_child_statement(context, selected, owned_members):
    """Reuse owned child matches while preserving every selected root."""

    member = owned_members.c
    scoped_members = (
        select(owned_members)
        .where(
            member.dataset_id == context.target.dataset_id,
            member.schema_revision_id == context.target.schema_revision_id,
            member.collection_slot == context.collection_slots_by_name[context.definition.query.child_collection],
        )
        .subquery("scoped_score_members")
    )
    member = scoped_members.c
    ownership = and_(
        member.family_revision_id == selected.c.family_revision_id,
        member.root_record_id == selected.c.root_record_id,
    )
    pairs = (
        select(
            selected,
            member.child_revision_id,
            member.dataset_id,
            member.schema_revision_id,
            member.collection_slot,
            member.selected_key_value,
        )
        .select_from(selected.join(scoped_members, ownership, full=True))
        .cte("selected_root_member_pairs")
        .prefix_with("MATERIALIZED")
    )
    # Keep the FULL JOIN barrier before dropping unmatched members to prevent repeated scans.
    statement = select(pairs).where(pairs.c.family_revision_id.is_not(None))
    return statement, pairs.c, pairs.c


def _left_child_statement(context, selected, keyed_children, *, owned_members=None):
    """Keep each selected root even when its complete child key is absent."""

    if owned_members is not None:
        return _owned_child_statement(context, selected, owned_members)

    member = context.model(CustomImportFamilyChild)
    revision = context.model(CustomImportChildRevision)
    identities = ("child_revision_id", "dataset_id", "schema_revision_id", "root_record_id", "collection_slot")
    member_columns = inspect(member).selectable.c
    members = (
        select(
            member_columns.family_revision_id,
            *(getattr(member_columns, name) for name in identities),
            keyed_children.c.selected_key_value,
        )
        .select_from(
            inspect(member).selectable.join(
                keyed_children,
                and_(*(getattr(keyed_children.c, name) == getattr(member_columns, name) for name in identities)),
            )
        )
        .where(
            member_columns.family_revision_id == selected.c.family_revision_id,
            member_columns.root_record_id == selected.c.root_record_id,
            member_columns.dataset_id == context.target.dataset_id,
            member_columns.schema_revision_id == context.target.schema_revision_id,
            member_columns.collection_slot
            == context.collection_slots_by_name[context.definition.query.child_collection],
        )
        .correlate(selected)
        # Keep complete-key filtering ahead of revision lookups for each eligible root.
        .offset(0)
        .lateral("keyed_score_members")
    )
    child_source = members.join(
        inspect(revision).selectable,
        and_(*(getattr(revision, name) == getattr(members.c, name) for name in identities)),
    )
    statement = select(
        selected.c.family_revision_id, selected.c.root_record_id, revision.child_revision_id
    ).select_from(selected.outerjoin(child_source, true()))
    return statement, members.c, revision


def _child_values(
    context, selected, fields, selectors, *, retained_columns=(), preserve_roots=False, owned_members=None
):
    keyed_children = owned_members if owned_members is not None else _keyed_children(context, selectors)
    if keyed_children is not None and not preserve_roots:
        keyed_children = keyed_children.prefix_with("MATERIALIZED")
    if preserve_roots:
        statement, member, revision = _left_child_statement(
            context, selected, keyed_children, owned_members=owned_members
        )
    else:
        statement, member, revision = _child_statement(context, selected, keyed_children)
    if owned_members is None:
        statement = statement.add_columns(*retained_columns)
    values_by_field, states_by_field = {}, {}
    for index, field in enumerate(fields):
        if keyed_children is not None and field.field_id == selectors[0].field.field_id:
            typed_value = member.selected_key_value if preserve_roots else keyed_children.c.selected_key_value
            state = literal("value")
            if preserve_roots:
                state = case((revision.child_revision_id.is_not(None), "value"))
            values_by_field[field.field_id], states_by_field[field.field_id] = typed_value, state
            statement = statement.add_columns(typed_value.label(f"value_{index}"), state.label(f"state_{index}"))
            continue
        scalar = inspect(core._field_scalar_model(context, field)).selectable.alias(f"score_child_{field.field_slot}")
        statement = statement.outerjoin(
            scalar,
            and_(
                scalar.c.child_revision_id == revision.child_revision_id,
                scalar.c.dataset_id == member.dataset_id,
                scalar.c.schema_revision_id == member.schema_revision_id,
                scalar.c.root_record_id == member.root_record_id,
                scalar.c.collection_slot == member.collection_slot,
                scalar.c.field_slot == field.field_slot,
            ),
        )
        typed_value = getattr(scalar.c, core._SCALAR_COLUMNS[field.value_type])
        values_by_field[field.field_id], states_by_field[field.field_id] = typed_value, scalar.c.value_state
        statement = statement.add_columns(
            typed_value.label(f"value_{index}"), scalar.c.value_state.label(f"state_{index}")
        )
    for predicate in () if preserve_roots else selectors:
        statement = statement.where(
            _comparison(predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id])
        )
    children = statement.cte("selected_score_children")
    return (
        children,
        {field.field_id: children.c[f"value_{index}"] for index, field in enumerate(fields)},
        {field.field_id: children.c[f"state_{index}"] for index, field in enumerate(fields)},
    )


def _validated_stored_children(children, *, preserve_roots=False):
    """Validate complete-key cardinality before later metric predicates can hide it."""

    count = func.count(children.c.child_revision_id) if preserve_roots else func.count()
    ranked = select(
        children,
        count.over(partition_by=(children.c.family_revision_id, children.c.root_record_id)).label("matching_count"),
    ).cte("counted_score_children")
    ambiguous = (
        select(children.c.child_revision_id)
        .where(
            children.c.family_revision_id == ranked.c.family_revision_id,
            children.c.root_record_id == ranked.c.root_record_id,
        )
        .correlate(ranked)
        .scalar_subquery()
    )
    return (
        select(
            ranked,
            case(
                (
                    ranked.c.matching_count <= 1 if preserve_roots else ranked.c.matching_count == 1,
                    ranked.c.child_revision_id,
                ),
                else_=ambiguous,
            ).label("validated_child_id"),
        )
        .cte("validated_score_children")
        .prefix_with("MATERIALIZED")
    )


def _stored_child_statement(context, plan, entity_values, fields, selectors):
    """Carry one selected root through its child join without rescanning CTE pairs."""

    selected = selected_identities(context, plan, entity_values)
    statement, root_values_by_field, root_states_by_field = _root_values(
        context, selected, [field for field in fields if field.collection is None]
    )
    selected, _, root_values_by_field, root_states_by_field = _matched_root_values(
        selected, statement, root_values_by_field, root_states_by_field, plan
    )
    retained_columns = [selected.c.entity_value, selected.c.group_value]
    retained_columns.extend(
        typed_value.label(f"root_value_{index}") for index, typed_value in enumerate(root_values_by_field.values())
    )
    retained_columns.extend(
        state.label(f"root_state_{index}") for index, state in enumerate(root_states_by_field.values())
    )
    children, child_values, child_states = _child_values(
        context,
        selected,
        [field for field in fields if field.collection is not None],
        selectors,
        retained_columns=tuple(retained_columns),
    )
    validated = _validated_stored_children(children)
    values_by_field = {
        field_id: validated.c[f"root_value_{index}"] for index, field_id in enumerate(root_values_by_field)
    }
    states_by_field = {
        field_id: validated.c[f"root_state_{index}"] for index, field_id in enumerate(root_states_by_field)
    }
    values_by_field.update({field_id: validated.c[column.name] for field_id, column in child_values.items()})
    states_by_field.update({field_id: validated.c[column.name] for field_id, column in child_states.items()})
    statement = select(validated).where(validated.c.validated_child_id.is_not(None))
    for predicate in (*plan.context_filters, *plan.filters):
        statement = statement.where(
            _comparison(predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id])
        )
    return statement.with_only_columns(
        validated.c.entity_value,
        *(values_by_field[term.field_id].label(f"sort_{index}") for index, term in enumerate(plan.order_terms)),
        maintain_column_froms=True,
    ).distinct()


def _comparison(predicate, value, state):
    if predicate.operator == "is_missing":
        return state.is_(None)
    if predicate.operator == "is_null":
        return state == "null"
    return and_(state == "value", core._has_scalar_comparison(value, predicate.operator, predicate.value))


def _stored_fields(context, plan):
    requested_field_ids = {predicate.field.field_id for predicate in (*plan.context_filters, *plan.filters)}
    requested_field_ids.update(term.field_id for term in plan.order_terms)
    derived_fields = [
        field for field in context.definition.query.derived_fields if field.field_id in requested_field_ids
    ]
    for field in derived_fields:
        requested_field_ids.add(field.source_field_id)
        if field.weight_field_id is not None:
            requested_field_ids.add(field.weight_field_id)
    fields = [field for field_id, field in context.definition.fields_by_id.items() if field_id in requested_field_ids]
    return fields, derived_fields


def _complete_child_identity(children, selected):
    """Use set-based valid identities; ambiguous complete keys retain scalar failure."""

    counts = (
        select(
            children.c.family_revision_id,
            children.c.root_record_id,
            func.count().label("matching_count"),
            func.min(children.c.child_revision_id).label("child_revision_id"),
        )
        .group_by(children.c.family_revision_id, children.c.root_record_id)
        .cte("selected_child_counts")
    )
    ambiguous = (
        select(children.c.child_revision_id)
        .where(
            children.c.family_revision_id == counts.c.family_revision_id,
            children.c.root_record_id == counts.c.root_record_id,
        )
        .correlate(counts)
        .scalar_subquery()
    )
    identities = (
        select(
            counts.c.family_revision_id,
            counts.c.root_record_id,
            case((counts.c.matching_count == 1, counts.c.child_revision_id), else_=ambiguous).label(
                "child_revision_id"
            ),
        )
        .cte("complete_score_child_identities")
        .prefix_with("MATERIALIZED")
    )
    ownership = and_(
        identities.c.family_revision_id == selected.c.family_revision_id,
        identities.c.root_record_id == selected.c.root_record_id,
    )
    return identities, ownership, identities.c.child_revision_id


def _matched_root_values(selected, statement, values_by_field, states_by_field, plan):
    """Bound stored child work to eligible roots after independent year selection."""

    for predicate in (*plan.context_filters, *plan.filters):
        if predicate.field.collection is None:
            statement = statement.where(
                _comparison(
                    predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id]
                )
            )
    columns = [selected]
    columns.extend(expression.label(f"value_{index}") for index, expression in enumerate(values_by_field.values()))
    columns.extend(expression.label(f"state_{index}") for index, expression in enumerate(states_by_field.values()))
    # Keep independent root selection out of the larger child join plan.
    matched = (
        statement.with_only_columns(*columns, maintain_column_froms=True)
        .cte("matched_root_score_values")
        .prefix_with("MATERIALIZED")
    )
    return (
        matched,
        select(matched),
        {field_id: matched.c[f"value_{index}"] for index, field_id in enumerate(values_by_field)},
        {field_id: matched.c[f"state_{index}"] for index, field_id in enumerate(states_by_field)},
    )


def _joined_values(context, plan, entity_values=None):
    fields, derived_fields = _stored_fields(context, plan)
    selectors = [predicate for predicate in plan.context_filters if predicate.field.collection is not None]
    if derived_fields and selectors:
        return _derived_child_values(context, plan, entity_values, fields, selectors, derived_fields)
    selected = selected_identities(context, plan, entity_values)
    statement, values_by_field, states_by_field = _root_values(
        context, selected, [field for field in fields if field.collection is None]
    )
    child_fields = [field for field in fields if field.collection is not None]
    if child_fields and not derived_fields:
        selected, statement, values_by_field, states_by_field = _matched_root_values(
            selected, statement, values_by_field, states_by_field, plan
        )
    child_identity = None
    if child_fields:
        children, child_values_by_field, child_states_by_field = _child_values(
            context, selected, child_fields, selectors
        )
        identity = and_(
            children.c.family_revision_id == selected.c.family_revision_id,
            children.c.root_record_id == selected.c.root_record_id,
        )
        if selectors:
            counts, ownership, child_id = _complete_child_identity(children, selected)
            statement = statement.outerjoin(counts, ownership)
            identity = and_(identity, children.c.child_revision_id == child_id)
        statement = statement.outerjoin(children, identity)
        values_by_field.update(child_values_by_field)
        states_by_field.update(child_states_by_field)
        if selectors:
            child_identity = children.c.child_revision_id
    return selected, statement, values_by_field, states_by_field, derived_fields, child_identity


def _child_candidate_members(context, selectors):
    """Keep every complete-key member with its full family and revision ownership."""

    keys = _keyed_children(context, selectors, name="candidate_complete_score_keys").prefix_with("MATERIALIZED")
    family = context.model(core.CustomImportFamilyRevision)
    member = context.model(CustomImportFamilyChild)
    revision = context.model(CustomImportChildRevision)
    return (
        select(
            family.entity_binding_id,
            member.family_revision_id,
            *(getattr(member, name) for name in _CHILD_OWNER_KEYS),
            keys.c.selected_key_value,
        )
        .select_from(keys)
        .join(
            family,
            and_(
                family.dataset_id == keys.c.dataset_id,
                family.schema_revision_id == keys.c.schema_revision_id,
                family.root_record_id == keys.c.root_record_id,
            ),
        )
        .join(
            member,
            and_(
                member.family_revision_id == family.family_revision_id,
                *(getattr(member, name) == getattr(keys.c, name) for name in _CHILD_OWNER_KEYS),
            ),
        )
        .join(revision, and_(*(getattr(revision, name) == getattr(keys.c, name) for name in _CHILD_OWNER_KEYS)))
        .cte("candidate_complete_score_members")
        .prefix_with("MATERIALIZED")
    )


def _child_candidate_ids(context, selectors, *, owned_members=None):
    """Keep every entity with a complete-key member before selecting its current roots."""

    if owned_members is None:
        owned_members = _child_candidate_members(context, selectors)
    return (
        select(owned_members.c.entity_binding_id)
        .distinct()
        .cte("child_candidate_score_entities")
        .prefix_with("MATERIALIZED")
    )


def _native_child_candidate_ids(context, entity_values, selector):
    """Probe each native provider's selected period for its complete child key."""

    from process.custom_import.grouped_read import _join_root_scalar

    pinned_target = context.target
    binding = context.model(core.CustomImportEntityBinding)
    winner = context.model(core.CustomImportWinner)
    family = context.model(core.CustomImportFamilyRevision)
    member = context.model(CustomImportFamilyChild)
    selection_field = context.definition.fields_by_id[context.definition.query.entity_selection.field_id]
    keys = _keyed_children(context, (selector,), name="native_complete_score_keys")
    native_bindings = (
        select(binding.entity_binding_id)
        .where(
            binding.dataset_id == pinned_target.dataset_id,
            binding.adapter_id == "npi",
            core._canonical_entity_value(context, binding).in_(entity_values),
        )
        .subquery("native_child_bindings")
    )
    bindings = _bindings_with_default_value(context, native_bindings)
    candidates = (
        select(1)
        .select_from(winner)
        .join(
            family,
            (family.family_revision_id == winner.family_revision_id)
            & (family.dataset_id == winner.dataset_id)
            & (family.schema_revision_id == winner.schema_revision_id),
        )
    )
    candidates, period_value = _join_root_scalar(candidates, context, selection_field, prefix="candidate_period")
    could_match = (
        candidates.join(
            member,
            and_(
                member.family_revision_id == winner.family_revision_id,
                member.dataset_id == winner.dataset_id,
                member.schema_revision_id == winner.schema_revision_id,
            ),
        )
        .join(keys, and_(*(getattr(member, name) == getattr(keys.c, name) for name in _CHILD_OWNER_KEYS)))
        .where(
            period_value == bindings.c.selected_value,
            winner.entity_binding_id == bindings.c.entity_binding_id,
            winner.dataset_id == pinned_target.dataset_id,
            winner.generation_id == pinned_target.generation_id,
            winner.definition_revision_id == pinned_target.definition_revision_id,
            winner.schema_revision_id == pinned_target.schema_revision_id,
            winner.profile_slot == context.profile_slot,
            winner.context_collection_slot == 0,
            winner.context_child_revision_id.is_(None),
            member.collection_slot == context.collection_slots_by_name[selector.field.collection],
        )
        .correlate(bindings)
        .offset(0)
        .exists()
    )
    return select(bindings).where(could_match).cte("native_child_candidate_bindings").prefix_with("MATERIALIZED")


def _retained_root_columns(roots, root_values, root_states, include_binding):
    columns = [roots.c.entity_value, roots.c.group_value]
    if include_binding:
        columns.extend((roots.c.entity_binding_id, roots.c.selected_value))
    columns.extend(roots.c[f"root_value_{index}"] for index in range(len(root_values)))
    columns.extend(roots.c[f"root_state_{index}"] for index in range(len(root_states)))
    return columns


def _derived_child_values(
    context, plan, entity_values, fields, selectors, derived_fields, *, include_binding=False, selected=None
):
    """Reduce every configured group from one root-preserving complete-child join."""

    owned_members = _child_candidate_members(context, selectors) if entity_values is None else None
    if selected is None:
        selected = selected_identities(
            context,
            plan,
            entity_values,
            include_binding=include_binding,
            entity_binding_ids=(
                _child_candidate_ids(context, selectors, owned_members=owned_members)
                if owned_members is not None
                else None
            ),
        )
    statement, root_values, root_states = _root_values(
        context, selected, [field for field in fields if field.collection is None]
    )
    roots = (
        statement.with_only_columns(
            selected,
            *(typed_value.label(f"root_value_{index}") for index, typed_value in enumerate(root_values.values())),
            *(state.label(f"root_state_{index}") for index, state in enumerate(root_states.values())),
            maintain_column_froms=True,
        )
        .cte("derived_root_score_values")
        .prefix_with("MATERIALIZED")
    )
    retained_columns = _retained_root_columns(roots, root_values, root_states, include_binding)
    children, child_values_by_field, child_states_by_field = _child_values(
        context,
        roots,
        [field for field in fields if field.collection is not None],
        selectors,
        retained_columns=tuple(retained_columns),
        preserve_roots=True,
        owned_members=owned_members,
    )
    validated = _validated_stored_children(children, preserve_roots=True)
    values_by_field = {field_id: validated.c[f"root_value_{index}"] for index, field_id in enumerate(root_values)}
    states_by_field = {field_id: validated.c[f"root_state_{index}"] for index, field_id in enumerate(root_states)}
    values_by_field.update(
        {field_id: validated.c[typed_value.name] for field_id, typed_value in child_values_by_field.items()}
    )
    states_by_field.update({field_id: validated.c[state.name] for field_id, state in child_states_by_field.items()})
    return (
        validated,
        select(validated),
        values_by_field,
        states_by_field,
        derived_fields,
        validated.c.validated_child_id,
    )


def _derived_relation(selected, statement, values_by_field, derived_fields, *, context_match=None):
    columns = [selected.c.entity_value]
    for index, field in enumerate(derived_fields):
        values_by_group = {
            group: func.max(case((selected.c.group_value == group, values_by_field[field.source_field_id])))
            for group in field.group_values
        }
        weights_by_group = (
            None
            if field.weight_field_id is None
            else {
                group: func.max(case((selected.c.group_value == group, values_by_field[field.weight_field_id])))
                for group in field.group_values
            }
        )
        columns.append(reduce_expression(field, values_by_group, weights_by_group).label(f"derived_{index}"))
    if context_match is not None:
        columns.append(func.bool_or(context_match).label("context_matches"))
    reduced = (
        statement.with_only_columns(*columns, maintain_column_froms=True)
        .group_by(selected.c.entity_value)
        .cte("derived_score_values")
        .prefix_with("MATERIALIZED")
    )
    return reduced, {field.field_id: reduced.c[f"derived_{index}"] for index, field in enumerate(derived_fields)}


def _derived_only(context, plan):
    metric_ids = {predicate.field.field_id for predicate in plan.filters}
    metric_ids.update(term.field_id for term in plan.order_terms)
    return bool(metric_ids) and metric_ids <= set(context.definition.query.derived_by_id)


def _context_membership(plan, values_by_field, states_by_field, child_identity):
    """Preserve same-family selectors while reducers retain every configured source group."""

    clauses = [
        _comparison(predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id])
        for predicate in plan.context_filters
    ]
    if child_identity is not None:
        clauses.append(child_identity.is_not(None))
    return and_(*clauses) if clauses else literal(True)


def _reduced_statement(reduced, values_by_field, plan):
    statement = select(reduced.c.entity_value).where(reduced.c.context_matches.is_(True))
    for predicate in plan.filters:
        value = values_by_field[predicate.field.field_id]
        state = case((value.is_not(None), "value"), else_="null")
        statement = statement.where(_comparison(predicate, value, state))
    return statement.add_columns(
        *(values_by_field[term.field_id].label(f"sort_{index}") for index, term in enumerate(plan.order_terms))
    )


def _shared_score_values(selected, statement, values_by_field, states_by_field, child_identity):
    """Reuse sibling source values for reducers and raw predicates without repeating joins."""

    columns = [selected.c.entity_value, selected.c.group_value]
    columns.extend(expression.label(f"value_{index}") for index, expression in enumerate(values_by_field.values()))
    columns.extend(expression.label(f"state_{index}") for index, expression in enumerate(states_by_field.values()))
    if child_identity is not None:
        columns.append(child_identity.label("selected_child_revision_id"))
    shared = (
        statement.with_only_columns(*columns, maintain_column_froms=True)
        .cte("joined_score_values")
        .prefix_with("MATERIALIZED")
    )
    values_by_field = {field_id: shared.c[f"value_{index}"] for index, field_id in enumerate(values_by_field)}
    states_by_field = {field_id: shared.c[f"state_{index}"] for index, field_id in enumerate(states_by_field)}
    child_identity = shared.c.selected_child_revision_id if child_identity is not None else None
    return shared, select(shared), values_by_field, states_by_field, child_identity


def relation_statement(context, plan, entity_values=None):
    """Return deduplicated eligible providers with their exact score ordering tuple."""

    fields, derived = _stored_fields(context, plan)
    if derived and context.projection_tables is not None:
        from process.custom_import.grouped_projection_query import relation_statement as projection_statement

        return projection_statement(context, plan, entity_values, derived)
    selectors = [predicate for predicate in plan.context_filters if predicate.field.collection is not None]
    if selectors and not derived:
        if context.projection_tables is not None:
            from process.custom_import.grouped_projection_query import compact_child_relation_statement

            compact_statement = compact_child_relation_statement(context, plan, entity_values, ())
            if compact_statement is not None:
                return compact_statement
        return _stored_child_statement(context, plan, entity_values, fields, selectors)
    selected, statement, values_by_field, states_by_field, derived_fields, child_identity = _joined_values(
        context, plan, entity_values
    )
    if derived_fields:
        selected, statement, values_by_field, states_by_field, child_identity = _shared_score_values(
            selected, statement, values_by_field, states_by_field, child_identity
        )
        only_derived = _derived_only(context, plan)
        membership = (
            _context_membership(plan, values_by_field, states_by_field, child_identity) if only_derived else None
        )
        reduced, reduced_values_by_field = _derived_relation(
            selected, statement, values_by_field, derived_fields, context_match=membership
        )
        if only_derived:
            return _reduced_statement(reduced, reduced_values_by_field, plan)
        statement = statement.join(reduced, reduced.c.entity_value == selected.c.entity_value)
        values_by_field.update(reduced_values_by_field)
        states_by_field.update(
            {
                field.field_id: case((reduced_values_by_field[field.field_id].is_not(None), "value"), else_="null")
                for field in derived_fields
            }
        )
    if child_identity is not None:
        statement = statement.where(child_identity.is_not(None))
    for predicate in (*plan.context_filters, *plan.filters):
        statement = statement.where(
            _comparison(predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id])
        )
    columns = [selected.c.entity_value]
    columns.extend(
        values_by_field[term.field_id].label(f"sort_{ordinal}") for ordinal, term in enumerate(plan.order_terms)
    )
    return statement.with_only_columns(*columns, maintain_column_froms=True).distinct()
