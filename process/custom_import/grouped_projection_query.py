# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Read admitted numeric contexts without replacing canonical family membership."""

from dataclasses import replace

from sqlalchemy import BigInteger, Select, String, and_, case, cast, column, inspect, literal, select, table, true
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
from process.custom_import.runner_codec import child_key_document, digest_text
from process.custom_import.runner_types import CandidateRunnerError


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


def _compact_helper_selected_subquery(context, source_cte):
    """Resolve one NPI's default selected period via compact winner+family."""
    from process.custom_import.grouped_read import _profile_context_digest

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
    return (
        helper_stmt.with_only_columns(period_expr.label("selected_value"), maintain_column_froms=True)
        .where(
            helper_winner.entity_binding_id == source_cte.c.entity_binding_id,
            helper_winner.context_key_sha256 == _profile_context_digest(context, selection.default_profile, {}),
        )
        .correlate(source_cte)
        .scalar_subquery()
    )


def _compact_selected_candidates(context, plan, entity_values, selected_value_type):
    """Resolve candidate bindings and one selected period per NPI on a compact snapshot."""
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
        selected_expr = _compact_helper_selected_subquery(context, bindings)
    return (
        select(
            bindings.c.entity_binding_id,
            bindings.c.entity_value,
            selected_expr.label("selected_value"),
        )
        .cte("candidate_selected_values")
        .prefix_with("MATERIALIZED")
    )


def _compact_child_key_identity(context, selector):
    """Return (collection_slot, canonical_child_key, child_key_sha256) for one single-field child key."""
    child_collection = getattr(context.definition.query, "child_collection", None)
    collection = context.definition.collections_by_name.get(child_collection)
    if (
        collection is None
        or selector.field.collection != collection.name
        or len(collection.child_key) != 1
        or selector.field.field_id != collection.child_key[0]
        or selector.operator != "eq"
        or selector.value is None
    ):
        return None
    collection_slot = context.collection_slots_by_name.get(collection.name)
    if collection_slot is None:
        return None
    try:
        canonical_key = child_key_document(
            context.definition, collection.name, {selector.field.field_id: selector.value}
        )
        key_hash = digest_text("child-key", canonical_key)
    except CandidateRunnerError:
        return None
    return collection_slot, canonical_key, key_hash


def _compact_child_projection_eligible(context, plan, derived_fields):
    """Return child key identity when compact query_child + block_key can evaluate the relation directly."""
    binding = getattr(context, "family_block_binding", None)
    selection = getattr(context.definition.query, "entity_selection", None)
    if (
        binding is None
        or selection is None
        or binding.layout.definition.digest != context.definition.digest
        or context.projection_tables is None
        or "custom_import_derived_child" not in context.projection_tables
        or context.profile_context_slot != 0
        or (plan.selected_value is None and context.default_profile_slot is None)
    ):
        return None
    tables = binding.tables_by_role
    if not {"query_child", "key_dictionary", "query_record"} <= set(tables):
        return None
    child_selectors = [predicate for predicate in plan.context_filters if predicate.field.collection is not None]
    if len(child_selectors) != 1:
        return None
    key_identity = _compact_child_key_identity(context, child_selectors[0])
    if key_identity is None:
        return None
    if derived_fields:
        if not query._derived_only(context, plan):
            return None
        has_root_derived = any(field.collection is None for field in derived_fields)
        if has_root_derived and (
            "custom_import_derived_root" not in context.projection_tables or "query_root" not in tables
        ):
            return None
        allowed_collections = {None, child_selectors[0].field.collection}
        if not all(field.collection in allowed_collections for field in derived_fields):
            return None
    elif plan.filters or plan.order_terms:
        return None
    fields_by_id = context.definition.fields_by_id
    root_scalars = set(query_scalar_fields(binding.layout.definition, None))
    required_root_fields = [
        fields_by_id.get(selection.field_id),
        fields_by_id.get(selection.group_field_id),
        *(predicate.field for predicate in plan.context_filters if predicate.field.collection is None),
    ]
    if not all(
        field is not None and field.projection_slot is not None and field in root_scalars
        for field in required_root_fields
    ):
        return None
    return key_identity


def _compact_advertised_child_family_exists(context, plan, source_cte, *, collection_slot, alias_suffix):
    """Verify one canonical compact family matches root context filters and owns the exact child key."""
    binding = context.family_block_binding
    winner_alias = aliased(
        CustomImportWinner,
        binding.tables_by_role["winner"].alias(f"compact_w_{alias_suffix}"),
        adapt_on_names=True,
    )
    family_alias = binding.tables_by_role["family"].alias(f"compact_f_{alias_suffix}")
    query_record_alias = binding.tables_by_role["query_record"].alias(f"compact_qr_{alias_suffix}")
    selection = context.definition.query.entity_selection
    fields = context.definition.fields_by_id

    def _pin_winner(stmt, ctx):
        return core._pinned_generation_winner_statement(stmt, ctx, winner_model=winner_alias)

    statement, _ = compact_winner_family_base(context, winner_alias, _pin_winner, family_table=family_alias)
    statement = statement.join(
        query_record_alias,
        and_(
            query_record_alias.c.family_revision_id == family_alias.c.family_revision_id,
            query_record_alias.c.collection_slot == collection_slot,
            query_record_alias.c.key_rank == source_cte.c.key_rank,
            query_record_alias.c.key_variant == source_cte.c.key_variant,
        ),
    )
    period_expr = direct_root_scalar_order_value(context, fields[selection.field_id], family_table=family_alias)
    group_expr = direct_root_scalar_order_value(context, fields[selection.group_field_id], family_table=family_alias)
    statement = statement.with_only_columns(literal(1), maintain_column_froms=True).where(
        winner_alias.entity_binding_id == source_cte.c.entity_binding_id,
        period_expr == source_cte.c.selected_value,
        group_expr.in_(selection.group_values),
    )
    for predicate in plan.context_filters:
        if predicate.field.collection is None:
            statement = statement.where(
                direct_root_scalar_predicate(context, predicate, core._has_scalar_comparison, family_table=family_alias)
            )
    return statement.correlate(source_cte).offset(0).exists()


def _compact_child_match_source(context, plan, entity_values, target_key, query_child):
    """Build the FROM join and entity columns for scoped or unscoped query_child matching."""
    entity = context.model(CustomImportEntityBinding)
    child_join_clauses = [
        query_child.c.key_rank == target_key.c.key_rank,
        query_child.c.key_variant == target_key.c.key_variant,
    ]
    if plan.selected_value is not None:
        child_join_clauses.append(
            query_child.c.selected_value == literal(plan.selected_value, type_=query_child.c.selected_value.type)
        )
    if entity_values is not None:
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
        child_join_clauses.insert(0, query_child.c.entity_binding_id == bindings.c.entity_binding_id)
        return (
            bindings.join(target_key, true()).join(query_child, and_(*child_join_clauses)),
            bindings.c.entity_binding_id,
            bindings.c.entity_value,
        )
    matched_from = target_key.join(query_child, and_(*child_join_clauses)).join(
        entity,
        and_(
            entity.entity_binding_id == query_child.c.entity_binding_id,
            entity.dataset_id == context.target.dataset_id,
            entity.adapter_id == "npi",
        ),
    )
    return matched_from, query_child.c.entity_binding_id, entity.canonical_value.label("entity_value")


def _compact_matched_child_cte(
    context, plan, entity_values, canonical_key, key_hash, child_derived_fields, slots_by_field_id
):
    """Build target_child_key and matched_child_projections CTEs for scoped or unscoped child lookups."""
    tables = context.family_block_binding.tables_by_role
    key_dict = tables["key_dictionary"]
    query_child = tables["query_child"]
    target_key = (
        select(key_dict.c.key_rank, key_dict.c.key_variant)
        .where(
            key_dict.c.child_key_sha256 == key_hash,
            key_dict.c.canonical_child_key.collate("C") == canonical_key,
        )
        .cte("target_child_key")
        .prefix_with("MATERIALIZED")
    )
    matched_from, binding_id_col, entity_value_col = _compact_child_match_source(
        context, plan, entity_values, target_key, query_child
    )
    matched_columns = [
        binding_id_col.label("entity_binding_id"),
        entity_value_col.label("entity_value"),
        query_child.c.selected_value,
        target_key.c.key_rank,
        target_key.c.key_variant,
    ]
    for index, field in enumerate(child_derived_fields):
        col = query_child.c[f"field_{slots_by_field_id[field.field_id]}"]
        matched_columns.append(col.label(f"child_value_{index}"))
        matched_columns.append(case((col.is_not(None), "value"), else_="null").label(f"child_state_{index}"))
    return (
        select(*matched_columns).select_from(matched_from).cte("matched_child_projections").prefix_with("MATERIALIZED")
    )


def _compact_projected_child_cte(context, plan, matched, child_derived_fields, root_derived_fields, slots_by_field_id):
    """Apply default period selection and optional root-derived projection join."""
    selected_stmt = select(matched)
    if plan.selected_value is None:
        selected_stmt = selected_stmt.where(
            matched.c.selected_value == _compact_helper_selected_subquery(context, matched)
        )
    if not root_derived_fields:
        return selected_stmt.cte("projected_score_values").prefix_with("MATERIALIZED")
    selected_child = selected_stmt.cte("selected_child_projections").prefix_with("MATERIALIZED")
    query_root = context.family_block_binding.tables_by_role["query_root"]
    projected_columns = [
        selected_child.c.entity_binding_id,
        selected_child.c.entity_value,
        selected_child.c.selected_value,
        selected_child.c.key_rank,
        selected_child.c.key_variant,
        *(selected_child.c[f"child_value_{index}"] for index in range(len(child_derived_fields))),
        *(selected_child.c[f"child_state_{index}"] for index in range(len(child_derived_fields))),
    ]
    for index, field in enumerate(root_derived_fields):
        col = query_root.c[f"field_{slots_by_field_id[field.field_id]}"]
        projected_columns.append(col.label(f"root_value_{index}"))
        projected_columns.append(case((col.is_not(None), "value"), else_="null").label(f"root_state_{index}"))
    projected_stmt = (
        select(*projected_columns)
        .select_from(
            selected_child.outerjoin(
                query_root,
                and_(
                    query_root.c.entity_binding_id == selected_child.c.entity_binding_id,
                    query_root.c.selected_value == selected_child.c.selected_value,
                ),
            )
        )
        .where(_has_required_row(selected_child, query_root.c.entity_binding_id.is_not(None)))
    )
    return projected_stmt.cte("projected_score_values").prefix_with("MATERIALIZED")


def compact_child_prefilter(context, plan, derived_fields):
    """Build typed bounded candidate-NPI prefilter statements for selective compact child-key reads."""
    if not plan.require_match:
        return None
    key_identity = _compact_child_projection_eligible(context, plan, derived_fields)
    if key_identity is None:
        return None
    _collection_slot, canonical_key, key_hash = key_identity
    tables = context.family_block_binding.tables_by_role
    key_dict = tables["key_dictionary"]
    query_child = tables["query_child"]
    join_clauses = [query_child.c.key_rank == key_dict.c.key_rank]
    if plan.selected_value is not None:
        join_clauses.append(
            query_child.c.selected_value == literal(plan.selected_value, type_=query_child.c.selected_value.type)
        )
    binding_rows_statement = (
        select(query_child.c.entity_binding_id.label("entity_binding_id"))
        .select_from(key_dict.join(query_child, and_(*join_clauses)))
        .where(
            key_dict.c.child_key_sha256 == key_hash,
            key_dict.c.canonical_child_key.collate("C") == canonical_key,
        )
    )
    entity = context.model(CustomImportEntityBinding)
    binding_ref = table("_import_prefilter_bindings", column("entity_binding_id", BigInteger))
    entity_lateral = (
        select(cast(entity.canonical_value, BigInteger).label("npi"))
        .where(
            entity.entity_binding_id == binding_ref.c.entity_binding_id,
            entity.dataset_id == context.target.dataset_id,
            entity.adapter_id == "npi",
            entity.canonical_value.op("~")(literal("^[0-9]{10}$", type_=String())),
        )
        .correlate(binding_ref)
        .offset(0)
        .lateral("_import_prefilter_entity")
    )
    entity_lookup_statement = select(entity_lateral.c.npi).select_from(binding_ref.join(entity_lateral, true()))
    return core.NpiEntityPrefilter(binding_rows_statement, entity_lookup_statement)


def compact_child_relation_statement(context, plan, entity_values, derived_fields):
    """Evaluate compact child-key queries via block_key + query_child indexes and surviving-row verification."""
    key_identity = _compact_child_projection_eligible(context, plan, derived_fields)
    if key_identity is None:
        return None
    collection_slot, canonical_key, key_hash = key_identity
    slots_by_field_id = field_slots(context.definition)
    child_derived_fields = [field for field in derived_fields if field.collection is not None]
    root_derived_fields = [field for field in derived_fields if field.collection is None]
    matched = _compact_matched_child_cte(
        context, plan, entity_values, canonical_key, key_hash, child_derived_fields, slots_by_field_id
    )
    checked = _compact_projected_child_cte(
        context, plan, matched, child_derived_fields, root_derived_fields, slots_by_field_id
    )
    values_by_field = {
        field.field_id: checked.c[f"child_value_{index}"] for index, field in enumerate(child_derived_fields)
    }
    states_by_field = {
        field.field_id: checked.c[f"child_state_{index}"] for index, field in enumerate(child_derived_fields)
    }
    for index, field in enumerate(root_derived_fields):
        values_by_field[field.field_id] = checked.c[f"root_value_{index}"]
        states_by_field[field.field_id] = checked.c[f"root_state_{index}"]
    statement = select(checked)
    for predicate in plan.filters:
        statement = statement.where(
            query._comparison(
                predicate, values_by_field[predicate.field.field_id], states_by_field[predicate.field.field_id]
            )
        )
    statement = statement.where(
        _compact_advertised_child_family_exists(
            context, plan, checked, collection_slot=collection_slot, alias_suffix="member"
        )
    )
    return statement.with_only_columns(
        checked.c.entity_value,
        *(values_by_field[term.field_id].label(f"sort_{index}") for index, term in enumerate(plan.order_terms)),
        maintain_column_froms=True,
    ).distinct()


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
    compact_child = compact_child_relation_statement(context, plan, entity_values, derived_fields)
    if compact_child is not None:
        return compact_child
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
