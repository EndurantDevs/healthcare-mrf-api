# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Compose a partial address replacement from affected and retained rows."""

from db.models.entity_address_unified import EntityAddressUnified


def address_copy_columns(*, include_payer_logits: bool = False) -> list[str]:
    """Keep the public address projection and carry optional score evidence when present."""
    columns = list(EntityAddressUnified.__table__.columns.keys())
    if include_payer_logits:
        columns.append("payer_positive_logits")
    return columns


def create_replacement_stage_sql(
    db_schema: str,
    *,
    replacement_stage_table: str,
    stage_table: str,
) -> str:
    """Create a heap with the selected stage column layout before composing a replacement."""
    return f"""
    CREATE UNLOGGED TABLE {db_schema}.{replacement_stage_table}
    (LIKE {db_schema}.{stage_table} INCLUDING DEFAULTS);
    """


def copy_unaffected_rows_by_location_sql(
    db_schema: str,
    *,
    live_table: str,
    target_stage_table: str,
    affected_location_table: str,
    include_payer_logits: bool = False,
) -> str:
    """Copy live offices outside the refreshed location set into the replacement."""
    columns = address_copy_columns(include_payer_logits=include_payer_logits)
    column_list = ", ".join(columns)
    select_list = ", ".join(f"live.{column}" for column in columns)
    return f"""
    INSERT INTO {db_schema}.{target_stage_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{live_table} AS live
      LEFT JOIN {db_schema}.{affected_location_table} AS affected
        ON affected.location_key = live.location_key
     WHERE affected.location_key IS NULL;
    """


def copy_stage_entity_rows_sql(
    db_schema: str,
    *,
    source_stage_table: str,
    target_stage_table: str,
    include_payer_logits: bool = False,
) -> str:
    """Append the refreshed addresses and their available score evidence to the replacement."""
    columns = address_copy_columns(include_payer_logits=include_payer_logits)
    column_list = ", ".join(columns)
    select_list = ", ".join(f"stage.{column}" for column in columns)
    return f"""
    INSERT INTO {db_schema}.{target_stage_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{source_stage_table} AS stage;
    """
