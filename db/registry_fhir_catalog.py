# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native immutable metadata storage, independent of provider membership heaps."""

VIEW = "fhir-plans-v1"
PROJECTOR_VERSION = "fhir-catalog/plan-tier-v2"
AUTOMATIC_NETWORKS_PER_SOURCE = 10_000
AUTOMATIC_NETWORKS_PER_CATALOG = 100_000
MAX_CORE_BYTES = 786432
NESTED_LIMIT = 5
TABLES = (
    "registry_fhir_catalog_source",
    "registry_fhir_catalog_observation",
    "registry_fhir_catalog_snapshot",
    "registry_fhir_catalog_network",
    "registry_fhir_catalog_relationship",
    "registry_fhir_catalog_binding",
)
SNAPSHOT_COLUMNS = (
    "metadata_generation",
    "schema_name",
    "custody_json",
    "network_generation",
    "manifest_sha256",
    "metadata_approved_revision",
    "membership_mapping_sha256",
    "mapping_sha256",
    "standing_grant_sha256",
    "source_vector_json",
    "projector_version",
    "as_of",
    "accounting_json",
    "published_at",
)


_TABLE_DEFINITIONS = {
    "registry_fhir_catalog_source": """
      source_generation text COLLATE "C" NOT NULL PRIMARY KEY CHECK(source_generation ~ '^[0-9a-f]{64}$'),
      source_id varchar(128) NOT NULL CHECK(btrim(source_id)<>''),
      descriptor_json jsonb NOT NULL CHECK(jsonb_typeof(descriptor_json)='object'),
      profile text NOT NULL CHECK(profile IN ('raw_fhir','published_normalized','retained_normalized')),
      source_rows bigint NOT NULL CHECK(source_rows>=0),
      observation_rows bigint NOT NULL CHECK(observation_rows>=0),
      accepted_at timestamptz NOT NULL,
      created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    """,
    "registry_fhir_catalog_observation": """
      source_generation text COLLATE "C" NOT NULL,
      resource_type varchar(64) COLLATE "C" NOT NULL,
      resource_id varchar(256) COLLATE "C" NOT NULL,
      observation_kind text COLLATE "C" NOT NULL CHECK(observation_kind IN ('organization','edge')),
      ordinal integer NOT NULL CHECK(ordinal>=0),
      document_json jsonb NOT NULL CHECK(jsonb_typeof(document_json)='object'
        AND octet_length(document_json::text)<=33554432),
      PRIMARY KEY(source_generation,resource_type,resource_id,observation_kind,ordinal)
    """,
    "registry_fhir_catalog_snapshot": """
      metadata_generation text COLLATE "C" PRIMARY KEY CHECK(metadata_generation ~ '^[0-9a-f]{64}$'),
      schema_name varchar(63) NOT NULL UNIQUE CHECK(schema_name ~ '^fhir_catalog_[0-9a-f]{32}$'),
      custody_json jsonb NOT NULL CHECK(jsonb_typeof(custody_json)='object'),
      network_generation bigint CHECK(network_generation>0),
      manifest_sha256 text CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
      CHECK((network_generation IS NULL)=(manifest_sha256 IS NULL)),
      metadata_approved_revision bigint NOT NULL CHECK(metadata_approved_revision>=0),
      membership_mapping_sha256 text NOT NULL CHECK(membership_mapping_sha256 ~ '^[0-9a-f]{64}$'),
      mapping_sha256 text NOT NULL CHECK(mapping_sha256 ~ '^[0-9a-f]{64}$'),
      standing_grant_sha256 text NOT NULL CHECK(standing_grant_sha256 ~ '^[0-9a-f]{64}$'),
      source_vector_json jsonb NOT NULL CHECK(jsonb_typeof(source_vector_json)='array'),
      projector_version text NOT NULL,
      as_of date NOT NULL,
      accounting_json jsonb NOT NULL CHECK(jsonb_typeof(accounting_json)='object'),
      published_at timestamptz
    """,
    "registry_fhir_catalog_network": """
      metadata_generation text COLLATE "C" NOT NULL,
      network_id integer NOT NULL CHECK(network_id>0),
      display_name varchar(512) NOT NULL CHECK(btrim(display_name)<>''),
      aliases jsonb NOT NULL CHECK(jsonb_typeof(aliases)='array'),
      archived boolean NOT NULL,
      revision bigint NOT NULL CHECK(revision>0),
      benefit_codes text[],
      search_name text NOT NULL,
      PRIMARY KEY(metadata_generation,network_id)
    """,
    "registry_fhir_catalog_relationship": """
      metadata_generation text COLLATE "C" NOT NULL,
      relationship_id text COLLATE "C" NOT NULL CHECK(relationship_id ~ '^[0-9a-f]{64}$'),
      network_id integer NOT NULL CHECK(network_id>0),
      source_id varchar(128) NOT NULL,
      source_generation text COLLATE "C" NOT NULL CHECK(source_generation ~ '^[0-9a-f]{64}$'),
      binding_id uuid,
      CHECK(binding_id IS NOT NULL OR source_id='registry-manual'),
      company_id uuid,
      group_id uuid,
      company_search text NOT NULL,
      plan_search text NOT NULL,
      document_json jsonb NOT NULL CHECK(jsonb_typeof(document_json)='object'
        AND octet_length(document_json::text)<=32768),
      PRIMARY KEY(metadata_generation,relationship_id)
    """,
    "registry_fhir_catalog_binding": """
      metadata_generation text COLLATE "C" NOT NULL,
      network_id integer NOT NULL CHECK(network_id>0),
      binding_id uuid NOT NULL,
      source_id varchar(128) NOT NULL,
      document_json jsonb NOT NULL CHECK(jsonb_typeof(document_json)='object'
        AND octet_length(document_json::text)<=32768),
      PRIMARY KEY(metadata_generation,binding_id)
    """,
}


# Derived per (network, edge key) summary; rebuilt for every candidate, never copied between snapshots.
NETWORK_COMPANY_TABLE = "registry_fhir_catalog_network_company"
# The summary rolled up across plans: plan-free reads use it instead of scanning every plan variant of a key.
NETWORK_COMPANY_ROLLUP_TABLE = "registry_fhir_catalog_network_company_rollup"


_NETWORK_COMPANY_SUMMARY_INSERT_SQL = """INSERT INTO {table}
WITH edges AS MATERIALIZED (
  SELECT edge.metadata_generation,edge.network_id,edge.source_id,edge.binding_id,edge.source_generation,
    split_part(binding.document_json->>'evidence_id',':',1) AS evidence_generation,
    edge.company_id,edge.group_id,edge.company_search,edge.plan_search,edge.relationship_id,
    jsonb_hash_extended(edge.document_json-'relationship_id',0) AS doc_hash
  FROM {namespace}.registry_fhir_catalog_relationship edge
  LEFT JOIN {namespace}.registry_fhir_catalog_binding binding
    ON (binding.metadata_generation,binding.network_id,binding.binding_id,binding.source_id)=
       (edge.metadata_generation,edge.network_id,edge.binding_id,edge.source_id)
  WHERE edge.source_id='registry-manual' OR binding.binding_id IS NOT NULL
), candidates AS MATERIALIZED (
  SELECT metadata_generation,network_id,doc_hash
  FROM edges
  GROUP BY metadata_generation,network_id,doc_hash
  HAVING count(*)>1
), dup_docs AS MATERIALIZED (
  SELECT e.metadata_generation,e.network_id,e.source_id,e.binding_id,e.source_generation,e.evidence_generation,
    e.company_id,e.group_id,e.company_search,e.plan_search,
    r.document_json-'relationship_id' AS doc,min(e.relationship_id) AS relationship_id
  FROM (SELECT * FROM edges WHERE EXISTS (SELECT 1 FROM candidates) OFFSET 0) e
  JOIN candidates c
    ON c.metadata_generation=e.metadata_generation AND c.network_id=e.network_id AND c.doc_hash=e.doc_hash
  JOIN {namespace}.registry_fhir_catalog_relationship r
    ON r.metadata_generation=e.metadata_generation AND r.relationship_id=e.relationship_id
  GROUP BY e.metadata_generation,e.network_id,e.source_id,e.binding_id,e.source_generation,e.evidence_generation,
    e.company_id,e.group_id,e.company_search,e.plan_search,r.document_json-'relationship_id'
), shared_dup_docs AS (
  SELECT metadata_generation,network_id,doc
  FROM dup_docs
  GROUP BY metadata_generation,network_id,doc
  HAVING count(*)>1
), docs AS (
  SELECT e.metadata_generation,e.network_id,e.source_id,e.binding_id,e.source_generation,e.evidence_generation,
    e.company_id,e.group_id,e.company_search,e.plan_search,e.relationship_id,false AS shared
  FROM edges e
  WHERE NOT EXISTS (SELECT 1 FROM candidates c
    WHERE c.metadata_generation=e.metadata_generation AND c.network_id=e.network_id AND c.doc_hash=e.doc_hash)
  UNION ALL
  SELECT d.metadata_generation,d.network_id,d.source_id,d.binding_id,d.source_generation,d.evidence_generation,
    d.company_id,d.group_id,d.company_search,d.plan_search,d.relationship_id,s.network_id IS NOT NULL AS shared
  FROM dup_docs d
  LEFT JOIN shared_dup_docs s
    ON s.metadata_generation=d.metadata_generation AND s.network_id=d.network_id AND s.doc=d.doc
), grouped AS (
  SELECT metadata_generation,network_id,source_id,binding_id,source_generation,evidence_generation,
    company_id,group_id,company_search,plan_search,count(*) AS relationship_count,
    bool_or(shared) AS shared_documents,array_agg(relationship_id) AS all_ids
  FROM docs
  GROUP BY metadata_generation,network_id,source_id,binding_id,source_generation,evidence_generation,
    company_id,group_id,company_search,plan_search
)
SELECT metadata_generation,network_id,source_id,binding_id,source_generation,evidence_generation,
  company_id,group_id,company_search,plan_search,relationship_count,shared_documents,
  CASE WHEN cardinality(all_ids)=1 THEN all_ids
    ELSE ARRAY(SELECT id FROM unnest(all_ids) AS id ORDER BY id COLLATE "C" LIMIT {nested_limit}) END
FROM grouped
ORDER BY metadata_generation,network_id"""

_NETWORK_COMPANY_ROLLUP_INSERT_SQL = """INSERT INTO {rollup}
WITH grouped AS (
  SELECT {key},sum(relationship_count) FILTER (WHERE position=1) AS relationship_count,
    bool_or(shared_documents) AS shared_documents,array_agg(relationship_id) AS all_ids
  FROM {table} CROSS JOIN LATERAL unnest(first_relationship_ids) WITH ORDINALITY first(relationship_id,position)
  GROUP BY {key}
)
SELECT {key},relationship_count,shared_documents,
  CASE WHEN cardinality(all_ids)=1 THEN all_ids
    ELSE ARRAY(SELECT id FROM unnest(all_ids) AS id ORDER BY id COLLATE "C" LIMIT {nested_limit}) END
FROM grouped
ORDER BY metadata_generation,network_id"""


def _network_company_summary_table_sql(namespace):
    table = f"{namespace}.{NETWORK_COMPANY_TABLE}"
    return (
        f"""CREATE TABLE {table} (
      metadata_generation text COLLATE "C" NOT NULL,
      network_id integer NOT NULL,
      source_id varchar(128) NOT NULL,
      binding_id uuid,
      source_generation text COLLATE "C" NOT NULL,
      evidence_generation text COLLATE "C",
      company_id uuid,
      group_id uuid,
      company_search text NOT NULL,
      plan_search text NOT NULL,
      relationship_count bigint NOT NULL CHECK(relationship_count>0),
      shared_documents boolean NOT NULL,
      first_relationship_ids text[] COLLATE "C" NOT NULL
        CHECK(cardinality(first_relationship_ids) BETWEEN 1 AND {NESTED_LIMIT})
    )""",
        # One row per distinct visible document inside each key; shared marks a document seen under two keys.
        # Hash-prefilter by jsonb_hash_extended so unique documents skip exact JSONB grouping and sorting.
        _NETWORK_COMPANY_SUMMARY_INSERT_SQL.format(namespace=namespace, table=table, nested_limit=NESTED_LIMIT),
    )


def _network_company_rollup_table_sql(namespace):
    table = f"{namespace}.{NETWORK_COMPANY_TABLE}"
    rollup = f"{namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}"
    key = "metadata_generation,network_id,source_id,binding_id,source_generation,evidence_generation,company_id,group_id,company_search"
    return (
        f"""CREATE TABLE {rollup} (
      metadata_generation text COLLATE "C" NOT NULL,
      network_id integer NOT NULL,
      source_id varchar(128) NOT NULL,
      binding_id uuid,
      source_generation text COLLATE "C" NOT NULL,
      evidence_generation text COLLATE "C",
      company_id uuid,
      group_id uuid,
      company_search text NOT NULL,
      relationship_count bigint NOT NULL CHECK(relationship_count>0),
      shared_documents boolean NOT NULL,
      first_relationship_ids text[] COLLATE "C" NOT NULL
        CHECK(cardinality(first_relationship_ids) BETWEEN 1 AND {NESTED_LIMIT})
    )""",
        # Each plan variant's ids are its smallest, so the smallest of their union are the key's first ids.
        # Network order keeps each network's rows on few pages for the per-row index scans.
        _NETWORK_COMPANY_ROLLUP_INSERT_SQL.format(table=table, rollup=rollup, key=key, nested_limit=NESTED_LIMIT),
    )


def network_company_table_sql(namespace):
    """Return DDL and INSERT statements for the derived network-company summary and rollup tables."""
    return (*_network_company_summary_table_sql(namespace), *_network_company_rollup_table_sql(namespace))


def network_company_index_sql(namespace, *, trigram_schema="public"):
    """Return index DDL tuples for the derived network-company summary and rollup tables."""
    table = f"{namespace}.{NETWORK_COMPANY_TABLE}"
    rollup = f"{namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}"
    summary_indexes = (
        f"CREATE INDEX registry_fhir_catalog_network_company_idx ON {table} (metadata_generation,network_id)",
        f"CREATE INDEX registry_fhir_catalog_network_company_id_idx ON {table} (metadata_generation,company_id)",
        f"CREATE INDEX registry_fhir_catalog_network_company_group_idx ON {table} (metadata_generation,group_id)",
        f"CREATE INDEX registry_fhir_catalog_network_company_trgm ON {table} "
        f"USING gin (company_search {trigram_schema}.gin_trgm_ops)",
        f"CREATE INDEX registry_fhir_catalog_network_company_plan_trgm ON {table} "
        f"USING gin (plan_search {trigram_schema}.gin_trgm_ops)",
    )
    rollup_indexes = (
        f"CREATE INDEX registry_fhir_catalog_network_company_rollup_idx ON {rollup} (metadata_generation,network_id)",
        f"CREATE INDEX registry_fhir_catalog_network_company_rollup_id_idx ON {rollup} (metadata_generation,company_id)",
        f"CREATE INDEX registry_fhir_catalog_network_company_rollup_group_idx ON {rollup} (metadata_generation,group_id)",
        f"CREATE INDEX registry_fhir_catalog_network_company_rollup_trgm ON {rollup} "
        f"USING gin (company_search {trigram_schema}.gin_trgm_ops)",
    )
    return summary_indexes, rollup_indexes


def network_company_sql(namespace, *, trigram_schema="public"):
    """Summarize the closed relationship heap so company and plan reads skip per-edge scans and grouping."""
    table = f"{namespace}.{NETWORK_COMPANY_TABLE}"
    rollup = f"{namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}"
    create_table, insert_table, create_rollup, insert_rollup = network_company_table_sql(namespace)
    summary_indexes, rollup_indexes = network_company_index_sql(namespace, trigram_schema=trigram_schema)
    return (
        create_table,
        insert_table,
        *summary_indexes,
        f"ANALYZE {table}",
        create_rollup,
        insert_rollup,
        *rollup_indexes,
        f"ANALYZE {rollup}",
    )


_PRIMARY_KEY_COLUMNS = {
    "registry_fhir_catalog_source": ("source_generation",),
    "registry_fhir_catalog_observation": (
        "source_generation",
        "resource_type",
        "resource_id",
        "observation_kind",
        "ordinal",
    ),
    "registry_fhir_catalog_network": ("metadata_generation", "network_id"),
    "registry_fhir_catalog_relationship": ("metadata_generation", "relationship_id"),
    "registry_fhir_catalog_binding": ("metadata_generation", "binding_id"),
}


def primary_key_index_sql(namespace, table):
    """Return parallel-friendly unique index creation and PK attachment DDL for one physical table."""
    if table not in _PRIMARY_KEY_COLUMNS:
        raise ValueError("registry_fhir_catalog_table_invalid")
    columns = ",".join(_PRIMARY_KEY_COLUMNS[table])
    index_name = f"{table}_pkey"
    return (
        f"CREATE UNIQUE INDEX {index_name} ON {namespace}.{table} ({columns})",
        f"ALTER TABLE {namespace}.{table} ADD PRIMARY KEY USING INDEX {index_name}",
    )


def _definition_without_primary_key(table):
    """Return a physical table definition with all NOT NULL/CHECK constraints intact and no PRIMARY KEY."""
    if table not in _PRIMARY_KEY_COLUMNS:
        raise ValueError("registry_fhir_catalog_table_invalid")
    definition = _TABLE_DEFINITIONS[table]
    if table == "registry_fhir_catalog_source":
        stripped = definition.replace(" NOT NULL PRIMARY KEY ", " NOT NULL ", 1)
    else:
        columns = ",".join(_PRIMARY_KEY_COLUMNS[table])
        stripped = definition.replace(f",\n      PRIMARY KEY({columns})", "", 1)
    if stripped == definition or "PRIMARY KEY" in stripped:
        raise ValueError("registry_fhir_catalog_table_invalid")
    return stripped


def table_sql(namespace, table, *, trigram_schema="public", defer_primary_keys=False):
    """Return frozen native definitions for fresh creation and owner adoption."""
    if table not in _TABLE_DEFINITIONS:
        raise ValueError("registry_fhir_catalog_table_invalid")
    definition = _definition_without_primary_key(table) if defer_primary_keys else _TABLE_DEFINITIONS[table]
    statements = [f"CREATE TABLE {namespace}.{table} ({definition})"]
    indexes_by_table = {
        "registry_fhir_catalog_source": (("registry_fhir_catalog_source_id_idx", "(source_id text_pattern_ops)"),),
        "registry_fhir_catalog_observation": (
            (
                "registry_fhir_catalog_observation_network_idx",
                "(source_generation,(document_json->>'network_resource_id'),"
                "(coalesce(document_json->>'plan_resource_id',''))) WHERE observation_kind='edge'",
            ),
        ),
        "registry_fhir_catalog_network": (
            ("registry_fhir_catalog_name_idx", '(metadata_generation,lower(display_name) COLLATE "C",network_id)'),
            ("registry_fhir_catalog_name_trgm", f"USING gin (search_name {trigram_schema}.gin_trgm_ops)"),
        ),
        "registry_fhir_catalog_relationship": (
            ("registry_fhir_catalog_edge_network_idx", "(metadata_generation,network_id,relationship_id)"),
            ("registry_fhir_catalog_edge_company_idx", "(metadata_generation,company_id,network_id)"),
            ("registry_fhir_catalog_edge_group_idx", "(metadata_generation,group_id,network_id)"),
            ("registry_fhir_catalog_plan_trgm", f"USING gin (plan_search {trigram_schema}.gin_trgm_ops)"),
            ("registry_fhir_catalog_company_trgm", f"USING gin (company_search {trigram_schema}.gin_trgm_ops)"),
        ),
        "registry_fhir_catalog_binding": (
            ("registry_fhir_catalog_binding_network_idx", "(metadata_generation,network_id,binding_id)"),
            ("registry_fhir_catalog_binding_source_idx", "(metadata_generation,source_id)"),
        ),
    }
    statements.extend(
        f"CREATE INDEX {name} ON {namespace}.{table} {definition}"
        for name, definition in indexes_by_table.get(table, ())
    )
    return tuple(statements)
