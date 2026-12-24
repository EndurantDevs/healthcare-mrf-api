-- Licensed under the HealthPorta Non-Commercial License (see LICENSE).
CREATE SCHEMA IF NOT EXISTS __COPY_SCHEMA__;
-- statement boundary --
CREATE UNLOGGED TABLE __COPY_SCHEMA__.input (
    tx xid8 NOT NULL DEFAULT pg_catalog.pg_current_xact_id(),
    generation_id bigint NOT NULL CHECK (generation_id > 0),
    expected jsonb NOT NULL CHECK (pg_catalog.jsonb_typeof(expected) = 'object'),
    PRIMARY KEY (tx, generation_id)
);
-- statement boundary --
CREATE VIEW __COPY_SCHEMA__.ready WITH (security_barrier = true) AS
SELECT
    i.generation_id,
    (
        i.expected->>'contract' = 'custom-import-edition-copy/v1'
        AND (i.expected->>'generation_id')::bigint = i.generation_id
        AND i.expected ? 'pin_only'
        AND pg_catalog.jsonb_typeof(i.expected->'pin_only') = 'boolean'
        AND i.expected ? 'current_pointer'
        AND i.expected ? 'publication_event'
        AND pg_catalog.jsonb_typeof(i.expected->'publication_event') = 'object'
        AND NOT EXISTS (
            SELECT 1
            FROM pg_catalog.unnest(ARRAY[
                'custom_import_root_record',
                'custom_import_entity_binding',
                'custom_import_pack',
                'custom_import_rejection',
                'custom_import_generation_family',
                'custom_import_winner',
                'custom_import_block_family',
                'custom_import_block_fragment',
                'custom_import_block_revision_run',
                'custom_import_block_key',
                'custom_import_block_query_root',
                'custom_import_block_query_child',
                'custom_import_block_query_record'
            ]) AS leaf(table_name)
            WHERE NOT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'ci_snapshot_' || ((i.expected->>'family_id')::bigint)::text
                  AND c.relname = leaf.table_name
                  AND c.relkind IN ('r', 'p')
            )
        )
        AND EXISTS (
            SELECT 1
            FROM __SCHEMA__.custom_import_execution e
            WHERE e.execution_id = (i.expected->>'execution_id')::bigint
              AND e.dataset_id = (i.expected->>'dataset_id')::bigint
              AND e.definition_revision_id = (i.expected->>'definition_revision_id')::bigint
              AND e.schema_revision_id = (i.expected->>'schema_revision_id')::bigint
              AND e.capture_bundle_id = (i.expected->>'capture_bundle_id')::bigint
              AND e.state = 'completed'
        )
        AND EXISTS (
            SELECT 1
            FROM __SCHEMA__.custom_import_generation g
            JOIN __SCHEMA__.custom_import_snapshot_family f
              ON f.family_id = (i.expected->>'family_id')::bigint
             AND f.generation_id = g.generation_id
             AND f.dataset_id = g.dataset_id
             AND f.definition_revision_id = g.definition_revision_id
             AND f.schema_revision_id = g.schema_revision_id
             AND f.execution_id = g.execution_id
             AND f.capture_bundle_id = g.capture_bundle_id
             AND f.producing_fence = g.producing_fence
             AND f.producing_token_sha256 = g.producing_token_sha256
             AND f.frozen_at IS NOT NULL
            JOIN __SCHEMA__.custom_import_family_block_layout l
              ON l.family_id = f.family_id
             AND l.layout_contract = 'custom-import/family-block-layout/v1'
             AND l.phase = 'logged'
             AND l.closed_at IS NOT NULL
             AND l.validation_sha256 IS NOT NULL
            JOIN __SCHEMA__.custom_import_generation_seal s
              ON s.generation_id = g.generation_id
             AND s.dataset_id = g.dataset_id
             AND s.definition_revision_id = g.definition_revision_id
             AND s.schema_revision_id = g.schema_revision_id
             AND s.execution_id = g.execution_id
             AND s.capture_bundle_id = g.capture_bundle_id
             AND s.sealing_fence = g.producing_fence
             AND s.sealing_token_sha256 = g.producing_token_sha256
             AND s.seal_contract = 'custom-import-generation-seal/v1'
             AND s.materialization_sha256 = l.validation_sha256
            JOIN __SCHEMA__.custom_import_publication_event pe
              ON pe.publication_event_id = (i.expected->'publication_event'->>'publication_event_id')::bigint
             AND pe.dataset_id = g.dataset_id
             AND pe.definition_revision_id = g.definition_revision_id
             AND pe.schema_revision_id = g.schema_revision_id
             AND pe.execution_id = g.execution_id
             AND pe.to_generation_id = g.generation_id
             AND pe.event_kind = (i.expected->'publication_event'->>'event_kind')
             AND pe.event_kind IN ('activated', 'rolled_back')
             AND pe.from_generation_id IS NOT DISTINCT FROM (i.expected->'publication_event'->>'from_generation_id')::bigint
             AND pe.expected_pointer_version = (i.expected->'publication_event'->>'expected_pointer_version')::bigint
             AND pe.committed_pointer_version = (i.expected->'publication_event'->>'committed_pointer_version')::bigint
             AND pe.committed_pointer_version = pe.expected_pointer_version + 1
             AND pe.finality_contract = 'custom-import-finality/v1'
             AND pe.canonical_event = (
                 '{"committed_pointer_version":' || pe.committed_pointer_version::text
                 || ',"contract":"custom-import-publication-event/v1"'
                 || ',"dataset_id":' || pe.dataset_id::text
                 || ',"definition_revision_id":' || pe.definition_revision_id::text
                 || ',"event_kind":"' || pe.event_kind || '"'
                 || ',"execution_id":' || pe.execution_id::text
                 || ',"expected_pointer_version":' || pe.expected_pointer_version::text
                 || ',"from_generation_id":' || COALESCE(pe.from_generation_id::text, 'null')
                 || ',"schema_revision_id":' || pe.schema_revision_id::text
                 || ',"to_generation_id":' || pe.to_generation_id::text
                 || '}'
             )
             AND pe.canonical_event = (i.expected->'publication_event'->>'canonical_event')
             AND pe.event_sha256 = pg_catalog.decode(i.expected->'publication_event'->>'event_sha256', 'hex')
             AND pe.event_sha256 = pg_catalog.sha256(
                 pg_catalog.convert_to('custom-import/v1', 'UTF8')
                 || pg_catalog.decode('00', 'hex')
                 || pg_catalog.convert_to('event', 'UTF8')
                 || pg_catalog.decode('00', 'hex')
                 || pg_catalog.convert_to(pe.canonical_event, 'UTF8')
             )
             AND (
                 pe.event_kind <> 'activated'
                 OR (
                     pe.from_generation_id IS NOT DISTINCT FROM g.base_generation_id
                     AND (
                         (pe.from_generation_id IS NULL AND pe.expected_pointer_version = 0)
                         OR (pe.from_generation_id IS NOT NULL AND pe.expected_pointer_version > 0)
                     )
                 )
             )
            WHERE g.generation_id = i.generation_id
              AND g.dataset_id = (i.expected->>'dataset_id')::bigint
              AND g.definition_revision_id = (i.expected->>'definition_revision_id')::bigint
              AND g.schema_revision_id = (i.expected->>'schema_revision_id')::bigint
              AND g.execution_id = (i.expected->>'execution_id')::bigint
              AND g.capture_bundle_id = (i.expected->>'capture_bundle_id')::bigint
              AND g.producing_fence = (i.expected->>'producing_fence')::bigint
              AND g.producing_token_sha256 = pg_catalog.decode(i.expected->>'producing_token_sha256', 'hex')
              AND (
                  (
                      (i.expected->>'pin_only')::boolean IS TRUE
                      AND pg_catalog.jsonb_typeof(i.expected->'current_pointer') = 'null'
                      AND NOT EXISTS (
                          SELECT 1
                          FROM __SCHEMA__.custom_import_current_generation cg
                          WHERE cg.dataset_id = g.dataset_id
                            AND cg.generation_id = g.generation_id
                      )
                  )
                  OR (
                      (i.expected->>'pin_only')::boolean IS FALSE
                      AND pg_catalog.jsonb_typeof(i.expected->'current_pointer') = 'object'
                      AND EXISTS (
                          SELECT 1
                          FROM __SCHEMA__.custom_import_current_generation cg
                          WHERE cg.dataset_id = g.dataset_id
                            AND cg.dataset_id = (i.expected->'current_pointer'->>'dataset_id')::bigint
                            AND cg.definition_revision_id = g.definition_revision_id
                            AND cg.definition_revision_id = (i.expected->'current_pointer'->>'definition_revision_id')::bigint
                            AND cg.schema_revision_id = g.schema_revision_id
                            AND cg.schema_revision_id = (i.expected->'current_pointer'->>'schema_revision_id')::bigint
                            AND cg.generation_id = g.generation_id
                            AND cg.generation_id = (i.expected->'current_pointer'->>'generation_id')::bigint
                            AND cg.pointer_version = pe.committed_pointer_version
                            AND cg.pointer_version = (i.expected->'current_pointer'->>'pointer_version')::bigint
                            AND cg.changed_at IS NOT DISTINCT FROM (i.expected->'current_pointer'->>'changed_at')::timestamptz
                      )
                  )
              )
        )
        AND NOT EXISTS (
            SELECT 1
            FROM __SCHEMA__.custom_import_lease le
            WHERE le.execution_id = (i.expected->>'execution_id')::bigint
        )
        AND NOT EXISTS (
            SELECT 1
            FROM __SCHEMA__.custom_import_build_attempt ba
            WHERE ba.execution_id = (i.expected->>'execution_id')::bigint
              AND ba.producing_fence = (i.expected->>'producing_fence')::bigint
        )
        AND NOT EXISTS (
            SELECT 1
            FROM __SCHEMA__.custom_import_snapshot_retirement sr
            WHERE sr.generation_id = i.generation_id
               OR sr.family_id = (i.expected->>'family_id')::bigint
               OR (
                   sr.execution_id = (i.expected->>'execution_id')::bigint
                   AND sr.producing_fence = (i.expected->>'producing_fence')::bigint
               )
        )
    ) AS is_complete
FROM ONLY __COPY_SCHEMA__.input i
WHERE i.tx = pg_catalog.pg_current_xact_id_if_assigned();
