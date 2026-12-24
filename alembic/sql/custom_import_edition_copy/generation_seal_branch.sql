        -- custom-import-edition-copy/v1 begin
        IF EXISTS (
            SELECT 1 FROM ONLY __COPY_SCHEMA__.input
            WHERE tx = pg_catalog.pg_current_xact_id_if_assigned()
        ) THEN
            DECLARE
                copy_doc jsonb;
                copy_seal jsonb;
                copy_family_id bigint;
                copy_snap_schema text;
                copy_family __SCHEMA__.custom_import_snapshot_family%ROWTYPE;
                copy_layout __SCHEMA__.custom_import_family_block_layout%ROWTYPE;
                copy_proj __SCHEMA__.custom_import_query_projection%ROWTYPE;
                copy_def_sha bytea;
                copy_def_doc jsonb;
                copy_configured_proj_fields integer;
                copy_expected_index_count integer;
                copy_counts_json text;
                copy_expected_proj_sha bytea;
                copy_expected_evidence jsonb;
                copy_evidence_keys text[];
                copy_coverage_count integer;
                copy_distinct_coverage integer;
                copy_root_entries integer;
                copy_root_zero_entries integer;
                copy_root_pop bigint;
                copy_child_pop bigint;
                copy_winner_pop bigint;
                copy_winner_entries bigint;
                copy_profile_count bigint;
                copy_bf_count bigint;
                copy_bf_child_sum bigint;
                copy_win_count bigint;
                copy_win_gen_count bigint;
                copy_role_rec record;
                copy_role_actual bigint;
            BEGIN
                SELECT expected INTO copy_doc
                FROM ONLY __COPY_SCHEMA__.input
                WHERE tx = pg_catalog.pg_current_xact_id_if_assigned()
                  AND generation_id = NEW.generation_id;
                IF copy_doc IS NULL OR copy_doc->>'contract' IS DISTINCT FROM 'custom-import-edition-copy/v1'
                   OR jsonb_typeof(copy_doc->'seal') <> 'object' THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                copy_seal := copy_doc->'seal';
                copy_family_id := (copy_doc->>'family_id')::bigint;
                SELECT dataset_id INTO locked_dataset_id
                FROM __SCHEMA__.custom_import_dataset WHERE dataset_id = NEW.dataset_id FOR UPDATE;
                IF locked_dataset_id IS NULL THEN
                    RAISE EXCEPTION 'custom_import_generation_seal_dataset_missing' USING ERRCODE = 'P0001';
                END IF;
                SELECT definition_sha256, canonical_definition::jsonb
                INTO copy_def_sha, copy_def_doc
                FROM __SCHEMA__.custom_import_definition_revision
                WHERE definition_revision_id = NEW.definition_revision_id
                  AND dataset_id = NEW.dataset_id
                  AND schema_revision_id = NEW.schema_revision_id;
                IF copy_def_sha IS NULL THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                SELECT execution_id INTO locked_execution_id
                FROM __SCHEMA__.custom_import_execution
                WHERE execution_id = NEW.execution_id
                  AND dataset_id = NEW.dataset_id
                  AND definition_revision_id = NEW.definition_revision_id
                  AND schema_revision_id = NEW.schema_revision_id
                  AND capture_bundle_id = NEW.capture_bundle_id
                  AND state = 'completed'
                FOR UPDATE;
                IF locked_execution_id IS NULL THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_execution_not_completed' USING ERRCODE = 'P0001';
                END IF;
                SELECT producing_fence, producing_token_sha256, root_count, family_count
                INTO generation_fence, generation_token_sha256, generation_root_count, generation_family_count
                FROM __SCHEMA__.custom_import_generation
                WHERE generation_id = NEW.generation_id
                  AND dataset_id = NEW.dataset_id
                  AND definition_revision_id = NEW.definition_revision_id
                  AND schema_revision_id = NEW.schema_revision_id
                  AND execution_id = NEW.execution_id
                  AND capture_bundle_id = NEW.capture_bundle_id
                FOR UPDATE;
                IF generation_fence IS NULL OR generation_fence <> NEW.sealing_fence
                   OR generation_token_sha256 <> NEW.sealing_token_sha256
                   OR generation_root_count <> NEW.root_count
                   OR generation_family_count <> NEW.family_count THEN
                    RAISE EXCEPTION 'custom_import_generation_seal_authority_mismatch' USING ERRCODE = 'P0001';
                END IF;
                IF EXISTS (SELECT 1 FROM __SCHEMA__.custom_import_lease WHERE execution_id = NEW.execution_id)
                   OR EXISTS (SELECT 1 FROM __SCHEMA__.custom_import_build_attempt WHERE execution_id = NEW.execution_id AND producing_fence = NEW.sealing_fence)
                   OR EXISTS (
                       SELECT 1 FROM __SCHEMA__.custom_import_snapshot_retirement
                       WHERE generation_id = NEW.generation_id
                          OR family_id = copy_family_id
                          OR (execution_id = NEW.execution_id AND producing_fence = NEW.sealing_fence)
                   ) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_authority_conflict' USING ERRCODE = 'P0001';
                END IF;
                SELECT * INTO copy_family
                FROM __SCHEMA__.custom_import_snapshot_family
                WHERE family_id = copy_family_id FOR UPDATE;
                IF copy_family.family_id IS NULL OR copy_family.frozen_at IS NULL
                   OR copy_family.generation_id IS DISTINCT FROM NEW.generation_id
                   OR copy_family.dataset_id IS DISTINCT FROM NEW.dataset_id
                   OR copy_family.definition_revision_id IS DISTINCT FROM NEW.definition_revision_id
                   OR copy_family.schema_revision_id IS DISTINCT FROM NEW.schema_revision_id
                   OR copy_family.execution_id IS DISTINCT FROM NEW.execution_id
                   OR copy_family.capture_bundle_id IS DISTINCT FROM NEW.capture_bundle_id
                   OR copy_family.producing_fence IS DISTINCT FROM NEW.sealing_fence
                   OR copy_family.producing_token_sha256 IS DISTINCT FROM NEW.sealing_token_sha256 THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_family_mismatch' USING ERRCODE = 'P0001';
                END IF;
                SELECT * INTO copy_layout
                FROM __SCHEMA__.custom_import_family_block_layout
                WHERE family_id = copy_family_id;
                IF copy_layout.family_id IS NULL
                   OR copy_layout.layout_contract IS DISTINCT FROM 'custom-import/family-block-layout/v1'
                   OR copy_layout.phase IS DISTINCT FROM 'logged'
                   OR copy_layout.closed_at IS NULL
                   OR copy_layout.definition_sha256 IS DISTINCT FROM copy_def_sha
                   OR copy_layout.validation_sha256 IS NULL
                   OR copy_layout.validation_sha256 IS DISTINCT FROM NEW.materialization_sha256
                   OR copy_layout.role_counts IS NULL
                   OR jsonb_typeof(copy_layout.role_counts) <> 'object' THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_layout_mismatch' USING ERRCODE = 'P0001';
                END IF;
                copy_snap_schema := 'ci_snapshot_' || copy_family_id::text;
                IF EXISTS (
                    SELECT 1 FROM unnest(ARRAY[
                        'custom_import_root_record','custom_import_entity_binding','custom_import_pack',
                        'custom_import_rejection','custom_import_generation_family','custom_import_winner',
                        'custom_import_block_family','custom_import_block_fragment','custom_import_block_revision_run',
                        'custom_import_block_key','custom_import_block_query_root',
                        'custom_import_block_query_child','custom_import_block_query_record'
                    ]) AS leaf(table_name)
                    WHERE NOT EXISTS (
                        SELECT 1 FROM pg_catalog.pg_class c
                        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        WHERE n.nspname = copy_snap_schema AND c.relname = leaf.table_name AND c.relkind IN ('r', 'p')
                    )
                ) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_incomplete' USING ERRCODE = 'P0001';
                END IF;
                EXECUTE format(
                    'SELECT count(*), coalesce(sum(child_count), 0) FROM %I.custom_import_block_family',
                    copy_snap_schema
                ) INTO copy_bf_count, copy_bf_child_sum;
                EXECUTE format(
                    'SELECT count(*), count(*) FILTER (WHERE generation_id = $1) FROM %I.custom_import_winner',
                    copy_snap_schema
                ) INTO copy_win_count, copy_win_gen_count USING NEW.generation_id;
                IF copy_bf_count IS DISTINCT FROM NEW.root_count
                   OR copy_bf_count IS DISTINCT FROM NEW.family_count
                   OR copy_bf_count IS DISTINCT FROM NEW.generation_family_count
                   OR copy_bf_child_sum IS DISTINCT FROM NEW.family_child_count
                   OR copy_win_count IS DISTINCT FROM NEW.winner_count
                   OR copy_win_gen_count IS DISTINCT FROM NEW.winner_count THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_layout_mismatch' USING ERRCODE = 'P0001';
                END IF;
                FOR copy_role_rec IN
                    SELECT * FROM (VALUES
                        ('root_record', 'custom_import_root_record'),
                        ('entity_binding', 'custom_import_entity_binding'),
                        ('pack', 'custom_import_pack'),
                        ('rejection', 'custom_import_rejection'),
                        ('generation_family', 'custom_import_generation_family'),
                        ('winner', 'custom_import_winner'),
                        ('family', 'custom_import_block_family'),
                        ('fragment', 'custom_import_block_fragment'),
                        ('revision_run', 'custom_import_block_revision_run'),
                        ('key_dictionary', 'custom_import_block_key'),
                        ('query_root', 'custom_import_block_query_root'),
                        ('query_child', 'custom_import_block_query_child'),
                        ('query_record', 'custom_import_block_query_record')
                    ) AS m(role_name, table_name)
                LOOP
                    IF NOT (copy_layout.role_counts ? copy_role_rec.role_name)
                       OR jsonb_typeof(copy_layout.role_counts->copy_role_rec.role_name) <> 'number' THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_layout_mismatch' USING ERRCODE = 'P0001';
                    END IF;
                    EXECUTE format('SELECT count(*) FROM %I.%I', copy_snap_schema, copy_role_rec.table_name)
                    INTO copy_role_actual;
                    IF copy_role_actual IS DISTINCT FROM (copy_layout.role_counts->>copy_role_rec.role_name)::bigint THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_layout_mismatch' USING ERRCODE = 'P0001';
                    END IF;
                END LOOP;
                SELECT count(*)::integer INTO copy_configured_proj_fields
                FROM jsonb_array_elements(coalesce(copy_def_doc->'query'->'derived_fields', '[]'::jsonb)) df
                WHERE (
                    copy_def_doc->'query'->'filterable_fields' IS NULL
                    OR jsonb_typeof(copy_def_doc->'query'->'filterable_fields') = 'null'
                    OR EXISTS (
                        SELECT 1 FROM jsonb_array_elements_text(copy_def_doc->'query'->'filterable_fields') ff
                        WHERE ff = df->>'id'
                    )
                    OR EXISTS (
                        SELECT 1 FROM jsonb_array_elements_text(coalesce(copy_def_doc->'query'->'sortable_fields', '[]'::jsonb)) sf
                        WHERE sf = df->>'id'
                    )
                    OR EXISTS (
                        SELECT 1 FROM jsonb_array_elements(coalesce(copy_def_doc->'query'->'order', '[]'::jsonb)) ot
                        WHERE ot->>'field' = df->>'id'
                    )
                );
                copy_expected_index_count := CASE
                    WHEN copy_configured_proj_fields > 0 THEN copy_configured_proj_fields + 1
                    ELSE 0
                END;
                IF NEW.query_projection_contract IS NOT NULL THEN
                    SELECT * INTO copy_proj
                    FROM __SCHEMA__.custom_import_query_projection
                    WHERE family_id = copy_family_id;
                    IF copy_proj.family_id IS NULL
                       OR copy_configured_proj_fields < 1
                       OR copy_proj.phase IS DISTINCT FROM 'complete'
                       OR copy_proj.complete_at IS NULL
                       OR copy_proj.index_count IS DISTINCT FROM copy_expected_index_count
                       OR copy_proj.definition_sha256 IS DISTINCT FROM copy_def_sha
                       OR copy_proj.verified_root_count IS DISTINCT FROM copy_proj.root_count
                       OR copy_proj.digested_root_count IS DISTINCT FROM copy_proj.root_count
                       OR copy_proj.verified_child_count IS DISTINCT FROM copy_proj.child_count
                       OR copy_proj.digested_child_count IS DISTINCT FROM copy_proj.child_count
                       OR (copy_layout.role_counts->>'query_root')::bigint IS DISTINCT FROM copy_proj.root_count
                       OR (copy_layout.role_counts->>'query_child')::bigint IS DISTINCT FROM copy_proj.child_count
                       OR copy_proj.digest_chain_sha256 IS NULL
                       OR copy_proj.generation_id IS DISTINCT FROM NEW.generation_id
                       OR copy_proj.dataset_id IS DISTINCT FROM NEW.dataset_id
                       OR copy_proj.definition_revision_id IS DISTINCT FROM NEW.definition_revision_id
                       OR copy_proj.schema_revision_id IS DISTINCT FROM NEW.schema_revision_id
                       OR copy_proj.execution_id IS DISTINCT FROM NEW.execution_id
                       OR copy_proj.producing_fence IS DISTINCT FROM NEW.sealing_fence
                       OR copy_proj.producing_token_sha256 IS DISTINCT FROM NEW.sealing_token_sha256
                       OR copy_proj.projection_contract IS DISTINCT FROM 'custom-import/query-projection/v1'
                       OR copy_proj.projection_contract IS DISTINCT FROM NEW.query_projection_contract
                       OR copy_proj.capability_sha256 IS DISTINCT FROM NEW.query_projection_capability_sha256
                       OR copy_proj.projection_sha256 IS DISTINCT FROM NEW.query_projection_sha256
                       OR copy_proj.root_count IS DISTINCT FROM NEW.query_projection_root_count
                       OR copy_proj.child_count IS DISTINCT FROM NEW.query_projection_child_count THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_projection_mismatch' USING ERRCODE = 'P0001';
                    END IF;
                    copy_counts_json := '{"child_count":' || copy_proj.child_count::text
                        || ',"root_count":' || copy_proj.root_count::text || '}';
                    copy_expected_proj_sha := sha256(
                        decode('637573746f6d2d696d706f72742f763100', 'hex')
                        || convert_to('query-projection-finish/v1', 'UTF8') || decode('00', 'hex')
                        || copy_proj.digest_chain_sha256
                        || convert_to('counts', 'UTF8') || decode('00', 'hex')
                        || int8send(octet_length(copy_counts_json)::bigint)
                        || convert_to(copy_counts_json, 'UTF8')
                    );
                    IF copy_proj.projection_sha256 IS DISTINCT FROM copy_expected_proj_sha THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_projection_mismatch' USING ERRCODE = 'P0001';
                    END IF;
                ELSE
                    IF copy_configured_proj_fields > 0
                       OR NEW.query_projection_capability_sha256 IS NOT NULL
                       OR NEW.query_projection_sha256 IS NOT NULL
                       OR NEW.query_projection_root_count IS NOT NULL
                       OR NEW.query_projection_child_count IS NOT NULL
                       OR EXISTS (
                           SELECT 1 FROM __SCHEMA__.custom_import_query_projection
                           WHERE family_id = copy_family_id OR generation_id = NEW.generation_id
                       ) THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_projection_mismatch' USING ERRCODE = 'P0001';
                    END IF;
                END IF;
                SELECT count(*) INTO copy_profile_count
                FROM __SCHEMA__.custom_import_selection_profile
                WHERE definition_revision_id = NEW.definition_revision_id
                  AND dataset_id = NEW.dataset_id
                  AND schema_revision_id = NEW.schema_revision_id;
                IF copy_profile_count IS DISTINCT FROM NEW.profile_count THEN
                    RAISE EXCEPTION 'custom_import_generation_seal_count_mismatch' USING ERRCODE = 'P0001';
                END IF;
                IF NEW.materialization_contract IS DISTINCT FROM 'custom-import/materialization/v2'
                   OR NEW.verification_evidence IS NULL
                   OR jsonb_typeof(NEW.verification_evidence) <> 'object' THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                SELECT array_agg(k ORDER BY k) INTO copy_evidence_keys
                FROM jsonb_object_keys(NEW.verification_evidence) k;
                IF copy_evidence_keys IS DISTINCT FROM ARRAY['contract','coverage','seed_sha256','selection_sha256']
                   OR NEW.verification_evidence->>'contract' IS DISTINCT FROM 'custom-import/verification-sample/v1'
                   OR jsonb_typeof(NEW.verification_evidence->'seed_sha256') <> 'string'
                   OR NEW.verification_evidence->>'seed_sha256' IS NULL
                   OR NEW.verification_evidence->>'seed_sha256' !~ '^[0-9a-f]{64}$'
                   OR jsonb_typeof(NEW.verification_evidence->'selection_sha256') <> 'string'
                   OR NEW.verification_evidence->>'selection_sha256' IS NULL
                   OR NEW.verification_evidence->>'selection_sha256' !~ '^[0-9a-f]{64}$'
                   OR jsonb_typeof(NEW.verification_evidence->'coverage') <> 'array' THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                copy_coverage_count := jsonb_array_length(NEW.verification_evidence->'coverage');
                IF copy_coverage_count < 1 OR copy_coverage_count > 256
                   OR EXISTS (
                       SELECT 1 FROM jsonb_array_elements(NEW.verification_evidence->'coverage') elem
                       WHERE jsonb_typeof(elem) <> 'object'
                          OR (SELECT array_agg(k ORDER BY k) FROM jsonb_object_keys(elem) k)
                             IS DISTINCT FROM ARRAY['capped','kind','population','sampled','slot']
                          OR jsonb_typeof(elem->'kind') <> 'string'
                          OR elem->>'kind' NOT IN ('root','child','winner')
                          OR jsonb_typeof(elem->'slot') <> 'number'
                          OR (elem->>'slot') !~ '^(0|[1-9][0-9]*)$'
                          OR jsonb_typeof(elem->'population') <> 'number'
                          OR (elem->>'population') !~ '^(0|[1-9][0-9]*)$'
                          OR jsonb_typeof(elem->'sampled') <> 'number'
                          OR (elem->>'sampled') !~ '^(0|[1-9][0-9]*)$'
                          OR jsonb_typeof(elem->'capped') <> 'boolean'
                          OR (elem->>'population')::bigint < 0
                          OR (elem->>'sampled')::bigint < 0
                          OR (elem->>'sampled')::bigint > (elem->>'population')::bigint
                          OR ((elem->>'capped')::boolean <> ((elem->>'sampled')::bigint < (elem->>'population')::bigint))
                   ) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                SELECT
                    count(DISTINCT (elem->>'kind', (elem->>'slot')::integer))::integer,
                    count(*) FILTER (WHERE elem->>'kind' = 'root')::integer,
                    count(*) FILTER (WHERE elem->>'kind' = 'root' AND (elem->>'slot')::integer = 0)::integer,
                    max((elem->>'population')::bigint) FILTER (WHERE elem->>'kind' = 'root' AND (elem->>'slot')::integer = 0),
                    coalesce(sum((elem->>'population')::bigint) FILTER (WHERE elem->>'kind' = 'child'), 0),
                    coalesce(sum((elem->>'population')::bigint) FILTER (WHERE elem->>'kind' = 'winner'), 0),
                    count(*) FILTER (WHERE elem->>'kind' = 'winner')
                INTO copy_distinct_coverage, copy_root_entries, copy_root_zero_entries,
                     copy_root_pop, copy_child_pop, copy_winner_pop, copy_winner_entries
                FROM jsonb_array_elements(NEW.verification_evidence->'coverage') elem;
                IF copy_distinct_coverage IS DISTINCT FROM copy_coverage_count
                   OR copy_root_entries <> 1
                   OR copy_root_zero_entries <> 1
                   OR copy_root_pop IS DISTINCT FROM NEW.root_count
                   OR copy_child_pop IS DISTINCT FROM NEW.family_child_count
                   OR copy_winner_pop IS DISTINCT FROM NEW.winner_count
                   OR copy_winner_entries IS DISTINCT FROM NEW.profile_count THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                copy_expected_evidence := CASE
                    WHEN copy_seal->'verification_evidence' IS NULL
                         OR jsonb_typeof(copy_seal->'verification_evidence') = 'null' THEN NULL
                    ELSE copy_seal->'verification_evidence'
                END;
                IF NEW.seal_contract IS DISTINCT FROM 'custom-import-generation-seal/v1'
                   OR NEW.generation_id IS DISTINCT FROM (copy_seal->>'generation_id')::bigint
                   OR NEW.dataset_id IS DISTINCT FROM (copy_seal->>'dataset_id')::bigint
                   OR NEW.definition_revision_id IS DISTINCT FROM (copy_seal->>'definition_revision_id')::bigint
                   OR NEW.schema_revision_id IS DISTINCT FROM (copy_seal->>'schema_revision_id')::bigint
                   OR NEW.execution_id IS DISTINCT FROM (copy_seal->>'execution_id')::bigint
                   OR NEW.capture_bundle_id IS DISTINCT FROM (copy_seal->>'capture_bundle_id')::bigint
                   OR NEW.seal_contract IS DISTINCT FROM (copy_seal->>'seal_contract')
                   OR NEW.sealing_fence IS DISTINCT FROM (copy_seal->>'sealing_fence')::bigint
                   OR NEW.sealing_token_sha256 IS DISTINCT FROM decode(copy_seal->>'sealing_token_sha256', 'hex')
                   OR NEW.root_count IS DISTINCT FROM (copy_seal->>'root_count')::bigint
                   OR NEW.family_count IS DISTINCT FROM (copy_seal->>'family_count')::bigint
                   OR NEW.generation_family_count IS DISTINCT FROM (copy_seal->>'generation_family_count')::bigint
                   OR NEW.family_child_count IS DISTINCT FROM (copy_seal->>'family_child_count')::bigint
                   OR NEW.winner_count IS DISTINCT FROM (copy_seal->>'winner_count')::bigint
                   OR NEW.profile_count IS DISTINCT FROM (copy_seal->>'profile_count')::bigint
                   OR NEW.root_scalar_count IS DISTINCT FROM (copy_seal->>'root_scalar_count')::bigint
                   OR NEW.child_scalar_count IS DISTINCT FROM (copy_seal->>'child_scalar_count')::bigint
                   OR NEW.materialization_contract IS DISTINCT FROM (copy_seal->>'materialization_contract')
                   OR NEW.materialization_sha256 IS DISTINCT FROM decode(copy_seal->>'materialization_sha256', 'hex')
                   OR NEW.effective_output_sha256 IS DISTINCT FROM decode(copy_seal->>'effective_output_sha256', 'hex')
                   OR NEW.sealed_at IS DISTINCT FROM (copy_seal->>'sealed_at')::timestamptz
                   OR NEW.verification_evidence IS DISTINCT FROM copy_expected_evidence
                   OR NEW.query_projection_contract IS DISTINCT FROM (copy_seal->>'query_projection_contract')
                   OR NEW.query_projection_capability_sha256 IS DISTINCT FROM decode(copy_seal->>'query_projection_capability_sha256', 'hex')
                   OR NEW.query_projection_sha256 IS DISTINCT FROM decode(copy_seal->>'query_projection_sha256', 'hex')
                   OR NEW.query_projection_root_count IS DISTINCT FROM (copy_seal->>'query_projection_root_count')::bigint
                   OR NEW.query_projection_child_count IS DISTINCT FROM (copy_seal->>'query_projection_child_count')::bigint THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_seal_mismatch' USING ERRCODE = 'P0001';
                END IF;
                RETURN NEW;
            END;
        END IF;
        -- custom-import-edition-copy/v1 end
