        -- custom-import-edition-copy/v1 begin
        IF EXISTS (
            SELECT 1 FROM ONLY __COPY_SCHEMA__.input
            WHERE tx = pg_catalog.pg_current_xact_id_if_assigned()
        ) THEN
            DECLARE
                copy_doc jsonb;
                copy_gen jsonb;
                copy_bundle_doc jsonb;
                copy_bundle __SCHEMA__.custom_import_capture_bundle%ROWTYPE;
                copy_exec __SCHEMA__.custom_import_execution%ROWTYPE;
                copy_def_streams bigint;
                copy_actual_captures bigint;
                copy_stream_mismatch boolean;
                copy_capture_mismatch boolean;
                copy_source_payload bytea;
                copy_bundle_rec text;
                copy_cap_rec record;
                copy_cap_json text;
            BEGIN
                SELECT expected INTO copy_doc
                FROM ONLY __COPY_SCHEMA__.input
                WHERE tx = pg_catalog.pg_current_xact_id_if_assigned()
                  AND generation_id = NEW.generation_id;
                IF copy_doc IS NULL OR copy_doc->>'contract' IS DISTINCT FROM 'custom-import-edition-copy/v1'
                   OR jsonb_typeof(copy_doc->'generation') <> 'object'
                   OR jsonb_typeof(copy_doc->'capture_bundle') <> 'object'
                   OR jsonb_typeof(copy_doc->'captures') <> 'array'
                   OR jsonb_typeof(copy_doc->'seal') <> 'object'
                   OR jsonb_typeof(copy_doc->'publication_event') <> 'object'
                   OR (copy_doc->>'family_id')::bigint IS NULL THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_generation_mismatch' USING ERRCODE = 'P0001';
                END IF;
                IF locked_execution_state IS DISTINCT FROM 'completed' THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_execution_not_completed' USING ERRCODE = 'P0001';
                END IF;
                IF (NEW.base_generation_id IS NULL) <> (NEW.base_dataset_id IS NULL)
                   OR (NEW.base_generation_id IS NOT NULL AND (NEW.base_generation_id = NEW.generation_id OR NEW.base_dataset_id IS DISTINCT FROM NEW.dataset_id)) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_base_invalid' USING ERRCODE = 'P0001';
                END IF;
                IF EXISTS (SELECT 1 FROM __SCHEMA__.custom_import_lease WHERE execution_id = NEW.execution_id)
                   OR EXISTS (SELECT 1 FROM __SCHEMA__.custom_import_build_attempt WHERE execution_id = NEW.execution_id AND producing_fence = NEW.producing_fence)
                   OR EXISTS (
                       SELECT 1 FROM __SCHEMA__.custom_import_snapshot_retirement
                       WHERE generation_id = NEW.generation_id
                          OR family_id = (copy_doc->>'family_id')::bigint
                          OR (execution_id = NEW.execution_id AND producing_fence = NEW.producing_fence)
                   ) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_authority_conflict' USING ERRCODE = 'P0001';
                END IF;
                copy_gen := copy_doc->'generation';
                IF NEW.generation_id IS DISTINCT FROM (copy_gen->>'generation_id')::bigint
                   OR NEW.dataset_id IS DISTINCT FROM (copy_gen->>'dataset_id')::bigint
                   OR NEW.definition_revision_id IS DISTINCT FROM (copy_gen->>'definition_revision_id')::bigint
                   OR NEW.schema_revision_id IS DISTINCT FROM (copy_gen->>'schema_revision_id')::bigint
                   OR NEW.execution_id IS DISTINCT FROM (copy_gen->>'execution_id')::bigint
                   OR NEW.capture_bundle_id IS DISTINCT FROM (copy_gen->>'capture_bundle_id')::bigint
                   OR NEW.base_generation_id IS DISTINCT FROM (copy_gen->>'base_generation_id')::bigint
                   OR NEW.base_dataset_id IS DISTINCT FROM (copy_gen->>'base_dataset_id')::bigint
                   OR NEW.source_bundle_sha256 IS DISTINCT FROM decode(copy_gen->>'source_bundle_sha256', 'hex')
                   OR NEW.candidate_sha256 IS DISTINCT FROM decode(copy_gen->>'candidate_sha256', 'hex')
                   OR NEW.root_count IS DISTINCT FROM (copy_gen->>'root_count')::bigint
                   OR NEW.family_count IS DISTINCT FROM (copy_gen->>'family_count')::bigint
                   OR NEW.producing_fence IS DISTINCT FROM (copy_gen->>'producing_fence')::bigint
                   OR NEW.producing_token_sha256 IS DISTINCT FROM decode(copy_gen->>'producing_token_sha256', 'hex')
                   OR NEW.dataset_id IS DISTINCT FROM (copy_doc->>'dataset_id')::bigint
                   OR NEW.definition_revision_id IS DISTINCT FROM (copy_doc->>'definition_revision_id')::bigint
                   OR NEW.schema_revision_id IS DISTINCT FROM (copy_doc->>'schema_revision_id')::bigint
                   OR NEW.execution_id IS DISTINCT FROM (copy_doc->>'execution_id')::bigint
                   OR NEW.capture_bundle_id IS DISTINCT FROM (copy_doc->>'capture_bundle_id')::bigint
                   OR NEW.producing_fence IS DISTINCT FROM (copy_doc->>'producing_fence')::bigint
                   OR NEW.producing_token_sha256 IS DISTINCT FROM decode(copy_doc->>'producing_token_sha256', 'hex') THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_generation_mismatch' USING ERRCODE = 'P0001';
                END IF;
                SELECT * INTO copy_exec
                FROM __SCHEMA__.custom_import_execution
                WHERE execution_id = NEW.execution_id;
                SELECT * INTO copy_bundle
                FROM __SCHEMA__.custom_import_capture_bundle
                WHERE capture_bundle_id = NEW.capture_bundle_id
                  AND dataset_id = NEW.dataset_id
                  AND definition_revision_id = NEW.definition_revision_id
                  AND schema_revision_id = NEW.schema_revision_id
                  AND payload_contract = 'custom-import/parquet-parts/v2'
                  AND capture_state = 'sealed';
                copy_bundle_doc := copy_doc->'capture_bundle';
                IF copy_bundle.capture_bundle_id IS NULL
                   OR copy_bundle.producing_execution_id IS DISTINCT FROM NEW.execution_id
                   OR copy_exec.source_binding_revision_id IS DISTINCT FROM copy_bundle.source_binding_revision_id
                   OR copy_bundle.capture_bundle_id IS DISTINCT FROM (copy_bundle_doc->>'capture_bundle_id')::bigint
                   OR copy_bundle.producing_execution_id IS DISTINCT FROM (copy_bundle_doc->>'producing_execution_id')::bigint
                   OR copy_bundle.producing_fence IS DISTINCT FROM (copy_bundle_doc->>'producing_fence')::bigint
                   OR copy_bundle.producing_token_sha256 IS DISTINCT FROM decode(copy_bundle_doc->>'producing_token_sha256', 'hex')
                   OR copy_bundle.manifest_sha256 IS DISTINCT FROM decode(copy_bundle_doc->>'manifest_sha256', 'hex')
                   OR copy_bundle.policy_sha256 IS DISTINCT FROM decode(copy_bundle_doc->>'policy_sha256', 'hex')
                   OR copy_bundle.stream_count IS DISTINCT FROM (copy_bundle_doc->>'stream_count')::smallint
                   OR copy_bundle.committed_part_count IS DISTINCT FROM (copy_bundle_doc->>'committed_part_count')::bigint
                   OR copy_bundle.committed_record_count IS DISTINCT FROM (copy_bundle_doc->>'committed_record_count')::bigint THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_capture_incomplete' USING ERRCODE = 'P0001';
                END IF;
                SELECT count(*) INTO copy_def_streams
                FROM __SCHEMA__.custom_import_source_stream
                WHERE definition_revision_id = NEW.definition_revision_id
                  AND dataset_id = NEW.dataset_id
                  AND schema_revision_id = NEW.schema_revision_id;
                SELECT count(*) INTO copy_actual_captures
                FROM __SCHEMA__.custom_import_capture
                WHERE capture_bundle_id = NEW.capture_bundle_id
                  AND dataset_id = NEW.dataset_id
                  AND definition_revision_id = NEW.definition_revision_id
                  AND schema_revision_id = NEW.schema_revision_id
                  AND payload_contract = 'custom-import/parquet-parts/v2'
                  AND capture_state = 'sealed';
                SELECT EXISTS (
                    SELECT 1 FROM __SCHEMA__.custom_import_source_stream st
                    WHERE st.definition_revision_id = NEW.definition_revision_id
                      AND st.dataset_id = NEW.dataset_id
                      AND st.schema_revision_id = NEW.schema_revision_id
                      AND NOT EXISTS (
                          SELECT 1 FROM __SCHEMA__.custom_import_capture cap
                          WHERE cap.capture_bundle_id = NEW.capture_bundle_id
                            AND cap.dataset_id = NEW.dataset_id
                            AND cap.definition_revision_id = NEW.definition_revision_id
                            AND cap.schema_revision_id = NEW.schema_revision_id
                            AND cap.stream_slot = st.stream_slot
                      )
                    UNION ALL
                    SELECT 1 FROM __SCHEMA__.custom_import_capture cap
                    WHERE cap.capture_bundle_id = NEW.capture_bundle_id
                      AND cap.dataset_id = NEW.dataset_id
                      AND cap.definition_revision_id = NEW.definition_revision_id
                      AND cap.schema_revision_id = NEW.schema_revision_id
                      AND NOT EXISTS (
                          SELECT 1 FROM __SCHEMA__.custom_import_source_stream st
                          WHERE st.definition_revision_id = NEW.definition_revision_id
                            AND st.dataset_id = NEW.dataset_id
                            AND st.schema_revision_id = NEW.schema_revision_id
                            AND st.stream_slot = cap.stream_slot
                      )
                ) INTO copy_stream_mismatch;
                SELECT (
                    jsonb_array_length(copy_doc->'captures') <> copy_bundle.stream_count
                    OR EXISTS (
                        SELECT 1 FROM __SCHEMA__.custom_import_capture cap
                        WHERE cap.capture_bundle_id = NEW.capture_bundle_id
                          AND cap.dataset_id = NEW.dataset_id
                          AND cap.definition_revision_id = NEW.definition_revision_id
                          AND cap.schema_revision_id = NEW.schema_revision_id
                          AND NOT EXISTS (
                              SELECT 1 FROM jsonb_array_elements(copy_doc->'captures') elem
                              WHERE (elem->>'capture_bundle_id')::bigint = cap.capture_bundle_id
                                AND (elem->>'stream_slot')::smallint = cap.stream_slot
                                AND decode(elem->>'manifest_sha256', 'hex') = cap.manifest_sha256
                                AND decode(elem->>'payload_set_sha256', 'hex') = cap.payload_set_sha256
                                AND decode(elem->>'manifest_set_sha256', 'hex') = cap.manifest_set_sha256
                                AND (elem->>'committed_part_count')::bigint = cap.committed_part_count
                                AND (elem->>'committed_record_count')::bigint = cap.committed_record_count
                          )
                    )
                ) INTO copy_capture_mismatch;
                IF copy_bundle.stream_count <> copy_def_streams
                   OR copy_bundle.stream_count <> copy_actual_captures
                   OR copy_stream_mismatch
                   OR copy_capture_mismatch THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_capture_incomplete' USING ERRCODE = 'P0001';
                END IF;
                copy_bundle_rec := '{"manifest_sha256":"' || encode(copy_bundle.manifest_sha256, 'hex')
                    || '","stream_count":' || copy_bundle.stream_count::text || '}';
                copy_source_payload := convert_to('custom-import/v1', 'UTF8') || decode('00', 'hex')
                    || convert_to('source-bundle/v1', 'UTF8') || decode('00', 'hex')
                    || convert_to('bundle', 'UTF8') || decode('00', 'hex')
                    || int8send(octet_length(copy_bundle_rec)::bigint)
                    || convert_to(copy_bundle_rec, 'UTF8');
                FOR copy_cap_rec IN
                    SELECT byte_count, content_sha256, manifest_sha256, stream_slot
                    FROM __SCHEMA__.custom_import_capture
                    WHERE capture_bundle_id = NEW.capture_bundle_id
                      AND dataset_id = NEW.dataset_id
                      AND definition_revision_id = NEW.definition_revision_id
                      AND schema_revision_id = NEW.schema_revision_id
                    ORDER BY stream_slot
                LOOP
                    copy_cap_json := '{"byte_count":' || copy_cap_rec.byte_count::text
                        || ',"content_sha256":"' || encode(copy_cap_rec.content_sha256, 'hex')
                        || '","manifest_sha256":"' || encode(copy_cap_rec.manifest_sha256, 'hex')
                        || '","stream_slot":' || copy_cap_rec.stream_slot::text || '}';
                    copy_source_payload := copy_source_payload
                        || convert_to('capture', 'UTF8') || decode('00', 'hex')
                        || int8send(octet_length(copy_cap_json)::bigint)
                        || convert_to(copy_cap_json, 'UTF8');
                END LOOP;
                IF NEW.source_bundle_sha256 IS DISTINCT FROM sha256(copy_source_payload) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_generation_mismatch' USING ERRCODE = 'P0001';
                END IF;
                RETURN NEW;
            END;
        END IF;
        -- custom-import-edition-copy/v1 end
