            -- custom-import-edition-copy/v1 begin
            IF EXISTS (
                SELECT 1 FROM ONLY __COPY_SCHEMA__.input
                WHERE tx = pg_catalog.pg_current_xact_id_if_assigned()
            ) THEN
                DECLARE
                    copy_doc jsonb;
                    copy_matches integer;
                    copy_item jsonb;
                    copy_exec __SCHEMA__.custom_import_execution%ROWTYPE;
                    copy_binding_sha bytea;
                    copy_stream_id text;
                    copy_expected_streams jsonb;
                    copy_declared_streams bigint;
                    copy_slot_mismatch boolean;
                    copy_part_sum bigint;
                    copy_byte_sum bigint;
                    copy_decoded_sum bigint;
                    copy_arrow_sum bigint;
                    copy_record_sum bigint;
                    copy_manifest_sum bigint;
                BEGIN
                    IF current_setting('transaction_isolation') <> 'read committed' THEN
                        RAISE EXCEPTION 'custom_import_finality_requires_read_committed' USING ERRCODE = 'P0001';
                    END IF;
                    IF NEW.payload_contract IS DISTINCT FROM 'custom-import/parquet-parts/v2'
                       OR NEW.capture_state IS DISTINCT FROM 'sealed' THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_capture_invalid' USING ERRCODE = 'P0001';
                    END IF;
                    PERFORM 1 FROM __SCHEMA__.custom_import_dataset WHERE dataset_id = NEW.dataset_id FOR UPDATE;
                    IF NOT FOUND THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_dataset_missing' USING ERRCODE = 'P0001';
                    END IF;
                    SELECT count(*), (array_agg(expected))[1]
                    INTO copy_matches, copy_doc
                    FROM ONLY __COPY_SCHEMA__.input
                    WHERE tx = pg_catalog.pg_current_xact_id_if_assigned()
                      AND (expected->'capture_bundle'->>'capture_bundle_id')::bigint = NEW.capture_bundle_id;
                    IF copy_matches <> 1 OR copy_doc->>'contract' IS DISTINCT FROM 'custom-import-edition-copy/v1'
                       OR jsonb_typeof(copy_doc->'capture_bundle') <> 'object'
                       OR jsonb_typeof(copy_doc->'captures') <> 'array' THEN
                        RAISE EXCEPTION 'custom_import_edition_copy_bundle_mismatch' USING ERRCODE = 'P0001';
                    END IF;
                    IF TG_RELID = '__SCHEMA__."custom_import_capture_bundle"'::regclass THEN
                        copy_item := copy_doc->'capture_bundle';
                        IF NEW.capture_bundle_id IS DISTINCT FROM (copy_item->>'capture_bundle_id')::bigint
                           OR NEW.dataset_id IS DISTINCT FROM (copy_item->>'dataset_id')::bigint
                           OR NEW.definition_revision_id IS DISTINCT FROM (copy_item->>'definition_revision_id')::bigint
                           OR NEW.schema_revision_id IS DISTINCT FROM (copy_item->>'schema_revision_id')::bigint
                           OR NEW.snapshot_token IS DISTINCT FROM (copy_item->>'snapshot_token')
                           OR NEW.snapshot_token_sha256 IS DISTINCT FROM decode(copy_item->>'snapshot_token_sha256', 'hex')
                           OR NEW.canonical_manifest IS DISTINCT FROM (copy_item->>'canonical_manifest')
                           OR NEW.manifest_sha256 IS DISTINCT FROM decode(copy_item->>'manifest_sha256', 'hex')
                           OR NEW.stream_count IS DISTINCT FROM (copy_item->>'stream_count')::smallint
                           OR NEW.sealed_at IS DISTINCT FROM (copy_item->>'sealed_at')::timestamptz
                           OR NEW.payload_contract IS DISTINCT FROM (copy_item->>'payload_contract')
                           OR NEW.capture_state IS DISTINCT FROM (copy_item->>'capture_state')
                           OR NEW.producing_execution_id IS DISTINCT FROM (copy_item->>'producing_execution_id')::bigint
                           OR NEW.producing_fence IS DISTINCT FROM (copy_item->>'producing_fence')::bigint
                           OR NEW.producing_token_sha256 IS DISTINCT FROM decode(copy_item->>'producing_token_sha256', 'hex')
                           OR NEW.request_identity_sha256 IS DISTINCT FROM decode(copy_item->>'request_identity_sha256', 'hex')
                           OR NEW.source_binding_revision_id IS DISTINCT FROM (copy_item->>'source_binding_revision_id')::bigint
                           OR NEW.source_binding_sha256 IS DISTINCT FROM decode(copy_item->>'source_binding_sha256', 'hex')
                           OR NEW.source_request_sha256 IS DISTINCT FROM decode(copy_item->>'source_request_sha256', 'hex')
                           OR NEW.statement_sha256 IS DISTINCT FROM decode(copy_item->>'statement_sha256', 'hex')
                           OR NEW.canonical_policy IS DISTINCT FROM (copy_item->>'canonical_policy')
                           OR NEW.policy_sha256 IS DISTINCT FROM decode(copy_item->>'policy_sha256', 'hex')
                           OR NEW.acquisition_started_at IS DISTINCT FROM (copy_item->>'acquisition_started_at')::timestamptz
                           OR NEW.acquisition_deadline_at IS DISTINCT FROM (copy_item->>'acquisition_deadline_at')::timestamptz
                           OR NEW.committed_part_count IS DISTINCT FROM (copy_item->>'committed_part_count')::bigint
                           OR NEW.committed_byte_count IS DISTINCT FROM (copy_item->>'committed_byte_count')::bigint
                           OR NEW.committed_decoded_byte_count IS DISTINCT FROM (copy_item->>'committed_decoded_byte_count')::bigint
                           OR NEW.committed_arrow_byte_count IS DISTINCT FROM (copy_item->>'committed_arrow_byte_count')::bigint
                           OR NEW.committed_record_count IS DISTINCT FROM (copy_item->>'committed_record_count')::bigint
                           OR NEW.committed_manifest_byte_count IS DISTINCT FROM (copy_item->>'committed_manifest_byte_count')::bigint THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_bundle_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        policy := __SCHEMA__."validate_custom_import_segmented_policy"(NEW.canonical_policy, NEW.policy_sha256);
                        IF NEW.snapshot_token_sha256 IS DISTINCT FROM sha256(convert_to(NEW.snapshot_token, 'UTF8'))
                           OR NEW.sealed_at IS NULL OR NEW.acquisition_started_at IS NULL OR NEW.acquisition_deadline_at IS NULL
                           OR NEW.canonical_manifest IS NULL OR octet_length(NEW.canonical_manifest) NOT BETWEEN 2 AND 2097152
                           OR NEW.manifest_sha256 IS DISTINCT FROM sha256(convert_to(NEW.canonical_manifest, 'UTF8')) THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_bundle_invalid' USING ERRCODE = 'P0001';
                        END IF;
                        receipt := NEW.canonical_manifest::jsonb;
                        IF NEW.canonical_manifest IS DISTINCT FROM __SCHEMA__."canonical_custom_import_capture_json"(NEW.canonical_manifest::json)
                           OR receipt->>'contract_version' IS DISTINCT FROM 'custom-import/parquet-parts/v2'
                           OR receipt->>'policy_sha256' IS DISTINCT FROM encode(NEW.policy_sha256, 'hex')
                           OR receipt->>'source_request_sha256' IS DISTINCT FROM encode(NEW.source_request_sha256, 'hex')
                           OR receipt->>'statement_sha256' IS DISTINCT FROM encode(NEW.statement_sha256, 'hex')
                           OR (NEW.source_binding_sha256 IS NOT NULL AND receipt->>'source_binding_sha256' IS DISTINCT FROM encode(NEW.source_binding_sha256, 'hex'))
                           OR (NEW.source_binding_sha256 IS NULL AND receipt ? 'source_binding_sha256') THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_bundle_receipt_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        IF EXISTS (
                            SELECT 1 FROM json_each(NEW.canonical_manifest::json) item
                            WHERE item.key IN ('part_count','byte_count','decoded_byte_count','arrow_byte_count','record_count','manifest_byte_count','stream_count')
                              AND item.value::text !~ '^(0|[1-9][0-9]*)$'
                        ) THEN
                            RAISE EXCEPTION 'custom_import_segmented_receipt_integer_required' USING ERRCODE = 'P0001';
                        END IF;
                        SELECT * INTO copy_exec FROM __SCHEMA__.custom_import_execution
                        WHERE execution_id = NEW.producing_execution_id FOR UPDATE;
                        IF copy_exec.execution_id IS NULL OR copy_exec.state IS DISTINCT FROM 'completed'
                           OR copy_exec.dataset_id IS DISTINCT FROM NEW.dataset_id
                           OR copy_exec.definition_revision_id IS DISTINCT FROM NEW.definition_revision_id
                           OR copy_exec.schema_revision_id IS DISTINCT FROM NEW.schema_revision_id
                           OR copy_exec.request_identity_sha256 IS DISTINCT FROM NEW.request_identity_sha256
                           OR copy_exec.source_binding_revision_id IS DISTINCT FROM NEW.source_binding_revision_id
                           OR (copy_exec.capture_bundle_id IS NOT NULL AND copy_exec.capture_bundle_id IS DISTINCT FROM NEW.capture_bundle_id) THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_execution_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        IF EXISTS (SELECT 1 FROM __SCHEMA__.custom_import_lease WHERE execution_id = NEW.producing_execution_id)
                           OR EXISTS (SELECT 1 FROM __SCHEMA__.custom_import_build_attempt WHERE execution_id = NEW.producing_execution_id AND producing_fence = NEW.producing_fence) THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_authority_conflict' USING ERRCODE = 'P0001';
                        END IF;
                        IF NEW.source_binding_revision_id IS NOT NULL THEN
                            SELECT binding_sha256 INTO copy_binding_sha
                            FROM __SCHEMA__.custom_import_source_binding_revision
                            WHERE source_binding_revision_id = NEW.source_binding_revision_id
                              AND dataset_id = NEW.dataset_id
                              AND definition_revision_id = NEW.definition_revision_id
                              AND schema_revision_id = NEW.schema_revision_id;
                            IF copy_binding_sha IS NULL OR copy_binding_sha IS DISTINCT FROM NEW.source_binding_sha256 THEN
                                RAISE EXCEPTION 'custom_import_segmented_source_binding_mismatch' USING ERRCODE = 'P0001';
                            END IF;
                        ELSIF NEW.source_binding_sha256 IS NOT NULL THEN
                            RAISE EXCEPTION 'custom_import_segmented_source_binding_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        SELECT count(*) INTO copy_declared_streams
                        FROM __SCHEMA__.custom_import_source_stream
                        WHERE definition_revision_id = NEW.definition_revision_id
                          AND dataset_id = NEW.dataset_id
                          AND schema_revision_id = NEW.schema_revision_id;
                        SELECT
                            count(*),
                            coalesce(sum((elem->>'committed_part_count')::bigint), 0),
                            coalesce(sum((elem->>'committed_byte_count')::bigint), 0),
                            coalesce(sum((elem->>'committed_decoded_byte_count')::bigint), 0),
                            coalesce(sum((elem->>'committed_arrow_byte_count')::bigint), 0),
                            coalesce(sum((elem->>'committed_record_count')::bigint), 0),
                            coalesce(sum((elem->>'committed_manifest_byte_count')::bigint), 0),
                            jsonb_agg(
                                jsonb_build_object(
                                    'stream_slot', (elem->>'stream_slot')::smallint,
                                    'manifest_sha256', elem->>'manifest_sha256'
                                ) ORDER BY (elem->>'stream_slot')::smallint
                            )
                        INTO count_streams, copy_part_sum, copy_byte_sum, copy_decoded_sum,
                             copy_arrow_sum, copy_record_sum, copy_manifest_sum, copy_expected_streams
                        FROM jsonb_array_elements(copy_doc->'captures') elem;
                        SELECT EXISTS (
                            SELECT 1 FROM __SCHEMA__.custom_import_source_stream st
                            WHERE st.definition_revision_id = NEW.definition_revision_id
                              AND st.dataset_id = NEW.dataset_id
                              AND st.schema_revision_id = NEW.schema_revision_id
                              AND NOT EXISTS (
                                  SELECT 1 FROM jsonb_array_elements(copy_doc->'captures') elem
                                  WHERE (elem->>'stream_slot')::smallint = st.stream_slot
                              )
                            UNION ALL
                            SELECT 1 FROM jsonb_array_elements(copy_doc->'captures') elem
                            WHERE NOT EXISTS (
                                SELECT 1 FROM __SCHEMA__.custom_import_source_stream st
                                WHERE st.definition_revision_id = NEW.definition_revision_id
                                  AND st.dataset_id = NEW.dataset_id
                                  AND st.schema_revision_id = NEW.schema_revision_id
                                  AND st.stream_slot = (elem->>'stream_slot')::smallint
                            )
                        ) INTO copy_slot_mismatch;
                        IF count_streams <> NEW.stream_count OR copy_declared_streams <> NEW.stream_count OR copy_slot_mismatch
                           OR NEW.committed_part_count <> copy_part_sum OR NEW.committed_byte_count <> copy_byte_sum
                           OR NEW.committed_decoded_byte_count <> copy_decoded_sum OR NEW.committed_arrow_byte_count <> copy_arrow_sum
                           OR NEW.committed_record_count <> copy_record_sum OR NEW.committed_manifest_byte_count <> copy_manifest_sum
                           OR receipt->'streams' IS DISTINCT FROM copy_expected_streams
                           OR __SCHEMA__."canonical_custom_import_capture_json"(NEW.canonical_manifest::json->'streams')
                              IS DISTINCT FROM __SCHEMA__."canonical_custom_import_capture_json"(copy_expected_streams::json)
                           OR receipt->'stream_count' IS DISTINCT FROM to_jsonb(NEW.stream_count)
                           OR receipt->'part_count' IS DISTINCT FROM to_jsonb(NEW.committed_part_count)
                           OR receipt->'byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_byte_count)
                           OR receipt->'decoded_byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_decoded_byte_count)
                           OR receipt->'arrow_byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_arrow_byte_count)
                           OR receipt->'record_count' IS DISTINCT FROM to_jsonb(NEW.committed_record_count)
                           OR receipt->'manifest_byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_manifest_byte_count) THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_bundle_receipt_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        RETURN NEW;
                    ELSE
                        SELECT * INTO target FROM __SCHEMA__.custom_import_capture_bundle
                        WHERE capture_bundle_id = NEW.capture_bundle_id FOR UPDATE;
                        IF target.capture_bundle_id IS NULL OR target.capture_state IS DISTINCT FROM 'sealed'
                           OR target.payload_contract IS DISTINCT FROM 'custom-import/parquet-parts/v2'
                           OR target.dataset_id IS DISTINCT FROM NEW.dataset_id
                           OR target.definition_revision_id IS DISTINCT FROM NEW.definition_revision_id
                           OR target.schema_revision_id IS DISTINCT FROM NEW.schema_revision_id THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_capture_bundle_missing' USING ERRCODE = 'P0001';
                        END IF;
                        SELECT count(*), (array_agg(elem))[1]
                        INTO copy_matches, copy_item
                        FROM jsonb_array_elements(copy_doc->'captures') elem
                        WHERE (elem->>'stream_slot')::smallint = NEW.stream_slot;
                        IF copy_matches <> 1
                           OR NEW.capture_bundle_id IS DISTINCT FROM (copy_item->>'capture_bundle_id')::bigint
                           OR NEW.dataset_id IS DISTINCT FROM (copy_item->>'dataset_id')::bigint
                           OR NEW.definition_revision_id IS DISTINCT FROM (copy_item->>'definition_revision_id')::bigint
                           OR NEW.schema_revision_id IS DISTINCT FROM (copy_item->>'schema_revision_id')::bigint
                           OR NEW.stream_slot IS DISTINCT FROM (copy_item->>'stream_slot')::smallint
                           OR NEW.content_sha256 IS DISTINCT FROM decode(copy_item->>'content_sha256', 'hex')
                           OR NEW.byte_count IS DISTINCT FROM (copy_item->>'byte_count')::bigint
                           OR NEW.canonical_manifest IS DISTINCT FROM (copy_item->>'canonical_manifest')
                           OR NEW.manifest_sha256 IS DISTINCT FROM decode(copy_item->>'manifest_sha256', 'hex')
                           OR NEW.payload_contract IS DISTINCT FROM (copy_item->>'payload_contract')
                           OR NEW.payload_part_count IS DISTINCT FROM (copy_item->>'payload_part_count')::integer
                           OR NEW.payload_set_sha256 IS DISTINCT FROM decode(copy_item->>'payload_set_sha256', 'hex')
                           OR NEW.sealed_at IS DISTINCT FROM (copy_item->>'sealed_at')::timestamptz
                           OR NEW.capture_state IS DISTINCT FROM (copy_item->>'capture_state')
                           OR NEW.eof_at IS DISTINCT FROM (copy_item->>'eof_at')::timestamptz
                           OR NEW.manifest_set_sha256 IS DISTINCT FROM decode(copy_item->>'manifest_set_sha256', 'hex')
                           OR NEW.committed_part_count IS DISTINCT FROM (copy_item->>'committed_part_count')::bigint
                           OR NEW.committed_byte_count IS DISTINCT FROM (copy_item->>'committed_byte_count')::bigint
                           OR NEW.committed_decoded_byte_count IS DISTINCT FROM (copy_item->>'committed_decoded_byte_count')::bigint
                           OR NEW.committed_arrow_byte_count IS DISTINCT FROM (copy_item->>'committed_arrow_byte_count')::bigint
                           OR NEW.committed_record_count IS DISTINCT FROM (copy_item->>'committed_record_count')::bigint
                           OR NEW.committed_manifest_byte_count IS DISTINCT FROM (copy_item->>'committed_manifest_byte_count')::bigint THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_capture_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        IF NEW.eof_at IS NULL OR NEW.sealed_at IS NULL OR NEW.committed_part_count NOT BETWEEN 1 AND 131072
                           OR NEW.byte_count IS DISTINCT FROM NEW.committed_byte_count
                           OR NEW.payload_part_count IS DISTINCT FROM NEW.committed_part_count
                           OR NEW.content_sha256 IS DISTINCT FROM NEW.payload_set_sha256
                           OR NEW.canonical_manifest IS NULL OR octet_length(NEW.canonical_manifest) NOT BETWEEN 2 AND 2097152
                           OR NEW.manifest_sha256 IS DISTINCT FROM sha256(convert_to(NEW.canonical_manifest, 'UTF8')) THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_capture_invalid' USING ERRCODE = 'P0001';
                        END IF;
                        receipt := NEW.canonical_manifest::jsonb;
                        IF EXISTS (
                            SELECT 1 FROM json_each(NEW.canonical_manifest::json) item
                            WHERE item.key IN ('part_count','byte_count','decoded_byte_count','arrow_byte_count','record_count','manifest_byte_count','stream_slot')
                              AND item.value::text !~ '^(0|[1-9][0-9]*)$'
                        ) THEN
                            RAISE EXCEPTION 'custom_import_segmented_receipt_integer_required' USING ERRCODE = 'P0001';
                        END IF;
                        SELECT st.stream_id INTO copy_stream_id
                        FROM __SCHEMA__.custom_import_source_stream st
                        WHERE st.definition_revision_id = NEW.definition_revision_id
                          AND st.dataset_id = NEW.dataset_id
                          AND st.schema_revision_id = NEW.schema_revision_id
                          AND st.stream_slot = NEW.stream_slot;
                        IF copy_stream_id IS NULL THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_capture_receipt_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        IF NEW.canonical_manifest IS DISTINCT FROM __SCHEMA__."canonical_custom_import_capture_json"(NEW.canonical_manifest::json)
                           OR receipt->>'contract_version' IS DISTINCT FROM 'custom-import/parquet-parts/v2'
                           OR receipt->>'stream_id' IS DISTINCT FROM copy_stream_id
                           OR receipt->>'source_snapshot_token' IS DISTINCT FROM target.snapshot_token
                           OR receipt->>'source_request_sha256' IS DISTINCT FROM encode(target.source_request_sha256, 'hex')
                           OR receipt->>'statement_sha256' IS DISTINCT FROM encode(target.statement_sha256, 'hex')
                           OR (target.source_binding_sha256 IS NOT NULL AND receipt->>'source_binding_sha256' IS DISTINCT FROM encode(target.source_binding_sha256, 'hex'))
                           OR (target.source_binding_sha256 IS NULL AND receipt ? 'source_binding_sha256')
                           OR receipt->'part_count' IS DISTINCT FROM to_jsonb(NEW.committed_part_count)
                           OR receipt->'byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_byte_count)
                           OR receipt->'decoded_byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_decoded_byte_count)
                           OR receipt->'arrow_byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_arrow_byte_count)
                           OR receipt->'record_count' IS DISTINCT FROM to_jsonb(NEW.committed_record_count)
                           OR receipt->'manifest_byte_count' IS DISTINCT FROM to_jsonb(NEW.committed_manifest_byte_count)
                           OR receipt->>'payload_set_sha256' IS DISTINCT FROM encode(NEW.payload_set_sha256, 'hex')
                           OR receipt->>'manifest_set_sha256' IS DISTINCT FROM encode(NEW.manifest_set_sha256, 'hex')
                           OR receipt->>'policy_sha256' IS DISTINCT FROM encode(target.policy_sha256, 'hex') THEN
                            RAISE EXCEPTION 'custom_import_edition_copy_capture_receipt_mismatch' USING ERRCODE = 'P0001';
                        END IF;
                        RETURN NEW;
                    END IF;
                END;
            END IF;
            -- custom-import-edition-copy/v1 end
