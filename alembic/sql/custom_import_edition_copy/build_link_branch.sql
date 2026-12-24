        -- custom-import-edition-copy/v1 begin
        IF TG_TABLE_NAME='custom_import_generation' THEN
            IF EXISTS(SELECT 1 FROM __COPY_SCHEMA__.ready) THEN
                IF b.build_id IS NOT NULL
                   OR NOT EXISTS(
                       SELECT 1 FROM __COPY_SCHEMA__.ready r
                       WHERE r.generation_id=gen AND r.is_complete IS TRUE
                   )
                   OR EXISTS(
                       SELECT 1 FROM __COPY_SCHEMA__.ready r
                       WHERE r.is_complete IS NOT TRUE
                   ) THEN
                    RAISE EXCEPTION 'custom_import_edition_copy_incomplete' USING ERRCODE='P0001';
                END IF;
                RETURN NEW;
            END IF;
        END IF;
        -- custom-import-edition-copy/v1 end
