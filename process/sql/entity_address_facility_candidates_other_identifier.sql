        SELECT
            target.location_key,
            target.address_key,
            target.facility_anchor_id,
            target.facility_type,
            target.entity_name,
            target.first_line,
            target.city_name,
            target.state_name,
            target.postal_code,
            target.telephone_number,
            oi.npi::bigint AS candidate_npi,
            CASE
                WHEN target.facility_type = 'Hospital' THEN 'hospital_nppes_other_identifier'
                ELSE 'fqhc_nppes_other_identifier'
            END::varchar AS candidate_method,
            CASE WHEN target.facility_type = 'Hospital' THEN 12 ELSE 15 END::int AS candidate_priority,
            0.96::double precision AS match_confidence,
            jsonb_build_object(
                'source', 'npi_other_identifier',
                'other_provider_identifier', oi.other_provider_identifier,
                'matched_on', 'facility_id_or_ccn'
            ) AS evidence
          FROM target
          JOIN {{DB_SCHEMA}}.npi_other_identifier AS oi
            ON oi.npi IS NOT NULL
           AND regexp_replace(COALESCE(oi.other_provider_identifier, ''), '[^A-Za-z0-9]', '', 'g')
               = regexp_replace(
                    COALESCE(NULLIF(target.medicare_ccn, ''), target.facility_anchor_id, ''),
                    '[^A-Za-z0-9]',
                    '',
                    'g'
                 )
           AND (
                UPPER(COALESCE(oi.other_provider_identifier_state, '')) = UPPER(COALESCE(target.state_name, ''))
                OR COALESCE(oi.other_provider_identifier_state, '') = ''
           )
