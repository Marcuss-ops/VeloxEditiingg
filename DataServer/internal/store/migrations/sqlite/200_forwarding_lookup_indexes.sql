CREATE INDEX IF NOT EXISTS idx_creator_forwardings_client_source
    ON creator_forwardings(external_client_id, source_job_id);

CREATE INDEX IF NOT EXISTS idx_creator_forwardings_client_correlation
    ON creator_forwardings(external_client_id,
        json_extract(NULLIF(payload_json, ''), '$.correlation_id'));
