CREATE TABLE direct_social_publications (
    publication_id TEXT PRIMARY KEY,
    workspace_id INTEGER NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(workspace_id, idempotency_key)
);

CREATE INDEX idx_direct_social_publications_workspace_updated
    ON direct_social_publications(workspace_id, updated_at DESC);
