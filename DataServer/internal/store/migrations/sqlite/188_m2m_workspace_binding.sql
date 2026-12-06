-- Bind scoped channel-discovery credentials to exactly one workspace.
-- Existing M2M keys remain unbound (NULL) and keep their current behavior;
-- social.channels.read keys are required to carry a workspace_id.
ALTER TABLE m2m_api_keys ADD COLUMN workspace_id INTEGER NULL;

CREATE INDEX idx_m2m_api_keys_workspace ON m2m_api_keys(workspace_id)
    WHERE workspace_id IS NOT NULL;
