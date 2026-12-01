-- These durable lifecycle facts have no dispatcher side effect. Keep them in
-- outbox_events for audit/retention queries, but do not leave them claimable
-- by a command dispatcher that correctly has no handler for them.
UPDATE outbox_events
SET status = 'PROCESSED',
    processed_at = COALESCE(NULLIF(processed_at, ''), created_at),
    locked_by = NULL,
    locked_until = NULL
WHERE event_type IN (
    'ARTIFACT_QUARANTINED',
    'commit_protocol.committed',
    'commit_protocol.expired'
)
  AND status IN ('PENDING', 'PROCESSING');
