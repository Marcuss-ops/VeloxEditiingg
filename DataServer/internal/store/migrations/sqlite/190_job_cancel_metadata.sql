-- Migration 190: cancellation provenance.
--
-- A CANCELLED job used to expose only an empty error. The Producer could not
-- tell a lane-busy deferral from an asset-preparation failure, and completed_at
-- was not stamped by the cancel transaction. These columns are written by
-- jobs.Writer.CancelWithReason and read by GET /api/v1/jobs/:id.
ALTER TABLE jobs ADD COLUMN cancel_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN cancel_source TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN cancelled_at TEXT NOT NULL DEFAULT '';
