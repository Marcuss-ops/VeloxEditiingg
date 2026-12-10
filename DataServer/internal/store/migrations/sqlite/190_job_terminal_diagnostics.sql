-- Persist terminal diagnostics needed by the M2M polling contract.
ALTER TABLE jobs ADD COLUMN error_code TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN cancel_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN cancel_source TEXT NOT NULL DEFAULT '';
