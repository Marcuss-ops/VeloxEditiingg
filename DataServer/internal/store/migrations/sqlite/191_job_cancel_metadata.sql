-- Migration 191: cancellation timestamp.
--
-- 190_job_terminal_diagnostics already added cancel_reason and cancel_source.
-- This migration adds only the terminal timestamp that distinguishes a cancel
-- from a failure and lets the Producer stop polling without inferring it from
-- updated_at. The column is written by jobs.Writer.CancelWithReason.
ALTER TABLE jobs ADD COLUMN cancelled_at TEXT NOT NULL DEFAULT '';
