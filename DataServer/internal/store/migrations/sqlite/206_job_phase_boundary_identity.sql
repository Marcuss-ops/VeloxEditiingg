ALTER TABLE job_phase_timings ADD COLUMN event_key TEXT NOT NULL DEFAULT '';
ALTER TABLE job_phase_timings ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE job_phase_timings ADD COLUMN missing_assets INTEGER NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX IF NOT EXISTS idx_job_phase_timings_event_key
    ON job_phase_timings(event_key)
    WHERE event_key <> '';
