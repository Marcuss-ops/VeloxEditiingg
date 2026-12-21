CREATE TABLE IF NOT EXISTS job_phase_timings (
    timing_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id       TEXT NOT NULL,
    task_id      TEXT NOT NULL DEFAULT '',
    attempt_id   TEXT NOT NULL DEFAULT '',
    worker_id    TEXT NOT NULL DEFAULT '',
    run_id       TEXT NOT NULL DEFAULT '',
    phase        TEXT NOT NULL,
    duration_ms  INTEGER NOT NULL CHECK(duration_ms >= 0),
    outcome      TEXT NOT NULL DEFAULT 'ok',
    plan_sha256  TEXT NOT NULL DEFAULT '',
    recorded_at  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_job_phase_timings_job
    ON job_phase_timings(job_id, recorded_at DESC);
