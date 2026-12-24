# LEAN-07 (P2) — SQLite journal bloat and stale backup inventory

**Priority:** P2
**Area:** Storage / retention / ops hygiene
**Status:** open

## 1. Evidence

- `/opt/velox/current/.velox/data/velox.db` = **8.9 GB** live.
- `job_events`: **1,331,878** rows, 2,730 jobs → **488 events/job**.
- Backup inventory in the same directory (never reaped by anything running):
  - `velox.db.pre-metrics-20260822T134356Z` 526 MB
  - `velox.db.pre-asset-token-recovery.*` 416 MB × 2
  - `velox.db.bak-20261107T093449Z.zst` 221 MB
  - several `velox.db.bak-20261219-*` shm/wal/backup files.
- Retention configured: `VELOX_RETENTION_JOB_EVENTS_DAYS=30`,
  `VELOX_ARTIFACT_READY_DAYS=0`, `VELOX_QUARANTINE_GC_DAYS=7`.
- Existing tools:
  - `SQLiteStore.PruneJobEvents(ctx, days, batchSize)`
    (`DataServer/internal/store/sqlite_queue.go:104`) is called from
    `DataServer/cmd/server/bootstrap_supervisor.go:447` (daily loop, batch
    5000).
  - `scripts/ops/prune-db-backups.sh` exists (dry-run by default) but is not
    scheduled (no cron/systemd timer found on this host).

The bloat is caused by LEAN-04 (event amplification) and by the retention
window being applied to an already-amplified stream.

## 2. Root cause (5 Whys)

1. Why is the DB 8.9 GB? Millions of prefetch events accrue for 30 days.
2. Why so many events? LEAN-04 (245 plan events/job) and worker re-apply
   events.
3. Why do old events remain? `PruneJobEvents` runs once per day with a 30-day
   retention; the write rate (hundreds of thousands/day) outpaces the prune.
4. Why do backups accumulate? `scripts/ops/prune-db-backups.sh` is manual; no
   timer installed; backups are created faster than they are deleted.
5. Why no alarm? No metric/Grafana panel on DB size or event count growth.

## 3. Structural fix

### 3.1 Fix the source first (LEAN-04)

Do not increase retention to hide amplification. After LEAN-04 lands, measure
the event rate.

### 3.2 `DataServer/internal/store/sqlite_queue.go`

- `PruneJobEvents`: support a `days` per-event-class policy:
  - `prefetch.*` → **7 days** (no operational value after the job terminal);
  - `lease.*` → 14 days;
  - `job_*` / terminal events → keep `VELOX_RETENTION_JOB_EVENTS_DAYS` (30).
  Add `PrunePrefetchEvents(ctx, days, batchSize)`:
  ```sql
  DELETE FROM job_events WHERE rowid IN (
    SELECT rowid FROM job_events
    WHERE event LIKE 'prefetch.%' AND timestamp < ?
    LIMIT ?
  )
  ```
- Add `IncrementalVacuum` call after large prunes or rely on auto_vacuum:
  check `PRAGMA auto_vacuum` (if 0, schedule one-time `VACUUM` in a maintenance
  window).

### 3.3 `DataServer/cmd/server/bootstrap_supervisor.go`

- Run the prune every 6 hours (not only daily) with batch 10,000 and a
  context timeout.
- Run `PrunePrefetchEvents(ctx, 7, 10000)` in the same loop.
- Log a single summary line: `[RETENTION] pruned_prefetch=… pruned_job_events=…
  db_size_bytes=…`.

### 3.4 New migration `145_job_events_indexes.sql`

```sql
CREATE INDEX IF NOT EXISTS idx_job_events_timestamp ON job_events(timestamp);
CREATE INDEX IF NOT EXISTS idx_job_events_job_event ON job_events(job_id, event);
```
(check existing indexes with `PRAGMA index_list(job_events)` before writing;
only add missing ones). Without an index on `timestamp`, `PruneJobEvents`
scans the full table.

### 3.5 Backup retention automation

Install a systemd timer on Master 51:
`deploy/systemd/velox-db-backup-prune.service` and `.timer` running
`scripts/ops/prune-db-backups.sh /opt/velox/current/.velox/data --apply`
daily with `VELOX_DB_BACKUP_KEEP_LAST=3`,
`VELOX_DB_BACKUP_RETENTION_DAYS=14`. Extend the script to also remove
orphaned `*.bak-*-shm` and `*.bak-*-wal` sidecars when the base file is gone
(it currently matches `velox.db.bak-` prefixes; add `-shm`/`-wal` pairing
rule).

### 3.6 Metrics

`DataServer/internal/metrics/collector_storage.go` (new or extend existing):
- `velox_db_size_bytes{db="velox"}`
- `velox_job_events_rows`
- `velox_job_events_per_job` gauge (derived from recent jobs)

Add a Grafana panel and alert if `velox_db_size_bytes > 4 GB` or growth >
500 MB/day.

## 4. Tests

- `sqlite_queue_test.go`: insert 100 `prefetch.*` events older than 7 days and
  100 `job_*` events older than 30 days; `PrunePrefetchEvents` deletes only
  the first set.
- Migration 145 test with `PRAGMA index_list`.
- `prune-db-backups.sh` test fixture: dry-run vs `--apply`, sidecar pairing.

## 5. Acceptance criteria

- [ ] DB steady state ≤ 2 GB after one prune cycle on production (take a
      backup first).
- [ ] Prefetch events older than 7 days are gone.
- [ ] No backup file older than 14 days (beyond the last 3 kept) remains on
      disk.
- [ ] Timer units installed and `systemctl list-timers` shows them.

## 6. KPI

- DB size 8.9 GB → ≤ 2 GB.
- Backup directory size: from ~2 GB stale → ≤ retained set.
- Prune runtime < 2 minutes; no user-visible latency during prune.
