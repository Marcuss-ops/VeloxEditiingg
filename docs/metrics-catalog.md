# Velox Enterprise Metric Catalog

> **Owner:** video-engine  
> **Last updated:** 2026-11-10
> **Version:** Scorecard v2 (Steps 1–18)  
> **Cardinality discipline:** NEVER put `job_id`, `task_id`, `attempt_id`, `hash`, or `video_title` in a Prometheus label. Use SQL for those dimensions.

## Legend

| Column     | Meaning                                                      |
| ---------- | ------------------------------------------------------------ |
| **Type**   | `C` = Counter, `G` = Gauge, `H` = Histogram                 |
| **Ret.**   | Default Prometheus retention (TSDB). `90d` unless noted.     |
| **HC**     | High-cardinality? `Y` = unsafe for Prometheus, SQL only.     |
| **Sleep**  | `poll` = supervisor tick, `push` = worker report, `hb` = heartbeat |

---

## Dashboard observability contract

The operator surface is intentionally split into two planes:

| Dashboard | Prometheus panels (closed labels) | SQL detail source |
| --- | --- | --- |
| Attempt Explorer | phase p95/failure, render speed, active worker load | `observability-dashboards.sql` §1: event Gantt and immutable worker snapshot |
| Worker Ranking | engine phase p95, CPU, render speed and cache ratio | §2: worker success/render/cache ranking |
| Version Regression | phase p95 and failures by `executor_id`/`executor_version` | §3: `render_performance_daily` by cohort, Git SHA, engine, FFmpeg, image and config |
| Recoverable Time | observed phase p95, render factor and download throughput | §4: healthy cohort p25 baseline and `recoverable_ms_total` |
| Cold vs Warm Cache | cache requests/bytes and cache ratio | §5: `performance_benchmark_runs` for `gervais-final-v1` and `cold_cache`/`warm_cache` |
| Parallelism Efficiency | efficiency, speedup, overlap, idle gap and oversubscription | §6: `task_attempt_parallelism` and segment offsets |
| Quality vs Speed | render speed, FFmpeg speed and useful/failed compute | §7: ffprobe, duration, black-frame and audio-sync SQL dimensions |
| Waste | `waste_type`, outcome and class-level cost | §8: retry, wasted CPU/download/cost and exact attempt attribution |
| Job Queue & E2E Latency | `velox_jobs_pending`/`running`, oldest pending age, e2e p95 by `phase`, dispatch-wait p95, prefetch failures by `reason` | — (Prometheus-only; per-job drill-down: `scripts/operator/job-latency-report.sh` + `fleetctl job inspect --waterfall`) |

Prometheus labels used by these dashboards are limited to the closed set
`executor_id`, `executor_version`, `worker_class`, `worker_id`, `phase`,
`status`, `source_type`, `result`, `outcome` and `waste_type` (plus the
standard histogram `le` label). `job_id`, `task_id`, `attempt_id`, hashes,
asset IDs, templates and free-form messages remain SQL-only. The canonical
Grafana JSON lives in `dashboards/`; the corresponding SQL is
`prometheus/observability-dashboards.sql`.

### Operational isolation metrics

The delivery/SQLite isolation benchmark consumes the following bounded-label
families from `/metrics`; they are runtime-wide counters/histograms, not
per-job labels. Per-job delivery timing and cache totals come from
`fleetctl job inspect --json`.

| Family | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `velox_delivery_queue_ms` | H | `provider` | time from the current delivery queue timestamp to claim processing |
| `velox_delivery_upload_ms` / `velox_delivery_total_ms` | H | `provider`, `status` | provider phase and end-to-end delivery durations |
| `velox_delivery_retry_count` / `velox_delivery_timeout_count` | C | `provider` | scheduled retries and classified timeout failures |
| `velox_delivery_bytes_uploaded` / `velox_delivery_upload_mbps` | C/H | `provider` | successful artifact bytes and throughput |
| `velox_db_write_wait_ms` / `velox_db_transaction_ms` | H | none | transaction acquisition and total transaction duration |
| `velox_db_busy_count` / `velox_db_busy_timeout_count` / `velox_db_retry_count` | C | none | surfaced SQLite lock errors, timeout-classified locks and retries |
| `velox_db_write_operations` / `velox_db_read_operations` | C | none | instrumented store operation counts |
| `velox_db_longest_transaction_ms` | G | none | maximum observed transaction duration since process start |
| `velox_cache_lookups_total` / `velox_cache_hits_total` / `velox_cache_misses_total` | C | `result` or none | cache accounting with `lookups = hits + misses` |
| `velox_cache_downloads_total` / `velox_cache_download_bytes_total` | C | none | attempt-scoped asset download count/bytes (Phase A1.5 CacheResolver) |
| `velox_assembly_prefetch_cache_hits_total` | C | `label=total` | warm-assembly prefetch assets served from the verified SHA256 cache |
| `velox_assembly_prefetch_download_bytes_total` | C | `label=total` | bytes downloaded before the execution lease for warm assembly |
| `velox_assembly_prefetch_ms` | H | `label=total` | per-asset warm prefetch latency in milliseconds |
| `velox_assembly_assets_ready_at_execution` / `velox_assembly_assets_missing_at_execution` | G | `label=total` | verified assets available/missing when execution starts; missing target is zero |
| `velox_assembly_execution_download_ms` | H | `label=total` | residual download duration on the execution critical path; fast-path target is zero |
| `velox_normalized_source_cache_hits_total` / `velox_normalized_source_cache_misses_total` | C | `label=total` | timestamp windows served by, or missing, the cached whole-source normalization |
| `velox_normalized_source_encodes_total` | C | `label=total` | whole-source normalizations actually encoded after a cache miss; `misses - encodes` is the cache/fallback gap |
| `velox_keyframe_index_hits_total` / `velox_keyframe_index_misses_total` | C | none | persisted per-source keyframe/probe index outcomes; no source hash or path is a label |
| `velox_unique_assets_requested` / `velox_cache_invariant_violations_total` | G/C | none | latest unique-asset snapshot and rejected accounting mismatches |
| `velox_prefetch_jobs_total` | C | `worker_id`, `outcome` | worker prefetch lifecycle milestones (`received`, `applied`, `failed`) |
| `velox_prefetch_bytes_total` | C | `worker_id`, `origin` | bytes observed for `prefetch`, `warm_cache` or `runtime_download` |
| `velox_prefetch_failures_total` | C | `worker_id`, `reason` | bounded prefetch failure classification: `download` \| `cache` \| `lease` \| `plan` \| `protocol` \| `not_found` (ENOENT / missing cached asset) \| `unknown` |
| `pipeline_intake_rejections_total` | C | `category` | rejected intake requests by bounded category (`bad_request`, `invalid_assets`, `invalid_plan_range`, `dependency_unavailable`, `conflict`, `rate_limited`, `request_validation`, `other`); never labels client/job/asset IDs |
| `velox_prefetch_duration_seconds` | H | `worker_id` | asset download-start to ready latency |
| `velox_prefetch_cache_events_total` | C | `worker_id`, `origin`, `result` | per-asset prefetch hit/miss evidence |

`db_write_wait_ms` measures time to acquire a `database/sql` transaction
connection; SQLite lock wait inside a deferred transaction is reflected in
transaction duration and busy/timeout counters.

### Derived gauge units

The collector stores ratio gauges as integer micro-units to preserve
precision: `velox_render_factor` and `velox_cache_hit_ratio` are divided by
`1e6` in panels. Parallelism ratios (`velox_taskrunner_*_ratio` and
`velox_resource_cpu_oversubscription_ratio`) are stored at `1e3` and divided
by `1e3`. Cost gauges are micro-EUR and are divided by `1e6`.

## A. Job-Level Metrics

| #  | Metric Name                                | Type | Description                                           | Unit      | Labels                          | DB Source                                 | Ret. | HC |
| -- | ------------------------------------------ | ---- | ----------------------------------------------------- | --------- | ------------------------------- | ----------------------------------------- | ---- | -- |
| 1  | `velox_project_render_speed_ratio`         | G    | Media duration / wall clock (>1 = faster than realtime) | ratio   | `executor_id`, `worker_class`  | `task_attempt_metrics.media_duration_seconds / wall_clock_seconds` | 90d  | N  |
| 2  | `velox_compute_seconds_total`              | C    | CPU seconds classified by terminal outcome           | seconds   | `outcome`                       | `task_attempt_metrics.cpu_time_ms / 1000` (conversion fixed 2026-09-28 — it used to record raw ms, 1000× high) | 90d  | N  |
| 3  | `velox_compute_failure_reasons_total`      | C    | Failed attempts by reason code                       | count     | `reason`                        | `task_attempts.error_code`                | 90d  | N  |
| 4  | `velox_error_classification_total`         | C    | Errors by canonical code × component × phase         | count     | `error_code`, `component`, `phase` | `task_attempt_metrics.error_component, error_phase, error_retryable` (populated by supervisor tick) | 90d | N |

---

## B. Attempt-Level Timing & Phase Metrics

| #  | Metric Name                                | Type | Description                                           | Unit      | Labels                              | DB Source                                           | Ret. | HC |
| -- | ------------------------------------------ | ---- | ----------------------------------------------------- | --------- | ----------------------------------- | --------------------------------------------------- | ---- | -- |
| 5  | `velox_task_phase_duration_seconds`        | H    | Per-phase duration for canonical rendering phases     | seconds   | `executor_id`, `executor_version`, `worker_class`, `phase`, `status` | `task_phase_timings` (legacy) / `task_phase_timings.duration_ms/1000` (detailed) | 90d | N |
| 6  | `velox_engine_phase_duration_seconds`      | H    | C++ engine + Go pipeline per-phase duration           | seconds   | `executor_id`, `worker_id`, `phase`, `status` | `task_phase_timings` detailed rows, fallback `task_attempt_metrics.pipeline_*_ms, engine_*_ms` | 90d | N |
| 7  | `velox_engine_segment_duration_seconds`    | H    | Per-segment encode/download duration (sidecar)        | seconds   | `executor_id`, `worker_id`, `source_type`, `status` | `task_attempt_segment_timings`                     | 90d | N |
| 7a | `velox_queue_wait_ms`                      | H    | READY-queue wait before claim (the "1 minuto di attesa") | ms | _(none)_ | `task_attempt_metrics.queue_ms` (074) | 90d | N |
| 7b | `velox_lease_wait_ms`                      | H    | Claim → worker acceptance                            | ms        | _(none)_                                            | `task_attempt_metrics.lease_wait_ms` (074)          | 90d | N |
| 7c | `velox_queue_time_to_first_worker_ms`      | H    | End-to-end scheduling latency (submit → first worker) | ms       | _(none)_                                            | `task_attempt_metrics.time_to_first_worker_ms` (074) | 90d | N |

### Which timing surface to use when

Three parallel timing surfaces exist and they are all legitimate — they
answer different questions. Reading the wrong one is how a "4m45s
render" turns into an unexplained 6-minute job.

| Surface | Question it answers | Labels | Use it for |
| --- | --- | --- | --- |
| `velox_task_phase_duration_seconds{phase}` | How long did the DURABLE worker phase rows take? | `executor_id`, `executor_version`, `worker_class`, `phase`, `status` | Phase p95/dashboards over `task_phase_timings` (canonical phases: `queue`, `asset_wait`, `cache_lookup`, `download`, `decode`, `compile`, `simulate`, `render`, `composite`, `encode`, `upload`, `finalize`) |
| `velox_engine_phase_duration_seconds{phase}` + `velox_engine_segment_duration_seconds` | How long did the ENGINE/pipeline internals take, including per-segment detail? | `executor_id`, `worker_id`, `phase`, `status` (segments: `source_type`) | Engine regression analysis; the detailed `component.action` rows (and the taskrunner phase concepts `taskrunner.execute_ms` / `cache_lookup_ms` / …) land here when detailed rows exist |
| `velox_taskrunner_*` gauges (parallelism) | How CONCURRENT was the render? | `worker_id` | Efficiency/speedup/overlap — levels, not distributions (see §Derived gauge units for the 1e3 encoding) |
| `velox_queue_wait_ms` / `velox_lease_wait_ms` / `velox_queue_time_to_first_worker_ms` | How long did scheduling take BEFORE any worker ran? | _(none)_ | Attributing the pre-worker wait that no attempt milestone can see (the milestone timeline starts at `attempt.accepted`) |
| Per-attempt waterfall (`fleetctl job inspect --waterfall`) | Where did THIS job's wall time go, with honest unknowns? | SQL (job-scoped) | Single-incident forensics: `submit_to_accepted` → buckets → `unclassified`, plus `coverage_pct` / `missing_milestones` |

### Engine Phase Labels (as emitted by `RecordEngineAggregate`)

| Phase                    | Source Column                        |
| ------------------------ | ------------------------------------ |
| `pipeline.resolve`       | `pipeline_resolve_ms`                |
| `pipeline.validate`      | `pipeline_validate_ms`               |
| `pipeline.compile`       | `pipeline_compile_ms`                |
| `pipeline.render`        | `pipeline_render_ms`                 |
| `pipeline.total`         | `pipeline_total_ms`                  |
| `native.total`           | `native_total_ms`                    |
| `native.process_wait`    | `native_process_wait_ms`             |
| `engine.asset_download`  | `engine_asset_download_ms`           |
| `engine.segment_build`   | `engine_segment_build_ms`            |
| `engine.concat`          | `engine_concat_ms`                   |
| `engine.mixed_packet_mux` | `engine_concat_ms`                  |
| `engine.packet_mux`      | `engine_concat_ms`                   |
| `engine.audio_download`  | `engine_audio_download_ms`           |
| `engine.mux_audio`       | `engine_mux_audio_ms`                |
| `engine.copy_final`      | `engine_copy_final_ms`               |

`engine_concat_ms` is the time the engine spent joining the timeline. The
frame pipeline reports it as `engine.concat`; the copy-only path has no frame
pipeline concat and reports the packet mux instead (`engine.mixed_packet_mux`
for a mixed source timeline, `engine.packet_mux` for a pure copy timeline),
which IS the concat step of that path — the projection accepts all three and
sums whatever the engine emitted for the attempt. Before this mapping a
copy-only job whose entire render was packet mux reported
`engine_concat_ms = 0`, leaving only the opaque aggregate engine render span.

---

## C. FFmpeg Metrics

| #  | Metric Name                                | Type | Description                                           | Unit      | Labels                    | DB Source                                             | Ret. | HC |
| -- | ------------------------------------------ | ---- | ----------------------------------------------------- | --------- | ------------------------- | ----------------------------------------------------- | ---- | -- |
| 8  | `velox_ffmpeg_frames_processed_total`      | C    | Total frames processed (from `-progress`)             | frames    | `executor_id`             | `task_attempt_metrics.frames_decoded + frames_encoded` | 90d  | N  |
| 9  | `velox_ffmpeg_fps`                         | G    | Last-observed FFmpeg fps                              | fps       | `executor_id`             | Worker heartbeat (in-band)                            | 90d  | N  |
| 10 | `velox_ffmpeg_speed_ratio`                 | G    | Last-observed FFmpeg speed vs realtime                | ratio     | `executor_id`             | `task_attempt_metrics.ffmpeg_speed_ratio`             | 90d  | N  |
| 11 | `velox_ffmpeg_encode_duration_seconds`     | H    | FFmpeg encode duration distribution                   | seconds   | `executor_id`             | `task_attempt_segment_timings.ffmpeg_encode_ms`       | 90d  | N  |
| 12 | `velox_ffmpeg_decode_duration_seconds`     | H    | FFmpeg decode duration distribution                   | seconds   | `executor_id`             | Worker heartbeat (in-band)                            | 90d  | N  |
| 13 | `velox_ffmpeg_dropped_frames_total`        | C    | Dropped frames observed                               | frames    | `executor_id`             | Worker heartbeat (in-band)                            | 90d  | N  |
| 14 | `velox_ffmpeg_duplicated_frames_total`     | C    | Duplicated frames observed                            | frames    | `executor_id`             | Worker heartbeat (in-band)                            | 90d  | N  |
| 15 | `velox_ffmpeg_exit_total`                  | C    | FFmpeg process exits by exit code                     | count     | `executor_id`, `exit_code` | Worker heartbeat (in-band)                            | 90d  | N  |
| 16 | `velox_ffmpeg_restarts_total`              | C    | FFmpeg process restarts                               | count     | `executor_id`             | Worker heartbeat (in-band)                            | 90d  | N  |
| 17 | `velox_ffmpeg_processes_active`            | G    | Currently-running FFmpeg processes per worker         | count     | `executor_id`             | Worker heartbeat (in-band)                            | 90d  | N  |

---

## D. Video Encode Amplification

| #  | Metric Name                                | Type | Description                                           | Unit      | Labels         | DB Source                                             | Ret. | HC |
| -- | ------------------------------------------ | ---- | ----------------------------------------------------- | --------- | -------------- | ----------------------------------------------------- | ---- | -- |
| 18 | `velox_video_encode_passes_total`          | C    | Total encode passes performed                         | count     | `executor_id`  | `task_attempt_metrics.encode_passes`                  | 90d  | N  |
| 19 | `velox_video_frames_encoded_total`         | C    | Frames encoded (sum across passes)                    | frames    | `executor_id`  | `task_attempt_metrics.frames_encoded`                 | 90d  | N  |
| 20 | `velox_video_output_frames_total`          | C    | Output frames published (dedup lower-bound)            | frames    | `executor_id`  | `task_attempt_metrics.frames_encoded` (proxy)         | 90d  | N  |
| 21 | `velox_video_stream_copy_operations_total` | C    | Stream-copy concat operations (cheap path)             | count     | _(none)_       | `task_attempt_metrics.final_concat_stream_copy`       | 90d  | N  |
| 22 | `velox_video_reencode_operations_total`    | C    | Re-encode concat operations (expensive path)           | count     | `reason`       | `task_attempt_metrics.concat_mode = 'reencode'`       | 90d  | N  |

---

## E. Cache Metrics

| #  | Metric Name                                | Type | Description                                           | Unit      | Labels        | DB Source                                                     | Ret. | HC |
| -- | ------------------------------------------ | ---- | ----------------------------------------------------- | --------- | ------------- | ------------------------------------------------------------- | ---- | -- |
| 23 | `velox_cache_requests_total`               | C    | Cache request count by result (hit\|miss\|corrupt)     | count     | `result`      | `task_attempt_cache_stats.cache_hits, cache_misses, cache_corruptions` | 90d | N |
| 24 | `velox_cache_bytes_total`                  | C    | Cache bytes transferred by result (hit\|miss)         | bytes     | `result`      | `task_attempt_metrics.bytes_from_local_cache` (→ hit), `bytes_from_drive + bytes_from_blobstore` (→ miss) | 90d | N |
| 25 | `velox_cache_entries`                      | G    | Current cache entry count per worker                  | count     | `worker_id`   | Worker heartbeat (in-band)                                    | 90d  | N  |
| 26 | `velox_cache_size_bytes`                   | G    | Current cache size per worker                         | bytes     | `worker_id`   | Worker heartbeat (in-band)                                    | 90d  | N  |
| 27 | `velox_cache_evictions_total`              | C    | Cache eviction events per worker                      | count     | `worker_id`   | Worker heartbeat (in-band, delta tracking)                    | 90d  | N  |
| 28 | `velox_cache_evicted_bytes_total`          | C    | Bytes evicted per worker (reserved)                   | bytes     | `worker_id`   | Reserved for future heartbeat extension                       | 90d  | N  |
| 29 | `velox_cache_corruption_total`             | C    | Cache corruption events per worker                    | count     | `worker_id`   | Worker heartbeat (in-band, delta tracking)                    | 90d  | N  |

---

## F. Worker Resource Metrics (from Heartbeat)

| #  | Metric Name                                   | Type | Description                                     | Unit      | Labels      | DB Source                        | Ret. | HC |
| -- | --------------------------------------------- | ---- | ----------------------------------------------- | --------- | ----------- | -------------------------------- | ---- | -- |
| 30 | `velox_worker_cpu_utilization_ratio`           | G    | Worker CPU utilization (0–1)                     | ratio     | `worker_id` | Heartbeat `resources.cpu_percent` | 90d  | N  |
| 31 | `velox_worker_cpu_iowait_ratio`                | G    | Worker iowait ratio (0–1)                        | ratio     | `worker_id` | Heartbeat `resources.iowait`      | 90d  | N  |
| 32 | `velox_worker_cpu_steal_ratio`                 | G    | Worker CPU steal ratio (0–1)                     | ratio     | `worker_id` | Heartbeat `resources.steal`       | 90d  | N  |
| 33 | `velox_worker_process_rss_bytes`               | G    | Worker process RSS                               | bytes     | `worker_id` | Heartbeat `resources.rss`         | 90d  | N  |
| 34 | `velox_worker_process_rss_peak_bytes`          | G    | Worker peak RSS (since start)                    | bytes     | `worker_id` | Heartbeat `resources.rss_peak`    | 90d  | N  |
| 35 | `velox_worker_memory_used_bytes`               | G    | Worker system memory used                        | bytes     | `worker_id` | Heartbeat `resources.memory_used` | 90d  | N  |
| 35a| `velox_worker_memory_available_bytes`          | G    | Worker system memory available                   | bytes     | `worker_id` | Heartbeat `resources.memory_avail`| 90d  | N  |
| 36 | `velox_worker_disk_free_bytes`                 | G    | Worker disk free bytes                           | bytes     | `worker_id` | Heartbeat `resources.disk_free`   | 90d  | N  |
| 37 | `velox_worker_temp_bytes`                      | G    | Worker temp bytes snapshot                       | bytes     | `worker_id` | Heartbeat `resources.temp_bytes`  | 90d  | N  |
| 37a| `velox_worker_scratch_current_bytes`           | G    | Worker scratch dir current occupancy             | bytes     | `worker_id` | Heartbeat `resources.scratch_current` | 90d | N |
| 37b| `velox_worker_scratch_peak_bytes`              | G    | Worker scratch dir peak occupancy                | bytes     | `worker_id` | Heartbeat `resources.scratch_peak` | 90d  | N  |
| 38 | `velox_worker_active_tasks`                    | G    | Active tasks on this worker                      | count     | `worker_id` | Heartbeat `resources.active_tasks` | 90d | N |
| 39 | `velox_worker_task_slots`                      | G    | Total task slots on this worker                  | count     | `worker_id` | Heartbeat `resources.task_slots`  | 90d  | N  |
| 40 | `velox_worker_load1`                           | G    | Worker 1-min loadavg (×1000 encoded)             | load      | `worker_id` | Heartbeat `resources.load1`       | 90d  | N  |
| 41 | `velox_worker_run_queue`                       | G    | Worker OS run queue depth                        | count     | `worker_id` | Heartbeat `resources.run_queue`   | 90d  | N  |
| 42 | `velox_worker_network_receive_bytes_total`     | C    | Worker network receive bytes (cumulative delta)   | bytes     | `worker_id` | Heartbeat `resources.net_rx`      | 90d  | N  |
| 43 | `velox_worker_network_transmit_bytes_total`    | C    | Worker network transmit bytes (cumulative delta)  | bytes     | `worker_id` | Heartbeat `resources.net_tx`      | 90d  | N  |

---

## G. Master Health Metrics

| #  | Metric Name                                   | Type | Description                                     | Unit      | Labels      | DB Source                        | Ret. | HC |
| -- | --------------------------------------------- | ---- | ----------------------------------------------- | --------- | ----------- | -------------------------------- | ---- | -- |
| 44 | `velox_master_memory_rss_bytes`               | G    | Master process RSS (/proc/self/status)           | bytes     | _(none)_    | `/proc/self/status VmRSS`        | 90d  | N  |
| 45 | `velox_master_goroutines`                     | G    | Active goroutines on master                      | count     | _(none)_    | `runtime.NumGoroutine()`         | 90d  | N  |
| 46 | `velox_master_outbox_pending`                 | G    | Pending outbox events (not yet dispatched)       | count     | _(none)_    | `orchestrator_outbox` COUNT      | 90d  | N  |
| 47 | `velox_master_worker_heartbeat_age_seconds`   | G    | Seconds since last heartbeat per worker          | seconds   | `worker_id` | `collector.lastSeen` map diff    | 90d  | N  |
| 48 | `velox_master_http_route_requests_total`      | C    | HTTP requests by API surface × route template (feeds the legacy-route removal decision) | count | `surface`, `route` | Router middleware (gin FullPath template) | 90d | N |
| 48b | `pipeline_intake_source_accepted_total`    | C    | Accepted jobs by intake source (the producer surface that submitted the job) — feeds the legacy-endpoint deprecation/removal decision | count | `intake_source` | `CanonicalJobSubmitter` + direct-enqueue boundaries (script, pipeline-run) | 90d | N |
| 48c | `velox_jobs_pending`                       | G    | Jobs submitted but not yet leased (PENDING) at the last tick — "is the queue growing?" | count | _(none)_ | `jobs.status` (supervisor tick) | 90d | N |
| 48d | `velox_jobs_running`                       | G    | Jobs leased or executing (`LEASED` + `RUNNING`) at the last tick | count | _(none)_ | `jobs.status` (supervisor tick) | 90d | N |
| 48e | `velox_jobs_oldest_pending_age_seconds`    | G    | Age of the oldest PENDING job; 0 = empty queue. **The stuck-job signal** — depth of 1 waiting 7 minutes is the incident, not the depth | seconds | _(none)_ | `MIN(jobs.created_at) WHERE status='PENDING'` | 90d | N |
| 48f | `velox_job_succeeded_total`                | C    | Jobs reaching `SUCCEEDED` (asserted by `tests/e2e/workload-mtls` step 5) | count | _(none)_ | `jobs.status` on terminal transition | 90d | N |
| 48g | `velox_job_failed_total`                   | C    | Jobs reaching `FAILED` (CANCELLED excluded, mirroring the error-rate policy) | count | _(none)_ | `jobs.status` on terminal transition | 90d | N |
| 48h | `velox_job_e2e_duration_seconds`           | H    | Submit → terminal latency **by phase**: `queue` (submit→start), `execute` (start→terminal), `total` (submit→terminal). Never sum across phases — `total` contains the other two | seconds | `phase` | `jobs.created_at / started_at / completed_at` | 90d | N |
| 48i | `velox_job_phase_duration_seconds`         | H    | Measured duration of one canonical job phase (master intake `plan_validation`/`asset_admission`/… and worker lifecycle `prejob_finalize`/`output_ready`/`cache_warm`/`evidence_persist`), from the durable `job_phase_timings` rows. Labels are closed vocabularies — unknown values collapse to `other`; job/task/plan ids never become labels | seconds | `phase`, `outcome` | `job_phase_timings.duration_ms/1000` | 90d | N |

---

## H. Cost Metrics

| #  | Metric Name                                        | Type | Description                                           | Unit          | Labels         | DB Source                                                     | Ret. | HC |
| -- | -------------------------------------------------- | ---- | ----------------------------------------------------- | ------------- | -------------- | ------------------------------------------------------------- | ---- | -- |
| 49 | `velox_cost_cpu_core_seconds_per_output_minute`     | G    | CPU cost per output minute (€ × 1e6)                 | micro-EUR     | `worker_class` | `task_attempt_cost_basis.*` aggregated per tick              | 90d  | N  |
| 50 | `velox_cost_network_gb_per_output_minute`           | G    | Network egress cost per output minute (€ × 1e6)       | micro-EUR     | `worker_class` | `task_attempt_cost_basis.*` aggregated per tick              | 90d  | N  |
| 51 | `velox_cost_storage_gb_written_per_output_minute`   | G    | Storage cost per output minute (€ × 1e6)              | micro-EUR     | `worker_class` | `task_attempt_cost_basis.*` aggregated per tick              | 90d  | N  |
| 52 | `velox_cost_total_per_output_minute`                | G    | Total cost per output minute (€ × 1e6)                | micro-EUR     | `worker_class` | `task_attempt_cost_basis.*` aggregated per tick              | 90d  | N  |
| 53 | `velox_waste_total`                          | C    | Waste/cost totals by type (retry_count\|wasted_cpu_ms\|wasted_download_bytes\|wasted_cost_estimate) | mixed | `waste_type` | `task_attempt_metrics.retry_count, wasted_cpu_ms, wasted_download_bytes, wasted_cost_estimate` | 90d | N |

---

## I. Completion & Reconciliation

| #  | Metric Name                                   | Type | Description                                           | Unit  | Labels          | DB Source                                                     | Ret. | HC |
| -- | --------------------------------------------- | ---- | ----------------------------------------------------- | ----- | --------------- | ------------------------------------------------------------- | ---- | -- |
| 54 | `velox_completion_reconcile_total`            | C    | Reconcile supervisor dispatch count by case × action  | count | `case`, `action` | `task_attempts` terminal-state scan + commit deadline check  | 90d  | N  |
| 55 | `velox_commit_deadline_exceeded_total`        | C    | Attempts whose commit_deadline_at crossed              | count | _(none)_        | `task_attempts.commit_deadline_at < now`                     | 90d  | N  |

---

## J. Placement & Scheduling

| #  | Metric Name                                   | Type | Description                                           | Unit  | Labels    | DB Source                              | Ret. | HC |
| -- | --------------------------------------------- | ---- | ----------------------------------------------------- | ----- | --------- | -------------------------------------- | ---- | -- |
| 56 | `velox_placement_rejections_total`            | C    | Placement matcher rejections by reason code            | count | `reason`  | `tasks` / placement pipeline          | 90d  | N  |

### Placement Rejection Codes

`capacity_full`, `unsupported_executor`, `missing_capability`, `executor_mismatch`, `version_mismatch`, `lease_expired`

---

## K. ConflictBudget (CAS Contention)

| #  | Metric Name                                      | Type | Description                                           | Unit  | Labels | DB Source                                        | Ret. | HC |
| -- | ------------------------------------------------ | ---- | ----------------------------------------------------- | ----- | ------ | ------------------------------------------------ | ---- | -- |
| 57 | `velox_conflict_streak_reset_total`               | C    | ConflictBudget streak resets (Record(nil) on non-zero)  | count | _(none)_ | `attempt_commits` CAS path                      | 90d  | N  |
| 58 | `velox_conflict_escalations_total`                | C    | ConflictBudget escalations to ErrConflictBudgetExhausted | count | _(none)_ | `attempt_commits` CAS path                      | 90d  | N  |
| 59 | `velox_conflict_stayed_under_threshold_total`     | C    | Conflict observations that incremented streak under threshold | count | _(none)_ | `attempt_commits` CAS path                      | 90d  | N  |
| 60 | `velox_conflict_streak_length`                    | H    | Distribution of consecutive-conflict streak lengths    | count  | _(none)_ | `attempt_commits` CAS path (buckets: 1,2,3,5,10) | 90d  | N  |

---

## L. DB-Only Metrics (SQL Analytics — NOT in Prometheus)

These dimensions exist in SQLite / Postgres (`task_attempt_metrics`, `task_attempts`, `task_attempt_cache_stats`, `task_attempt_cost_basis`) but are **not** exposed as Prometheus labels because they carry high-cardinality values (`job_id`, `attempt_id`, `worker_id` in path context, free-form strings). Operators query them directly via SQL.

| #  | Column(s)                                      | Table                    | Description                                          | Unit       | Migration |
| -- | ---------------------------------------------- | ------------------------ | ---------------------------------------------------- | ---------- | --------- |
| L1 | `input_bytes`, `output_bytes`                  | `task_attempt_metrics`   | I/O byte counters per attempt                         | bytes      | 043       |
| L2 | `gpu_time_ms`, `peak_vram_bytes`               | `task_attempt_metrics`   | GPU counters (reserved)                               | ms / bytes | 054       |
| L3 | `temp_bytes_written`, `duplicate_download_bytes` | `task_attempt_metrics` | Storage amplification + **bytes AVOIDED by singleflight coalescing** (the bytes a coalesced waiter would have re-downloaded — NOT bytes physically transferred twice; the physical side is `cache_download_bytes` / the transfer count) | bytes      | 054       |
| L4 | `media_duration_seconds`, `wall_clock_seconds`   | `task_attempt_metrics` | Per-attempt render speed base                         | seconds    | 054       |
| L5 | `git_sha`, `worker_version`, `engine_version`, `ffmpeg_version`, `config_hash`, `docker_image_digest` | `task_attempts` | Versioning context per attempt | _(string)_  | 071 |
| L6 | `ffprobe_valid`, `duration_diff_sec`, `has_video_stream`, `has_audio_stream`, `output_file_size`, `black_frame_ratio`, `audio_sync_offset_ms` | `task_attempt_metrics` | Output quality validation | mixed | 072 |
| L7 | `cpu_percent_peak`, `rss_peak_bytes`, `disk_read_bytes`, `disk_write_bytes`, `network_rx_bytes`, `network_tx_bytes`, `iowait_ms`, `open_fds_peak` | `task_attempt_metrics` | Per-attempt resource snapshot | mixed | 073 |
| L8 | `pending_tasks_at_start`, `active_workers_at_start` | `task_attempt_metrics` | Per-attempt queue/worker context recorded when the task was claimed. The three wait columns from this migration are now exposed as `velox_queue_wait_ms` / `velox_lease_wait_ms` / `velox_queue_time_to_first_worker_ms` (§B rows 7a–7c); fleet-level depth and age live in `velox_jobs_pending` / `velox_jobs_oldest_pending_age_seconds` (§G), so these two counters stay SQL-only (per-attempt detail for incident forensics) | count | 074 |
| L9 | `scene_count`, `segment_count`, `total_input_duration_sec`, `resolution_width`, `resolution_height`, `fps`, `audio_track_count`, `subtitle_count`, `template_id` | `task_attempt_metrics` | Input context for normalization | mixed | 075 |
| L10 | `error_component`, `error_phase`, `error_retryable`, `error_message_hash` | `task_attempt_metrics` | Structured error metadata | mixed | 076 |
| L11 | `asset_cache_hit_count`, `asset_cache_miss_count`, `blob_cache_hit_count`, `blob_cache_miss_count`, `render_cache_hit_count` | `task_attempt_metrics` | Granular per-tier cache hit/miss counters | count | 077 |
| L12 | `retry_count`, `wasted_cpu_ms`, `wasted_download_bytes`, `wasted_cost_estimate` | `task_attempt_metrics` | Waste/cost attribution per attempt | mixed | 078 |
| L13 | `pipeline_resolve_ms` … `engine_copy_final_ms`  | `task_attempt_metrics`   | Engine-aggregate phase columns (13 total)              | ms         | 070       |
| L14 | `cache_hits`, `cache_misses`, `cache_evictions`, `cache_corruptions`, `cache_bytes_used`, `cache_entries` | `task_attempt_cache_stats` | Per-attempt cache snapshot | mixed | 054 |
| L15 | `cache_lookups`, `unique_assets_requested` | `task_attempt_cache_stats` | Cache accounting invariant + distinct-request count | count | 140 |
| L16 | `cache_download_count`, `cache_download_bytes` | `task_attempt_cache_stats` | Attempt-scoped asset download volume (CacheResolver, Phase A1.5) | count / bytes | 147 |
| L17 | `cpu_price_per_second`, `storage_price_per_gb`, `network_price_per_gb`, `cpu_time_seconds_total`, `storage_gb_written`, `network_gb_egressed`, `output_minutes_total` | `task_attempt_cost_basis` | Cost envelope per attempt | mixed | 054 |

---

## M. Cardinality Quick Reference

### Safe for Prometheus Labels (closed enums, < 1000 series each)

| Label              | Values                                              | Approx. Cardinality |
| ------------------ | --------------------------------------------------- | ------------------- |
| `executor_id`      | `scene.composite`, `subtitle_align`, `audio_mix`, `compose`, `encode`, `render_batch`, `video.assemble.copy`, …        | ~10                 |
| `executor_version` | `1`, `2`, …                                         | ~10                 |
| `worker_class`     | `cpu`, `gpu`, `mixed`, `io`, `default`, `all`       | 6                   |
| `worker_id`        | _(per-deployment, capped by fleet size)_            | ~50–200             |
| `phase`            | `cache_lookup`, `download`, `compile`, `render`, …  | ~14                 |
| `status`           | `ok`, `failed`, `skipped`, `timeout`                | ~4                  |
| `outcome`          | `useful`, `failed`, `cancelled`, `stale`, `speculative_lost` | 5          |
| `reason`           | Canonical error codes (closed enum)                 | ~25                 |
| `error_code`       | Same as `reason`                                    | ~25                 |
| `component`        | `asset_download`, `ffmpeg`, `pipeline`, `upload`, … | 7                   |
| `exit_code`        | Numeric FFmpeg exit codes (0–255)                   | ~256                |
| `source_type`      | `clip`, `image`, `audio`, `color`, `unknown`        | 5                   |
| `result`           | `hit`, `miss`, `corrupt`                            | 3                   |
| `case`             | Reconcile anomaly cases (closed enum)               | 11                  |
| `action`           | `noop`, `transition`, `escalate`                    | 3                   |
| `surface`          | `agent`, `admin`, `fleet`, `legacy`, `other`        | 5                   |
| `route`            | Gin route templates (closed set = route table)      | ~50–100             |
| `intake_source`    | `canonical`, `creator`, `instaedit`, `batch`, `script_generate`, `script_kind`, `pipeline_run`, `calendar` | 8 |

### NEVER in Prometheus (use SQL)

- `job_id`, `task_id`, `attempt_id`, `artifact_id`
- `hash`, `sha256`, `video_title`, `error_message`
- `template_id`, `pipeline_id`, `user_id`, `api_key_id`

---

## N. Sleep Schedule

| Source                 | Trigger              | Interval | Families Updated                                 |
| ---------------------- | -------------------- | -------- | ------------------------------------------------ |
| Worker heartbeat       | gRPC push            | ~15s     | `worker_*`, `ffmpeg_*` (in-band), `cache_*`      |
| Worker TaskResult      | gRPC push            | per-job  | `compute_*`, `render_speed`, `video_*`, `cache_*` |
| Supervisor tick        | Poll (DB scan)       | 15s      | `cost_*`, `error_classification`, `heartbeat_age`, `master_*`, `engine_*` |
| Reconcile supervisor   | Poll + CAS dispatch  | per-tick | `reconcile_total`, `commit_deadline_exceeded`     |
| Placement pipeline     | gRPC claim path      | per-claim| `placement_rejections`                           |
| ConflictBudget CAS     | CAS collision path   | per-call | `conflict_streak_*`, `conflict_escalations`      |

---

## O. Owner & Alerting Policy

| Owner             | Responsibility                                           | Alert Channel        |
| ----------------- | -------------------------------------------------------- | -------------------- |
| **video-engine**  | All `velox_*` metric families (this catalog)             | `#velox-alerts`      |
| **infra**         | `velox_master_*`, `velox_worker_*` (host-level)          | `#velox-alerts`      |
| **sre**           | Cost gauges (`velox_cost_*`), heartbeat age, outbox      | `#velox-alerts`      |

### Pre-configured Alert Thresholds (PrometheusRules)

| Alert                          | Condition                                         | Severity |
| ------------------------------ | ------------------------------------------------- | -------- |
| `VeloxWorkerHeartbeatStale`    | `velox_master_worker_heartbeat_age_seconds > 120` | warning  |
| `VeloxWorkerHeartbeatLost`     | `velox_master_worker_heartbeat_age_seconds > 300` | critical |
| `VeloxHighFailureRate`         | `rate(velox_compute_failure_reasons_total[5m]) > 0.1` | warning |
| `VeloxConflictBudgetExhausted` | `rate(velox_conflict_escalations_total[5m]) > 0`  | critical || `VeloxQueueDepthGrowing`       | `deriv(velox_jobs_pending[30m]) > 0` (queue keeps growing across every tick) | warning |
| `VeloxJobPendingAgeHigh`       | `velox_jobs_oldest_pending_age_seconds > 300` for 5m (critical tier: `> 900`) | warning / critical |
| `VeloxPrefetchFailureSpike`    | `sum(increase(velox_prefetch_failures_total[15m])) > 2` | warning |
| `VeloxJobE2ELatencyHigh`       | `histogram_quantile(0.95, sum by (le) (rate(velox_job_e2e_duration_seconds_bucket{phase="total"}[10m]))) > 900` for 10m | warning |
| `VeloxDiskNearFull`            | `velox_worker_disk_free_bytes < 10GB`             | critical |
| `VeloxOOMDetected`             | `velox_error_classification_total{error_code="OUT_OF_MEMORY"} > 0` | critical |
| `VeloxCostAnomaly`             | `velox_cost_total_per_output_minute > baseline × 3` | warning |

The job-queue pair also has a **runtime twin** evaluated in-process
every 30s by `DataServer/internal/alertengine/rules.go`
(`JobPendingAgeHigh`, `PrefetchFailureSpike`, thresholds via
`VELOX_ALERT_JOB_PENDING_AGE_SECS` / `VELOX_ALERT_PREFETCH_FAILURE_COUNT`)
so the same conditions reach the operator dashboard without Prometheus.

---

## P. Distributed Tracing (OpenTelemetry)

| Setting                       | Description                                           | Default     |
| ----------------------------- | ----------------------------------------------------- | ----------- |
| `VELOX_OTEL_EXPORTER`         | Tracer backend: `""` (no-op), `"stdout"`, or `"otlp"` | `""`       |
| `VELOX_OTEL_ENDPOINT`         | OTLP gRPC collector address (`host:port`)              | _(required when `EXPORTER=otlp`)_ |
| `VELOX_VERSION`               | Service version tag on all spans                      | `""`       |

### Architecture

```
Worker (otelgrpc client handler)                    Master (otelgrpc server handler)
  ┌─────────────────────────┐                       ┌──────────────────────────────┐
  │ cache_lookup span       │                       │ claim_task span              │
  │ validate span           │── W3C traceparent ──▶│ ingest_result span           │
  │ compile span            │   (gRPC metadata)    │ schedule_task span           │
  │ render span             │                       │                              │
  │ upload span             │                       │                              │
  └─────────────────────────┘                       └──────────────────────────────┘
           │                                                 │
           └──────────── OTLP gRPC ─────────────────────────┘
                              │
                         ┌────▼────┐
                         │  OTLP   │
                         │Collector│  (e.g. otel-collector:4317)
                         └────┬────┘
                              │
                    ┌─────────┼─────────┐
                    ▼         ▼         ▼
                Jaeger    Grafana    Honeycomb
```

### Spans (master + worker)

| Span Name        | Side   | Trigger                              | Attributes                              |
| ---------------- | ------ | ------------------------------------ | --------------------------------------- |
| `schedule_task`  | Master | `PrepareJobAndTask` in enqueue       | `velox.job_id`                          |
| `claim_task`     | Master | `handleTaskAccepted` via gRPC stream | `velox.task_id`, `velox.worker_id`, `velox.attempt_id` |
| `ingest_result`  | Master | `handleTaskResult` via gRPC stream   | `velox.task_id`, `velox.worker_id`, `velox.attempt_id` |
| `cache_lookup`   | Worker | `cache.Get`                          | `velox.worker_id`                       |
| `validate`       | Worker | `spec.Validate` in task runner       | `velox.job_id`                          |
| `compile`        | Worker | `hybrid.Compile`                     | `velox.job_id`                          |
| `render`         | Worker | `exec.Execute` in task runner        | —                                       |
| `upload`         | Worker | `uploadTaskOutputs`                  | `velox.job_id`, `velox.task_id`         |

---

## Q. Change Log

| Date       | Change                                              | Migration |
| ---------- | --------------------------------------------------- | --------- |
| 2026-11-10 | Whole-source normalization cache and persistent keyframe-index hit/miss counters (`velox_normalized_source_*`, `velox_keyframe_index_*`); worker counters use static `label=total`, keyframe counters are label-free | — |
| 2026-09-28 | Job-queue + e2e latency surface: `velox_jobs_pending`, `velox_jobs_running`, `velox_jobs_oldest_pending_age_seconds`, `velox_job_succeeded_total`, `velox_job_failed_total`, `velox_job_e2e_duration_seconds{phase}` (metrics supervisor, `jobs.QueueSnapshot` / `jobs.CompletionRecord`) | — |
| 2026-09-28 | Dispatch wait histograms exposed for the first time: `velox_queue_wait_ms`, `velox_lease_wait_ms`, `velox_queue_time_to_first_worker_ms`; catalog keys renamed to the unit-suffix convention (`queue.wait_ms`, `lease.wait_ms`, `queue.time_to_first_worker_ms`), daily rollup `metric_name` unchanged (`queue_ms`) | — |
| 2026-09-28 | `velox_compute_seconds_total` unit fix: the family counted **milliseconds** while its name, help and this catalog said seconds (every absolute reading was 1000× high; `rate()` ratios were unaffected). The recorder now converts `cpu_time_ms / 1000` with an exact sub-second carry | — |
| 2026-09-28 | Parallelism catalog entries corrected to `Kind=gauge` (they are exposed as gauges); `taskrunner.*_ms` documented as riding the canonical phase histograms instead of claiming families the endpoint never served | — |
| 2026-09-28 | Prefetch failure reason vocabulary gains `not_found` (ENOENT / missing cached asset no longer collapses into `unknown`) | — |
| 2026-09-28 | `dashboards/job-queue.json`: job-queue depth/age, terminal throughput, e2e p95 by phase, dispatch-wait p95 and prefetch-failure panels (Prometheus-only, no SQL section) | — |
| 2026-07-04 | Engine phase + segment histograms (Step 7)          | 070       |
| 2026-07-05 | Versioning columns (Step 8)                         | 071       |
| 2026-07-05 | Output quality validation (Step 9)                  | 072       |
| 2026-07-05 | Per-attempt resource snapshot (Step 10)             | 073       |
| 2026-07-05 | Queue / wait metrics (Step 11)                      | 074       |
| 2026-07-05 | Input context metrics (Step 12)                     | 075       |
| 2026-07-06 | Error classification + canonical codes (Step 13)    | 076       |
| 2026-07-06 | Tracing correlation — trace_id/span_id + OpenTelemetry SDK (Step 15) | 080 |
| 2026-07-06 | Cache metrics refinement — per-tier hit/miss counts (Step 16) | 077 |
| 2026-07-06 | Waste cost metrics (Step 17a)                      | 078       |
| 2026-07-06 | Error classification wired to supervisor tick (Step 16) | —     |
| 2026-07-06 | OTLP gRPC exporter support (Step 17b)              | —         |
| 2026-07-06 | Worker otelgrpc client interceptor (Step 18)       | —         |
| 2026-07-06 | **Metric catalog updated** (this revision)         | —         |
| 2026-07-31 | Eight observability dashboards, SQL detail queries and cardinality contract | — |
| 2026-08-06 | Phase 6 API-surface split: `velox_master_http_route_requests_total{surface,route}` for legacy-route removal decisions | — |
| 2026-08-11 | Phase A1.5: per-attempt cache download count/bytes hoisted to SQL (`cache_download_count`, `cache_download_bytes` on `task_attempt_cache_stats`) + `velox_cache_downloads_total` / `velox_cache_download_bytes_total` | 147 |
| 2026-08-17 | CanonicalJobSubmitter: `pipeline_intake_source_accepted_total{intake_source}` for alias-usage measurement across every job-creation surface | — |

---

## R. CI Sanity Checks (WARNING-only, non-blocking)

These checks run on every push but emit `::warning` (or `::notice`)
annotations only — they do **NOT** gate CI. They surface trends for
files that are structurally exempt from a hard gate (e.g. the LOC
threshold gate defined in `docs/metrics/loc-baseline.md §11`) so the
PR author and reviewer can see when a structural file is growing
without the build failing on it.

### R.1 — Structural long-file warning (LOC)

- **What:** re-emits a `::warning` annotation on every CI run for
  each file in `STRUCTURAL_LONG_FILES` in
  `scripts/ci/check-loc-thresholds.sh`. The annotation includes the
  current LOC count + the per-file structural justification.
- **Why no gate:** the files listed are structural (cumulative /
  spec-driven) — splitting them would be either fictitious
  (CHANGELOG.md loses its single-source history contract) or
  out-of-scope for a refactor (openapi.yaml requires a spec
  redesign, tracked under AGENTS plan Round-5+).
- **Gate symmetry:** the same files are also exempted from the hard
  LOC gate (`KNOWN_VIOLATIONS` in the script + §10c Round-4
  carry-over in `loc-baseline.md`). The WARNING check is purely an
  additional, non-blocking visibility layer.

#### R.1.1 — Files tracked

| File | Approx LOC | Justification |
| --- | ---: | --- |
| `CHANGELOG.md` | 1 691 | Cumulative release notes — single-source chronological history. Monotonically-growing by design. Splitting per release would destroy the single-source history contract. |
| `DataServer/api/openapi.yaml` | 1 235 | OpenAPI single-source-of-truth spec — every endpoint / schema / parameter is a real declaration. Splitting per tag loses the `$ref` graph; reduction requires spec redesign (AGENTS plan Round-5+). |

#### R.1.2 — When the entry should be removed

Remove a file from `STRUCTURAL_LONG_FILES` (and from
`KNOWN_VIOLATIONS_ROUND2` in the script + §10c in `loc-baseline.md`)
only when **both** of the following hold:

1. The structural justification no longer applies (e.g. CHANGELOG
   becomes auto-generated from per-release files, or the OpenAPI
   spec is component-ized per resource), **and**
2. The file is genuinely under the §11 threshold (or its exemption
   has been formally retired via a new `KNOWN_VIOLATIONS` entry +
   tracking reference, not silently dropped).

Until both conditions hold, the file remains a WARNING-only
structural exemption.
