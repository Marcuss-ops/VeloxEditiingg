# Lean audit — 2026-12-24 (Master 51 + Worker 57)

Genchi Genbutsu on production: live repo `VeloxEditiingg` (v1.4.101, commit
`66b063d5`), Master 51 `/metrics`, SQLite
`/opt/velox/current/.velox/data/velox.db` (8.9 GB), `job_events`
(1,331,878 rows for 2,730 jobs = 488 events/job).

Baseline measured on 2026-12-24 (UTC):

| Fact | Value |
|---|---|
| Jobs total | 2,730 (1,857 SUCCEEDED, 620 FAILED, 253 CANCELLED) |
| Jobs created last 24h | 64 (30 SUCCEEDED, 32 FAILED, 2 CANCELLED) |
| `prefetch.future_plan_sent` | 456,146 events (~245 per successful job) |
| `prefetch.asset_failed` | 16,094 (3,911 on 2026-12-23/24), top reason `asset not found (source=master_asset_bridge)` |
| `lease.offered` vs `lease.accepted` (since 2026-12-23) | 5,056 vs 3,120 (38% churn) |
| `FAILED` jobs with empty `error_code` | 617 / 620 |
| `job_failed` events vs FAILED jobs | 97 vs 620 |
| `prefetch.prefetch_queued` | 259,291 |
| `prefetch.future_plan_received` → `applied` | 142,882 → 139,685 (98% re-apply) |
| DB size + backups | 8.9 GB live; stale `.pre-*`/`.bak-*` up to 526 MB |

Tickets, priority order:

| ID | Priority | Problem | Muda / 3M |
|---|---|---|---|
| [LEAN-01](LEAN-01-finalize-admission-not-registered.md) | P0 | `finalized asset … is not admitted (asset_not_registered)` fails 32% of recent failures | Defects / Jidoka |
| [LEAN-02](LEAN-02-plan-bounds-validation-late.md) | P0 | `source_range_out_of_bounds` / `exceeds verified media bounds` detected at worker instead of intake | Over-processing / defects |
| [LEAN-03](LEAN-03-missing-failure-diagnostics.md) | P0 | 617/620 FAILED jobs lack `error_code`; `job_failed` event missing in most paths | Unused talent / diagnosis |
| [LEAN-04](LEAN-04-prefetch-future-plan-flood.md) | P1 | 456k `prefetch.future_plan_sent` events (245/job); 98% re-apply | Overproduction / transport |
| [LEAN-05](LEAN-05-lease-offer-churn.md) | P1 | 38% leases offered are never accepted | Waiting / Mura |
| [LEAN-06](LEAN-06-prefetch-before-admission.md) | P1 | 3,911 `asset not found (master_asset_bridge)` downloads | Transport / rework |
| [LEAN-07](LEAN-07-journal-bloat-and-retention.md) | P2 | 8.9 GB DB, 1.33M events, stale backup inventory | Inventory |
| [LEAN-08](LEAN-08-longform-lane-metrics.md) | P2 | No per-lane queue/throughput metrics for the longform lane (TP-12) | Mura / Muri |
| [LEAN-09](LEAN-09-asset-failure-andon-quarantine.md) | P1 | Same failing asset retried across jobs; no Andon / quarantine | Defects / Jidoka |

Each ticket is self-contained: evidence, root cause (5 Whys), structural fix
file-by-file with code changes, tests, acceptance criteria, KPI.
