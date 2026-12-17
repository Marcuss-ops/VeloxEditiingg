# VX-07 | P1 — Lista job amministrativa paginata

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza
Il report ha richiesto sqlite readonly per recenti job. `internal/store/store_jobs_query.go` ha ListJobs e ListJobsByWorkspace; `handlers/server/instaedit/service_jobs_read.go` ha listing workspace. `internal/observability/module.go` è il namespace canonico admin; la lista globale non emerge dalla ricerca. Verificare router completo e possibili legacy prima di introdurre route.
## Implementazione
1. Aggiungere reader tipizzato in store (non SQL nei handler): JobListFilter/status, since/until UTC, error_code, workspace opzionale, limit default 50 max 200, cursor opaque con created_at+job_id o timestamp terminale dichiarato. Ordine stabile desc, keyset pagination, prepared params; indici dopo EXPLAIN QUERY PLAN su snapshot rappresentativo. Evitare scan di payload pesanti e N+1.
2. In observability admin group montare GET /api/v1/admin/jobs, auth obbligatoria fail-closed, nessuna exposure su M2M ordinario/BFF; distinguere 400 filtri invalidi/503 store unavailable. DTO job_id, status, created/started/completed_at, duration, error_code, bounded error_category, messaggio redatto, task/worker summary solo se economico. Non includere plan, secret, credential refs o URL firmati. Risposta jobs + next_cursor; empty [].
3. OpenAPI, docs/API-JOBS.md, comando fleetctl job list con --status --since --limit --json; riusare auth client esistente e output redatto. Compatibilità GET dettaglio /prefetch/reconcile e listing workspace. Log accesso admin, rate limit e request timeout.
## Test/DoD
Auth assente/M2M/tenant denied, admin allowed; filter valid/invalid, timestamp uguale, stable cursor, no duplicate/missing in snapshot, limit cap, empty, DB error, SQL injection fixture, redaction. Integration router collision e CLI mock. Benchmark 10k/100k job, query plan con indice e p95 target proposto <200ms/100 rows staging. Recenti FAILED ricavabili via API senza sudo/SQLite; rollback route additive.
