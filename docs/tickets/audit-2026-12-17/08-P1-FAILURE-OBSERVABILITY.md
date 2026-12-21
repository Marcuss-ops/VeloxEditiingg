# VX-08 | P1 — Metriche failure e alerting a categorie

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza
`internal/metrics/catalog_jobs.go`, collector_jobs.go e docs/metrics-catalog.md confermano velox_job_failed_total senza label. Il report /ready opsalerts DISABLED; non ho verificato config live. Collector supervisor già deduplica terminali: non introdurre un secondo conteggio incoerente. 22/50 fallimenti storici senza message; 13 recenti classificabili.
## Implementazione
1. Definire enum bounded per errori (asset_missing, identity_stale, certification_incompatible, invalid_contract, worker_lost, infra, delivery, unknown; allineare ai codici persistiti). Mapping centralizzato typed da error_code, legacy text solo migrazione diagnosabile; non label job ID, SHA, error message o URL.
2. Estendere projection dei terminali/JobQueueSource per error_code e aggiungere contatore velox_job_failures_total{category}; preservare velox_job_failed_total e promesse del catalog. Incrementare una volta per transizione terminale, non per attempt, replay o scrape; audit restart e high-watermark esistenti, documentare counter reset. CANCELLED separato. Aggiungere intake_rejections_total{category} e latency preflight/readback per evitare falso miglioramento spostando FAILED a 422. Distinguere intent/job/attempt; Producer metriche intent esterne.
3. Dashboard: failure rate = failed/(failed+succeeded), cancellation separata, rejection rate e time-to-rejection, top categorie, queue age, unknown. Alert iniziali proposti 10% su 30m con >=10 terminali e durata 10m, spike assoluto >=3 in 15m per categoria; calibrare su traffico basso e non paginare su singolo errore caller. Alert no-data e smoke failure separati.
4. Verificare opsalerts capability/bootstrap config + notifier già esistenti; configurare su staging, test synthetic alert->notification->resolved e dedup/retry; su prod attivazione solo con owner/on-call e destinazione approvata. Non marcare READY senza datasource/notifier validi. Evitare doppie notifiche con Prometheus alert rules.
## Test/DoD
Mapping table exhaustive, terminal replay/attempt/restart, legacy unknown, cardinality guard, promtool rules/test (se presente), dashboard query, synthetic route con notifica redatta. Somma categorie coerente col contatore totale a parità di finestra/processo. 7 giorni di canary: errori e rejection visibili per categoria; zero alert silently dropped.
