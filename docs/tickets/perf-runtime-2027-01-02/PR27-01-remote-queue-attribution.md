# PR27-01 — Misurare la coda remota reale: PREPARE, FINALIZE, READY, lease e start

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Report 7 job: 173,4 min di queue_ms riportati (24,8/job); 23,6 min execution (3,4/job). Cinque job ~31–33 min. **Non è prova di saturazione:** PipelineGen calcola StartedAt-CreatedAt; nello split PREPARE può precedere il completamento degli overlay e materiali. Verificare flag/capability e timeline di ogni job. Non sommare tempi sovrapposti.
## Modifiche per file
- PipelineGen/internal/platform/remotejob/client_wire.go:143-156: conservare queue_ms legacy, introdurre timing v2 con nullable prepare_to_finalize_ms, finalize_to_ready_ms, eligible_to_first_offer_ms, offer_to_accept_ms, accept_to_start_ms, execution_ms; non imputare timestamp mancanti a zero. Discriminare primo attempt, retry e intervalli READY cumulativi.
- PipelineGen/internal/app/modules/script/remote_final_job_split.go:23-45,109-110,169-223: aggiungere a receipt durevole job id, envelope digest, revision e timestamp server; registrare il percorso split/legacy scelto. Riconciliare risposta persa, senza duplicare PREPARE/FINALIZE.
- VeloxEditiingg/DataServer/internal/handlers/server/pipeline/job_prepare_finalize.go:31,205 e job_phase_timing.go:25-45: emettere prepare_committed, finalize_committed, admission_ready nella stessa transazione/revisione dello stato. READY richiede tutti gli asset certificati; se pending, attribuire la durata a asset admission e contare mancanti.
- DataServer/internal/store/migrations/sqlite/202_job_phase_timings.sql: nuova migration append-only (non editare migration già applicata), per attempt/event/revision, indice job_id+attempt+event, dedup idempotente. Persistire UTC server e ordine revision; non sottrarre clocks tra host.
- DataServer/internal/grpcserver/handler_placement_offer_send.go:29-70 e sqlite_task_lease_claim.go:288-392: registrare offer, accepted, release/expiry, started per attempt, ragione di mancata assegnazione aggregata; usare timestamp commit.
- DataServer/internal/metrics/collector_scheduling.go:48-56, queue_telemetry.go:57: histogram eligible_wait/execution/prepare_wait, contatori per lane, reason e capability senza job_id come label. Job ID solo nei log strutturati.
- PipelineGen/internal/app/modules/script/remote_final_job.go:913-920 e internal/capabilities/scripts/contract/final_job.go:124-140: propagare schema con compat legacy; UI/report distinguono preparazione, attesa reale, retry, esecuzione. Query diagnostica per ciascuno dei sette job con timeline; se log storici non contengono READY lasciare unknown, non ricostruire artificialmente.
## Test e chiusura
- [ ] PREPARE t0, FINALIZE t30m, READY t30m, lease t30m+1s: eligible wait 1s, non 30m.
- [ ] READY t0, lease t31m: attesa capacity/placement attribuita, reason presente.
- [ ] Risposta persa, retry, offer rejected/released, sweeper race: un solo evento effettivo per revisione e un solo final output.
- [ ] Legacy client si collega a server v2 e viceversa. Missing timestamp resta NULL.
- [ ] Raccogliere 7 nuove timeline complete, verificare somma degli intervalli non sovrapposti rispetto alla durata wall, riportare p50/p95 eligible wait.
Dipendenza: protocollo SL-16/RJ-12; questo ticket sblocca la scelta di capacity e prewarm. Nessun aumento concorrenza prima della baseline.

## Mappa dei percorsi nel codice
Master: job_prepare_finalize.go, job_phase_timing.go e queue_telemetry.go in DataServer/internal/handlers/server/pipeline; sqlite_task_lease_claim.go in DataServer/internal/store. Producer: remote_final_job*.go in internal/app/modules/script.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
