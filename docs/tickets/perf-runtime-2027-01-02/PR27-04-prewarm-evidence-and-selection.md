# PR27-04 — Rifare prewarm: identità byte, receipt, budget e consumo verificato

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
237/237 asset indicati wasted, ~3 GB offerti. PipelineGen prewarm_batcher.go:149-165 registra offerta all'enqueue, prima dell'HTTP; flush:179-265 esegue CAS/invio asincrono, errori possono restare conteggiati. remote_final_job_prewarm.go:514-555 calcola used da intersezione SHA con runtime asset (possibili occorrenze duplicate); non dimostra download, cache hit o byte realmente sprecati. Raw source SHA può non coincidere col frammento finale normalizzato. Non spegnere prewarm obbligatorio per runtime asset admission.
## Implementazione per file
- PipelineGen/internal/app/modules/script/prewarm_batcher.go:149-165,179-265,317-333: lifecycle per (runID, workerID, sha256, size) con stage queued, offered, accepted, downloaded/verified, cache_hit, consumed, expired, failed. Snapshot immutabile sequence/requestID sotto lock (b.seq non letto da goroutine dopo unlock); retry stessa idempotency key. Dedup anche in-flight/accepted/verified; budget cumulativo per run/worker in byte+count, non per singolo flush. Context cancellation quando final plan cambia o run termina. Non contare errore HTTP come accepted.
- remote_final_job_prewarm.go:61-63,80-144,289-365,514-555: prewarm anticipato solo se esiste destinazione affidabile e probabilità di consumo del contenuto fisico; se raw source trasformato e final job consuma solo derivato, escludere raw dalla corsia final. Usare provenance raw->artifact solo per diagnostica, mai per dichiarare hit. Unique SHA+size, set difference e invariante used<=verified. Tenere metriche legacy etichettate come offered_not_in_final_manifest; nuove downloaded_unused_bytes e actual_cache_saved_bytes usando worker evidence, unknown se manca.
- remote_final_job.go:340-369,398-445: una sola selezione sulla lista asset finali certificati; evitare manifest sincrono duplicato prima PREPARE. Respect enabled e destinazione; PREPARE/admission autorevole prima del lavoro opzionale, upload necessario separato da speculativo. Verificare contatore prewarmManifestAccepted (inizializzato, log acceptance non equivale incremento), riusare stesso receipt nel percorso legacy/split.
- remote_final_job_split.go:169-223: stessa raccolta eventi e metriche su resume; non rilanciare prewarm già verificato per stesso digest/worker.
- VeloxEditiingg/DataServer/internal/handlers/server/pipeline/asset_prewarm.go:45,241 e store_asset_prewarm.go:42,123,181: receipt idempotente per request, accepted per SHA, TTL, revoca; no signed URLs nei log. Distinguere available CAS da downloaded dal target.
- VeloxEditiingg/RemoteCodex/native/worker-agent-go/internal/worker/worker_claim_prewarm.go:58,146 e RemoteCodex/native/worker-agent-go/internal/prefetch/scheduler.go: report verificato sha/size e cache source; actual network bytes dalla sorgente I/O; consumption collegato alla lettura effettiva final assembly; dedup se più job usano SHA. Priorità runtime required > verified speculative; cancel/preemption senza rimuovere asset in uso.
## Test e canary
- [ ] HTTP rifiutato, offer repeat, worker already has SHA, download parziale/hash errato, retry, sequenza concorrente race detector, same SHA duplicate; contatori non negativi e nessun falso download.
- [ ] Raw A -> render artifact B: A escluso final prewarm, B verificato e consumato. Cambio worker annulla/resetta receipt, prewarm non blocca FINALIZE.
- [ ] Canary manifest/worker cache cold vs warm su stessi asset, misurare download effettivo e tempo handoff; <=10% downloaded speculative unused come target, preservare 100% runtime evidence, no regressione delivery. Spegnere soltanto speculativo se telemetria insufficiente o budget esaurito.
Dipende PR27-01. Collegato a SL-17/18 e recovery prefetch; non modificare certificazione.

## Mappa dei percorsi nel codice
Producer: prewarm_batcher.go, remote_final_job*.go in internal/app/modules/script. Master: store_asset_prewarm.go in DataServer/internal/store; asset_prewarm.go in DataServer/internal/handlers/server/pipeline.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
