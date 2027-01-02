# PR27-02 — Applicare il limite longform atomicamente all’ammissione dei lease

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza dal codice
DataServer/internal/grpcserver/handler_placement.go:80-99 definisce laneCapacityExceeded: legge lane dal payload, conta dopo il lease e tratta errore DB come non exceeded. Nella ricerca dei riferimenti non compare una chiamata operativa del helper. claimAndOfferCandidate (handler_placement_offer_send.go:29-70) effettua claim senza questo controllo. Il CAS in sqlite_task_lease_claim.go:288-392 controlla READY/revision/executor/runtime_assets_pending, non cap globale. Il mutex di sessione non protegge due worker concorrenti. store_lane.go:11-24 conta task join job, non job distinti e non filtra expiry. Questo è un difetto statico; non prova che i 31 min siano imputabili al cap.
## Modifiche per file
- DataServer/cmd/server/bootstrap_grpc.go: propagare MaxConcurrentLongform nella configurazione dello store/claim; default esplicito, 0 semantica documentata, log capacità effettiva. Un solo policy resolver per tutte le entrypoint.
- DataServer/internal/store/store_lane.go: definire unità cap = job attivo longform (se policy richiede task, rinominare e documentare). Contare DISTINCT job_id con lease non scaduto, includendo reservation/offer non confermata finché valida, escludendo terminali e lease rilasciati. Supportare riuso della stessa reservation per task dello stesso job senza doppio consumo.
- Migration SQLite successiva alla 205 jobs.lane: rendere lane canonica al momento intake, backfill dagli spec con regole versionate, audit unknown; indice su stati/lane/lease expiry. Non leggere una lane diversa dal payload al claim.
- DataServer/internal/store/sqlite_task_lease_claim.go:288-392: includere policy nel medesimo write transaction/CAS del READY→LEASED. Pseudocodice: begin write; select job/lane/revision; if expired/invalid -> reject; if new longform job & active reservations >= cap -> typed LANE_CAP_FULL (no attempt, no write); else reserve+claim; commit. Usare lock/transazione supportata dal driver SQLite, retry bounded su BUSY; niente COUNT separato fuori transazione. Verificare anche ClaimNextReadyTask e ingressi non-gRPC.
- DataServer/internal/grpcserver/handler_placement_offer_send.go:29-70: gestire typed denial proseguendo su lane eleggibili, non segnare worker in errore; release idempotente a offer rifiutata. Eliminare helper orfano handler_placement.go:80-99 dopo migrazione; DB error è errore di scheduling, non autorizzazione.
- DataServer/internal/metrics/collector_scheduling.go: metriche reservation/active/cap, denied, expired, queue per lane; verifica cap rispetto a stato DB, no high cardinality.
## Test
- [ ] 50 goroutine, due sessioni worker, cap=2: mai >2 job distinti riservati, nessun attempt per denial.
- [ ] Cap 0/default, job con più task, lease expired, offer reject, crash tra reserve e send, restart, DB BUSY/error: invarianti e recovery.
- [ ] Worker libero può prendere lane non-longform quando longform piena, mantenere priorità/fairness.
- [ ] Benchmark cap 2 vs 3 con mix identico, throughput, p95, CPU/GPU/I/O e errori; scegliere miglior capacità misurata, non maggiore a priori.
## Chiusura
Zero overbooking e zero lease orfani, LEAN-08 verificato live. PR27-01 deve distinguere coda reale. Stabili checksum e output.

## Mappa dei percorsi nel codice
Master: tutti i file sotto DataServer; migration 205_job_lane_and_asset_quarantine.sql. La nuova migration deve avere numero successivo all'ultima esistente, non necessariamente 206.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
