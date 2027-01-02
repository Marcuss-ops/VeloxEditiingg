# PR27-12 — Ridurre handoff e final assembly evitando trasferimenti/re-encode duplicati

**Priorità:** P1 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Handoff v3/v4 26–42s; Garlasco vecchi 133–472s. Master execution 2,7–3,8m. Non comparare direttamente workload diversi; Garlasco soldi riporta exec 0,2m ma handoff 164s, anomalia di definizione/attempt da chiarire PR27-01. Handoff non va aggiunto se già compreso. Il codice ha percorsi split, legacy e local, con guard per overlay.
## Piano per file
- PipelineGen/internal/app/modules/script/remote_final_job.go:340-369,398-445: tracciare manifest build, hash/probe, CAS exists, actual bytes upload, PREPARE/FINALIZE RPC e waiting; dedup per SHA+size; bulk HEAD/manifest check dove endpoint supporta; limitata parallel I/O su missing set; no prewarm duplicato col percorso PR27-04. Riutilizzare receipt dello stesso artifact e non rehash file immutabile se trusted certificate.
- remote_final_job_split.go:27-45,169-223: capability gating, prepare early solo se riduce critical path reale; persist envelope digest/revision, verify asset admission e missing evidence, finalize idempotente; niente double submission su resume. Compatibility downgrade esplicito, no fallback dopo ambiguous committed response finché reconcile.
- finalization_mode_submitter.go:57-117 e internal/capabilities/scripts/finaljob/local_clip_submitter.go:304-345: selezione mode certificata secondo overlay requirements e local path/receipt; local fast path esistente non accetta overlay o path mancanti, non forzarlo per overlay-rich. Valutare solo same-output certificato; decisione costo/capacity basata su misure e fallback safe.
- VeloxEditiingg/DataServer/internal/handlers/server/pipeline/job_prepare_finalize.go: idempotent CAS della preparation e finalization; missing SHA response; evitare inutili HEAD per occorrenza con bulk verified set. Sweeper revision-safe, collegare SL-16/RJ-12. Conservare evidence su crash e retry.
- Master final assembly / worker spool: usare #40 e SL-18/20 come owner dei rispettivi subflow. Seguire call graph reale dal final job executor; profilare copy/remux vs reencode, stream compatibility, overlay composition/audio mux, staging upload/ack. Non inventare file builder non verificati e non saltare reencode se overlay o codec lo impone. Certificare checksum finale, receipt e delivery una sola volta; outbox idempotente, retry alleggerito.
## Test
- [ ] 100 occurrence con SHA duplicati: upload solo unique missing physical assets (network bytes provati), no duplicate submit; same digest attach idempotente, changed digest reject/revision.
- [ ] PREPARE/FINALIZE reply lost, stale sweeper race, upload retry/corrupt, worker change, crash tra spool/commit/upload/ack; assembly singolo e SHA256 consegnato.
- [ ] Benchmark 3 cold/3 warm per dataset overlay-heavy e clip-only; handoff p50/p95, transferred bytes, reused verified, assembly execution, upload. Target warm handoff p95 <=45s su fixture comparabile; non promettere per cold network.
- [ ] Canary 287 asset: verified_logical=287, missing_evidence=0, avvio assembly e MP4 leggibile con receipt/checksum. Nessun bypass overlay, audio sync, source cert.
Dipende PR27-01/04/07/09 e precedenti SL-16/17/18/20.

## Mappa dei percorsi nel codice
Producer: remote_final_job*.go, finalization_mode_submitter.go in internal/app/modules/script; local_clip_submitter.go in internal/capabilities/scripts/finaljob. Master: DataServer/internal/handlers/server/pipeline/job_prepare_finalize.go. Executor/spool e outbox seguire issue #40/SL-18/20.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
