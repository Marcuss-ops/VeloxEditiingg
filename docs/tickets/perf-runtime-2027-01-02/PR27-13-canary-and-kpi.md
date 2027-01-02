# PR27-13 — Canary cross-repo e criteri oggettivi di chiusura performance

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Scopo
Nessun ticket performance si chiude al merge. Il report 01–02/01/2027 è input di analisi, non lettura live di DB/host. Usare nuove misure riproducibili con revisioni effettivamente deployate; le baseline tabellari sono arrotondate. 7 job: queue locale 171,4m, localized 171,8m inclusa Malanga, overlay 77,1m circa; queue remote riportata 173,4m non equivale a eligible wait. Pesi paralleli e metriche cumulative non additive. Garlasco soldi anomalia timing da triagiare; non usare per promessa risparmio.
## Implementazione ed evidence
- PipelineGen/internal/platform/remotejob/client_wire.go e internal/app/modules/script/remote_final_job.go: conservare timing v2 PR27-01 e receipt; report per pipeline trace_id/job_id/attempt con cache categories; niente secrets/URLs firmati.
- PipelineGen/internal/capabilities/scripts/jobs/generation_handler.go e repository_claims*: export submitted/eligible/claimed/permit intervals; failure typed; checkpoint, resume e worker phase capacity. runner_localized_render, runner_phase_overlay_render, runner_phase_audio: unique recipes/count, cache miss reasons, per-lane timings e critical path, final checksum.
- VeloxEditiingg/DataServer/internal/metrics/collector_scheduling.go, queue_telemetry.go e store migrations: eligible queue, reasons, offers accepted/released, active/cap, finalize evidence; report canary joint da trace, confrontare con SQLite. RenderingGen/queue/internal/repository/postgres/claim.go e renderinggen/internal/processor/gpu_run.go: queue/compute timings, throughput/mem/fallback/quality config.
- Aggiungere in docs/tickets/perf-runtime-2027-01-02/ una cartella evidence per run (redacted JSON/CSV + report MD), no binary video/secrets, commit SHAs di tutte le repo, host roles, service flags, hardware/CPU, concurrency, dataset digest, clock offsets. Script benchmark versione nel repo che possiede il runner, non scrivere schema SQL inventato: introspect PRAGMA/table schema prima di query.
## Protocollo benchmark
1. Freeze 3 fixture: Malanga warm 38 clip, longform fresh simile Riina/Prime, overlay-heavy simile MrBeast; più Totti failure reproduction e canary 287 asset. Mantenere revision/input/profile/fps/assets/sound equivalenti, checksum manifest. Report 3 run cold (cache namespace nuovo o isolated), 3 warm (same physical plan) per config; non cancellare cache produzione.
2. Baseline A e candidate B con pari load; alternare ordine e controllare competitor jobs. Concurrency sweep 2 vs 3 longform e 1/2/3/4/6 GPU; comparare median, p95 (campione esplicitato), RTF, throughput completed/hour, failure/retry e CPU/GPU/I/O. Non sommare tempi paralleli; critical path DAG e wall end-to-end.
3. Definire KPI: eligible wait p95 <2m quando slot idoneo libero; zero starvation/cap overrun, <=10% truly downloaded speculative unused, >=95% warm cache su unchanged fixture, no invalid deterministic enqueue, zero duplicate final output, zero missing verified runtime assets. Cold target iniziale 20–30% critical path reduction condizionato dal profiling; warm audio/handoff specifici nei ticket. Rebaseline se dataset diverso.
4. Qualità: golden frames per overlay date/numbers/events/phrases/images/typewriter, alpha/z-order, timing e lane placement; audio sample duration/loudness/SFX sync, source bounds, decoded frame count/color/profile, stream/certifier e MP4 SHA receipt; audit final delivery. Non approvare speedup con placeholder, clip eliminate o certificazione abbassata.
5. Rollout canary singolo → 3 → mixed wave; config flags per rollback, vecchi client/worker compat, migrate schema additive. Rollback se failure, checksum mismatch, starvation o p95 regressione significativa. Conservare audit.
## Criteri finali
- [ ] Totti errore riprodotto con cause typed e rerun completo; almeno un Azoulay rerun/fail-fast.
- [ ] Post-fix 287 verified_logical, missing_evidence=0, assembly partito/concluso e delivery.
- [ ] LEAN-01..09 runtime gates, comprese lease accepted/offered >95%, release per reject, retention DB, quarantine e admin audit; non dichiarare verde senza dati.
- [ ] Tutti PR27-01..12 chiusi solo con proof, test CI, benchmark before/after e canary link; aggiornare issue #46/#40/#37/#8 se pertinente, non chiuderle automaticamente.
- [ ] Segnalare unresolved runtime root causes e tradeoff; nessun SLA o minuti risparmiati garantiti da static analysis.

## Mappa dei percorsi nel codice
Percorsi autorevoli indicati nei ticket PR27-01..12. Producer: runner*.go in internal/capabilities/scripts; repository_claims*.go in internal/platform/sqlite/jobs. Master: queue_telemetry.go in DataServer/internal/handlers/server/pipeline.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
