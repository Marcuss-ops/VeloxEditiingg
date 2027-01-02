# PR27-08 — Ottimizzare il fresh render con profiling end-to-end e encode certificato

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Localized phase 11,7–36,0 min a concurrency=6. Somma tabellare 171,8 min, non 160,1 (la seconda cifra omette Malanga); overlay e audio corrono in parallelo. Fresh 39/39, 46/48, 45/47, 39/39 su vari job. Non basta per imputare il tempo al solo encoder GPU. Misurare local queue, RenderingGen queue, decode, filter, encode, upload. RenderingGen canonical_encode.go già ha fast path remux se certificato.
## File e azioni
- PipelineGen/internal/capabilities/scripts/runner_localized_render.go e runner_localized_render_coalesce.go: log per unique recipe, cache status, enqueue_at, accepted_at, render_start/end, artifact verified; traccia queue/local prep/remote; bounded concurrency per phase/target, separare I/O da GPU. Evitare N CPU subprocessi senza cap, rispettare backpressure worker.
- RenderingGen/renderinggen/internal/processor/gpu_run.go:59 e render_selection.go:30: timing monotonic per decode/filter/frame render/encode, device+profile/encoder selection, frames out, fps, NVENC utilization/VRAM, CPU threads, queue reason. Rendere fallback CPU esplicito, non silenzioso, e documentare compat. Misurare frame stall e primo frame.
- RenderingGen/renderinggen/internal/processor/canonical_encode.go:138-211,252-294: conservare copy/remux se receipt attestato e stream compat; altrimenti una sola normalizzazione, eliminare eventuale secondo encode solo quando il nuovo output è certificabile dal Master. Profilare decoder/encoder, scale, texture readback e upload; mantenere output codec, SPS/PPS avcc, profile, color, timebase e exact frames. Negoziare capability e native_avcc_sha256 con PipelineGen e VeloxEditing; vietato rendere globalmente permissiva la validazione.
- RenderingGen/queue/internal/repository/postgres/claim.go:69,137: misurare wait per lane/capability, claim->start e reservation/release; fairness, cap effettivo, assegnare solo phase compatibili. Evitare overcommit della medesima GPU tramite più sessioni.
- VeloxEditiingg/RemoteCodex/native/worker-agent-go/internal/worker/worker_capacity.go:40,62,116 e DataServer/internal/store/worker_capacity.go: risorse reali per phase, non soltanto slot dichiarati; integrare scheduling PR27-02/03 senza mescolare capacity producer e renderer.
## Esperimento ripetibile
- [ ] Stesso dataset cold, 1/2/3/4/6 concurrent, almeno 3 run per punto; fissare revision, preset, input, fps/profile, device e ambiente. Raccogliere p50/p95 RTF (render seconds/media seconds), wall, fps aggregate, p95 frame stall, GPU mem peak, CPU/io, encode fallback, queue wait.
- [ ] Se decode/CPU saturi, ridurre threads e duplicazioni; se GPU sotto-utilizzata, aumentare solo fino al knee; se upload domina, pipeline I/O async limitata; scegliere da misure, non aumentare cap ciecamente.
- [ ] Canary copy/remux certified vs legacy reencode: exact frame count/duration, SPS/PPS, audio sync, accepted artifact, rappresentative golden frames. Reject mismatch; no change default finché verde.
- [ ] Soglia proposta: 20–30% riduzione cold render critical path a qualità identica o migliore, dopo benchmark; zero stalled/failed e zero extra reencode non richiesto. Se profilo non consente target, documentare dati e nuova soglia.
Collegare issue #46 e PR27-07/13. Non confondere wall localized con tempo GPU.

## Mappa dei percorsi nel codice
Producer: runner_localized_render*.go in internal/capabilities/scripts. Renderer: renderinggen/internal/processor e queue/internal/repository/postgres. Master: RemoteCodex/native/worker-agent-go/internal/worker e DataServer/internal/store.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
