# PR27-10 — Rimuovere attese overlay artificiali e doppia preparazione, mantenendo fairness

**Priorità:** P1 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Overlay 6–17,3 min; Malanga 11,5 min anche quando clip cached. render_project_fairness.go:12 cap fisso 2 per project, mappa process-local, project ID vuoto bypass; render_queue_submit.go:151-160 acquisisce slot prima del ciclo submit/wait. Non è certo che cap=2 sia il collo di bottiglia runtime: misurare prima. render_queue_items_batch.go:25-113 avvia pre-materializzazione map async e la coda map deve attenderla; verificare se stesso work ripetuto o singleflight join.
## File e soluzione
- PipelineGen/internal/capabilities/scripts/renderqueue/render_project_fairness.go:12: separare fairness queue dal cap locale I/O. Parametro esplicito per phase/worker, default compat, project canonical (fallback tenant/job esplicito e controllato), niente bypass per empty. Se fairness è globale spostare policy autorevole al claim di RenderingGen con durable reservation, mantenere local semaphore solo per preparazione/submit I/O. Release garantito su timeout/reject/cancel/crash, no permit duplicato per attach.
- render_queue_submit.go:130-160 e completion path: cache lookup prima di fairness slot; non tenere slot di submit lungo rendering remoto se policy della coda governa capacità; acquisition/submit/ack durate distinte; idempotency key e receipt persistita. Wait callback fuori dal permit I/O; limitare eventuali pending remote per project a livello autorevole.
- render_queue_items_batch.go:25-113: risoluzione map preparation shared future keyed exact recipe, un solo owner, propagated ctx e deadline; distinguere prepare, upload, wait/render. Bounded worker pool per static/motion/map, no goroutine fanout illimitato. Dispatch mano a mano che dependency pronta, non aspettare item lento se indipendenti.
- RenderingGen/queue/internal/repository/postgres/claim.go:69,137: cap/fairness atomico per project/phase + aged priority, supportare candidate compatibili e backfill, reservation expiry/heartbeat, retry non consuma slot. Metriche per queue/phase, non per project id label.
- PipelineGen/internal/capabilities/scripts/runner_phase_overlay_render.go:215,307; render_queue_completion.go:187,279,308: propagare tempi reali e artifact reuse, phase critical path rispetto audio/localized (max, non somma); ordinare publish timeline per occurrence, non ordine completion.
## Test
- [ ] A 40 overlay, B 2: B non starve; no empty project bypass, no capacity overcommit su 2 processi; lease release su reject/cancel/crash. Warm cache non attende slot remoto.
- [ ] Map duplicate preparation 10 identiche -> un preparatore, tutti waiter ricevono errore o risultato uguale; cancellation isolation.
- [ ] Benchmark cap 2/3/4/6 e mix static/motion/map/overlay+audio parallelo; measure project_wait, renderer_queue, compute, stage bytes, CPU/GPU/mem, throughput, p95. Scegli knee; nessun aumento arbitrario.
- [ ] Overlay warm target PR27-09; cold critical path ridotto rispetto baseline con invarianti visuali, nessuna starvation o OOM.
Dipende PR27-09 e PR27-13, coordinare PR27-02/03.

## Mappa dei percorsi nel codice
Producer: render_project_fairness.go, render_queue_submit.go, render_queue_items_batch.go e render_queue_completion.go in internal/capabilities/scripts/renderqueue; runner_phase_overlay_render.go in internal/capabilities/scripts. Renderer: queue/internal/repository/postgres/claim.go.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
