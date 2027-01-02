# PR27-05 — Separare coda producer, lavoro GPU/CPU e attesa remota durevole

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
7 job: coda locale tabellare 171,4 min totali, 24,5/job; Lethicia 88,5 min, Riina 43,2. Quattro Azoulay FALLITI dopo attesa ~54 min e 12–18s di esecuzione. PipelineGen generation_handler.go:73-124 mantiene semafori longform/verbatim, :153-174 tenta acquire/defer e :402-409 lo prende in handler; non è dimostrato che tutti i run tengano il permit durante polling remoto: verificare runner yield effettivo e log. repository_claims_lane.go già implementa una parte lane; non creare scheduler parallelo.
## File e modifiche
- PipelineGen/internal/capabilities/scripts/jobs/generation_handler.go:73-124,153-174,402-409: misurare enqueue, claim, semaphore_wait, admission, active local, remote attach/poll. Spostare admission pesante prima di claim (atomic policy), senza occupare attempt per permit negato. Trasformare permit longform in lease di fase; release con defer su errore, cancel; non rilasciarlo mentre GPU child è ancora in uso.
- internal/kernel/job/scheduling_descriptor.go e lane resolver del package jobs: lane canonica persistita per script longform/verbatim, non inferita continuamente; migrazione compat e indice. Classificare CPU prep, GPU render fanout, remote_wait/attach, finalize I/O. Mantenere limite globale e per fase.
- internal/platform/sqlite/jobs/repository_claims.go:143-173,249, repository_claims_lane.go:19-110, worker_polling.go:38: usare stessa transazione per candidate/permit; fairness aging e retry/backoff da eligible_at; nuove metriche distinct jobs, denied, phase active, wait. Evitare retry loop che occupa worker e nuovo created_at.
- internal/capabilities/scripts/runner_lifecycle.go: checkpoint remoto persistito prima di yield (job ID, digest, attempt, next_poll_at); verifica ownership CAS, recovery idempotente; wake tramite evento remoto o poll bounded. Se già implementato, correggere solo path che non yieldano. Non moltiplicare upload/final assembly al resume; conservare end-to-end submitted_at.
- remote_final_job.go:72 e finalization submitter: tracciare lavoro locale vs handoff vs attesa remota, release compute lane solo a checkpoint commit e dopo drain; per polling mantenere piccola quota separata con backoff.
## Test
- [ ] 3 longform in remote_wait non impediscono a quarto di iniziare local prep quando GPU libera; durante render non si supera cap.
- [ ] Retry/clash, crash prima/dopo checkpoint, cancel, restart: un solo remote job, un solo output, nessun permit leak.
- [ ] Job breve non starve dietro longform; job vecchio non starve dietro brevi. Test cap=1,2,3 e mixed workloads.
- [ ] Export breakdown sette job, distinzione claim wait/semaphore/remote_wait. Benchmark end-to-end stesso workload, target p95 attesa locale in presenza di capacità compatibile <2 min, zero starvation.
Dipendenze PR27-01,02; coordinare LEAN-08 e PR27-06 per fail-fast.

## Mappa dei percorsi nel codice
Producer: internal/capabilities/scripts/jobs/longform_lane.go e generation_handler.go, internal/platform/sqlite/jobs/repository_claims.go e repository_claims_lane.go, internal/capabilities/jobs/worker_polling.go, internal/capabilities/scripts/runner_lifecycle.go, internal/app/modules/script/remote_final_job.go.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
