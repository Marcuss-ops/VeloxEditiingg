# PR27-03 — Eliminare starvation da finestra di 64 candidati e affinity/reservation

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
DataServer/internal/grpcserver/handler_placement.go:142 usa ListReadyCandidates(ctx,64). shared/dispatchable/dispatchable.go:95-135 filtra READY e non-pending, ordina priorità/created, LIMIT. handler_placement_select.go:21-86 scarta incompatibili per reservation/affinity/strict prep e se nessuno ritorna nil. Caso riproducibile: primi 64 non compatibili con W2, candidato 65 compatibile; W2 non riceve lavoro pur essendo libero. Non è noto se questo fosse il caso dei job report. Auto-pin e pin operatore non equivalenti.
## Piano per file
- DataServer/internal/store/sqlite_task_query.go:101,108,150-174 e shared/dispatchable/dispatchable.go: introdurre keyset cursor stabile (priority, created_at, task_id) e indice coerente. Filtrare idoneità deterministica già in query ove possibile, senza bypassare asset admission. Query snapshot breve, pagina successiva quando candidate non idonee; budget max per tick per evitare query senza limite.
- handler_placement.go:142,199-222 e handler_placement_select.go:21-86: scan paginato fino a match, exhausted o bounded budget; se budget esaurito schedule continuation/next cursor e wake sul cambiamento. CAS stale -> continua. Non resettare sempre alla stessa prima pagina.
- DataServer/internal/placement/matcher.go:85+: motivo tipizzato (capability, phase, pin hard, affinity soft, reserved, assets pending, lane cap); metriche reason, candidate scanned, exhausted-with-capacity. Rate limit log.
- PipelineGen/internal/app/modules/script/remote_final_job_config.go:41-54: separare worker esplicito da hint automatico, propagare hard vs soft. Rispettare pin operatore; soft pin può scadere dopo finestra configurabile e verifica costo trasferimento vs attesa. Non allentare requisiti capability/certificazione né usare worker draining. Reservations future scadute rilasciate.
- RemoteCodex/native/worker-agent-go/internal/worker/worker_capacity.go:40,62,116 e worker_claimloop.go:20: wake idonei su capacity/lease release/finalize; osservare cap effettivo per phase, debounce con jitter. Cooldown :31-33,106 in handler_placement non deve bloccare indefinitamente dopo cambiamento stato.
## Test
- [ ] 65/129 candidati, primi 64/128 incompatibili, worker libero prende il primo compatibile entro budget/continuation.
- [ ] Pin hard indisponibile non viene aggirato; soft busy fallback solo dopo policy; strict preparation non può partire senza evidence.
- [ ] Inserimenti concorrenti, cursor/tie, CAS stale, expired reservation, offer reject: no perdita/no duplicate. Test fairness job vecchio vs prioritario.
- [ ] Dashboard: worker liberi e READY compatibili non serviti (durata), scan reason; timeline PR27-01 e benchmark con mix reale.
## Done
Zero starvation riprodotta, p95 eligible wait <2 min quando esiste capacità compatibile libera (obiettivo condizionato, non SLA garantito).

## Mappa dei percorsi nel codice
Master: handler_placement*.go in DataServer/internal/grpcserver; worker_claimloop.go in RemoteCodex/native/worker-agent-go/internal/worker; store capacity in DataServer/internal/store/worker_capacity.go. Producer: remote_final_job_config.go in internal/app/modules/script.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
