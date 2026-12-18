# M51-01 — Lease persistente della preparation

Priorità: P0 · Master 51 + Worker 57  
Stato: enforcement iniziale implementato su Master; recovery dal checkpoint, fencing di ogni side effect e prova di trasferimento 2 GB restano da chiudere.

## Problema da chiudere

Un TTL assoluto non descrive né l'avanzamento né un trasferimento bloccato. La
preparation deve poter superare il vecchio TTL mentre i byte progrediscono,
terminare entro un limite massimo e impedire a esecutori obsoleti di scrivere.

## Evidenza locale

Il Master implementa già rinnovo persistente CAS del task e lease che legano
worker, lease e revision; il Worker invia `TaskLeaseRenewal`, checkpoint di
download e `last_progress_at` nel runtime heartbeat. Prima della modifica il
Master rinnovava anche preparation bloccate e non aveva una deadline assoluta.
Non viene introdotto un secondo lock di job.

## Implementazione

1. Il rinnovo legge il runtime del task per identità completa
   (attempt/lease/worker); per `prefetching`, `waiting_runtime_assets` e
   `verifying_assets` applica 120 s senza progresso e 60 min assoluti.
2. Alla scadenza, il Master rifiuta il rinnovo e accoda `cancel_job` con chiave
   idempotente per task/lease, così i rinnovi ripetuti non riempiono l'outbox.
   Il comando porta `PREPARATION_NO_PROGRESS` o `PREPARATION_MAX_DURATION`; il risultato di
   cancellazione attraversa la normale transazione d'ingestione, così retry e
   stato del parent Job restano coerenti. Se il worker non risponde, il lease
   non rinnovato viene gestito dal reconciler esistente. Assembly e publishing
   non sono soggetti a questi limiti.
3. I checkpoint asset esistenti persistono byte, hash e lease generation; il
   worker aggiorna il timestamp di progresso durante il trasferimento. La
   deadline assoluta non si sposta con il progresso.
4. Alla scadenza, richiedere la cancellazione del job e recuperare solo asset
   mancanti o non verificati, riusando quelli già nel CAS.
5. Rendere ogni commit finale fenced: un lease vecchio non può aggiornare job,
   asset o stato runtime.
6. Scegliere i default da misure e limiti configurabili; i valori 90s/15s/120s/
   60m/5 tentativi sono iniziali, non un tuning di produzione già dimostrato.

## Verifica e accettazione

- Unit test deterministico simula 2 GiB a blocchi con orologio avanzato di 15 s
  per checkpoint. Attraversa il vecchio TTL senza scadenza; verificato da
  `go test ./internal/grpcserver -run
  'TestPreparationLease(AllowsSlowTwoGiBTransferWithProgress|FailureUsesProgressAndAbsoluteDeadline)' -count=1`.
- Il test sul Worker 57 con trasferimento di rete realmente rallentato, riuso
  dei byte acquisiti e assenza di `REMOTE_JOB_STALE` resta aperto.
- Test di stallo: scatta il no-progress timeout e un retry riparte dal progresso
  persistito.
- Test di deadline assoluta e di fencing: l'esecutore vecchio non può scrivere
  dopo scadenza/reclaim.
- Unit test Master: preparation lenta con progresso oltre il vecchio TTL resta
  rinnovabile; stallo e limite assoluto scadono; rendering resta fuori da questi
  limiti.
- Crash/restart tra download, verifica e promozione: nessun blob parziale visibile.

## Rollout

Enforcement compatibile con il Worker già presente, senza migrazione DB. Nessun
aggiornamento live incluso. Il test lento 2 GB e la verifica del retry dal
checkpoint persistito restano obbligatori prima del rollout.

