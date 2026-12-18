# M51-01 — Lease persistente della preparation

Priorità: P0 · Master 51 + Worker 57  
Stato: da implementare dopo audit dei lease correnti.

## Problema da chiudere

Un TTL assoluto non descrive né l'avanzamento né un trasferimento bloccato. La
preparation deve poter superare il vecchio TTL mentre i byte progrediscono,
terminare entro un limite massimo e impedire a esecutori obsoleti di scrivere.

## Evidenza locale

Il Master implementa già rinnovo persistente CAS del task e lease che legano
worker, lease e revision; il Worker invia `TaskLeaseRenewal`. Verificare dove
viene registrato il progresso degli asset e se il rinnovo può continuare anche
senza progresso. Non duplicare il lease task esistente con un secondo lock di
job se i task di preparation possono essere fenced nel medesimo store.

## Implementazione

1. Modellare separatamente `lease_expires_at`, `last_progress_at` e
   `operation_deadline_at` per l'unità persistente di preparation.
2. Registrare byte verificati, asset corrente e identità SHA-256/size; gli
   aggiornamenti devono essere monotoni e condizionati da attempt/lease/revision.
3. Rinnovare il lease solo per un esecutore attivo; il progresso aggiorna il
   timeout di inattività ma mai la deadline assoluta.
4. Alla scadenza, interrompere/revocare l'esecutore e recuperare solo asset
   mancanti o non verificati, riusando quelli già nel CAS.
5. Rendere ogni commit finale fenced: un lease vecchio non può aggiornare job,
   asset o stato runtime.
6. Scegliere i default da misure e limiti configurabili; i valori 90s/15s/120s/
   60m/5 tentativi sono iniziali, non un tuning di produzione già dimostrato.

## Verifica e accettazione

- Test deterministico di download da 2 GB deliberatamente rallentato oltre il
  vecchio TTL: completa con heartbeat/progresso, riusa i byte acquisiti e non
  produce `REMOTE_JOB_STALE`.
- Test di stallo: scatta il no-progress timeout e un retry riparte dal progresso
  persistito.
- Test di deadline assoluta e di fencing: l'esecutore vecchio non può scrivere
  dopo scadenza/reclaim.
- Crash/restart tra download, verifica e promozione: nessun blob parziale visibile.

## Rollout

Migrazione additive e compatibile; prima shadow telemetry, poi enforce dopo
verifica di compatibilità con il Worker 57. Nessun aggiornamento live incluso.

