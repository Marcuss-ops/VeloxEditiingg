# M51-04 — Separare assembly e delivery Drive

Priorità: P1 · Master 51 + Worker 57  
Stato: molte primitive esistono; chiudere il gap sul confine di capacità.

## Problema da chiudere

Il Worker deve liberare lo slot di assembly dopo aver persistito e verificato
l'output. La consegna Drive deve proseguire con stato/outbox, retry e ripresa
indipendenti, mantenendo `SUCCEEDED` subordinato alla delivery verificata.

## Evidenza locale

Master ha già delivery plans, runner persistente con lease/rinnovi/retry e stato
remoto; Worker ha upload artefatti chunked/resumable. Tracciare l'intero percorso
assembly → output persistito → artifact dichiarato → delivery plan → Drive e
misurare quando viene liberato il capacity slot. Non introdurre una seconda
outbox se `job_deliveries`/publication outbox coprono già i passaggi.

## Implementazione

1. Rendere persistenti hash, size, media validation e storage reference prima
   dell'evento terminale assembly.
2. Fare avanzare l'assembly a `ASSEMBLED` solo dopo readback/hash; liberare solo
   lo slot assembly, mantenendo artifact lease/GC protection.
3. Creare/recuperare in modo atomico la delivery outbox e passare a `DELIVERING`;
   il runner esistente gestisce retry, lease e riconciliazione dopo restart.
4. Segnare `SUCCEEDED`/`DELIVERED` solo dopo receipt remoto verificato e writer
   di stato autorevole.
5. Valutare Worker→Drive diretto come fase futura separata: credenziali minime,
   outbox Worker persistente, fencing e revoca; non attivarlo finché non offre
   garanzie equivalenti al relay attuale.

## Verifica e accettazione

- Crash dopo output ma prima del receipt: assembly non viene rifatto e la delivery
  riparte dall'outbox.
- Crash a upload parziale: retry riprende o ripete idempotentemente e controlla
  hash/size/remote object.
- Slot assembly disponibile mentre una delivery lenta continua; delivery slot e
  assembly slot misurati separatamente.
- Nessun job `SUCCEEDED` prima del receipt verificato; GC non elimina output in
  delivery.

## Rollout

Prima test locale di crash/restart e un solo canary approvato. Nessuna modifica a
credenziali o produzione in questa fase.

