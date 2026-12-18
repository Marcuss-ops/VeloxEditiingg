# M51-04 — Separare assembly e delivery Drive

Priorità: P1 · Master 51 + Worker 57  
Stato: delivery asincrona Master già implementata; Worker→Drive diretto non previsto. Verificare con test crash che lo slot assembly e la retention output rispettino il confine.

## Problema da chiudere

Il Worker deve liberare lo slot di assembly dopo aver persistito e verificato
l'output. La consegna Drive deve proseguire con stato/outbox, retry e ripresa
indipendenti, mantenendo `SUCCEEDED` subordinato alla delivery verificata.

## Evidenza locale

Master ha delivery plans e runner persistente con lease, rinnovi, retry e
reclaim; il successo del job è legato allo stato di delivery verificata. Worker
pubblica artefatti tramite protocollo upload resumable, e il runner Drive è
separato dall'esecuzione dell'assembly. Non introdurre una seconda outbox né
spostare credenziali Drive sul Worker.

## Implementazione

1. Mantenere il readback artifact verificato e il commit persistente prima della
   transizione terminale del task.
2. Continuare a usare `job_deliveries`/delivery runner come unica outbox; il
   runner ha lease e retry indipendenti dall'assembly.
3. Tenere `SUCCEEDED` subordinato alla receipt Drive verificata.
4. Nessuna delivery diretta Worker→Drive: sarebbe un cambio di credenziali e
   autorità separato, non necessario per l'architettura attuale.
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
- Eseguire i test di riconciliazione/reclaim del delivery runner e il crash test
  worker output→artifact receipt; documentare la latenza del confine di slot.

## Rollout

Prima test locale di crash/restart e un solo canary approvato. Nessuna modifica a
credenziali o produzione in questa fase.

