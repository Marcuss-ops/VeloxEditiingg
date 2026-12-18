# W57-01 — Worker 57: slot, output e recovery

Priorità: P2 · Worker 57  
Stato: cache protetta e artifact upload riprendibile esistono; misurare il confine.

## Problema da chiudere

Assembly e upload non devono condividere uno slot lungo; output e progress devono
sopravvivere al restart, senza cleanup anticipato o ricodifica nascosta.

## Evidenza locale

Worker ha lease attivi, cache asset per SHA, protezione contro eviction durante
uso, transfer HTTP con retry/resume e protocollo artifact upload. Verificare se
gli slot di esecuzione restano occupati in attesa del Master/Drive e se output
assembly persistito viene riusato dopo il crash.

## Implementazione

1. Separare limiti di concorrenza assembly/upload solo se i pool correnti li
   accoppiano; mantenere budget globale di CPU, RAM, rete e disco.
2. Dopo assembly verificare output, SHA-256/size, fsync e commit atomico in
   storage; emettere l'evento terminale dopo il readback verificato.
3. Rendere l'upload un task asincrono persistente con idempotency key e lease;
   il processo deve riprendere da upload state/chunk ack dopo restart.
4. Proteggere output e asset referenziati da lease/outbox; pulire solo dopo
   conferma terminale delivery o scadenza retention auditabile.
5. Esporre limiti configurabili di disco/rete e selezionare concurrency da test
   I/O; non aumentarli sulla base del solo tempo medio di assembly.
6. Dimostrare che l'executor usa stream copy quando il piano lo consente; ogni
   encode deve essere esplicito nel piano e nelle metriche.

## Verifica e accettazione

- Assembly termina e libera lo slot anche se Drive è lento/irraggiungibile.
- Restart in ciascun punto tra output, artifact declaration, upload e receipt
  recupera il lavoro senza ricodificare né perdere bytes.
- Output non è eliminato prima del receipt verificato; hash e dimensione sono
  controllati anche al readback.
- Stress test di concurrency I/O riporta throughput, p95, CPU, RAM e disco per
  scegliere valori supportati su Worker 57.

## Rollout

Le modifiche restano compatibili con protocollo Worker corrente. Nessun nuovo
worker e nessun restart del Worker 57 live senza approvazione separata.

