# W57-01 — Worker 57: slot, output e recovery

Priorità: P2 · Worker 57  
Stato: slot render/publisher distinti e upload riprendibile già presenti; la concorrenza speculative prewarm è ora configurabile (default 2, 1..12). Nessun aumento viene applicato al Worker 57 senza benchmark.

## Problema da chiudere

Assembly e upload non devono condividere uno slot lungo; output e progress devono
sopravvivere al restart, senza cleanup anticipato o ricodifica nascosta.

## Evidenza locale

Worker ha lease attivi, cache asset per SHA, protezione contro eviction durante
l'uso, transfer HTTP con retry/resume, pool render/publisher separati e protocollo
artifact upload. La delivery Drive è un runner Master, indipendente dallo slot
assembly Worker.

## Implementazione

1. I task render e publisher hanno contatori/slot separati. Prewarm usa un limite
   globale di trasferimenti configurabile con `asset_prewarm_concurrency` oppure
   `VELOX_ASSET_PREWARM_CONCURRENCY`; default 2, range supportato 1..12. Il
   limite di richieste speculative resta 2.
2. Scegliere la concorrenza solo dopo benchmark controllato 1,2,4,8,12 con I/O,
   CPU, RAM, banda e latenza di render misurati.
3. Dopo assembly verificare output, SHA-256/size, fsync e commit atomico in
   storage; emettere l'evento terminale dopo il readback verificato.
4. Rendere l'upload un task asincrono persistente con idempotency key e lease;
   il processo deve riprendere da upload state/chunk ack dopo restart.
5. Proteggere output e asset referenziati da lease/outbox; pulire solo dopo
   conferma terminale delivery o scadenza retention auditabile.
6. Esporre limiti configurabili di disco/rete e selezionare concurrency da test
   I/O; non aumentarli sulla base del solo tempo medio di assembly.
7. Dimostrare che l'executor usa stream copy quando il piano lo consente; ogni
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

