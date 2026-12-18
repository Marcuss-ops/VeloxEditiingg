# M51-03 — Idempotenza transazionale dei job remoti

Priorità: P0 · Master 51  
Stato: già implementato nel percorso Master locale; ticket chiuso dopo verifica dei vincoli e test. Producer 77 deve mantenere la stessa chiave stabile attraverso i retry.

## Problema da chiudere

Un timeout dopo il commit del job non deve creare un secondo remote job al retry.
La chiave proposta è stabile rispetto a retry e riavvio:
`producer_id + parent_job_id + plan_sha256`.

## Evidenza locale

Forwarding ha vincolo univoco persistente su
`(source_provider, source_job_id, target_executor_id)`; la creazione Job + Task +
delivery plan avviene nella transazione `AtomicForwardAndEnqueue`. Il resolver
confronta il payload SHA persistito: riuso della stessa chiave con piano diverso
produce `ErrIdempotencyKeyReused`/HTTP 409. I retry dopo commit convergono sul
forwarding/job già presente. La chiave non include il SHA nel suo indice: il
payload hash è il vincolo di coerenza.

## Implementazione

1. Usare l'identità source tripla già persistita come chiave stabile; il
   Producer deve riutilizzare `parent_job_id`/idempotency key e non generarne una
   nuova quando il timeout avviene dopo il commit.
2. Riutilizzare il payload SHA già persistito per rifiutare lo stesso source
   key con piano diverso; non aggiungere una seconda tabella d'idempotenza.
3. Job, Task, delivery plan e transizione forwarding vengono committati
   atomicamente; la unique constraint risolve i submit concorrenti.

## Verifica e accettazione

- `go test ./internal/store -run 'TestInsertCreatorForwarding_ConcurrentRetriesConverge|TestAtomicForwardAndEnqueue' -count=1`
- `go test ./internal/creatorflow -run TestPayloadHashIdempotency -count=1`
- Transazione atomica e risposta idempotente coprono il retry post-commit; il
  fault-injection HTTP che tronca la risposta di rete rimane da aggiungere se
  l'adapter Producer richiede quel test a livello transport.

## Rollout

Nessuna migrazione o deploy richiesti nel Master. Verificare che Producer 77
riusi la chiave stabile e riconosca `409 idempotency_key_reused`.

