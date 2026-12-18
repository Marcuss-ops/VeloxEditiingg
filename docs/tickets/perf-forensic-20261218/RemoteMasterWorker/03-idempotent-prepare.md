# M51-03 — Idempotenza transazionale dei job remoti

Priorità: P0 · Master 51  
Stato: da confrontare con l'idempotenza già presente su job ID/PREPARE.

## Problema da chiudere

Un timeout dopo il commit del job non deve creare un secondo remote job al retry.
La chiave proposta è stabile rispetto a retry e riavvio:
`producer_id + parent_job_id + plan_sha256`.

## Evidenza locale

Il submit normalizza un `IdempotencyKey`/job ID e gli invii al remote engine
propagano già `Idempotency-Key`; PREPARE/FINALIZE persistono richieste e stato.
Verificare che il vincolo univoco sia sulla chiave composta e che le richieste
con la stessa chiave ma piano diverso siano rifiutate, non sovrascritte.

## Implementazione

1. Calcolare una chiave canonica da producer, parent e SHA-256 del piano
   normalizzato (escludere token, URL firmati e campi volatili).
2. Aggiungere indice univoco persistente e migration compatibile; preservare
   l'identità di job esistente e fornire una proiezione/lookup indicizzata.
3. Creare record di idempotenza e job/PREPARE nella stessa transazione; risolvere
   le collisioni concorrenti leggendo il record vincente.
4. Stessa chiave e stesso payload: restituire sempre lo stesso remote_job_id e
   stato. Stessa chiave con producer/parent/plan diversi: conflitto permanente.
5. Conservare il record per la durata dei retry e dell'audit; definire retention
   solo con vincoli FK e storico chiariti.

## Verifica e accettazione

- Cinque submit concorrenti uguali producono un solo job e lo stesso ID.
- Test con connessione interrotta dopo commit e prima della risposta: il retry
  recupera il job già creato.
- Chiave riusata con hash di piano diverso restituisce conflitto senza mutazioni.
- Test migration da database precedente e crash transaction rollback.

## Rollout

Deploy schema additive prima del writer; dual-read breve se necessario, poi
monitorare conflitti e duplicati. Nessun cambio al protocollo Producer finché
Producer 77 non applica la stessa chiave stabile.

