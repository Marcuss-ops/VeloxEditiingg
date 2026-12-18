# Performance forensic — Master 51 / Worker 57

Data: 2026-12-18  
Stato: audit locale avviato; nessun deploy o accesso ai server 51/57 in questa fase.

## Obiettivo

Ridurre attesa e lavoro ripetuto mantenendo il flusso Producer 77 → Master 51 →
Worker 57 → Google Drive. L'assembly resta sul Worker; non si aggiungono worker.
Le stime 25,4 / 98,6 / 17,3 / 25,8 secondi provengono dal report fornito e non
sono state ricalcolate da database o metriche di produzione.

## Stato iniziale verificato nel codice

- Il Master ha già lease task persistenti, rinnovo CAS legato a worker/lease/revision
  e riconciliazione delle esecuzioni.
- Il Worker ha già heartbeat dei lease, trasferimenti asset con integrità,
  prefetch/prewarm e cache locale protetta da lease.
- Il Master espone già prewarm persistente con readback, autenticazione M2M e
  deduplicazione degli asset per SHA-256.
- La delivery ha già storage/outbox, lease, rinnovo, retry e idempotenza lato
  destination; il Worker ha upload artefatti riprendibile.
- `GET /api/v1/jobs/capabilities` legge il registry Worker in memoria; il
  comportamento e la latenza vanno misurati prima di sostituirlo con un altro
  snapshot o endpoint.
- Il submit ha già idempotenza per job ID e il dry-run esistente è read-only;
  restano da verificare la chiave producer/parent/plan e il contratto PREPARE.

Questi elementi sono evidenza di codice, non prova del loro stato sui server
remoti. I ticket richiedono di estendere i contratti esistenti solo dove emerge
una lacuna misurabile.

## Ticket e sequenza

| Ordine | Ticket | Tema | Stato |
|---:|---|---|---|
| 1 | [M51-01](01-preparation-lease.md) | Lease preparation, progresso, heartbeat e fencing | Audit/implementazione |
| 2 | [M51-02](02-persistent-cas-prewarm.md) | CAS e prewarm incrementale | Audit/implementazione Master; Producer 77 esterno |
| 3 | [M51-03](03-idempotent-prepare.md) | Idempotenza transazionale di PREPARE | Audit/implementazione |
| 4 | [M51-05](05-capabilities-avcc.md) | Snapshot capability e compatibilità codec | Audit/implementazione |
| 5 | [M51-04](04-async-drive-delivery.md) | Confine assembly/delivery persistente | Audit/implementazione Master/Worker |
| 6 | [M51-06](06-status-longpoll-dryrun.md) | Status, long polling e dry-run | Audit/implementazione Master |
| 7 | [W57-01](07-worker-concurrency.md) | Slot Worker, output persistente e recupero | Audit/implementazione Worker |

## Gate comuni

- Non cambiare `worker_id`, protocollo o destinazione dell'assembly senza una
  migrazione compatibile e prove specifiche.
- Ogni cambiamento di schema è forward-only e deve avere migration test.
- I test devono simulare timeout, riavvio e concorrenza; non basta aumentare TTL
  o aggiungere retry.
- Nessuna modifica o query sui DB live, nessun accesso SSH, restart o deploy senza
  istruzione esplicita separata.
- Producer 77 resta fuori da questo repository: il codice Master/Worker deve
  rimanere compatibile e il lavoro Producer è registrato come dipendenza esterna.
- Prima di dichiarare il target 50 secondi serve benchmark end-to-end con tempi
  di fase comparabili e artefatti identificati per digest.

