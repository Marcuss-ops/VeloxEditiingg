# Performance forensic — Master 51 / Worker 57

Data: 2026-12-18  
Stato: le immagini firmate v1.4.65 sono disponibili; il Worker 57 ha quel digest ma resta in `DRAINING` perché lo smoke trova l'asset configurato in quarantena. Le nuove API CAS sono in preparazione per la release v1.4.66. Il servizio Master locale usa ancora il digest precedente.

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
- `GET /api/v1/jobs/capabilities` ora legge il registry Worker in memoria senza
  query SQLite; disconnessione e replacement session aggiornano lo snapshot.
- Submit ha chiave forwarding univoca, creazione atomica job/task/delivery e
  controllo SHA del payload; il producer deve mantenere la stessa chiave tra retry.
- Master ha prewarm persistente/readback e Worker cache content-addressed. Il
  CAS Master ora espone controllo batch `missing` e upload raw streaming
  `PUT /api/v1/cas/blobs/:sha256`; Producer 77 deve adottarli e congelare il
  manifest prima del submit.
- Delivery Drive ha runner persistente separato dall'assembly; il Worker conserva
  slot distinti e ora permette di configurare la concorrenza speculative prewarm.

Questi elementi sono evidenza di codice, non prova del loro stato sui server
remoti. I ticket richiedono di estendere i contratti esistenti solo dove emerge
una lacuna misurabile.

## Ticket e sequenza

| Ordine | Ticket | Tema | Stato |
|---:|---|---|---|
| 1 | [M51-01](01-preparation-lease.md) | Lease preparation, progresso, heartbeat e fencing | Enforcement iniziale; test slow-transfer/recovery aperti |
| 2 | [M51-03](03-idempotent-prepare.md) | Idempotenza transazionale di PREPARE | Implementato già esistente e verificato |
| 3 | [M51-02](02-persistent-cas-prewarm.md) | CAS e prewarm incrementale | API CAS Master implementate; manifest e adozione Producer aperti |
| 4 | [M51-05](05-capabilities-avcc.md) | Snapshot capability e compatibilità codec | Snapshot in-memory; fingerprint matrix da documentare |
| 5 | [M51-04](04-async-drive-delivery.md) | Confine assembly/delivery persistente | Outbox Master verificata; Worker→Drive diretto non previsto |
| 6 | [M51-06](06-status-longpoll-dryrun.md) | Status, long polling e dry-run | Long poll implementato; adozione Producer aperta |
| 7 | [W57-01](07-worker-concurrency.md) | Slot Worker, output persistente e recupero | Prewarm configurabile; benchmark concurrency aperto |

## Gate comuni

- Non cambiare `worker_id`, protocollo o destinazione dell'assembly senza una
  migrazione compatibile e prove specifiche.
- Ogni cambiamento di schema è forward-only e deve avere migration test.
- I test devono simulare timeout, riavvio e concorrenza; non basta aumentare TTL
  o aggiungere retry.
- Nessuna query diretta sui DB live è stata eseguita. La release v1.4.65 è
  firmata; l'update Worker è riuscito, ma il suo resume è stato rifiutato dallo
  smoke per un asset `QUARANTINED`. Il Master non è stato riavviato perché il
  servizio è root-owned e non è stato usato `sudo`.
- Producer 77 resta fuori da questo repository: il codice Master/Worker deve
  rimanere compatibile e il lavoro Producer è registrato come dipendenza esterna.
- Prima di dichiarare il target 50 secondi serve benchmark end-to-end con tempi
  di fase comparabili e artefatti identificati per digest.

