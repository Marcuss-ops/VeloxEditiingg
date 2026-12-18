# Performance forensic — Master 51 / Worker 57

Data: 2026-12-18  
Stato aggiornato 2026-12-18: Master 51 e Worker 57 eseguono la release firmata
v1.4.74 (`0abf8826`). Digest Master:
`sha256:afba96e5ad75fbd0429a5964d63c7cb864ede4596a3adf50d368cce40805fc72`;
digest Worker:
`sha256:c1809bb2ae44e45f9352f2f9aaeaebdb89a946db84de9ec47835526548689158`.
Il Master risponde `/health=200` e `/ready=200`. Il container Worker è healthy
e il digest desired/running coincide, ma il worker resta `DRAINING` e non viene
riattivato: la readiness Fleet è ancora `not_ready` e l'asset smoke
`d40894f34839…` resta `QUARANTINED` senza blob. Il trust key dei receipt è
stato configurato tramite FleetController dopo aver riallineato l'helper
host-side supportato. Adozione Producer, ripristino dell'asset quarantinato,
canary e cleanup degli asset cache ancora nella grace period restano aperti.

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
| 1 | [M51-01](01-preparation-lease.md) | Lease preparation, progresso, heartbeat e fencing | Unit 2 GiB simulato oltre TTL verificato; prova Worker reale, recovery e fencing aperti |
| 2 | [M51-03](03-idempotent-prepare.md) | Idempotenza transazionale di PREPARE | Implementato già esistente e verificato |
| 3 | [M51-02](02-persistent-cas-prewarm.md) | CAS e prewarm incrementale | API CAS e ripristino dei blob READY mancanti implementati; manifest e adozione Producer aperti |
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
- La verifica read-only precedente sul Master 51 ha trovato lo storage key
  mancante per l'asset smoke `d40894f34839…`; non è ancora stata verificata una
  riparazione automatica dalla sorgente Drive. Il 2026-12-18 la v1.4.74 è stata
  installata localmente sul Master e distribuita via FleetController al Worker.
  Nessun job era attivo durante l'aggiornamento. Il Worker è healthy a livello
  container, ma rimane escluso dal dispatch finché smoke/readiness non passano.
- La cache Worker ha 1.348 entry esaminate, tutte con `last_used_at` entro la
  grace period configurata di 24 ore; il cleaner ne ha rimosse zero e non ha
  trovato lease o riferimenti futuri per quelle entry. Non sono state forzate
  cancellazioni; la prossima eviction resta affidata alla policy automatica.
- Producer 77 resta fuori da questo repository: il codice Master/Worker deve
  rimanere compatibile e il lavoro Producer è registrato come dipendenza esterna.
- Prima di dichiarare il target 50 secondi serve benchmark end-to-end con tempi
  di fase comparabili e artefatti identificati per digest.

