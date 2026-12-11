# Ticket — PREPARE anticipato del final job, riferimenti SQLite e cache worker

**Data:** 2026-12-09  
**Priorità:** P0 per il contratto PREPARE; P1 per integrità DB e retention worker  
**Stato:** IN CORSO — cache worker risolta; protocollo PREPARE e riconciliazione DB aperti
**Ambito:** Velox Master 51, PipelineGen Producer 77, worker remoto 57

## Obiettivo

Chiudere i residui emersi durante la riparazione del worker 57 e del canale
social: avviare la preparazione del final job mentre viene composto l'audio,
riconciliare i riferimenti SQLite orfani senza perdere la traccia storica e
definire una retention verificabile per i prepared windows del worker.

## Evidenza verificata il 2026-12-09

### PREPARE del final job

- Il Producer avvia oggi lo split PREPARE solo dopo `audio_compile` e il
  builder dereferenzia `FinalAudio`; anticipare il launch senza cambiare
  contratto produce un envelope incompleto o un panic.
- Il ticket Producer correlato è
  [`PipelineGen/docs/tickets/2026-12-04-speed-wave/01-FINALJOB-SPLIT-PREPARE-NO-OVERLAP.md`](../../../PipelineGen/docs/tickets/2026-12-04-speed-wave/01-FINALJOB-SPLIT-PREPARE-NO-OVERLAP.md).
- Il Master deve distinguere un PREPARE di video/sorgenti con audio differito
  dal FINALIZE, che continua a richiedere il master audio certificato. La
  modifica deve essere versionata e mantenere compatibilità con i client
  attuali.

### SQLite del Master 51

- DB live: 8,387,608,576 byte. È stato creato uno snapshot SQLite coerente,
  aperto in modalità `immutable=1` e rimosso dopo l'audit; il DB live non è
  stato modificato.
- `PRAGMA integrity_check` restituisce `ok`.
- `PRAGMA foreign_key_check` restituisce 1,406 violazioni:
  - `deployment_records → workers`: 444;
  - `artifact_uploads → jobs`: 334;
  - `artifact_uploads → artifacts`: 334;
  - `m2m_audit_log → m2m_api_keys`: 227;
  - `job_delivery_plans → delivery_destinations`: 58;
  - `job_delivery_plans → jobs`: 4;
  - `artifact_gc_candidates → artifacts`: 4;
  - `asset_sources → assets`: 1.
- Stato asset: 676 `QUARANTINED`, 8,362 `DELETED`. `VACUUM INTO` stima
  157,814,784 byte recuperabili; nessun vantaggio giustifica una riscrittura
  o sostituzione del DB.
- Classificazione live in sola lettura dei riferimenti orfani:
  - `deployment_records`: 444 righe per tre worker storici rimossi; ultimo
    deployment tra il 28 e il 31 ottobre 2026. Non sono worker correnti e non
    vanno ricreati come nodi schedulabili.
  - `artifact_uploads`: 318 `COMPLETED` e 16 `EXPIRED`; in tutti i casi sono
    assenti sia il job sia l'artifact. Sono record terminali, ma vanno mantenuti
    nell'archivio operativo/audit prima di rimuoverli dalla tabella con FK.
  - `m2m_audit_log`: 227 richieste `jobs.submit` respinte associate al client
    sintetico `anonymous_rejected`; la cronologia va conservata senza creare
    una credenziale utilizzabile.
  - `job_delivery_plans`: 58 righe verso tre destinazioni di test eliminate;
    quattro righe hanno anche il job assente.
  - `artifact_gc_candidates`: 4 righe terminali `DELETED` senza artifact.
  - `asset_sources`: 1 origine `file` del test E2E del 19 giugno senza asset.
- Questi risultati restringono la riconciliazione: mantenere la cronologia di
  deployment e le richieste rifiutate; archiviare prima i record terminali
  dipendenti da job/artifact/destinazioni eliminate. Non ripristinare worker,
  destinazioni o credenziali operative solo per far passare il controllo FK.
- Non cancellare record orfani finché ogni categoria non ha una decisione
  documentata: ricostruzione del parent, archiviazione con audit o rimozione
  esplicita con backup e conteggi pre/post.

### Cache del worker 57

- Prima della pulizia, `/var/lib/velox-worker/cache/prepared-windows` conteneva
  7.821 MP4 per 15.376.372.746 byte, tutti con più di 13 giorni. Il worker era
  drenato e senza job attivi; rimossi soltanto gli MP4 oltre 7 giorni.
- Il controllo dopo la pulizia ha trovato zero MP4 oltre 7 giorni. Il worker è
  stato riattivato e verificato `CONNECTED/HEALTHY`; immagine e digest sono
  rimasti invariati. Lo spazio libero è salito a circa 118 GB.
- Il codice worker attualmente distribuito non registra `video.prepare.window`
  e non contiene un consumer dei prepared windows. Quindi non aggiungere una
  retention timer a un percorso che oggi non scrive questi file: la pulizia del
  residuo storico è conclusa. L'asset cache distinta (circa 1.6 GB) è rimasta
  intatta.

### Verifica SHA del cache Drive — 2026-12-10

- Il report dell'incidente Belén/Stefano indica che un `velox-drive://<id>`
  sovrascritto in Drive può riusare sul Master un asset locale registrato con
  lo SHA precedente. Il Worker verifica già lo SHA dichiarato dal piano, ma
  prima della correzione il bridge 51 non riceveva quel digest e non poteva
  distinguere un cache hit valido da una revisione Drive obsoleta.
- Modificato il protocollo interno: il Worker trasmette `expected_sha256` al
  bridge Master; il Master riusa l'asset locale solo se lo SHA coincide,
  altrimenti risolve di nuovo Drive e verifica il digest prima della
  registrazione. Un contenuto remoto diverso da quello certificato dal job
  viene rifiutato con HTTP 409. Il parametro è opzionale per i client legacy.
- Il Worker 57 ha già la gestione di HTTP 416: elimina la partial stale e
  riparte dal byte zero. La suite mirata worker e i package test del Master
  sono verdi localmente.
- **Deploy coordinato completato il 2026-12-10:** il Master 51 esegue il
  commit `92d4db7fb4add122bc7f8f300b6e8bc7b20de308` dall'immagine firmata
  `ghcr.io/marcuss-ops/velox-server@sha256:7cd9d94cbbf406378f7bc8ab0f90de64bb073756e2f679b30e338e8b184e8496`;
  `/health/ready` è `ready`. Il worker `host_57_129_132_133` esegue
  `ghcr.io/marcuss-ops/velox-worker@sha256:15150cdb9658331384cc82571cf9fdbb404596964faff96d33dd3f8104521fee`,
  `CONNECTED/HEALTHY`, readiness presente e `digest_match=true`.
- Release certificate: workflow Master `48569285003` e worker
  `48569285563`, entrambi conclusi con successo; update FleetController
  `8436e7f8-3a56-4fca-8891-3be6df0e8316`, smoke
  `7dabe543-6ba3-4c07-84ef-4bfa27045918` e resume
  `e93a808e-b279-4f29-acc8-36006ed899a7` conclusi con successo. La readiness
  del worker è tornata `PASS` al heartbeat successivo al resume.
- **Ancora da verificare:** una richiesta live con uno specifico file Drive
  sovrascritto e digest atteso aggiornato; il Producer 77 che genera quel
  piano non è presente in questo checkout. Il CI generale
  `48569285154` ha segnalato il ratchet SQL già pendente nei file
  `internal/assetreconcile/*`; i workflow specifici di release, incluse le
  race suite Master, sono invece verdi.

## Piano di lavoro

1. Aggiungere al contratto Master un PREPARE versionato senza audio finale,
   con timeline e sorgenti certificate; mantenere il gate audio sul FINALIZE.
2. Aggiornare Producer 77 per lanciare il PREPARE quando la timeline è
   immutabile e sovrapporlo all'audio; il retry deve riusare l'intento
   idempotente esistente.
3. Pin di test end-to-end: PREPARE audio-differito accettato, FINALIZE senza
   audio rifiutato, retry senza doppio job, e sovrapposizione misurata nel
   receipt.
4. Ispezionare per categoria le chiavi orfane nello snapshot; preparare una
   riconciliazione transazionale idempotente con backup e verifica FK prima e
   dopo. Non abilitare `foreign_keys` sul Master prima che il conteggio sia 0.
5. Cache legacy pulita. Se un futuro worker reintroduce prepared windows,
   dovrà definire insieme al writer una retention bounded e rispettosa di lease,
   reservation e snapshot protetti.
6. Certificare su canary: PREPARE sovrapposto all'audio, `split_overlap_ms`,
   cache hit/miss/eviction e spazio libero prima/dopo.

## Criteri di accettazione

- Su un longform senza overlay, `split_overlap_ms >= 0.8 × split_prepare_ms` e
  `unattributed_percent < 10%`.
- Il piano video/sorgenti è deterministico a parità di timeline; il FINALIZE
  resta fail-closed senza `FinalAudio`.
- Retry dopo crash non crea un secondo PREPARE e una versione client precedente
  continua a funzionare.
- La riconciliazione SQLite lascia `integrity_check=ok`, `foreign_key_check`
  vuoto e un audit con i conteggi pre/post; nessun record storico viene perso
  senza regola approvata.
- La retention worker riduce il footprint non protetto senza rimuovere asset
  con lease, reservation o snapshot attivi.

## Relazione con i fix già rilasciati

Il worker 57 ora preserva gli output certificati dal muxer quando `ffprobe`
fallisce, limita tmpfs agli artifact sotto 256 MiB e pulisce i temporanei sui
fallimenti. Digest certificato e attivo:
`ghcr.io/marcuss-ops/velox-worker@sha256:ab1ca4ee6374bb4bfd6fcaaf7e85586cdc4409acbf4654bc78e4ab6b0bdca13e`.
Lo smoke canary è riuscito e il worker è `CONNECTED/HEALTHY`.

## Stato operativo

- **Completato:** rimozione dei prepared windows MP4 legacy scaduti sul worker,
  con drain, conteggi prima/dopo e verifica di salute al riavvio.
- **Aperto:** PREPARE audio-differito. Non inviare un piano senza audio col
  contratto attuale: il Producer lo valida durante la costruzione del piano e
  il Master richiede l'audio certificato prima di creare il job. Serve una
  modifica coordinata e versionata a entrambi i lati, lasciando fail-closed il
  FINALIZE.
- **Aperto:** foreign key SQLite. L'integrità fisica è `ok`, ma i 1.406
  riferimenti richiedono classificazione per tabella e una policy esplicita di
  ricostruzione/archiviazione/rimozione prima di mutare il DB live.

## Verifica lease e disconnessione worker — 2026-12-10

- Il job `job_234921ee2c890ebb` (`The Sauce Factory: Cases And Fallout`)
  risulta `SUCCEEDED` sul Master 51. Tutti i 69 task sono terminati con
  successo; quattro primi tentativi `video.source.certify.v1` sono stati
  ripresi dopo `LEASE_EXPIRED`.
- I log Master mostrano la sessione gRPC del worker
  `host_57_129_132_133` disconnessa alle 11:26:32 UTC e quattro lease accorciati
  con grace di 45 secondi. Il container worker è stato rimosso nello stesso
  secondo e ricreato alle 11:26:43 UTC. Il journal kernel non registra OOM o
  processi uccisi per memoria nell'intervallo.
- La scadenza anticipata è quindi il recupero intenzionale dopo la perdita della
  sessione, non un task che ha consumato il TTL standard di 30 minuti. Il
  rinnovo gRPC ogni 15 secondi e l'expiry richiesto di 30 minuti sono già
  presenti. Aumentare il TTL o aggiungere un endpoint HTTP `touch` non previene
  un riavvio del container e ritarderebbe la riassegnazione dei task orfani.
- Al controllo successivo il job era terminato, non c'erano lease attivi scaduti
  e il Master risultava healthy. Il worker 57 è attivo sull'immagine firmata
  `ghcr.io/marcuss-ops/velox-worker@sha256:ab1ca4ee6374bb4bfd6fcaaf7e85586cdc4409acbf4654bc78e4ab6b0bdca13e`,
  revisione `9fe523188c24b3613f98c9148700afd4db2d7370`, che include già i fix
  ffprobe/tmpfs registrati sopra.
- **Esito:** nessuna patch TTL/touch e nessun nuovo deploy worker richiesto da
  questo incidente. Se la rimozione del container non era un'operazione
  intenzionale, resta da identificare il processo/operator che l'ha avviata;
  l'evidenza disponibile dimostra la ricreazione ma non l'identità dell'attore.

## Rollout worker 57 — 2026-12-10 13:20 UTC

- Promossa tramite il Master 51 l'immagine immutabile prodotta dalla release
  CI `48398781690` (commit `9000ee4975dce2581965f4f348a83ec714430ee8`):
  `ghcr.io/marcuss-ops/velox-worker@sha256:bbcc351a1d9ca39510527ec15d440ae947f5bf692faf8149ef8ee2b809eb5025`.
- Il workflow `Worker image release` è terminato `success`: race tests,
  build, firma Cosign, verifica digest/firma, baseline, bootstrap reale e smoke
  audio/mixed. Il baseline associato registra `bundle_hash`=
  `ebc637080d30826ea35adeb2d30b2f4c8cd22062ab9ce450832c4869cf1b4d59`,
  `engine_sha256`=
  `8a93fd3da630527b905a9ce5c2d3d04e70df475861af49e311ff89069ad2a7b7`,
  `source_hash`=
  `ca2d02d609f9526a9c67f4f92afb170875ce9c34f40ba95b19494f170a060068`,
  protocol `v3` e versione `v1.4.61`. La provenienza Cosign è legata al
  workflow `worker-image.yml` su `main` e allo stesso commit.
- Gli executor certificati nel codice sono `video.assemble.copy.v1@1` e
  `video.source.certify.v1@1`.
- Sul Master 51 il preflight `fleetctl doctor --production` era verde e il
  worker `host_57_129_132_133` era `CONNECTED/HEALTHY`, inattivo (`0/4`). È
  stato drenato (`a0631ebe-047f-40db-be6d-698dab81b637`), aggiornato tramite
  FleetController (`4721abf8-fe3c-4a45-8e71-caa97ef49fed`) e riattivato
  (`9212b982-722a-4086-99f5-25f99e5512e9`).
- Verifica dopo il rollout: il container sul worker 57 riporta immagine e
  revisione `9000ee4975dce2581965f4f348a83ec714430ee8`; il Master conferma
  `digest_match=true`, `CONNECTED/HEALTHY`, readiness `PASS`, capacità `0/4` e
  `fleetctl doctor --production` tutto verde. Il Master 51 è rimasto healthy e
  non è stato aggiornato.

