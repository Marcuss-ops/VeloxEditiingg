# M51-02 — CAS persistente e prewarm incrementale

Priorità: P0 · Master 51 + integrazione Producer 77  
Stato: endpoint CAS M2M Master e ripristino fail-closed di blob `READY` mancanti implementati; Producer 77 non li ha ancora adottati. Congelamento del manifest e benchmark end-to-end restano aperti.

## Problema da chiudere

Il submit finale non deve attendere la rispedizione di asset già presenti. Il
Producer deve poter annunciare un asset appena terminato, inviare solo i byte
mancanti e congelare il manifest prima del submit.

## Evidenza locale

Esistono già asset identificati per SHA-256, store degli asset e API persistente
`POST/GET /api/v1/assets/prewarm`; il Worker mantiene cache content-addressed,
integrità e protezione degli asset in uso. Verificare se il percorso esistente
permette al Producer di chiedere `missing` e trasferire bytes verso il CAS del
Master senza creare un job o passare attraverso un Worker. Nuovi endpoint CAS
sono ammessi solo se l'interfaccia attuale non soddisfa questo contratto.

Il Master ora espone `POST /api/v1/cas/missing` e
`PUT /api/v1/cas/blobs/:sha256?kind=...`, entrambi sotto M2M `jobs.submit`.
Il controllo `missing` legge l'identità dal registro e verifica stato, size e
presenza del file con `stat`, senza rileggere blob caldi. Un record `READY` con
blob assente viene restituito come missing. L'upload raw passa direttamente allo
staging CAS, calcola SHA-256 durante lo streaming, applica il limite configurato
e promuove attraverso la registrazione asset esistente. Se il registro contiene
già la stessa identità ma il blob manca, la riparazione aggiorna il puntatore
storage con un CAS su asset ID, SHA-256, dimensione e vecchio storage key, solo
dopo la validazione completa dei nuovi bytes. I retry dopo riparazione sono
idempotenti. Record `QUARANTINED`, hash/dimensioni discordanti o storage
presente ma incoerente continuano a richiedere riconciliazione operatore.

## Implementazione

1. Il CAS Master registra la coppia immutabile SHA-256/size nel record di asset;
   non usa un percorso per episodio. Il manifest congelato associato al submit
   resta da implementare.
2. `POST /api/v1/cas/missing` è idempotente e limitato a 500 identità; il PUT
   streaming è M2M, controlla SHA-256, size, MIME e limiti di input.
3. I bytes entrano direttamente nello staging del BlobStore. Il registro
   promuove atomicamente sul key content-addressed e persiste solo dopo verifica.
4. Riutilizzare trasporti HTTP, limitare concorrenza da configurazione e
   supportare resume solo se il protocollo può dimostrare offset e checksum.
5. Impedire GC degli asset referenziati da job, snapshot o lease attivi; verificare
   che `VELOX_PROMOTE_MODE=enforce` governi la promozione effettiva.
6. Il producer può trasferire soltanto gli SHA restituiti da `missing`; al submit
   il confronto col manifest congelato resta aperto.
7. Documentare il contratto necessario al Producer (hash, size, certify_video e
   readback); l'implementazione nel repo Producer è un ticket esterno.

## Verifica e accettazione

- Input ripetuto con stesso SHA/size non duplica blob né byte; hash o size
  discordanti vengono rifiutati. Upload ripetuti di blob `READY` locali e
  coerenti sono idempotenti; un blob mancante per una riga `READY` viene
  ripristinato solo con gli stessi bytes certificati; stati
  `QUARANTINED`/inconsistenti producono 409.
- Crash prima/dopo rename atomico non espone file incompleti.
- GC non rimuove asset usati da job attivi e rimuove in sicurezza staging orfani.
- Benchmark concorrenza 1, 2, 4, 8, 12 con bytes, throughput, CPU, RSS e attese;
  il valore di produzione si seleziona dai dati, non si fissa a 12.
- Con CAS caldo preparation <= 1–3 s nel benchmark concordato, esclusi i tempi
  Producer/Drive e senza riscaricare byte già disponibili.

## Rollout e dipendenze

Prima modalità shadow/read-only, poi enforce. Non migrare directory del Master 51
senza manifest/checksum e piano di rollback. Coordinare il cambiamento Producer 77
fuori repo.

