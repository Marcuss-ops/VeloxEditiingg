# M51-02 — CAS persistente e prewarm incrementale

Priorità: P0 · Master 51 + integrazione Producer 77  
Stato: Master/Worker da verificare; Producer 77 è fuori da questo repository.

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

## Implementazione

1. Registrare sul Master la coppia immutabile SHA-256/size e un manifest di
   preparation associato al producer; non usare un percorso per episodio.
2. Esporre un controllo batch `missing` idempotente e un upload streaming di
   singolo blob, con autenticazione M2M, limiti di dimensione e checksum.
3. Scrivere in staging sul filesystem del CAS, verificare digest e size, quindi
   promuovere atomicamente; staging e CAS devono condividere filesystem se
   possibile.
4. Riutilizzare trasporti HTTP, limitare concorrenza da configurazione e
   supportare resume solo se il protocollo può dimostrare offset e checksum.
5. Impedire GC degli asset referenziati da job, snapshot o lease attivi; verificare
   che `VELOX_PROMOTE_MODE=enforce` governi la promozione effettiva.
6. Al submit confrontare il manifest congelato con il CAS e scaricare/trasferire
   soltanto gli SHA mancanti.
7. Documentare il contratto necessario al Producer (hash, size, certify_video e
   readback); l'implementazione nel repo Producer è un ticket esterno.

## Verifica e accettazione

- Input ripetuto con stesso SHA/size non duplica blob né byte; hash o size
  discordanti vengono rifiutati.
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

