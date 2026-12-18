# M51-06 — Status efficiente, long polling e dry-run

Priorità: P1 · Master 51 + integrazione Producer 77  
Stato: job read, validate e dry-run esistono; endpoint/status wait da definire.

## Problema da chiudere

Ridurre polling fitto senza trattenere risorse di preparation e permettere al
Producer di scoprire incompatibilità prima di creare job o scaricare asset.

## Evidenza locale

Il Master ha già `GET /api/v1/jobs/:id`, `/validate` e dry-run sul submit; la
lista admin è separata e paginata. Verificare cosa il Producer sta pollando e
se status/validate leggono solo proiezioni persistenti o avviano lavoro.

## Implementazione

1. Definire `GET /api/v1/jobs/{id}/status` come proiezione minima con revision,
   stato, progresso, error code e timestamp, riusando l'owner check corrente.
2. Aggiungere `wait` bounded (massimo 25s) usando notify/eventi per job; dopo
   wakeup rileggere una proiezione breve. Timeout/cancel libera subito attese e
   non occupa i pool di download, scheduler o DB connection per tutta la durata.
3. Il long poll risponde solo su cambio revision o deadline, con ETag/revision
   così il client può evitare richieste inutili.
4. `POST /api/v1/jobs/prepare?dry_run=true` (oppure route validate esistente)
   deve fare parse, schema, asset identity, range e compatibilità; non scrive job,
   non riserva capacità, non scarica bytes e non avvia FFmpeg.
5. Documentare la risposta e il backoff lato Producer; non fare polling ravvicinato
   come default.

## Verifica e accettazione

- Test che dry-run valido/invalido non muta tabelle, outbox, lease, filesystem,
  scheduler o stato Worker.
- Long poll risponde su cambio e timeout; cancel request non lascia goroutine,
  connessioni DB o lock trattenuti.
- Più attese simultanee non riducono throughput download; limite per owner evita
  consumo illimitato.
- Owner M2M non può leggere job di un altro Producer; admin projection resta
  distinta.

## Rollout

Introdurre compatibilmente; passare il Producer 77 al nuovo endpoint in un ticket
esterno dopo verifica che supporti revision/long polling.

