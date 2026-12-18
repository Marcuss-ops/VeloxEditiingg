# M51-06 — Status efficiente, long polling e dry-run

Priorità: P1 · Master 51 + integrazione Producer 77  
Stato: long polling implementato su Master; dry-run già coperto da `POST /api/v1/jobs/validate` senza side effects. Adeguamento del Producer 77 al nuovo endpoint resta esterno.

## Problema da chiudere

Ridurre polling fitto senza trattenere risorse di preparation e permettere al
Producer di scoprire incompatibilità prima di creare job o scaricare asset.

## Evidenza locale

Il Master ha già `GET /api/v1/jobs/:id`, `/validate` e dry-run sul submit; la
lista admin è separata e paginata. Verificare cosa il Producer sta pollando e
se status/validate leggono solo proiezioni persistenti o avviano lavoro.

## Implementazione

1. `GET /api/v1/jobs/:id/status?wait=25s` condivide la proiezione ownership-
   scoped e restituisce quando cambia lo stato o scade l'attesa; `wait` è
   limitato a 25 secondi.
2. Polling DB ogni 500 ms con query brevi (timeout 500 ms), nessuna transazione
   aperta durante l'attesa e limite globale di 64 waiter; overload risponde
   `429` con `Retry-After: 1`.
3. La cancellazione del client interrompe l'attesa. Il GET esistente resta
   compatibile e continua a restituire la ricevuta completa.
4. `POST /api/v1/jobs/validate` già riusa i validatori e ha test che fissano
   l'assenza di scritture/dispatch in dry-run.
5. Producer 77 deve migrare al long poll con fallback al GET esistente; questo
   cambiamento non è in questa repository.

## Verifica e accettazione

- Test che dry-run valido/invalido non muta tabelle, outbox, lease, filesystem,
  scheduler o stato Worker.
- Long poll risponde su cambio e timeout; cancel request non lascia goroutine,
  connessioni DB o lock trattenuti.
- Test d'integrazione: lo stato cambia durante l'attesa e il waiter si libera;
  test parsing e limite massimo di attesa.
- Più attese simultanee non riducono throughput download; limite per owner evita
  consumo illimitato.
- Owner M2M non può leggere job di un altro Producer; admin projection resta
  distinta.

## Rollout

Introdurre compatibilmente; passare il Producer 77 al nuovo endpoint in un ticket
esterno dopo verifica che supporti revision/long polling.

