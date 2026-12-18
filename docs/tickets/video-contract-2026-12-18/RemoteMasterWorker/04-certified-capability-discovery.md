# VC-04 — Capability discovery strutturata e live

Priorità: P0 · Master 51 + Worker 57 + Producer 77  
Stato: snapshot in-memory live esistente; schema HTTP da completare.

## Evidenza

`GET /api/v1/jobs/capabilities` consulta `ListLiveCapabilitySnapshot` e
considera connessi soltanto worker/sessioni correnti con l'executor richiesto.
La risposta corrente è una lista di stringhe; non include protocollo, worker,
heartbeat osservato, scadenza, software o schema di certificazione.

## Implementazione

1. Aggiungere una risposta versionata e retrocompatibile con `protocol_version`
   e capability strutturate: nome, stato, worker id/name, software/commit,
   schema certifier e timestamp heartbeat/freshness.
2. Esporre `video.source.certify.v1` soltanto quando il worker è connesso, lo
   executor reale è registrato e i prerequisiti runtime risultano READY.
3. Rimuovere immediatamente capability di sessioni disconnesse/scadute; un
   teardown tardivo non può nascondere la sessione rimpiazzante.
4. Il Producer gestisce 200 senza capability come piano non supportato, 401/403
   come errori di auth/permessi e 503/timeout con retry limitato e backoff.
5. Non modificare la policy di autenticazione in risposta a errori 401.

## Verifica e accettazione

- Nessuna stringa dichiarativa senza executor effettivo.
- Disconnect, heartbeat scaduto e replacement aggiornano l'inventario.
- GET non esegue SQL, scansioni disco o processi media; P95 misurato <10 ms.
- Consumer vecchio può leggere il campo `capabilities` compatibile durante la
  transizione; nuovo schema ha golden tests.

