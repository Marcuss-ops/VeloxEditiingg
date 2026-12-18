# VC-04 — Capability discovery strutturata e live

Priorità: P0 · Master 51 + Worker 57 + Producer 77  
Stato: snapshot in-memory e risposta HTTP versionata implementati; release,
misura P95 e verifica live aperte.

## Evidenza

`GET /api/v1/jobs/capabilities` consulta `ListLiveCapabilitySnapshot` e
considera connessi soltanto worker/sessioni correnti con l'executor richiesto.
La risposta include `protocol_version`, inventario strutturato, worker ID/nome,
versione, heartbeat e scadenza. La capability certifier richiede l'executor
registrato nella sessione attiva. Un handler Master configurato senza registry
ora rifiuta il preflight video con `VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE`.

## Implementazione

1. [x] Aggiungere una risposta versionata e retrocompatibile con `protocol_version`
   e capability strutturate: nome, stato, worker id/name, software/commit,
   schema certifier e timestamp heartbeat/freshness.
2. [x] Esporre `video.source.certify.v1` soltanto quando il worker è connesso, lo
   executor reale è registrato e i prerequisiti runtime risultano READY.
3. [x] Rimuovere immediatamente capability di sessioni disconnesse/scadute; un
   teardown tardivo non può nascondere la sessione rimpiazzante.
4. [ ] Il Producer gestisce 200 senza capability come piano non supportato, 401/403
   come errori di auth/permessi e 503/timeout con retry limitato e backoff.
5. [x] Non modificare la policy di autenticazione in risposta a errori 401.

## Verifica e accettazione

- Nessuna stringa dichiarativa senza executor effettivo.
- Disconnect, heartbeat scaduto e replacement aggiornano l'inventario.
- GET non esegue SQL, scansioni disco o processi media; P95 misurato <10 ms
  (misurazione live ancora aperta).
- Consumer vecchio può leggere il campo `capabilities` compatibile durante la
  transizione; nuovo schema ha golden tests.

