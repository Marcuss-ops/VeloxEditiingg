# M51-05 — Snapshot capability e compatibilità codec

Priorità: P1 · Master 51 + Worker 57  
Stato: GET capability ora usa snapshot heartbeat in memoria e non interroga SQLite; compatibilità codec tra segmenti resta da verificare e completare insieme al Producer 77.

## Problema da chiudere

La capability query deve essere un read veloce e stabile. La selezione di un
worker per stream copy deve dipendere dal profilo e dai parametri reali di tutti
i segmenti, non da una allowlist di hash avcC isolati.

## Evidenza locale

`GET /api/v1/jobs/capabilities` prima chiamava `workerRegistry.List`, che
idratava sessioni, capacità e scorecard da SQLite. Ora usa
`ListLiveCapabilitySnapshot`: il registry aggiorna lo stato dal heartbeat e
marca inattiva solo la sessione corrente alla disconnessione; un teardown tardivo
di una vecchia sessione non demote la connessione rinnovata. Le capability
certificate video hanno profilo e revision, ma non esiste ancora un fingerprint
versionato della configurazione di tutti i segmenti del piano.

## Implementazione

1. Il percorso GET è ora O(n worker) in memoria, senza query DB o FFmpeg.
   Misurare P50/P95/P99 sul server prima di fissare il budget operativo.
2. Lo snapshot viene aggiornato dal heartbeat/sessione; la GET filtra worker non
   connessi o con heartbeat scaduto.
3. Aggiungere capability versionata per codec, pixel format, profile, level,
   timebase, extradata fingerprint e limiti di stream copy, separata da
   `worker_id` e dalle capability esecutore esistenti.
4. Accettare un piano solo se tutti i segmenti hanno una certificazione corrente
   e combinazione compatibile; altrimenti rifiutare prima del dispatch con
   `invalid_plan_range`/errore codec specifico e stabile.
5. Scadere i dati capability dei worker non connessi; il placement rimane fail
   closed e usa i registry già previsti.

## Verifica e accettazione

- P95 server <10 ms con job preparation concorrenti, nessun lock DB o processi
  FFmpeg nel percorso HTTP.
- Test snapshot aggiornato atomicamente da heartbeat e invalidato su disconnect.
- `go test ./internal/workers ./internal/grpcserver ./internal/handlers/server/pipeline -run 'TestRegistryLiveCapabilitySnapshotTracksCurrentStreamWithoutDBReads|TestGetSubmittedJob' -count=1`
- Matrice codec: x264/x264 compatibile, NVENC/x264 dove stream-copy compatibile,
  parametri incompatibili e certificati scaduti; nessun piano misto ammesso per
  semplice corrispondenza di hash individuali.

## Rollout

Prima osservare-only e confronto con decisione placement; enforce dopo campioni
con segmenti reali certificati. Producer 77 deve inviare evidenza coerente.

