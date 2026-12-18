# M51-05 — Snapshot capability e compatibilità codec

Priorità: P1 · Master 51 + Worker 57  
Stato: endpoint già usa registry in memoria; schema codec da verificare.

## Problema da chiudere

La capability query deve essere un read veloce e stabile. La selezione di un
worker per stream copy deve dipendere dal profilo e dai parametri reali di tutti
i segmenti, non da una allowlist di hash avcC isolati.

## Evidenza locale

`GET /api/v1/jobs/capabilities` legge `workerRegistry.List` e i relativi snapshot
di executor; verificare che `List` non interroghi SQLite, che il registry venga
aggiornato da heartbeat/disconnessione e che query e status scadano dopo la
disconnessione. Sono già presenti certificati video con profilo e revision.

## Implementazione

1. Misurare P50/P95/P99 dell'endpoint sotto preparation concorrente e profiling
   del lock; mantenere il read model O(n worker) in memoria se rispetta il budget.
2. Se serve, pubblicare snapshot immutabile atomico aggiornato solo su cambio
   worker/config/capability; nessuna query DB, scansione file o FFmpeg nella GET.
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
- Matrice codec: x264/x264 compatibile, NVENC/x264 dove stream-copy compatibile,
  parametri incompatibili e certificati scaduti; nessun piano misto ammesso per
  semplice corrispondenza di hash individuali.

## Rollout

Prima osservare-only e confronto con decisione placement; enforce dopo campioni
con segmenti reali certificati. Producer 77 deve inviare evidenza coerente.

