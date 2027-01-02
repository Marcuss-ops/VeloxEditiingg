# PR27-07 — Cache deterministica dei segmenti: identità pixel, riuso cross-run e dedup distribuita

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Malanga-v3: 38/38 deterministic_render_cache, render_metrics.wall_ms 3,2 s; altri job 39/39 o 45/47 fresh. Il dato dimostra efficacia del riuso su input equivalenti, non che clip nuove siano erroneamente cache miss. fingerprint include lingua e stile anche in varianti da verificare rispetto a pixel effettivi. Identificare i miss evitabili prima di modificare chiavi.
## Modifiche per file
- PipelineGen/internal/capabilities/localization/fingerprint.go:51-112: definire RenderRecipeV2 con source SHA+size, effective window esatto in frame/tempo razionale, output profile, transform effettivi, burn/ASS digest se applicato, encoder/certifier compatibility version. Separare occurrence ID, lingua e metadati che non cambiano pixel dalla chiave solo dopo test di equivalenza. Non eliminare variabili di stile, duration o source receipt se cambiano contenuto/validità. Distinguere key base video-only e key artifact burned; niente cache cross-profile.
- localization/renderer.go:173-220,362: calcolare ricetta canonica prima di compilazioni costose dove fattibile; preparazione ASS content-addressed con cache propria. Se burn disabilitato, non compilare ASS solo per generare key; se abilitato, includere esatto digest. Nessun doppio encode per produrre base+burn a meno che benchmark dimostri vantaggio. Log miss_reason per componente (source, window, profile, render policy, subtitles, absent, hydration failed), con digest in log non label.
- localization/render_reuse.go:175,259,424: verificare physical receipt (sha,size,frame count,timebase,codec/profile,avcc) prima di reuse, atomico publish CAS dopo probe/certifier. Separare cache presence da hydration/download; corruption -> invalidate e sole retry deterministiche. Compat v1 read se semantic equivalence provata, altrimenti cold v2; non invalidare globalmente cache su ogni commit.
- localization/render_flight.go:15 e runner_localized_render_coalesce.go:407-433: singleflight attuale process-local e eligibility limitata. Aggiungere coordinamento durevole su exact recipe key tramite unique row/lease owner+expiry+fencing (store usato dal render cache); waiter attach, heartbeat, takeover solo dopo expiry, publish idempotente. Il job cancel di un waiter non cancella builder con altri waiter. Mai coalescere output con caption/effetti diversi. Artifact garbage collection solo senza ref.
- runner_localized_render.go: seal wave prima di dispatch, group by exact recipe, mantieni mapping occurrence/interval; log unique_fresh vs logical segments, concurrent actual vs configured, hydration latency; preservare ordine timeline.
## Test e accettazione
- [ ] Stessa sorgente e ricetta due job/lingue non burned, diverso occurrence ID -> stesso artifact (solo dopo confronto pixel); burn o ASS differente, crop/fps/window/color/profile differente -> miss. Alterare SHA pur con stesso nome -> miss.
- [ ] Suite golden frame count, hash receipt, video/audio mapping, subtitle visibility. Cached vs fresh output decodificato equivalente alle tolleranze esplicite; zero black/missing frames regressions.
- [ ] 20 richieste identiche concorrenti, più processi: un solo builder, crash takeover e stale publisher respinto. Corruzione provoca retry, non falso hit.
- [ ] Rerun Malanga a parità di recipe >=95% cache hit e nessun GPU lease per key cached; suite diversa misura realisticamente cold RTF (non promettere cache su footage nuovo). Confronto PR27-13.
Dipendenze PR27-06/08; non sacrificare certificazione per velocità.

## Mappa dei percorsi nel codice
Producer: fingerprint.go, renderer.go, render_reuse.go, render_flight.go in internal/capabilities/localization; runner_localized_render*.go in internal/capabilities/scripts.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
