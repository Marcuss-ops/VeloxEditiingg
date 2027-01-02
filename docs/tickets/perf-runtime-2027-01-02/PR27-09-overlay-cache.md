# PR27-09 — Rendere la cache overlay indipendente da commit non pertinenti e da occorrenze

**Priorità:** P1 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Cache hit del report 1/18,1/32,1/37,2/14,3/12. PipelineGen overlay_render_cache.go:90-147 epoch comprende commit Git o digest binario e enc policy; un deploy non correlato invalida la cache. Hash batch include ordine/ID, :208-257 normalizza image-only; contesto :259-378 include durata, font/style/entity seed e altri input. Non togliere campi che influenzano output. render_queue_submit.go:45-84 prepara dynamic map, marshal, validate e asset staging prima di lookup :130-149.
## Implementazione per file
- PipelineGen/internal/capabilities/scripts/renderqueue/overlay_render_cache.go:90-147: sostituire epoch globale con schema recipe version + renderer ABI/version di template e componenti realmente coinvolti + font digest + enc/profile policy. Bump mirato quando cambia comportamento pixel. Versione build solo osservabilità; fallback conservativo per plugin/template non fingerprintabile. Migrazione v2 separata; no cache v1 reuse se equivalenza non provata.
- overlay_render_cache.go:153-205,208-257,259-378: modellare OverlayArtifactRecipe (type, effective content, resolved assets SHA, geometry/safe-area, local duration/frame count, effective style/font, animation seed/keyframes, renderer capability, output profile, sound se presente). Separare occurrence placement, absolute timeline, batch IDs, project IDs quando non influenzano rendering. Se style dipende da timeline o ID, risolverlo prima in recipe, non eliminare dipendenza. Dedup per artifact, batch solo envelope/ordered mapping; preservare z-order e posizioni nella timeline. Cache PNG/vector static ove renderer contract già consente, non trasformare animati o alpha in static.
- render_queue_submit.go:45-84,130-149: validare schema/asset identities e freeze recipe, lookup early; solo su miss materializzare input costosi, map staging/transport; map dynamic recipe digest attesta map version+viewport+tiles/assets, altrimenti materializzare prima. Non usare filename/URL mutevole come identità. Hit deve verificare physical receipt e durata/alpha; se corrupt invalidare, miss.
- overlay_render_cache.go:485,525 e render_queue_completion.go:187,279,308: publish atomico solo verified; singleflight cross-process keyed recipe usato anche batch/individual; receipt links per occurrence; cache lookup metrics hit/miss reason, prepare time, stage bytes, actual remote render. TTL/GC con refs e fencing.
- runner_phase_overlay_render.go:215,307: plan per artifact e mapping timeline, no schema divergence tra preview/final, esplicitare dipendenze su source clip props/occlusions; evitare render duplicato soltanto quando compositing semanticamente identico.
## Test
- [ ] Commit unrelated + stessa recipe -> hit; update template/font/color, timing/frame count, motion, map tile digest -> miss. Different occurrence ID/position solo se non impatta pixels -> hit; assenza immagine -> typed miss/error, non placeholder cache.
- [ ] Golden overlays date, numbers, events multipli, phrases/typewriter, images, alpha/z-order, overlap/layout e animation; confrontare output fresh/cached frame per frame e timing audio SFX.
- [ ] Batch 20 occorrenze 3 recipe identiche -> 3 build, 20 occurrence receipts; cache cold vs warm e deploy unrelated, crash/race.
- [ ] Stessa timeline warm target >=95% riuso (se contenuti equivalenti), zero staging non necessario dopo cache hit, nessuna regressione visiva. Misurare quota miss evitabili vs nuovi reali.
Dipendenze PR27-10/13. Interagisce con issue overlay aperte: non risolvere difetti di layout nascondendoli con cache.

## Mappa dei percorsi nel codice
Producer: overlay_render_cache.go, render_queue_submit.go e render_queue_completion.go in internal/capabilities/scripts/renderqueue; runner_phase_overlay_render.go in internal/capabilities/scripts. Persistenza overlay: internal/platform/sqlite/overlayrendercache.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
