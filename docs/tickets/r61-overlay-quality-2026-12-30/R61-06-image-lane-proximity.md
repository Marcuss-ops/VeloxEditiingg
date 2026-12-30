# R61-06 (P1) — Image lane: retrieval per finestra semantica, proximity e dedup globale

**GitHub issue:** [53](https://github.com/Marcuss-ops/VeloxEditiingg/issues/53)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** PipelineGen + BrainRust
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza
Il medesimo ritratto di Maria appare 00:10, 01:38, 08:16; immagini potenzialmente estranee 00:44 e 09:14. Il main di BrainRust del 29/12 23:09 UTC aggiunge scope per scena sui portrait verificati: non equivale a prova di scelta diversa. [PipelineGen/internal/capabilities/scripts/overlayplan/overlay_scene_images.go:80–225](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_scene_images.go#L80-L225) sceglie candidates in ordine e poi spread; assegna Score: 1 anche a immagini generiche e riserva cinque secondi iniziali. [PipelineGen/internal/capabilities/scripts/vidrush/processor_vidrush_image_selection.go:103–126](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/vidrush/processor_vidrush_image_selection.go#L103-L126) possiede già pHash dedup per lista. [PipelineGen/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go:207–254](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go#L207-L254) dedup per nome/persona (facoltativo per scena), ma non per digest/pHash multi-lane finale.
## Modifica
1. BrainRust `semantic-engine/src/consolidate/contextual_queries/enrich.rs::contextual_query_for/enrich_candidate` ([BrainRust/semantic-engine/src/consolidate/contextual_queries/enrich.rs:275–419](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/semantic-engine/src/consolidate/contextual_queries/enrich.rs#L275-L419)): query = event_id + soggetti + luogo/periodo + frase span. Due cue vicine (esempio entro 3 s, stessa entità/evento) coalesce query in un gruppo, non mescolare eventi differenti. Identità e contesto sono distinti; query generica solo se non induce falsa persona.
2. PipelineGen `internal/capabilities/scripts/vidrush/processor_vidrush_image_selection.go::selectExactVidRushImages` e `internal/app/modules/script/image_search_order.go`: ranking conserva score calibrato/relevance, quality, provenance, source date, digest, pHash; riuso cache per query key normalizzata e model/version, bounded fanout (top-K). Dedup globale episodio per digest/pHash, non solo lista; penalizzare riuso dopo cooldown, eccezione explicit recap + reason. Non scegliere prima immagine soltanto per retrieval order.
3. `overlay_scene_images.go::SceneImageCandidates/spreadSceneImages`: mantenere semantic score e requested_anchor_us, evitare Score:1 per tutti gli unpinned; non redistribuire indiscriminatamente sulle scene. Ricerca immagini per window libera da R61-05, riprova col successivo candidato già verificato oppure omit, mai spostare foto di evento ad altro.
4. BrainRust `planner/media.rs` ([BrainRust/overlay-compiler/src/editorial_plan_v2/planner/media.rs:303–455](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/media.rs#L303-L455)): scegliere verified asset per occurrence e digest, budget per scena + episode; passare provenance e decisione. Se due immagini vicine e coerenti -> multi-image composition con min hold per leaf, non un'immagine a caso.
5. `overlay_audit_images.go::buildOverlayAuditSceneImageTraces`: report candidate→reject reason→chosen asset→final window; metriche senza asset-ID come label ad alta cardinalità. PG/pgvector è SSOT: usare AssetCommitter, non nuovo DB.
```text
key = (event_id, entity_ids, normalized_query, locale, policy_version)
rank = semantic_score + quality - reuse_penalty - temporal_mismatch
for slot in free_image_windows: select_verified_unique_top_k(slot, rank)
```
## Test
- `go test ./internal/capabilities/scripts/overlayplan -run 'SceneImage|Lane' -count=1` e vidrush tests; Rust `planner/media_tests.rs` (fixture per-scene already exists), stessa immagine con resizing, due eventi 2 s distanti, no immagini disponibili, pinned image esplicita, retry.
- 0 duplicati non autorizzati nel replay, 100% image selected con source event/identity e score, no query duplicata nel medesimo proximity group, p95 retrieval/coverage registrati. Misurare qualità e non aumentare fanout senza motivo.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
