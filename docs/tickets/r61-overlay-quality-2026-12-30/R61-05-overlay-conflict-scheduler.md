# R61-05 (P0) — Scheduler unico: sovrapposizione, overlay vicini e corsie semantiche

**GitHub issue:** [51](https://github.com/Marcuss-ops/VeloxEditiingg/issues/51)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** BrainRust (planner SSOT) + PipelineGen (validazione) + RenderingGen (layout)
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza fattuale
[PipelineGen/internal/capabilities/scripts/overlayplan/overlay_plan_compile.go:395–412](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_plan_compile.go#L395-L412) applica classificazione, floor numerico, dedup immagini, overlap immagini/entity, reanchor frasi, nuovo overlap, poi **enforcePhraseDurationFloor** dopo l'ultimo overlap. [PipelineGen/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go:153–185](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go#L153-L185) serializza solo date per scene e non riceve scene bounds; [PipelineGen/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go:259–314](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go#L259-L314) sposta immagini solo contro entity name cards della stessa scena. [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/admission/plan_qa.rs:8–49](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/admission/plan_qa.rs#L8-L49) controlla categorie specifiche; [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/coalesce.rs:626–860](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/coalesce.rs#L626-L860) ha ulteriori regole chain. Quindi non esiste prova che l'ultimo piano conservi tutti gli invarianti di distanza; R61 presenta sovrapposizioni grafiche e ghosting, ma senza plan non attribuire ogni pixel a collisione temporale.
## Architettura e implementazione
1. BrainRust: in `planner/admission.rs` e nuovo modulo proposto `planner/schedule.rs` (registrare in mod.rs) un solo scheduler sugli intervalli half-open [start,end), microsecondi + frame grid; input leaf (date/number/event/image/phrase/map/chart), anchor, min_hold, preferred_hold, before/after slack, priority, lane/region, coalescible, pinned/exact, conflict policy. Expand chain_segments + attachments, annotare transizione e occupied window; non trattare chain come un buco interamente libero.
2. Compatibilità esplicita: title/card center esclusivi fra loro; background decor compatibile se separato; audio SFX in altra lane; composizione intenzionale solo con parent ID e slot safe. Gap proposto 250ms base (config e frame-quantizzato), maggiore se due ingressi vigorosi; overlay vicini con stesso event_id possono essere gruppo, non sovrapposti casualmente. Bounded by scene e tolleranza anchor. Priorità deterministica: exact/pinned > factual event/date > map/entity > contextual image > flexibility; se impossibile, reject exact conflict oppure drop con reason. Nessun loop incontrollato di shift.
3. `planner/coalesce.rs::relayout_images_and_dates/fit_*`, `planner/admission/plan_qa.rs`: usare stessa occupancy, sostituire mutazioni duplicate, assert su **ultimo** piano incluse catene, scene contigue e phase entrance/exit; emettere `old/new windows` e reason. Usare ordinamento O(n log n) + interval set per lane, non chiamate LLM.
4. PipelineGen `phrase_plan_reanchor.go::reanchorPhrasePlanItems/enforcePhraseDurationFloor`, `phrase_plan_reanchor_overlaps.go`, `overlay_plan_visual_safety.go`: spostare anchor TTS **prima** dell'ultimo scheduling Rust; nel Go seal restano style projection e verifier read-only; rimuovere serializzazioni concorrenti solo dopo parity fixture. In `overlay_plan_compile.go::finalizeSealedOverlayPlan` verificare invarianti dopo tutte le trasformazioni, prima del fingerprint.
5. RenderingGen `semantic_plan_pipeline.go::sealPlan` e `entity_caption_collision.go` (presente): controllare bbox su frame chiave e layer opachi, allowed parent/child; non rischedulare silenziosamente.
```text
for leaf in priority_then_anchor_then_id:
    occupied = lane_window(leaf) + entrance_exit_guard
    window = nearest_feasible(allowed_window, min_hold, occupied)
    reserve(window) OR record(DROP_NO_SLOT)
assert_all_leaves_inside_scenes()
assert_no_unapproved_intersection_or_gap_violation()
```
## Test/KPI
- Date 0–5s + phrase floor 4.9–7s + image 5.1–8s; date vicino a fine scena; più eventi nella stessa scena, due scene adiacenti, overlap intenzionale marker/caption, exact chain, target 24/25/30 fps. Generare 1000 input pseudo-random seed fisso; schedule replay identico.
- `go test ./internal/capabilities/scripts/overlayplan -run 'Overlap|Reanchor|Date|SceneImage' -count=1`; Rust planner tests; RenderingGen overlay tests; fixture del piano originale e finale.
- 0 conflitti non autorizzati, 0 shift fuori scena, 0 min_hold violati dopo seal, 100% drop spiegati; benchmark p95 500/2000 overlay, nessun nuovo render per overlap prevedibile.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
