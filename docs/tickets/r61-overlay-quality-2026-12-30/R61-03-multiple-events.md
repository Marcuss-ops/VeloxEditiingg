# R61-03 (P0) — Eventi multipli: mantenere identità, partecipanti, luogo e cronologia

**GitHub issue:** [52](https://github.com/Marcuss-ops/VeloxEditiingg/issues/52)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** BrainRust + PipelineGen
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza
R61 tratta incontro, relazione, matrimonio e carriera; l'anno isolato e l'immagine a 06:16–06:18 non consentono di capire quale evento rappresentino. Audit live dello script/plan necessario. Nell'ultima main, [BrainRust/semantic-engine/src/events/merge.rs:8–38](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/semantic-engine/src/events/merge.rs#L8-L38) fonde eventi asserted con stesso tipo, un partecipante comune e stessa data o luogo (date compatibili); ciò può fondere due occorrenze distinte con luogo uguale e data assente. [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/attachments.rs:31–57](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/attachments.rs#L31-L57) associa per frase, non evento.
## Modifica
1. `semantic-engine/src/events/extract.rs::extract_bounded_with_tokens` (L171) e `events/proximity.rs`: generare event_occurrence_id stabile dallo span del trigger, roles tipizzati (subject/object/participant), time_fact_id, place_id, status, evidence per ogni menzione. Conservare più trigger nella stessa frase; negated/hypothetical non visualizzare come asserted.
2. `events/merge.rs::merge_cross_scene`: non basta place+partecipante; richiedere coreferenza esplicita, oppure data/precisione compatibile + ruoli rilevanti + identico predicato e assenza di conflitti (conservarli distinti quando incerti). Conservare occurrence_ids ed evidence anche quando si clusterizza. Mai usare epoch/anno di un altro evento per riempire il vuoto.
3. `consolidate/timeline.rs` ([BrainRust/semantic-engine/src/consolidate/timeline.rs:248–258](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/semantic-engine/src/consolidate/timeline.rs#L248-L258)): dedup per evento canonico + occurrence evidence, non solo date_keys; produrre graph ordinato in modo deterministico, con temporal order espresso solo da evidenza.
4. `overlay-compiler/request/types.rs::TimedAnnotationV2` e `planner/candidates/editorial.rs::append_annotations`: ogni lane riceve event_id; gruppi di eventi vicini creano timeline/multi-event sequence che contiene ID leaf e anchoring, non catena di stringhe.
5. PipelineGen `overlayplan/overlay_plan_v2_request.go::BuildOverlayPlanV2Request` e `planning_snapshot.go` (file presente): proiettare/hashy timeline; usare solo evidenza dello stesso evento per image query, label, date; esplicitare eventi non visualizzabili.
```rust
fn can_merge(a: &EventFrame, b: &EventFrame) -> bool {
    compatible_roles(a,b) && compatible_dates(a,b)
      && (explicit_coreference(a,b) || verified_same_occurrence(a,b))
}
```
## Test
`semantic-engine/src/events_tests.rs` + `events_tests/multilingual.rs`: stesso attore e luogo ma due eventi distinti; due matrimoni/nomina/interviste senza data; ripetizione coreferente; evento negato; due date nella stessa frase. `overlay-compiler/src/editorial_plan_v2/planner/tests/chains.rs`: due eventi in 4 s, gruppo o drop motivato senza attribuzione scorretta. CI Rust rispettando Cargo workspace; Go wire contract replay.
**KPI:** 0 fusioni false sulle fixture; 100% event ID preservati nelle visual cue; ogni elemento della sequenza associato allo span, e deterministico.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
