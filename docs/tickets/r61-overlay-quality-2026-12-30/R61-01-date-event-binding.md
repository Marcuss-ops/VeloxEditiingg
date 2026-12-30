# R61-01 (P0) — Date: ancoraggio a occorrenza ed evento, non al solo anno

**GitHub issue:** [49](https://github.com/Marcuss-ops/VeloxEditiingg/issues/49)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** BrainRust + PipelineGen + RenderingGen
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza e diagnosi
R61 03:26, 05:46–05:50 (1989), 08:02–08:10 (1989/1995), 09:48–09:54 (2023): date autonome senza descrizione; la ricomparsa di 1989 dopo il passaggio sulla cerimonia richiede verifica sul voiceover. Non si presume che la data in sé sia falsa. Il codice mostra un rischio concreto: [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs:322–391](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs#L322-L391) crea ID da scena + testo e anticipa date vicine alla fine; [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/attachments.rs:64–122](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/attachments.rs#L64-L122) cerca il valore nella frase e usa il primo owner trovato, non l'identità di un evento. [PipelineGen/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go:118–185](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_plan_visual_safety.go#L118-L185) allunga poi serializza le date per scena. Una occorrenza ripetuta può perdere il suo contesto.
## Modifica file per file
1. BrainRust `projection/numeric.rs` ([BrainRust/overlay-compiler/src/editorial_plan_v2/projection/numeric.rs:1–100](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/projection/numeric.rs#L1-L100)): propagare span del numero/data, occurrence_id (lingua/scena/start byte/end byte), precisione (anno/mese/giorno), normalized_date, event_id e anchor di evidenza; non inventare giorno/mese.
2. `request/types.rs` ([BrainRust/overlay-compiler/src/editorial_plan_v2/request/types.rs:404–426](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/request/types.rs#L404-L426)): estendere TimedAnnotationV2 con i campi tipizzati con versione e validatore. PipelineGen `internal/capabilities/scripts/overlayplan/overlay_plan_v2_request.go` `timedAnnotationsToWire` (L193) deve proiettare esattamente i campi; non passare la data già disancorata. Aggiornare le copie del contratto V2, schema e fixture in modo atomico.
3. `planner/candidates/editorial.rs::number_item`: usare occurrence_id invece di go_item_id sul solo testo; preservare anchor_us, window_us e label evento breve (solo se ancorata alla fonte). Non anticipare oltre un limite configurato: se il hold non entra, scegliere composizione con altra data/evento o registrare drop reason.
4. `planner/attachments.rs::attach_dates_to_entities`: associazione solo per event_id e span compatibile; niente ricerca globale del valore con primo owner; non attaccare a persona o immagine senza relazione dimostrata; un attachment ha ID indipendente, non duplica la card. Applicare la stessa regola a date dentro catene. Exact directive resta hard constraint.
5. PipelineGen `overlay_plan_visual_safety.go`: rimuovere mutazioni temporali autonome dopo il consolidamento R61-05, conservando classificazione; verificare che date e label siano coerenti prima del fingerprint in `overlay_plan_compile.go::finalizeSealedOverlayPlan`.
6. RenderingGen `editorial_attachment_lowering.go` ([RenderingGen/renderinggen/internal/overlay/editorial_attachment_lowering.go:23–148](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/editorial_attachment_lowering.go#L23-L148)): lowering della coppia date + event label con font/fit/hold; se label assente per una data non contestualizzata, mostrare solo quando esplicitamente autorizzata.
## Invariante (pseudocodice Rust)
```rust
let key = (scene.id, annotation.occurrence_id, annotation.event_id);
let window = schedule_anchor(annotation.anchor_us, scene.bounds(), readable_hold)?;
if let Some(owner) = event_owner(key, annotation.source_span) {
    attach_once(owner, key, window);
} else {
    emit_date_card(key, window, annotation.display_label);
}
```
## Test e KPI
- Rust: due 1989 nella stessa scena con eventi distinti; stessa data dello stesso evento in 2 lingue; ultimo secondo della scena; anno isolato vs data completa; due attori con date diverse. Fixture exact directive e cumulative in `planner/candidates.rs` + tests/chains.rs.
- Go: `go test ./internal/capabilities/scripts/overlayplan -run 'Date|Numeric|Reanchor' -count=1`; aggiungere assert `start <= anchor < end` salvo motivazione ammessa, nessun cross-scene.
- Render: card e attachment al frame del token, label leggibile; 0 date duplicate per stessa occurrence/evento; 100% date richieste emesse o drop tipizzato, 0 date inventate.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
