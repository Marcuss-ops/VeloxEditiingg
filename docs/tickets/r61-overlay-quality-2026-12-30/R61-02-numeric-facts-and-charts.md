# R61-02 (P1) — Numeri e grafici: unità, relazione e leggibilità

**GitHub issue:** [50](https://github.com/Marcuss-ops/VeloxEditiingg/issues/50)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** BrainRust + PipelineGen + RenderingGen
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza
06:36–06:38 parola isolata «società» priva di contesto; 08:48–08:50 grafico di ascolti con etichette minuscole e trattamento rosso. Quest'ultimo potrebbe essere un'immagine d'archivio, non necessariamente un chart nativo: il percorso va identificato dal manifest. Prova di codice: [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs:129–139](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs#L129-L139) crea chart-number separati e [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs:322–391](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs#L322-L391) costruisce number dal testo; [PipelineGen/internal/capabilities/scripts/overlayproject/numeric_grounding.go:113–215](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayproject/numeric_grounding.go#L113-L215) pulisce e recupera suffissi, mentre [PipelineGen/internal/capabilities/overlays/chart_plan.go:118–226](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/overlays/chart_plan.go#L118-L226) genera chart items. Non confondere numero, data, unità, rapporto, percentuale e valore grafico.
## Implementazione
1. BrainRust `projection/numeric.rs`, `semantic-core/src/numbers.rs`, `semantic-engine/src/grouping/numbered.rs`: usare fact_id + span, normalized_value (decimal/rational, non float per identità), unit_code, unit_surface, comparator, subject/event_id, currency/percentuale e provenance; conservare range e separatori locali. Non promuovere numeri lessicali ambigui e keyword isolate.
2. PipelineGen `overlayproject/numeric_grounding.go::CleanNumericOverlayValue/RecoverNumericSuffix`: rendere il recupero del suffisso bounded allo span/frase; non convertire anni in metriche; passare typed fact al wire tramite `overlay_plan_v2_request.go`. Un solo normalizzatore semantico (Rust), Go valida/proietta; niente nuove regex parallele.
3. `capabilities/overlays/chart_plan.go::BuildChartItems/MaterializeChartItems`: richiedere serie comparabili, asse/unità, etichetta soggetto, sorgente e almeno 2 punti per andamento; dedup per fact+series. Se insufficiente, singolo metric card, non chart decorativo. Se screenshot d'archivio, classificare image chart/document e rifiutare quando testo essenziale non leggibile al target.
4. RenderingGen `data_composition.go` ([RenderingGen/renderinggen/internal/overlay/data_composition.go:24–105](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/data_composition.go#L24-L105)), `text_spec.go::resolveTextSpecGeometry`: budget di layout reale, label e tick, massimo suggerito 5 categorie per card; validare contrasto e fit a 1920x1080 e anteprima 480px; mantenere fonte leggibile. Nessuna interpolazione numerica non dichiarata.
```go
// Proposta: non usare il testo quale ID di fatto.
if fact.Unit == "" || fact.SubjectID == "" || !fact.Source.Valid() {
    return reject("NUMERIC_CONTEXT_UNGROUNDED")
}
if chartRequested && !comparable(facts) { return metricCards(facts) }
```
## Test e accettazione
- Fixture 1.234,56 €, 12%, da 20 a 30, 1995, «due», due numeri uguali con unità diverse; italiano/inglese/francese; 0 fact senza unità quando richiesta.
- `go test ./internal/capabilities/overlays ./internal/capabilities/scripts/overlayproject -count=1`; Rust test numeric projection; pixel golden chart lungo/short chart + source image.
- 100% numeri collegati alla fonte, nessun dato creato; 0 chart illeggibili/collisioni al target mobile. Verificare eventuale screenshot R61 a 08:48 con asset ID e route di lowering.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
