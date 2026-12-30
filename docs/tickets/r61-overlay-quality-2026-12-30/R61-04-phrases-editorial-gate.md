# R61-04 (P0) — Frasi: bloccare istruzioni editoriali, frammenti e testo non visualizzabile

**GitHub issue:** [54](https://github.com/Marcuss-ops/VeloxEditiingg/issues/54)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** BrainRust + PipelineGen + RenderingGen
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza
05:38–05:44 «non dobbiamo inventare la cerimonia...» è una direttiva di redazione; 01:06, 02:42, 02:58, 07:00, 09:34, 09:56 altre frasi metodologiche; 01:52 punto e virgola, 04:12 frammento in minuscolo. Non vietare la corretta prudenza nella narrazione: vietare il testo metaproduttivo come overlay. [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs:90–105](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/candidates/editorial.rs#L90-L105) ammette phrase per ruolo/word count, non policy editoriale; [PipelineGen/internal/capabilities/scripts/overlayplan/phrase_projection.go:17–90](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/phrase_projection.go#L17-L90) integra source phrases; [PipelineGen/internal/capabilities/scripts/phrases/phrase_selection.go:160–203](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/phrases/phrase_selection.go#L160-L203) completa la frase da span.
## Modifica
1. BrainRust `semantic-core/src/phrase_impact/selection.rs` e `phrase_impact/scoring.rs`: introdurre `PhrasePurpose` (NarrativeFact, Quote, EditorialInstruction, MetaCommentary, Fragment, Ambiguous). Grounding span e score separati; test multilingue di imperativi redazionali e citazioni in cui «non dobbiamo» è una frase realmente pronunciata da un soggetto. Non usare blacklist unica o riscritture inventate.
2. `semantic-core/src/phrase_impact/sentences.rs`: segmentazione grammaticale, evitare dangling punctuation e frasi dipendenti; selezione solo di unità complete oppure estratto esplicitamente marcato. Limite parole/chars come policy (es. 18–24 parole max, misurato), non troncare semanticamente.
3. PipelineGen `phrases/phrase_selection.go::CompleteGroundedPhrase`, `overlayplan/phrase_projection.go::SupplementSourceImportantPhrases`: applicare verdict tipizzato e span anche ai supplementi, exact user directives validati separatamente; niente fallback che riporta contenuto escluso.
4. BrainRust `planner/candidates/editorial.rs::append_annotations`, `planner/gap_pacing.rs`: non promuovere candidate EditorialInstruction, Fragment, Ambiguous per riempire vuoti. Dare reason code in decisions (EDITORIAL_META, UNGROUNDED_FRAGMENT, READABILITY).
5. RenderingGen `renderinggen/internal/overlay/phrase_wrap.go` ([RenderingGen/renderinggen/internal/overlay/phrase_wrap.go:91–163](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/phrase_wrap.go#L91-L163)): in presenza di max lines/pixel fit impossibile, fail typed prima del GPU; scegliere short phrase o split su frase intera conforme, non ridurre a font microscopico.
```rust
match phrase.purpose {
  NarrativeFact | Quote if phrase.grounded && phrase.readable => admit(phrase),
  _ => reject_with_reason(phrase),
}
```
## Test
- Fixture R61 con frase esatta osservata; citazione narrativa legittima; italiano/EN/ES/FR; apostrofi, semicolon, subordinata e bullet; nessuna perdita di negazione.
- `go test ./internal/capabilities/scripts/phrases ./internal/capabilities/scripts/overlayplan -count=1`; Rust phrase selection/projection. Render 3 frasi: short, long, quote, screenshot a 480 px.
- 0 istruzioni redazionali e 0 frammenti orfani nel replay; tutte le phrase admitted testualmente ancorate; layout non oltre limiti; nessun costo LLM aggiuntivo per frase quando verdict già disponibile.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
