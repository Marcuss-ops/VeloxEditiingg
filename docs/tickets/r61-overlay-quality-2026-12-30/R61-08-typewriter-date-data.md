# R61-08 (P1) — Typewriter date/data: selezione famiglia, timing effettivo e certificazione

**GitHub issue:** [56](https://github.com/Marcuss-ops/VeloxEditiingg/issues/56)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** BrainRust + PipelineGen + RenderingGen + ChrononTemplate/ChrononMotion3D
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Stato verificato
Il typewriter delle date esiste già: [BrainRust/overlay-compiler/src/editorial_plan_v2/date_motion_family.rs:19–55](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/date_motion_family.rs#L19-L55) accetta `typewriter/date_typewriter_v1`; [BrainRust/overlay-compiler/src/editorial_plan_v2/planner/candidates.rs:1537–1579](https://github.com/Marcuss-ops/BrainRust/blob/f1185650da82ec6e753eeb1f943a0a4b3a3bbe59/overlay-compiler/src/editorial_plan_v2/planner/candidates.rs#L1537-L1579) filtra con motion_families e fallback prefisso; L1121–1140 ruota le famiglie. [RenderingGen/renderinggen/internal/overlay/typewriter_cadence_test.go:9–25](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/typewriter_cadence_test.go#L9-L25) verifica reveal 14 frame per un ID metrico. R61 mostra date semplici 08:04/08:08 e 09:50; campionamento 2s non certifica la micro-animazione. Non sostituire un meccanismo esistente con un altro.
## Modifiche
1. BrainRust `date_motion_family.rs` e `planner/candidates.rs::date_motion_pool/metric_motion_pool`: usare metadata catalogo come autorità (family, role, supports_typewriter, min_reveal, min_hold); con selector esplicito typewriter e pool vuoto: errore typed MISSING_CERTIFIED_MOTION, non fallback classico. Retirare prefix fallback solo dopo compatibilità versionata e telemetria zero legacy. Non imporre typewriter quando selector auto.
2. PipelineGen `overlay_plan_visual_safety.go::classifyYearCards/dateMotionForYearCard` (L74–115) e `overlay_plan_compile.go::finalizeSealedOverlayPlan`: preservare motion ID/directive/capability scelto; non cambiare famiglia dopo SFX o schedule; check requested vs selected vs rendered. Passare caption event/date (R61-01), duration e canonical frame rate.
3. RenderingGen `motion.go::fromTextMotionDefinitions` ([RenderingGen/renderinggen/internal/overlay/motion.go:415–485](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/motion.go#L415-L485)) e `text_spec.go::resolveResolvedTextAnimation`: typewriter reveal plan basato su cluster grafemici e tempo, non byte/char count, supporto cifre, separatori date, locale e cursor. Unica progression da frame effettivi: target duration min(config, window-min hold). Nessun reset della reveal in una chain. Il testo completo deve permanere fino all'uscita.
4. `renderinggen/internal/motion/catalog.go::validateCanonicalMotionCatalog`: estendere schema/capabilities con reveal metadata; sorgente catalogo ChrononTemplate dove la motion è authored, sync catalog tramite `scripts/sync_motion_catalog.sh`, verificare lowerer ChrononMotion3D (file esistente `src/chrononmotion/motion/RenderPlanEmissionText.cpp`) come portatore della stessa progressione. Non riprodurre secondo timer lato worker.
```text
revealFrames = clamp(round(fps * desiredSeconds), minFrames, visibleFrames-holdFrames)
for cluster_i: frame_i = enter_frame + mapped_progress(i, revealFrames)
emit RevealSchedule(motion_id, visual_id, frames, full_visible_frame)
```
## Test/criteri
- date 1989, 29/12/2026, anno con era, metrica 12,5%, date multiple + exact directive, 24/25/30 fps, durata troppo breve, selector senza supporto, retry.
- `go test ./renderinggen/internal/overlay -run 'Typewriter|Date' -count=1`; Rust date family and candidate fixtures; catalog sync freshness, golden frame iniziale/metà/finale. 100% selector espliciti realmente typewriter, min hold pieno, nessun glyph split. Per auto mantenere distribuzione famiglie certificata. Report motion_id e reveal frames prima/dopo lowering.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
